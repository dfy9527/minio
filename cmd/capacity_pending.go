package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"
	"golang.org/x/sync/errgroup"
)

// Pending mutations live outside bucket key ranges so rebuilding an index
// never clears writes accepted during the listing.
const (
	pendingPrefix        = "\x00pending/"
	pendingEnd           = "\x00pending0"
	pendingTerm          = "\x00ready-term"
	peerCapacityRegister = "/capacity-register"
	pendingBudget        = 8 << 20
)

type pendingStore struct {
	mu        sync.RWMutex // stopAdmission waits for in-flight registrations only
	accepting atomic.Pointer[capacityOwner]
	previous  string
	cold      bool
	cursor    string
	end       string
	queued    atomic.Int64
	lastSlow  atomic.Int64
	rpc       chan struct{}
}

func (p *pendingStore) reserve(n int64) bool {
	for {
		old := p.queued.Load()
		if n > pendingBudget-old {
			return false
		}
		if p.queued.CompareAndSwap(old, old+n) {
			return true
		}
	}
}

type pendingAckKey struct{}
type pendingEntry struct {
	raw, id, key string
	prefix       bool
	hint         *completionHint
}
type pendingRequest struct {
	Term, ID string
	Records  []usageRecord
}

// Every permit holds the shared admission lock through the actual mutation.
// Election takes it exclusively before changing owner. Never wait for
// election holding a read permit.
func (s *usageSystem) admit(ctx context.Context) (context.Context, func(), capacityOwner, error) {
	var empty capacityOwner
	wait, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	for {
		c, release, e := s.lock(ctx, "admission", true)
		if e != nil {
			return ctx, nil, empty, e
		}
		if !globalIsDistErasure {
			if o := s.pending.accepting.Load(); o != nil {
				return c, release, *o, nil
			}
		} else if o, err := s.owner(c); err == nil && o.Term != "" {
			if cur := s.pending.accepting.Load(); cur != nil && *cur == o {
				return c, release, o, nil
			}
			if globalNotificationSys != nil && o.Node >= 0 && o.Node < len(globalNotificationSys.allPeerClients) && globalNotificationSys.allPeerClients[o.Node] != nil {
				return c, release, o, nil
			}
		}
		release()
		select {
		case <-wait.Done():
			return ctx, nil, empty, errServerNotInitialized
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (s *usageSystem) sendPending(ctx context.Context, o capacityOwner, id string, records []usageRecord) error {
	req := pendingRequest{Term: o.Term, ID: id, Records: records}
	if cur := s.pending.accepting.Load(); cur != nil && *cur == o {
		return s.persistPending(ctx, req)
	}
	if !globalIsDistErasure || globalNotificationSys == nil || o.Node < 0 || o.Node >= len(globalNotificationSys.allPeerClients) {
		return errServerNotInitialized
	}
	peer := globalNotificationSys.allPeerClients[o.Node]
	if peer == nil {
		return errServerNotInitialized
	}
	raw, e := json.Marshal(req)
	if e != nil {
		return e
	}
	c, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	body, e := peer.callWithContext(c, peerCapacityRegister, nil, bytes.NewReader(raw), int64(len(raw)))
	if e != nil {
		return errServerNotInitialized
	}
	defer body.Close()
	ack, e := io.ReadAll(io.LimitReader(body, 64))
	if e != nil || string(ack) != id {
		return errServerNotInitialized
	}
	return nil
}

func (p *peerRESTServer) capacityRegisterHandler(w http.ResponseWriter, r *http.Request) {
	if !p.IsValid(w, r) {
		return
	}
	s := activeUsage.Load()
	if s == nil || s.pending == nil {
		p.writeErrorResponse(w, errServerNotInitialized)
		return
	}
	select {
	case s.pending.rpc <- struct{}{}:
		defer func() { <-s.pending.rpc }()
	case <-r.Context().Done():
		p.writeErrorResponse(w, errServerNotInitialized)
		return
	}
	const maxBody = walBytes + 512
	if r.ContentLength < 1 || r.ContentLength > maxBody {
		p.writeErrorResponse(w, errInvalidArgument)
		return
	}
	raw, e := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	var req pendingRequest
	if e != nil || int64(len(raw)) != r.ContentLength || json.Unmarshal(raw, &req) != nil {
		p.writeErrorResponse(w, errInvalidArgument)
		return
	}
	if e = s.persistPending(r.Context(), req); e != nil {
		p.writeErrorResponse(w, e)
		return
	}
	_, _ = io.WriteString(w, req.ID)
}

// Each batch owns immutable keys. An acknowledgement can only delete that
// batch, even if a later write to the same object finishes first.
func (s *usageSystem) persistPending(ctx context.Context, req pendingRequest) error {
	if !validDeleteID(req.ID) || len(req.Records) == 0 || len(req.Records) > 2 {
		return errInvalidArgument
	}
	bucket := req.Records[0].Bucket
	if !IsValidBucketName(bucket) || isMinioMetaBucketName(bucket) {
		return errInvalidArgument
	}
	p := s.pending
	p.mu.RLock()
	defer p.mu.RUnlock()
	if o := p.accepting.Load(); o == nil || o.Term != req.Term {
		return errServerNotInitialized
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	db := s.index.db
	batch := db.NewBatch()
	defer batch.Close()
	count := 0

	for _, r := range req.Records {
		if r.Bucket != bucket || len(r.Keys) == 0 {
			return errInvalidArgument
		}
		kind := "f"
		if r.Prefix {
			kind = "d"
		}
		for _, key := range r.Keys {
			count++
			if count > walKeys || strings.IndexByte(key, 0) >= 0 {
				return errInvalidArgument
			}
			slot := pendingPrefix + bucket + "\x00" + kind + key
			slot += "\x00" + req.ID
			if e := batch.Set([]byte(slot), nil, nil); e != nil {
				return e
			}
		}
	}
	if e := batch.Commit(pebble.Sync); e != nil {
		return e
	}
	return nil
}

func pendingKeySize(key string) int {
	return 256 + len(key) + (strings.Count(key, "/")+1)*(len(key)+192)
}
func (s *usageSystem) readPending(ctx context.Context) (string, []pendingEntry, error) {
	p := s.pending
	it, e := s.index.db.NewIter(&pebble.IterOptions{LowerBound: []byte(pendingPrefix), UpperBound: []byte(pendingEnd)})
	if e != nil {
		return "", nil, e
	}
	defer it.Close()
	// Pin the last key for one pass, not the Pebble snapshot. Otherwise
	// continuous appends can starve keys inserted behind the cursor forever.
	ok := false
	if p.cursor != "" && p.cursor < p.end {
		ok = it.SeekGE([]byte(p.cursor+"\x00")) && string(it.Key()) <= p.end
	}
	if !ok {
		if e = it.Error(); e != nil {
			return "", nil, e
		}
		p.cursor = ""
		if !it.Last() {
			return "", nil, it.Error()
		}
		p.end = string(it.Key())
		ok = it.First()
	}
	var bucket string
	var entries []pendingEntry
	size := 0
	for ; ok; ok = it.Next() {
		if e = ctx.Err(); e != nil {
			return "", nil, e
		}
		raw := string(it.Key())
		if raw > p.end {
			break
		}
		b, k, found := strings.Cut(raw[len(pendingPrefix):], "\x00")
		if !found || len(k) == 0 {
			return "", nil, errCapacityCorrupt
		}
		if bucket != "" && bucket != b {
			break
		}
		bucket = b
		key, id, suffix := strings.Cut(k[1:], "\x00")
		if !suffix {
			// Earlier versions stored the batch ID in the value.
			id = string(it.Value())
		}
		if !validDeleteID(id) {
			return "", nil, errCapacityCorrupt
		}
		row := pendingEntry{raw: raw, id: id, key: key, prefix: k[0] == 'd'}
		if suffix && len(it.Value()) != 0 && !row.prefix && !globalIsDistErasure {
			var hint completionHint
			if json.Unmarshal(it.Value(), &hint) == nil {
				row.hint = &hint
			}
		}
		entries = append(entries, row)
		p.cursor = raw
		// Each distinct ancestor may add a counter plus a copy of its path.
		size += pendingKeySize(key)
		if len(entries) >= capacityBatchSize || size >= pendingBudget {
			break
		}
	}
	return bucket, entries, it.Error()
}

func (s *usageSystem) drainPending(ctx context.Context) (int, error) {
	bucket, rows, e := s.readPending(ctx)
	if e != nil || len(rows) == 0 {
		return 0, e
	}
	// Probe a batch lease once, even if it covers many keys. Limit
	// concurrent quorum requests independently of the size of the backlog.
	slots := make(map[string]int)
	completed := make([]bool, len(rows))
	var probes errgroup.Group
	probes.SetLimit(8)
	for i, r := range rows {
		if _, ok := slots[r.id]; ok {
			continue
		}
		slots[r.id] = i
		probe := func() error {
			ok, err := s.segmentDone(ctx, r.id)
			completed[i] = ok
			return err
		}
		if globalIsDistErasure {
			probes.Go(probe)
		} else if e = probe(); e != nil {
			return 0, e
		}
	}
	if e = probes.Wait(); e != nil {
		return 0, e
	}
	keys := make(map[string]bool)
	ids := make(map[string]string)
	ready := rows[:0]
	for _, r := range rows {
		if !completed[slots[r.id]] {
			continue
		}
		if _, duplicate := keys[r.key]; duplicate || r.prefix {
			delete(ids, r.key)
		} else {
			ids[r.key] = r.id
		}
		keys[r.key] = keys[r.key] || r.prefix
		ready = append(ready, r)
	}
	if len(ready) == 0 {
		return 0, nil
	}
	c := context.WithValue(ctx, pendingAckKey{}, ready)
	if e = s.refreshBatch(c, bucket, keys, ids); e != nil {
		return 0, e
	}
	return len(ready), nil
}

// Publish totals and retire exactly the processed batch keys atomically.
func (t *usageTxn) commitPending() error {
	if e := t.ensure(); e != nil {
		return e
	}
	pin, unlock, e := t.sys.lock(t.ctx, "snapshot/"+t.bucket, false)
	if e != nil {
		return e
	}
	defer unlock()
	return t.sys.fence(pin, func(ctx context.Context) error {
		b := t.local
		b.Lock()
		defer b.Unlock()
		batch := b.db.NewBatch()
		defer batch.Close()
		if len(t.changes) > 0 {
			stamp := pendingStamp{Head: t.manifest.Generation, Generation: mustGetUUID(), UpdatedAt: UTCNow()}
			raw, e := json.Marshal(stamp)
			if e != nil {
				return e
			}
			if e = batch.Set([]byte(stampPrefix+t.bucket), raw, nil); e != nil {
				return e
			}
		}
		if e := b.putRows(batch, t.changes); e != nil {
			return e
		}
		return t.sys.retirePending(ctx, batch, t.ack)
	})
}
func (s *usageSystem) retirePending(ctx context.Context, batch *pebble.Batch, rows []pendingEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.hints.cancelCompletions(rows)
	for _, r := range rows {
		if e := batch.Delete([]byte(r.raw), nil); e != nil {
			return e
		}
	}
	return batch.Commit(pebble.Sync)
}

func (s *usageSystem) runPending(ctx context.Context) {
	if !globalIsDistErasure {
		done := make(chan struct{})
		go func() { defer close(done); s.writeCompletions(ctx) }()
		defer func() { <-done }()
	}
	for ctx.Err() == nil {
		n, e := s.drainPending(ctx)
		if e == nil && n > 0 {
			continue
		}
		if e != nil {
			scannerLogIf(ctx, e)
			select {
			case <-ctx.Done():
				return
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// Reuse local state only if the last fully initialized term on this exact
// database is the immediate predecessor. Unknown ancestry requires a walk.
func (s *usageSystem) preparePending(prev capacityOwner) error {
	i := &s.index
	i.mu.Lock()
	defer i.mu.Unlock()
	if e := i.openDB(); e != nil {
		return e
	}
	p := s.pending
	p.previous = prev.Term
	p.cursor = ""
	p.cold = true
	marker, c, e := i.db.Get([]byte(pendingTerm))
	if e == nil {
		p.cold = prev.Term == "" || string(marker) != prev.Term
		c.Close()
	} else if !errors.Is(e, pebble.ErrNotFound) {
		return e
	}
	if p.cold {
		// Only rows from a superseded term; the admission barrier is still held.
		// A failed rebuild has no ready-term marker and will restart from objects.
		return i.db.DeleteRange([]byte(pendingPrefix), []byte(pendingEnd), pebble.Sync)
	}
	return nil
}

func (s *usageSystem) markReady(ctx context.Context, o capacityOwner) error {
	return s.fence(ctx, func(context.Context) error {
		return s.index.db.Set([]byte(pendingTerm), []byte(o.Term), pebble.Sync)
	})
}

func (s *usageSystem) stopAdmission(o capacityOwner) {
	p := s.pending
	p.mu.Lock()
	defer p.mu.Unlock()
	if actual := p.accepting.Load(); actual != nil && *actual == o {
		p.accepting.Store(nil)
	}
}

// Freeze registration only on shutdown. Export only after every accepted
// operation is settled. A timeout leaves no valid transfer for this term.
func (s *usageSystem) sealPending(ctx context.Context, o capacityOwner) error {
	_, release, e := s.lock(ctx, "admission", false)
	if e != nil {
		return e
	}
	s.stopAdmission(o)
	release()
	for {
		if e = ctx.Err(); e != nil {
			return e
		}
		n, err := s.drainPending(ctx)
		if err != nil {
			return err
		}
		if n == 0 {
			_, rows, err := s.readPending(ctx)
			if err != nil {
				return err
			}
			if len(rows) > 0 {
				return errServerNotInitialized
			}
			return nil
		}
	}
}

const stampPrefix = "\x00revision/"

type pendingStamp struct {
	Head, Generation string
	UpdatedAt        time.Time
}

// Report the local publication timestamp without rewriting a shared object.
func (t *usageTxn) queryRevision() error {
	if t.local == nil || t.sys.pending == nil {
		return nil
	}
	raw, c, e := t.local.db.Get([]byte(stampPrefix + t.bucket))
	if errors.Is(e, pebble.ErrNotFound) {
		return nil
	}
	if e != nil {
		return e
	}
	defer c.Close()
	var v pendingStamp
	if e = json.Unmarshal(raw, &v); e != nil {
		return e
	}
	if v.Head == t.manifest.Generation {
		t.manifest.Generation = v.Generation
		t.manifest.UpdatedAt = v.UpdatedAt
	}
	return nil
}
