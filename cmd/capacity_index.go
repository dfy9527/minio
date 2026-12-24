package cmd

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// One database per node. A bucket's local generation is only a cache of
// its published image; no local commit can acknowledge a cluster WAL.
type capacityIndex struct {
	readers sync.RWMutex
	mu      sync.Mutex
	db      *pebble.DB
	dir     string
	buckets map[string]*bucketIndex
}

type bucketIndex struct {
	sync.Mutex
	db       *pebble.DB
	prefix   string
	head     string
	fallback bool
}

type capacityHistory struct {
	Head                         string
	Base, Previous, Bridge, Tail []string
	Deltas                       []capacityDelta `json:",omitempty"`
	Last                         time.Time
	Fallback                     bool
}

// Each publication covers a suffix of Bridge+Tail. Older manifests may
// have an untracked prefix; never infer ancestry from block hashes alone.
type capacityDelta struct {
	From, To string
	Blocks   int
}

func (h *capacityHistory) retained() []capacityDelta {
	left, to := len(h.Bridge)+len(h.Tail), h.Head
	i := len(h.Deltas)
	for i > 0 {
		d := h.Deltas[i-1]
		if d.To != to || d.From == "" || d.Blocks <= 0 || d.Blocks > left {
			break
		}
		left, to = left-d.Blocks, d.From
		i--
	}
	return h.Deltas[i:]
}

func (h *capacityHistory) missing(head string) []string {
	deltas := h.retained()
	n := 0
	for i := len(deltas) - 1; i >= 0; i-- {
		n += deltas[i].Blocks
		if deltas[i].From == head {
			if n <= len(h.Tail) {
				return h.Tail[len(h.Tail)-n:]
			}
			return appendCopy(h.Bridge[len(h.Bridge)+len(h.Tail)-n:], h.Tail)
		}
	}
	return nil
}

func (i *capacityIndex) close() {
	i.readers.Lock()
	defer i.readers.Unlock()
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.db != nil {
		_ = i.db.Close()
		i.db = nil
	}
	i.buckets = nil
}

func (i *capacityIndex) bucket(bucket string) (*bucketIndex, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.db == nil {
		opts := &pebble.Options{}
		dir := i.dir
		if dir == "" {
			opts.FS = vfs.NewMem()
			dir = "test-index"
		}
		db, e := pebble.Open(dir, opts)
		if e != nil {
			return nil, e
		}
		i.db = db
		i.buckets = make(map[string]*bucketIndex)
	}
	if i.buckets[bucket] == nil {
		b := &bucketIndex{db: i.db, prefix: bucket + "\x00"}
		// The bare bucket prefix is reserved for the local completion marker.
		raw, closer, err := b.db.Get([]byte(b.prefix))
		if err == nil {
			if len(raw) > 1 && raw[0] <= 1 {
				b.head, b.fallback = string(raw[1:]), raw[0] == 1
			}
			closer.Close()
		} else if !errors.Is(err, pebble.ErrNotFound) {
			return nil, err
		}
		i.buckets[bucket] = b
	}
	return i.buckets[bucket], nil
}

func (s *usageSystem) setIndexPath(paths []string) error {
	if len(paths) == 0 {
		return errors.New("capacity requires a local storage endpoint")
	}
	s.index.dir = filepath.Join(paths[0], minioMetaBucket, "capacity-pebble-v2")
	return nil
}

func (b *bucketIndex) write(rows usagePart, head string) error {
	batch := b.db.NewBatch()
	defer batch.Close()
	for k, v := range rows {
		if len(k) < 1 || (k[0] != 'd' && k[0] != 'f') || v.Count < 0 || v.Bytes < 0 {
			return errCapacityCorrupt
		}
		key := []byte(b.prefix + k)
		if v.Count == 0 {
			if e := batch.Delete(key, nil); e != nil {
				return e
			}
		} else {
			raw, e := json.Marshal(v)
			if e != nil {
				return e
			}
			if e = batch.Set(key, raw, nil); e != nil {
				return e
			}
		}
	}
	if head != "" {
		marker := append([]byte{0}, head...)
		if b.fallback {
			marker[0] = 1
		}
		if err := batch.Set([]byte(b.prefix), marker, nil); err != nil {
			return err
		}
	} else if b.head != "" {
		// Invalidate the previous image atomically with the first partial batch.
		if err := batch.Delete([]byte(b.prefix), nil); err != nil {
			return err
		}
	}
	if err := batch.Commit(pebble.NoSync); err != nil {
		return err
	}
	b.head = head
	return nil
}

func (t *usageTxn) ensure() error {
	if t.local != nil {
		return nil
	}
	b, e := t.sys.index.bucket(t.bucket)
	if e != nil {
		return e
	}
	b.Lock()
	defer b.Unlock()
	h := t.manifest.Index
	head := t.original
	if h != nil && h.Head != "" {
		head = h.Head
	}
	if h == nil {
		h = &capacityHistory{}
	}
	if b.head != "" && b.head != head {
		if blocks := h.missing(b.head); len(blocks) > 0 {
			// A broken bridge can be bypassed by the newer base, but a
			// missing tail block is required by every recovery path.
			if e = t.replayBlocks(b, blocks, head); e != nil && len(blocks) <= len(h.Tail) {
				return e
			}
		}
	}
	if b.head == "" || b.head != head {
		b.fallback = false
		e = t.restoreIndex(b, appendCopy(h.Base, h.Tail), head)
		if e != nil && h.Fallback {
			b.fallback = true
			e = t.restoreIndex(b, appendCopy(h.Previous, h.Bridge, h.Tail), head)
		}
		if e != nil {
			return e
		}
	}
	t.local = b
	return nil
}

func (t *usageTxn) restoreIndex(b *bucketIndex, blocks []string, head string) error {
	// This range includes the marker, so a failed import cannot look complete.
	if e := b.db.DeleteRange([]byte(b.prefix), []byte(t.bucket+"\x01"), pebble.NoSync); e != nil {
		return e
	}
	b.head = ""
	// Read-only importer for the old shared shard format.
	for id, path := range t.manifest.Parts {
		if len(id) < 1 {
			return errCapacityCorrupt
		}
		raw, e := readConfig(t.ctx, t.sys.api, t.base+path)
		if e != nil {
			return e
		}
		var rows usagePart
		if json.Unmarshal(raw, &rows) != nil || rows == nil {
			return errCapacityCorrupt
		}
		converted := usagePart{}
		for k, v := range rows {
			converted[id[:1]+k] = v
		}
		if e = b.write(converted, ""); e != nil {
			return e
		}
	}
	return t.replayBlocks(b, blocks, head)
}

func appendCopy(parts ...[]string) []string {
	var out []string
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func (t *usageTxn) get(key string) (usageValue, error) {
	if v, ok := t.totals[key]; ok {
		return v, nil
	}
	if v, ok := t.changes[key]; ok {
		return v, nil
	}
	var v usageValue
	if e := t.ensure(); e != nil {
		return v, e
	}
	data, c, e := t.local.db.Get([]byte(t.local.prefix + key))
	if errors.Is(e, pebble.ErrNotFound) {
		return v, nil
	}
	if e != nil {
		return v, e
	}
	defer c.Close()
	e = json.Unmarshal(data, &v)
	return v, e
}

func (t *usageTxn) scan(prefix string, fn func(string, usageValue) error) error {
	return t.scanFrom(prefix, prefix, fn)
}

func (t *usageTxn) scanFrom(prefix, marker string, fn func(string, usageValue) error) error {
	if e := t.ensure(); e != nil {
		return e
	}
	start := t.local.prefix + prefix
	it, e := t.local.db.NewIter(&pebble.IterOptions{LowerBound: []byte(t.local.prefix + max(marker, "d"))})
	if e != nil {
		return e
	}
	defer it.Close()
	for ok := it.First(); ok && strings.HasPrefix(string(it.Key()), start); ok = it.Next() {
		if e = t.ctx.Err(); e != nil {
			return e
		}
		var v usageValue
		if e = json.Unmarshal(it.Value(), &v); e != nil {
			return e
		}
		if e = fn(string(it.Key()[len(t.local.prefix):]), v); e != nil {
			return e
		}
	}
	return it.Error()
}

// Normalized roots do not overlap. Their pre-batch values can be read from
// one iterator without consulting changes made for earlier targets.
func (t *usageTxn) targetIter() (*pebble.Iterator, error) {
	if err := t.ensure(); err != nil {
		return nil, err
	}
	return t.local.db.NewIter(&pebble.IterOptions{UpperBound: []byte(t.bucket + "\x01")})
}

func (t *usageTxn) targetValue(it *pebble.Iterator, key string) (usageValue, error) {
	var v usageValue
	if err := t.ctx.Err(); err != nil {
		return v, err
	}
	full := t.local.prefix + key
	if !it.SeekGE([]byte(full)) || string(it.Key()) != full {
		return v, it.Error()
	}
	err := json.Unmarshal(it.Value(), &v)
	return v, err
}

func (t *usageTxn) eachTarget(j capTask, fn func(string, usageValue) error) error {
	it, err := t.targetIter()
	if err != nil {
		return err
	}
	defer it.Close()
	for i := 0; i < j.Total; i++ {
		k, e := t.pathAt(j, i)
		if e != nil {
			return e
		}
		if strings.HasSuffix(k, "/") {
			for _, kind := range []string{"d", "f"} {
				if e = t.scan(kind+k, fn); e != nil {
					return e
				}
			}
		} else {
			v, e := t.targetValue(it, "f"+k)
			if e != nil {
				return e
			}
			if v.Count != 0 {
				if e = fn("f"+k, v); e != nil {
					return e
				}
			}
		}
	}
	return nil
}

func blockHash(raw []byte) string { return fmt.Sprintf("%x", sha256.Sum256(raw)) }

func (t *usageTxn) storeBlock(rows usagePart) (string, error) {
	raw, e := json.Marshal(rows)
	if e != nil {
		return "", e
	}
	hash := "delta-" + blockHash(raw)
	return hash, saveConfig(t.ctx, t.sys.api, t.base+"index/"+hash, raw)
}

// Immutable absolute values plus the task cursor are committed by a single
// manifest switch. On an ambiguous switch the next open follows that manifest.
// Stage large sets in bounded blocks. They become visible only with the
// manifest. Bootstrap can also populate its unpublished local index.
func (t *usageTxn) stageRows(bootstrap bool) error {
	// Bootstrap updates a private database. Other transactions must keep
	// shared ancestors visible until the final manifest switch.
	if bootstrap {
		t.mergeTotals()
	}
	if len(t.changes) == 0 {
		return nil
	}
	hash, e := t.storeBlock(t.changes)
	if e != nil {
		return e
	}
	h := t.manifest.Index
	if h == nil {
		h = &capacityHistory{}
		t.manifest.Index = h
	}
	h.Tail = append(h.Tail, hash)
	if bootstrap {
		if e = t.local.write(t.changes, ""); e != nil {
			return e
		}
	}
	clear(t.changes)
	t.staged++
	return nil
}

func (t *usageTxn) mergeTotals() {
	for k, v := range t.totals {
		t.changes[k] = v
	}
	clear(t.totals)
}

func (t *usageTxn) publish() error {
	t.mergeTotals()
	if t.staged == 0 && len(t.changes) == 0 && !t.metadataChanged && t.manifest.Generation != "" {
		return nil
	}
	gen := mustGetUUID()
	h := t.manifest.Index
	if h == nil {
		h = &capacityHistory{}
		t.manifest.Index = h
	}
	stagedEnd := len(h.Tail)
	from := cmp.Or(h.Head, t.manifest.Generation)
	if len(t.changes) > 0 {
		if e := t.ensure(); e != nil {
			return e
		}
		hash, e := t.storeBlock(t.changes)
		if e != nil {
			return e
		}
		h.Tail = append(h.Tail, hash)
	}
	if n := len(h.Tail) - stagedEnd + t.staged; n > 0 {
		if from != "" {
			h.Deltas = append(h.Deltas, capacityDelta{From: from, To: gen, Blocks: n})
		}
		h.Head = gen
	} else {
		h.Head = cmp.Or(from, gen)
	}
	if h.Last.IsZero() {
		h.Last = UTCNow()
	}
	t.manifest.Generation = gen
	t.manifest.UpdatedAt = UTCNow()
	if t.reopen {
		gated, unlock, e := t.sys.lock(t.ctx, "gate/"+t.bucket, false)
		if e != nil {
			return e
		}
		defer unlock()
		t.ctx = gated
	}
	locked, release, e := t.sys.lock(t.ctx, "snapshot/"+t.bucket, false)
	if e != nil {
		return e
	}
	defer release()
	raw, e := json.Marshal(t.manifest)
	if e != nil {
		return e
	}
	if e = t.sys.commitManifest(locked, t, raw); e != nil {
		return e
	}

	if t.local != nil && (len(t.changes) > 0 || t.staged > 0) {
		t.local.Lock()
		defer t.local.Unlock()
		if t.staged > 0 && t.original != "" {
			blocks := h.Tail[stagedEnd-t.staged : stagedEnd]
			if len(t.changes) == 0 {
				return t.replayBlocks(t.local, blocks, h.Head)
			}
			if e = t.replayBlocks(t.local, blocks, ""); e != nil {
				return e
			}
		}
		return t.local.write(t.changes, h.Head)
	}
	return nil
}

func (t *usageTxn) replayBlocks(b *bucketIndex, blocks []string, head string) error {
	if len(blocks) == 0 {
		return b.write(nil, head)
	}
	for i, hash := range blocks {
		raw, e := readConfig(t.ctx, t.sys.api, t.base+"index/"+hash)
		if e != nil {
			return e
		}
		var rows usagePart
		if blockHash(raw) != strings.TrimPrefix(hash, "delta-") || json.Unmarshal(raw, &rows) != nil || rows == nil {
			return errCapacityCorrupt
		}
		if i == len(blocks)-1 {
			return b.write(rows, head)
		}
		if e = b.write(rows, ""); e != nil {
			return e
		}
	}
	return nil
}
