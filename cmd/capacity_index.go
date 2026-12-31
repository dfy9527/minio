package cmd

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/vfs"
)

// One database per node. A bucket's local generation is only a cache of
// the shared generation. A different generation requires recovery.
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
	Local                        bool            `json:",omitempty"`
	Base, Previous, Bridge, Tail []string        `json:",omitempty"`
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

// Called with i.mu held.
func (i *capacityIndex) openDB() error {
	if i.db == nil {
		cache := pebble.NewCache(128 << 20)
		defer cache.Unref()
		opts := &pebble.Options{Cache: cache, MemTableSize: 16 << 20, MemTableStopWritesThreshold: 3, MaxConcurrentCompactions: func() int { return 1 }}
		// Subsequent levels inherit this policy. Existing SSTs gain it on compaction.
		opts.Levels = []pebble.LevelOptions{{FilterPolicy: bloom.FilterPolicy(10), FilterType: pebble.TableFilter}}
		dir := i.dir
		if dir == "" {
			opts.FS = vfs.NewMem()
			dir = "test-index"
		}
		db, e := pebble.Open(dir, opts)
		if e != nil {
			return e
		}
		i.db = db
		i.buckets = make(map[string]*bucketIndex)
	}
	return nil
}

func (i *capacityIndex) bucket(bucket string) (*bucketIndex, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if e := i.openDB(); e != nil {
		return nil, e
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
	if err := b.putRows(batch, rows); err != nil {
		return err
	}
	return b.commitRows(batch, head)
}

func (b *bucketIndex) putRows(batch *pebble.Batch, rows usagePart) error {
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
	return nil
}

func (b *bucketIndex) commitRows(batch *pebble.Batch, head string) error {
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
	sync := pebble.NoSync
	if head != "" {
		sync = pebble.Sync
	}
	if err := batch.Commit(sync); err != nil {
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
	if h.Local {
		if h.Head == "" {
			return errCapacityCorrupt
		}
		if b.head != head {
			if err := t.recoverLocal(b, head); err != nil {
				return err
			}
		}
		t.local = b
		return nil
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

// Bootstrap writes into an unpublished bucket. Final delete reconciliation
// must leave the old view readable until the snapshot lock is held.
func (t *usageTxn) stageRows(bootstrap bool) error {
	if bootstrap {
		t.mergeTotals()
	}
	if len(t.changes) == 0 {
		return nil
	}
	if err := t.ensure(); err != nil {
		return err
	}
	if bootstrap {
		if err := t.local.write(t.changes, ""); err != nil {
			return err
		}
	} else {
		raw, err := json.Marshal(t.changes)
		if err != nil {
			return err
		}
		if err = t.local.db.Set(t.stageKey(t.staged), raw, pebble.NoSync); err != nil {
			return err
		}
		t.scratch = true
	}
	clear(t.changes)
	t.staged++
	return nil
}

// Only the publish-lock holder stages rows. A retry overwrites abandoned slots.
func (t *usageTxn) stageKey(i int) []byte {
	return []byte(fmt.Sprintf("\x00stage/%s/%016x", t.bucket, i))
}
func (t *usageTxn) applyStaged() error {
	for i := 0; i < t.staged; i++ {
		raw, c, e := t.local.db.Get(t.stageKey(i))
		if e != nil {
			return e
		}
		var rows usagePart
		e = json.Unmarshal(raw, &rows)
		c.Close()
		if e != nil {
			return e
		}
		if e = t.local.write(rows, ""); e != nil {
			return e
		}
	}
	return t.local.db.DeleteRange(t.stageKey(0), t.stageKey(t.staged), pebble.NoSync)
}

func (t *usageTxn) mergeTotals() {
	for k, v := range t.totals {
		t.changes[k] = v
	}
	clear(t.totals)
}

func (t *usageTxn) publish() error {
	t.mergeTotals()
	if t.ack != nil && !t.rebuilt && t.manifest.Index != nil && t.manifest.Index.Local && t.original != "" && !t.metadataChanged && t.staged == 0 {
		return t.commitPending()
	}
	if !t.rebuilt && t.staged == 0 && len(t.changes) == 0 && !t.metadataChanged && t.manifest.Generation != "" {
		return nil
	}
	gen := mustGetUUID()
	changed := t.rebuilt || len(t.changes) > 0 || t.staged > 0 || t.original == ""
	if changed {
		if err := t.ensure(); err != nil {
			return err
		}
		t.manifest.Parts = nil
		t.manifest.Index = &capacityHistory{Local: true, Head: gen}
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
	wire := t.manifest
	if wire.Index != nil && wire.Index.Local {
		wire.LocalHead = wire.Index.Head
		wire.Index = nil
	}
	raw, e := json.Marshal(wire)
	if e != nil {
		return e
	}
	// Publish the shared generation before touching local rows. Readers are
	// pinned by snapshot. A crash in between leaves a mismatched head, never
	// an acknowledged WAL with stale rows. No WAL is retired until Sync.
	return t.sys.fence(locked, func(c context.Context) error {
		if err := saveConfig(c, t.sys.api, t.base+"manifest", raw); err != nil {
			return err
		}
		if !changed {
			return nil
		}
		t.local.Lock()
		defer t.local.Unlock()
		if t.scratch {
			if err := t.applyStaged(); err != nil {
				return err
			}
		}
		return t.local.write(t.changes, gen)
	})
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
