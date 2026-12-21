package cmd

import (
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
	Last                         time.Time
	Fallback                     bool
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
		i.buckets[bucket] = &bucketIndex{db: i.db, prefix: bucket + "\x00"}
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

func (b *bucketIndex) write(rows usagePart) error {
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
	return batch.Commit(pebble.NoSync)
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
	if b.head == "" || b.head != head {
		b.head = ""
		b.fallback = false
		restore := func(blocks []string) error {
			if e := b.db.DeleteRange([]byte(b.prefix), []byte(t.bucket+"\x01"), pebble.NoSync); e != nil {
				return e
			}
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
				if e = b.write(converted); e != nil {
					return e
				}
			}
			return t.replayBlocks(b, blocks)
		}
		if h == nil {
			e = restore(nil)
		} else {
			e = restore(appendCopy(h.Base, h.Tail))
			if e != nil && h.Fallback {
				e = restore(appendCopy(h.Previous, h.Bridge, h.Tail))
				b.fallback = e == nil
			}
		}
		if e != nil {
			return e
		}
		b.head = head
	}
	t.local = b
	return nil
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
	if e := t.ensure(); e != nil {
		return e
	}
	start := t.local.prefix + prefix
	it, e := t.local.db.NewIter(&pebble.IterOptions{LowerBound: []byte(start)})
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

func (t *usageTxn) eachTarget(j capTask, fn func(string, usageValue) error) error {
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
			v, e := t.get("f" + k)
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
		if e = t.local.write(t.changes); e != nil {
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
	if len(t.changes) > 0 {
		if e := t.ensure(); e != nil {
			return e
		}
		hash, e := t.storeBlock(t.changes)
		if e != nil {
			return e
		}
		h.Tail = append(h.Tail, hash)
		h.Head = gen
	}
	if h.Head == "" || t.staged > 0 {
		h.Head = gen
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
		t.local.head = ""
		if t.staged > 0 && t.original != "" {
			if e = t.replayBlocks(t.local, h.Tail[stagedEnd-t.staged:stagedEnd]); e != nil {
				return e
			}
		}
		if e = t.local.write(t.changes); e != nil {
			return e
		}
		t.local.head = h.Head
	}
	return nil
}

func (t *usageTxn) replayBlocks(b *bucketIndex, blocks []string) error {
	for _, hash := range blocks {
		raw, e := readConfig(t.ctx, t.sys.api, t.base+"index/"+hash)
		if e != nil {
			return e
		}
		var rows usagePart
		if blockHash(raw) != strings.TrimPrefix(hash, "delta-") || json.Unmarshal(raw, &rows) != nil || rows == nil {
			return errCapacityCorrupt
		}
		if e = b.write(rows); e != nil {
			return e
		}
	}
	return nil
}
