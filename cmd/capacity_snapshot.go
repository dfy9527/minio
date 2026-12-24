package cmd

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/cockroachdb/pebble"
)

// Logical checkpoints are per bucket so one bucket's restore cannot replace
// another bucket. Capture the Pebble snapshot under publish, then release
// the lock while uploading immutable chunks.
func (s *usageSystem) checkpoint(ctx context.Context, bucket string, force bool) error {
	var snap *pebble.Snapshot
	var start *usageTxn
	var fallback bool
	e := func() error {
		c, unlock, e := s.lock(ctx, "publish/"+bucket, false)
		if e != nil {
			return e
		}
		defer unlock()
		start, e = s.open(c, bucket)
		if e != nil {
			return e
		}
		if start.manifest.Generation == "" {
			return nil
		}
		h := start.manifest.Index
		if h != nil && len(start.manifest.Parts) == 0 && !force && len(h.Tail) < 128 && time.Since(h.Last) < 10*time.Minute {
			return nil
		}
		if e = start.ensure(); e != nil {
			return e
		}
		fallback = start.local.fallback
		if h != nil && len(h.Tail) == 0 && !fallback && len(start.manifest.Parts) == 0 {
			return nil
		}
		snap = start.local.db.NewSnapshot()
		return nil
	}()
	if e != nil || snap == nil {
		return e
	}
	defer snap.Close()
	start.ctx = ctx
	before := start.manifest.Index
	if before == nil {
		before = &capacityHistory{}
	}
	present := map[string]bool{}
	for _, id := range before.Base {
		present[id] = !fallback
	}
	prefix := start.local.prefix
	// Exclude the node-local completion marker at the bare prefix.
	it, e := snap.NewIter(&pebble.IterOptions{LowerBound: []byte(prefix + "d"), UpperBound: []byte(bucket + "\x01")})
	if e != nil {
		return e
	}
	defer it.Close()
	var blocks []string
	rows := usagePart{}
	flush := func() error {
		if len(rows) == 0 {
			return nil
		}
		raw, e := json.Marshal(rows)
		if e != nil {
			return e
		}
		hash := blockHash(raw)
		if !present[hash] {
			if e = saveConfig(ctx, s.api, start.base+"index/"+hash, raw); e != nil {
				return e
			}
		}
		blocks = append(blocks, hash)
		clear(rows)
		return nil
	}
	for ok := it.First(); ok; ok = it.Next() {
		if e = ctx.Err(); e != nil {
			return e
		}
		var v usageValue
		if e = json.Unmarshal(it.Value(), &v); e != nil {
			return e
		}
		rows[strings.TrimPrefix(string(it.Key()), prefix)] = v
		if len(rows) >= 4096 {
			if e = flush(); e != nil {
				return e
			}
		}
	}
	if e = it.Error(); e != nil {
		return e
	}
	if e = flush(); e != nil {
		return e
	}
	c, unlock, e := s.lock(ctx, "publish/"+bucket, false)
	if e != nil {
		return e
	}
	defer unlock()
	t, e := s.open(c, bucket)
	if e != nil {
		return e
	}
	h := t.manifest.Index
	if h == nil {
		h = &capacityHistory{}
		t.manifest.Index = h
	}
	// Concurrent commits may append to the tail, never drop those entries.
	n := len(before.Tail)
	if !h.Last.Equal(before.Last) || len(h.Tail) < n || !slices.Equal(h.Tail[:n], before.Tail) || !slices.Equal(h.Base, before.Base) {
		return errCapacityCorrupt
	}
	obsolete := appendCopy(h.Previous, h.Bridge)
	if fallback {
		obsolete = h.Base
		h.Bridge = appendCopy(h.Bridge, h.Tail[:n])
	} else {
		h.Previous, h.Bridge = h.Base, h.Tail[:n]
	}
	h.Base, h.Tail = blocks, h.Tail[n:]
	h.Deltas = h.retained()
	h.Fallback = len(t.manifest.Parts) == 0
	legacy := t.manifest.Parts
	t.manifest.Parts = nil
	h.Last = UTCNow()
	t.metadataChanged = true
	if e = t.publish(); e != nil {
		return e
	}
	if fallback {
		b := start.local
		b.Lock()
		b.fallback = false
		e = b.write(nil, b.head)
		b.Unlock()
		if e != nil {
			return e
		}
	}
	live := map[string]bool{}
	for _, id := range appendCopy(h.Previous, h.Bridge, h.Base, h.Tail) {
		live[id] = true
	}
	for _, id := range obsolete {
		if !live[id] {
			if e = s.fence(c, func(gc context.Context) error { return deleteConfig(gc, s.api, t.base+"index/"+id) }); e != nil {
				return e
			}
			live[id] = true
		}
	}
	for _, path := range legacy {
		if e = s.fence(c, func(gc context.Context) error { return deleteConfig(gc, s.api, t.base+path) }); e != nil {
			return e
		}
	}
	return nil
}
