package cmd

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/cockroachdb/pebble"
)

// A completion is optional. Only the original leader may use it, and only
// while no later mutation could have changed this object. Hash collisions
// discard useful hints, never validate stale ones.
type completionHint struct {
	Term           string
	Epoch, Version uint64
	Size, Stamp    int64
}

const completionSlots = 1 << 18

type completionCache struct {
	// Protected by usageHints.Mutex. Only the background writer and pending
	// retirement take flush; uploads never wait for a database write here.
	versions []uint64
	epoch    uint64
	dirty    map[string]completionHint
	flush    sync.Mutex
}

func hintSlot(bucket, key string) uint64 {
	return (xxhash.Sum64String(bucket) ^ xxhash.Sum64String(key)) % completionSlots
}

func (h *usageHints) enqueue(k hintKey, r usageHint) {
	if len(h.dirty) >= capacityBatchSize || len(k.key) > 1024 {
		return
	}
	if h.dirty == nil {
		h.dirty = make(map[string]completionHint)
	}
	if h.versions == nil {
		h.versions = make([]uint64, completionSlots)
	}
	raw := pendingPrefix + k.bucket + "\x00f" + k.key + "\x00" + r.id
	h.dirty[raw] = completionHint{r.term.Term, h.epoch, h.versions[hintSlot(k.bucket, k.key)], r.value.Bytes, r.value.ObjectTime}
}

func (s *usageSystem) validCompletion(bucket, key string, c *completionHint) bool {
	if c == nil || globalIsDistErasure || c.Size < 0 || c.Stamp <= 0 {
		return false
	}
	h := &s.hints
	h.Lock()
	defer h.Unlock()
	leader := s.leader.Load()
	return leader != nil && leader.Term == c.Term && h.versions != nil && h.epoch == c.Epoch && h.versions[hintSlot(bucket, key)] == c.Version
}

func (s *usageSystem) writeCompletions(ctx context.Context) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if e := s.flushCompletions(); e != nil {
				scannerLogIf(ctx, e)
			}
		}
	}
}

func (s *usageSystem) flushCompletions() error {
	h := &s.hints
	h.flush.Lock()
	defer h.flush.Unlock()
	h.Lock()
	dirty := h.dirty
	h.dirty = nil
	h.Unlock()
	leader := s.leader.Load()
	if leader == nil || len(dirty) == 0 {
		return nil
	}
	batch := s.index.db.NewBatch()
	defer batch.Close()
	for raw, c := range dirty {
		if leader.Term != c.Term {
			continue
		}
		value, e := json.Marshal(c)
		if e != nil {
			return e
		}
		if e = batch.Set([]byte(raw), value, nil); e != nil {
			return e
		}
	}
	// Losing a hint leaves the original synchronously registered key intact.
	return batch.Commit(pebble.NoSync)
}

// A completed batch lease guarantees its writers have returned. Wait for
// any detached flush and discard queued hints before deleting these rows,
// otherwise a delayed Set could resurrect an acknowledged mutation.
func (h *usageHints) cancelCompletions(rows []pendingEntry) {
	h.flush.Lock()
	defer h.flush.Unlock()
	h.Lock()
	defer h.Unlock()
	for _, r := range rows {
		delete(h.dirty, r.raw)
	}
}
