package cmd

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

const deletePathChunk = 4096

func (j capTask) chunkPath(base string, start int) string {
	return fmt.Sprintf("%splans/%s/%d", base, j.Token, start/deletePathChunk)
}

func (s *usageSystem) stagePaths(ctx context.Context, base string, j *capTask, keys []string) error {
	for start := 0; start < len(keys); start += deletePathChunk {
		raw, e := json.Marshal(keys[start:min(start+deletePathChunk, len(keys))])
		if e != nil {
			return e
		}
		j.Chunks = append(j.Chunks, planChunk{keys[start], fmt.Sprintf("%x", sha256.Sum256(raw))})
		if e = saveConfig(ctx, s.api, j.chunkPath(base, start), raw); e != nil {
			return e
		}
	}
	return nil
}

// The immutable path list is never serialized back into the hot manifest.
func (s *usageSystem) loadPaths(ctx context.Context, base string, j capTask) ([]string, error) {
	if j.Total <= 0 || j.Total > 1000000 || j.Applied < 0 || j.Applied > j.Total || !validDeleteID(j.Token) {
		return nil, errCapacityCorrupt
	}
	if cached, ok := s.cachedPlan(j.Token); ok {
		return cached, nil
	}
	keys := make([]string, 0, j.Total)
	for start := 0; start < j.Total; start += deletePathChunk {
		raw, e := readConfig(ctx, s.api, j.chunkPath(base, start))
		if e != nil {
			return nil, e
		}
		var chunk []string
		if e = json.Unmarshal(raw, &chunk); e != nil {
			return nil, e
		}
		if len(chunk) != min(deletePathChunk, j.Total-start) {
			return nil, errCapacityCorrupt
		}
		keys = append(keys, chunk...)
	}
	sorted, digest, e := normalizeDeleteKeys(keys)
	if e != nil || digest != j.Digest || len(sorted) != j.Total {
		return nil, errCapacityCorrupt
	}
	s.cachePlan(j.Token, sorted)
	return sorted, nil
}

const capacityBatchSize = 1000
const deleteApplyBatch = 4096

// The manifest switch commits both counters and cursor. A failed switch
// leaves the previous batch eligible for replay on any node.
func (s *usageSystem) applyDelete(ctx context.Context, bucket, id string) (bool, error) {
	return s.applyTicket(ctx, deleteTicket{bucket, id, ""})
}
func (s *usageSystem) applyTicket(ctx context.Context, ticket deleteTicket) (bool, error) {
	bucket, id := ticket.bucket, ticket.id
	ctx, release, e := s.lock(ctx, "publish/"+bucket, false)
	if e != nil {
		return false, e
	}
	defer release()
	t, e := s.open(ctx, bucket)
	if e != nil {
		return false, e
	}
	j, ok := t.manifest.DeleteTasks[id]
	if !ok || (ticket.token != "" && ticket.token != j.Token) || (j.State != "accepted" && j.State != "applying") {
		return false, nil
	}
	if j.Cutoff <= 0 || j.Applied < 0 || j.Applied >= j.Total || j.Total > 1000000 {
		return false, errCapacityCorrupt
	}
	end := min(j.Total, j.Applied+deleteApplyBatch)
	// Old cursors can start in the middle of a plan chunk.
	start := j.Applied
	if len(j.Chunks) > 0 {
		start = j.Applied % deletePathChunk
		end = min(end, j.Applied+deletePathChunk-start)
	}
	keys, e := t.chunk(j, j.Applied/deletePathChunk)
	if e != nil {
		return false, e
	}
	if start+end-j.Applied > len(keys) {
		return false, errCapacityCorrupt
	}
	// Normalized targets never overlap. No ancestor of an exact file
	// can itself be covered by an active deletion. Fresh files stay intact.
	parents := make(map[string]usageValue)
	it, e := t.targetIter()
	if e != nil {
		return false, e
	}
	defer it.Close()
	for _, key := range keys[start : start+end-j.Applied] {
		kind := "f"
		if strings.HasSuffix(key, "/") {
			kind = "d"
		}
		old, err := t.targetValue(it, kind+key)
		if err != nil {
			return false, err
		}

		keep := old.visibleAfter(j.Token)
		if kind == "f" && old.Count != 0 && !beforeBoundary(old.ObjectTime, j.Cutoff) {
			keep = old
			keep.BoundaryToken = j.Token
			t.changes[kind+key] = keep
		}
		if keep.Bytes > old.Bytes || keep.Count > old.Count || keep.Count < 0 || keep.Bytes < 0 {
			return false, errCapacityCorrupt
		}
		j.Bytes += old.Bytes - keep.Bytes
		j.Files += old.Count - keep.Count
		if old.Count == 0 {
			continue
		}
		if kind == "f" {
			if keep.Count == 0 {
				t.changes["f"+key] = usageValue{}
				parent := key[:strings.LastIndexByte(key, '/')+1]
				delta := parents[parent]
				delta.Bytes += old.Bytes
				delta.Count += old.Count
				parents[parent] = delta
			}
		} else {
			err = t.adjust(key, old, keep)
			if keep.Count != 0 {
				t.totals[kind+key] = keep
			}
		}
		if err != nil {
			return false, err
		}
	}
	for parent, delta := range parents {
		if err := t.adjust(parent, delta, usageValue{}); err != nil {
			return false, err
		}
	}
	j.Applied = end
	j.State = "applying"
	if end == j.Total {
		j.State = "cleaning"
	}
	t.manifest.DeleteTasks[id] = j
	t.metadataChanged = true
	if e = t.publish(); e != nil {
		return false, e
	}
	return end < j.Total, nil
}

func (s *usageSystem) applyLoop(ctx context.Context) { s.consumeDeletes(ctx) }

type planChunk struct{ First, Hash string }

func (s *usageSystem) cachedPlan(key string) ([]string, bool) {
	s.planMu.Lock()
	defer s.planMu.Unlock()
	v, ok := s.plans[key]
	return v, ok
}

func (s *usageSystem) cachePlan(key string, v []string) {
	s.planMu.Lock()
	defer s.planMu.Unlock()
	if s.plans == nil || len(s.plans) >= 16 {
		s.plans = make(map[string][]string)
	}
	s.plans[key] = v
}

func (t *usageTxn) chunk(j capTask, n int) ([]string, error) {
	if len(j.Chunks) == 0 {
		if len(j.roots()) != j.Total {
			return nil, errCapacityCorrupt
		}
		return j.roots(), nil
	}
	if n < 0 || n >= len(j.Chunks) || !validDeleteID(j.Token) {
		return nil, errCapacityCorrupt
	}
	path := j.chunkPath(t.base, n*deletePathChunk)
	if keys, ok := t.sys.cachedPlan(path); ok {
		return keys, nil
	}
	raw, e := readConfig(t.ctx, t.sys.api, path)
	if e != nil {
		return nil, e
	}
	var keys []string
	if fmt.Sprintf("%x", sha256.Sum256(raw)) != j.Chunks[n].Hash || json.Unmarshal(raw, &keys) != nil || len(keys) != min(deletePathChunk, j.Total-n*deletePathChunk) || len(keys) == 0 || keys[0] != j.Chunks[n].First {
		return nil, errCapacityCorrupt
	}
	t.sys.cachePlan(path, keys)
	return keys, nil
}

func (t *usageTxn) pathAt(j capTask, i int) (string, error) {
	if i < 0 || i >= j.Total {
		return "", errCapacityCorrupt
	}
	keys, e := t.chunk(j, i/deletePathChunk)
	if e != nil {
		return "", e
	}
	if len(j.Chunks) > 0 {
		i %= deletePathChunk
	}
	return keys[i], nil
}

// Sorted non-overlapping roots allow predecessor lookup in one chunk.
func (t *usageTxn) lookup(j capTask, key string, overlap bool) (int, error) {
	n := 0
	if len(j.Chunks) > 0 {
		n = sort.Search(len(j.Chunks), func(i int) bool { return j.Chunks[i].First > key }) - 1
		if n < 0 {
			if overlap && strings.HasSuffix(key, "/") && strings.HasPrefix(j.Chunks[0].First, key) {
				return 0, nil
			}
			return -1, nil
		}
		if overlap && strings.HasSuffix(key, "/") && n+1 < len(j.Chunks) && strings.HasPrefix(j.Chunks[n+1].First, key) {
			return (n + 1) * deletePathChunk, nil
		}
	}
	keys, e := t.chunk(j, n)
	if e != nil {
		return -1, e
	}
	part := capTask{Roots: keys}
	if i := part.index(key); i >= 0 {
		return n*deletePathChunk + i, nil
	}
	if overlap && part.overlaps(key) {
		return 0, nil
	}
	return -1, nil
}
