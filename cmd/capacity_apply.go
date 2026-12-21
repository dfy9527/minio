package cmd

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"golang.org/x/sync/errgroup"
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

const capacityPrefetchConcurrency = 8

// prefetchDelete loads each affected shard once before any counters change.
// Workers have private transaction maps; only the caller merges their results.
// The caller retains the publish lock throughout, pinning the manifest used
// here until the eventual atomic counters/cursor commit.
func (t *usageTxn) prefetchDelete(keys []string) error {
	ids := make(map[string]struct{})
	for _, key := range keys {
		kind := "f"
		if strings.HasSuffix(key, "/") {
			kind = "d"
		}
		ids[usageShard(kind, key)] = struct{}{}
		// Match adjust exactly, including bucket root and repeated slashes.
		for i := -1; i < len(key); i++ {
			if i < 0 || key[i] == '/' {
				ids[usageShard("d", key[:i+1])] = struct{}{}
			}
		}
	}
	type result struct {
		id   string
		part usagePart
	}
	results := make([]result, 0, len(ids))
	for id := range ids {
		if t.loaded[id] == nil {
			results = append(results, result{id: id})
		}
	}
	group, ctx := errgroup.WithContext(t.ctx)
	group.SetLimit(capacityPrefetchConcurrency)
	for i := range results {
		group.Go(func() error {
			// Reuse part's validation without sharing its mutable loaded map or
			// borrowing read-only cached maps that this transaction will mutate.
			reader := &usageTxn{sys: t.sys, ctx: ctx, base: t.base, manifest: t.manifest, loaded: map[string]usagePart{}}
			part, err := reader.part(results[i].id)
			results[i].part = part
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	for _, result := range results {
		t.loaded[result.id] = result.part
	}
	return nil
}

// The manifest switch commits both counters and cursor. A failed switch
// leaves the previous batch eligible for replay on any node.
func (s *usageSystem) applyDelete(ctx context.Context, bucket, id string) (bool, error) {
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
	if !ok || (j.State != "accepted" && j.State != "applying") {
		return false, nil
	}
	if j.Cutoff <= 0 || j.Applied >= j.Total {
		return false, errCapacityCorrupt
	}
	end := min(j.Total, j.Applied+capacityBatchSize)
	keys := make([]string, 0, end-j.Applied)
	for pos := j.Applied; pos < end; pos++ {
		key, e := t.pathAt(j, pos)
		if e != nil {
			return false, e
		}
		keys = append(keys, key)
	}
	if e = t.prefetchDelete(keys); e != nil {
		return false, e
	}
	for _, key := range keys {
		kind := "f"
		if strings.HasSuffix(key, "/") {
			kind = "d"
		}
		part, err := t.part(usageShard(kind, key))
		if err != nil {
			return false, err
		}
		old := part[key]
		keep := old.visibleAfter(j.Cutoff)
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
				err = t.set(key, usageValue{})
			}
		} else {
			err = t.adjust(key, old, keep)
			if keep.Count != 0 {
				part[key] = keep
			}
		}
		if err != nil {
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

func (s *usageSystem) applyLoop(ctx context.Context) { s.queueLoop(ctx, false) }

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
