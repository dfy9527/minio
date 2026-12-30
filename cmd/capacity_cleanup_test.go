package cmd

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// Keep real shared config storage and locks, but inject deterministic physical
// deletion failures without creating thousands of data objects.
type cleanupTestStore struct {
	ObjectLayer
	mu       sync.Mutex
	bucket   string
	fail     string
	calls    map[string]int
	retained map[string]ObjectInfo
	walkKeys []string
	markers  []string
	token    string
	cutoff   int64
	onDelete func(string)
}

func (f *cleanupTestStore) Walk(ctx context.Context, bucket, prefix string, out chan<- itemOrErr[ObjectInfo], opts WalkOptions) error {
	if bucket != f.bucket || f.walkKeys == nil {
		return f.ObjectLayer.Walk(ctx, bucket, prefix, out, opts)
	}
	f.markers = append(f.markers, opts.Marker)
	go func() {
		defer close(out)
		for _, key := range f.walkKeys {
			if !strings.HasPrefix(key, prefix) || key <= opts.Marker {
				continue
			}
			select {
			case out <- itemOrErr[ObjectInfo]{Item: ObjectInfo{Name: key}}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return nil
}

func (f *cleanupTestStore) DeleteObject(ctx context.Context, bucket, key string, opts ObjectOptions) (ObjectInfo, error) {
	if bucket != f.bucket {
		return f.ObjectLayer.DeleteObject(ctx, bucket, key, opts)
	}
	if f.token != "" && (opts.cleanupToken != f.token || opts.cleanupBefore != f.cutoff) {
		return ObjectInfo{}, errors.New("missing cleanup boundary protection")
	}
	f.mu.Lock()
	f.calls[key]++
	if f.onDelete != nil {
		f.onDelete(key)
	}
	f.mu.Unlock()
	if key == f.fail {
		return ObjectInfo{}, errors.New("injected cleanup interruption")
	}
	return f.retained[key], nil
}
func (f *cleanupTestStore) GetObjectInfo(ctx context.Context, bucket, key string, opts ObjectOptions) (ObjectInfo, error) {
	if bucket == f.bucket {
		if o, ok := f.retained[key]; ok {
			return o, nil
		}
		return ObjectInfo{}, ObjectNotFound{Bucket: bucket, Object: key}
	}
	return f.ObjectLayer.GetObjectInfo(ctx, bucket, key, opts)
}

func TestCapacityCleanupResume(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const bucket = "cleanup-resume"
	if err = api.MakeBucket(ctx, bucket, MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}
	store := &cleanupTestStore{ObjectLayer: api, bucket: bucket, fail: "b", calls: map[string]int{}, retained: map[string]ObjectInfo{
		"a": {Name: "a", Size: 3, ModTime: time.Now(), capacityCommit: "100"},
		"c": {Name: "c", Size: 3, ModTime: time.Now(), capacityCommit: "100"},
	}}
	s := newUsageSystem(store)
	if err = s.initialize(ctx, bucket, false); err != nil {
		t.Fatal(err)
	}
	keys := []string{"a", "b", "c"}
	j := capTask{ID: mustGetUUID(), Token: mustGetUUID(), State: "cleaning", External: true, Total: 3, Applied: 3, Cutoff: 100}
	store.token, store.cutoff = j.Token, j.Cutoff
	_, j.Digest, _ = normalizeDeleteKeys(keys)
	tx, err := s.open(ctx, bucket)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.stagePaths(ctx, tx.base, &j, keys); err != nil {
		t.Fatal(err)
	}
	tx.manifest.DeleteTasks = map[string]capTask{j.ID: j}
	tx.metadataChanged = true
	if err = tx.publish(); err != nil {
		t.Fatal(err)
	}
	if err = s.cleanDelete(ctx, bucket, j.ID); err == nil {
		t.Fatal("expected interruption")
	}
	durable, err := s.deleteTask(ctx, bucket, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if durable.Cleaned != 0 {
		t.Fatalf("failed batch advanced durable cursor: %+v", durable)
	}
	store.fail = ""
	// A fresh process must use persisted progress, not an in-memory cursor.
	resumed := newUsageSystem(store)
	if err = resumed.cleanDelete(ctx, bucket, j.ID); err != nil {
		t.Fatal(err)
	}
	// The retained key is visited once in the failed batch, replayed after
	// restart, then checked again by retained-object verification.
	if store.calls["a"] != 3 {
		t.Fatalf("uncommitted root not replayed: %v", store.calls)
	}
	if _, err = resumed.deleteTask(ctx, bucket, j.ID); !errors.Is(err, errConfigNotFound) {
		t.Fatalf("completed task still active: %v", err)
	}
	view, err := resumed.open(ctx, bucket)
	if err != nil {
		t.Fatal(err)
	}
	value, err := view.directoryValue("")
	if err != nil {
		t.Fatal(err)
	}
	if value.Count != 2 || value.Bytes != 6 {
		t.Fatalf("retained new object lost: %+v", value)
	}
	if err = resumed.cleanDelete(ctx, bucket, j.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = readConfig(ctx, api, view.base+"completed/"+j.ID); !errors.Is(err, errConfigNotFound) {
		t.Fatalf("unexpected task archive: %v", err)
	}
}

func TestCapacityCleanupYieldsBetweenBatches(t *testing.T) {
	ctx := t.Context()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const bucket = "cleanup-pause"
	if err = api.MakeBucket(ctx, bucket, MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}
	store := &cleanupTestStore{ObjectLayer: api, bucket: bucket, calls: map[string]int{}}
	s := newUsageSystem(store)
	if err = s.initialize(ctx, bucket, false); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < cleanupBatchSize+1; i++ {
		store.walkKeys = append(store.walkKeys, fmt.Sprintf("p/%04d", i))
	}
	j := capTask{ID: mustGetUUID(), Token: mustGetUUID(), State: "cleaning", External: true, Total: 1, Applied: 1, Cutoff: 100}
	keys := []string{"p/"}
	_, j.Digest, _ = normalizeDeleteKeys(keys)
	tx, err := s.open(ctx, bucket)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.stagePaths(ctx, tx.base, &j, keys); err != nil {
		t.Fatal(err)
	}
	tx.manifest.DeleteTasks = map[string]capTask{j.ID: j}
	tx.metadataChanged = true
	if err = tx.publish(); err != nil {
		t.Fatal(err)
	}
	active := false
	defer func() {
		if active {
			capacityForeground.Add(-1)
		}
	}()
	store.onDelete = func(string) {
		if !active {
			capacityForeground.Add(1)
			active = true
		}
	}
	for range 2 {
		if err = s.cleanDelete(ctx, bucket, j.ID); err != nil {
			t.Fatal(err)
		}
	}
	progress, err := s.deleteTask(ctx, bucket, j.ID)
	if err != nil || len(store.calls) != cleanupBatchSize || progress.Marker != store.walkKeys[cleanupBatchSize-1] || progress.Cleaned != 0 {
		t.Fatalf("unexpected pause: calls=%d progress=%+v err=%v", len(store.calls), progress, err)
	}
	store.onDelete = nil
	capacityForeground.Add(-1)
	active = false
	if err = s.checkpoint(ctx, bucket); err != nil {
		t.Fatal(err)
	}
	if err = newUsageSystem(store).cleanDelete(ctx, bucket, j.ID); err != nil {
		t.Fatal(err)
	}
	for _, key := range append(store.walkKeys, "p/") {
		if store.calls[key] != 1 {
			t.Fatalf("%s deleted %d times", key, store.calls[key])
		}
	}
}

func TestCapacityCleanupChunkBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const bucket = "cleanup-chunks"
	if err = api.MakeBucket(ctx, bucket, MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}
	store := &cleanupTestStore{ObjectLayer: api, bucket: bucket, calls: map[string]int{}, retained: map[string]ObjectInfo{}}
	s := newUsageSystem(store)
	if err = s.initialize(ctx, bucket, false); err != nil {
		t.Fatal(err)
	}
	keys := make([]string, deletePathChunk+1)
	for i := range keys {
		keys[i] = fmt.Sprintf("k/%05d", i)
	}
	// Cross a periodic checkpoint, then fail with one more successful batch
	// awaiting publication. Only the final two keys should need replay.
	const completed = (cleanupCheckpointBatches + 1) * cleanupBatchSize
	start := deletePathChunk - completed - 1
	j := capTask{ID: mustGetUUID(), Token: mustGetUUID(), State: "cleaning", External: true, Total: len(keys), Applied: len(keys), Cleaned: start, Cutoff: 100}
	store.token, store.cutoff = j.Token, j.Cutoff
	store.fail = keys[deletePathChunk]
	_, j.Digest, _ = normalizeDeleteKeys(keys)
	tx, err := s.open(ctx, bucket)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.stagePaths(ctx, tx.base, &j, keys); err != nil {
		t.Fatal(err)
	}
	tx.manifest.DeleteTasks = map[string]capTask{j.ID: j}
	tx.metadataChanged = true
	// A stale indexed row in the second chunk must be removed by finishDelete.
	tx.changes["f"+keys[deletePathChunk]] = usageValue{Bytes: 9, Count: 1}
	if err = tx.publish(); err != nil {
		t.Fatal(err)
	}
	if err = s.checkpoint(ctx, bucket); err != nil {
		t.Fatal(err)
	}
	if err = newUsageSystem(store).cleanDelete(ctx, bucket, j.ID); err == nil {
		t.Fatal("expected interruption across path chunk boundary")
	}
	durable, err := s.deleteTask(ctx, bucket, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if durable.Cleaned != start+completed {
		t.Fatalf("wrong batch checkpoint: %+v", durable)
	}
	store.fail = ""
	if err = s.checkpoint(ctx, bucket); err != nil {
		t.Fatal(err)
	}
	if err = newUsageSystem(store).cleanDelete(ctx, bucket, j.ID); err != nil {
		t.Fatal(err)
	}
	for _, key := range keys[start : start+completed] {
		if store.calls[key] != 1 {
			t.Fatalf("committed batch replayed: %s (%d)", key, store.calls[key])
		}
	}
	if store.calls[keys[deletePathChunk-1]] != 2 {
		t.Fatal("uncommitted tail was not replayed")
	}
	for _, key := range keys[start:] {
		if store.calls[key] == 0 {
			t.Fatalf("chunk root not cleaned: %s", key)
		}
	}
	for key := range store.calls {
		if strings.Compare(key, keys[start]) < 0 {
			t.Fatalf("completed chunk replayed: %s", key)
		}
	}
	tx, err = s.open(ctx, bucket)
	if err != nil {
		t.Fatal(err)
	}
	v, err := tx.get("f" + keys[deletePathChunk])
	if err != nil {
		t.Fatal(err)
	}
	if v.Count != 0 {
		t.Fatal("second chunk stale row survived finishDelete")
	}
}
