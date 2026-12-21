package cmd

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// Keep real shared config storage and locks, but inject deterministic physical
// deletion failures without creating thousands of data objects.
type cleanupTestStore struct {
	ObjectLayer
	bucket   string
	fail     string
	calls    map[string]int
	retained map[string]ObjectInfo
	walkKeys []string
	markers  []string
	token    string
	cutoff   int64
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
	f.calls[key]++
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
		"a": {Name: "a", Size: 3, ModTime: time.Now(), capacityTime: "100"},
		"c": {Name: "c", Size: 3, ModTime: time.Now(), capacityTime: "100"},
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
	done, err := resumed.deleteTask(ctx, bucket, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if done.State != "done" || done.Cleaned != 3 || done.Verified != 1024 {
		t.Fatalf("incomplete progress: %+v", done)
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
	archived, err := resumed.deleteTask(ctx, bucket, j.ID)
	if err != nil || archived.State != "done" {
		t.Fatal(archived, err)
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
	start := deletePathChunk - cleanupBatchSize - 1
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
	shard := usageShard("f", keys[deletePathChunk])
	tx.loaded[shard] = usagePart{keys[deletePathChunk]: {Bytes: 9, Count: 1}}
	tx.changed[shard] = true
	if err = tx.publish(); err != nil {
		t.Fatal(err)
	}
	if err = newUsageSystem(store).cleanDelete(ctx, bucket, j.ID); err == nil {
		t.Fatal("expected interruption across path chunk boundary")
	}
	durable, err := s.deleteTask(ctx, bucket, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if durable.Cleaned != start+cleanupBatchSize {
		t.Fatalf("wrong batch checkpoint: %+v", durable)
	}
	store.fail = ""
	if err = newUsageSystem(store).cleanDelete(ctx, bucket, j.ID); err != nil {
		t.Fatal(err)
	}
	for _, key := range keys[start : start+cleanupBatchSize] {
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
	part, err := tx.part(shard)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := part[keys[deletePathChunk]]; ok {
		t.Fatal("second chunk stale row survived finishDelete")
	}
}
