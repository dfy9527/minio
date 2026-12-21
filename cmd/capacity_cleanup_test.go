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
	store := &cleanupTestStore{ObjectLayer: api, bucket: bucket, fail: "b", calls: map[string]int{}, retained: map[string]ObjectInfo{"c": {Name: "c", Size: 3, ModTime: time.Now(), capacityTime: "100"}}}
	s := newUsageSystem(store)
	if err = s.initialize(ctx, bucket, false); err != nil {
		t.Fatal(err)
	}
	keys := []string{"a", "b", "c"}
	j := capTask{ID: mustGetUUID(), Token: mustGetUUID(), State: "cleaning", External: true, Total: 3, Applied: 3, Cutoff: 100}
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
	if durable.Cleaned != 1 {
		t.Fatalf("lost root checkpoint: %+v", durable)
	}
	store.fail = ""
	// A fresh process must use persisted progress, not an in-memory cursor.
	resumed := newUsageSystem(store)
	if err = resumed.cleanDelete(ctx, bucket, j.ID); err != nil {
		t.Fatal(err)
	}
	if store.calls["a"] != 1 {
		t.Fatalf("completed root replayed: %v", store.calls)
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
	if value.Count != 1 || value.Bytes != 3 {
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
	j := capTask{ID: mustGetUUID(), Token: mustGetUUID(), State: "cleaning", External: true, Total: len(keys), Applied: len(keys), Cleaned: deletePathChunk - 1, Cutoff: 100}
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
	if err = newUsageSystem(store).cleanDelete(ctx, bucket, j.ID); err != nil {
		t.Fatal(err)
	}
	for _, key := range keys[deletePathChunk-1:] {
		if store.calls[key] == 0 {
			t.Fatalf("chunk root not cleaned: %s", key)
		}
	}
	for key := range store.calls {
		if strings.Compare(key, keys[deletePathChunk-1]) < 0 {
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
