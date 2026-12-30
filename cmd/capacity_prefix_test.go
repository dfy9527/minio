package cmd

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestCapacityCleanupPrefixMarker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const bucket = "cleanup-prefix"
	if err = api.MakeBucket(ctx, bucket, MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}
	store := &cleanupTestStore{ObjectLayer: api, bucket: bucket, calls: map[string]int{}, retained: map[string]ObjectInfo{}}
	s := newUsageSystem(store)
	if err = s.initialize(ctx, bucket, false); err != nil {
		t.Fatal(err)
	}
	// Populate fake listing only after baseline initialization. Fail in the next
	// batch so restart must honor the persisted marker and replay its partial tail.
	for i := 0; i < cleanupBatchSize+3; i++ {
		store.walkKeys = append(store.walkKeys, fmt.Sprintf("p/%04d", i))
	}
	store.fail = store.walkKeys[cleanupBatchSize+1]
	j := capTask{ID: mustGetUUID(), Token: mustGetUUID(), State: "cleaning", External: true, Total: 1, Applied: 1, Cutoff: 100}
	store.token, store.cutoff = j.Token, j.Cutoff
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
	if err = s.cleanDelete(ctx, bucket, j.ID); err == nil {
		t.Fatal("expected listing interruption")
	}
	durable, err := s.deleteTask(ctx, bucket, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if durable.Cleaned != 0 || durable.Marker != store.walkKeys[cleanupBatchSize-1] {
		t.Fatalf("prefix checkpoint missing: %+v", durable)
	}
	store.fail = ""
	if err = s.checkpoint(ctx, bucket); err != nil {
		t.Fatal(err)
	}
	if err = newUsageSystem(store).cleanDelete(ctx, bucket, j.ID); err != nil {
		t.Fatal(err)
	}
	if len(store.markers) != 2 || store.markers[1] != store.walkKeys[cleanupBatchSize-1] {
		t.Fatalf("wrong restart marker: %v", store.markers)
	}
	for _, key := range store.walkKeys[:cleanupBatchSize] {
		if store.calls[key] != 1 {
			t.Fatalf("checkpointed key replayed: %s (%d)", key, store.calls[key])
		}
	}
	if store.calls[store.walkKeys[cleanupBatchSize]] != 2 {
		t.Fatal("uncommitted prefix tail was not replayed")
	}
	if store.calls["p/"] != 1 {
		t.Fatalf("root marker not cleaned: %v", store.calls["p/"])
	}
}
