package cmd

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestCapacityTaskIsolation(t *testing.T) {
	v := usageValue{Bytes: 10, Count: 2, BoundaryToken: "first", FreshToken: "second", FreshBytes: 3, FreshCount: 1}
	if v.visibleAfter("second").Bytes != 3 || v.visibleAfter("third").Count != 0 {
		t.Fatal("task counters leaked")
	}
}

func TestCapacityOrphanPlanReclaim(t *testing.T) {
	ctx := t.Context()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(context.Background())
	const bucket = "orphan-plan-test"
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	s := newUsageSystem(api)
	check(s.initialize(ctx, bucket, true))
	tx, err := s.open(ctx, bucket)
	check(err)
	j := capTask{ID: mustGetUUID(), Token: mustGetUUID(), Total: 1, External: true}
	check(s.enqueue(ctx, bucket, j))
	check(s.stagePaths(ctx, tx.base, &j, []string{"old/file"}))
	_, err = s.queueRound(ctx, true)
	check(err)
	if _, err = readConfig(ctx, api, j.chunkPath(tx.base, 0)); !errors.Is(err, errConfigNotFound) {
		t.Fatalf("orphan survived: %v", err)
	}
}

func TestCapacityLateSkewedReplacement(t *testing.T) {
	ctx := t.Context()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(context.Background())
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const bucket = "late-skew"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	store := &cleanupTestStore{ObjectLayer: api, bucket: bucket, retained: map[string]ObjectInfo{
		"a/b/late": {Name: "a/b/late", Size: 5, capacityCommit: "95"},
		"a/b/new":  {Name: "a/b/new", Size: 7, capacityCommit: "105"},
		"a/b/gone": {Name: "a/b/gone", Size: 11, capacityCommit: "90"},
	}}
	s := newUsageSystem(store)
	defer s.index.close()
	check(s.initialize(ctx, bucket, true))
	tx, e := s.open(ctx, bucket)
	check(e)
	j := capTask{ID: mustGetUUID(), Token: mustGetUUID(), State: "cleaning", Roots: []string{"a/"}, Total: 1, Applied: 1, Cleaned: 1, Verified: 1024, Cutoff: 100}
	tx.manifest.DeleteTasks = map[string]capTask{j.ID: j}
	tx.metadataChanged = true
	check(tx.publish())
	check(s.refresh(ctx, bucket, map[string]bool{"a/b/late": false, "a/b/new": false, "a/b/gone": false}))
	delete(store.retained, "a/b/gone")
	check(s.checkpoint(ctx, bucket))
	// Recover after the WAL was consumed but before final publication.
	next := newUsageSystem(store)
	defer next.index.close()
	check(next.cleanDelete(ctx, bucket, j.ID))
	tx, e = next.open(ctx, bucket)
	check(e)
	for _, p := range []string{"", "a/", "a/b/"} {
		v, e := tx.directoryValue(p)
		check(e)
		if v.Bytes != 12 || v.Count != 2 {
			t.Fatalf("%q: %+v", p, v)
		}
	}
}

func TestCapacityReplayWithoutBaseline(t *testing.T) {
	ctx := t.Context()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const bucket = "missing-baseline"
	if err = api.MakeBucket(ctx, bucket, MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err = api.PutObject(ctx, bucket, "obj", mustGetPutObjReader(t, strings.NewReader("abc"), 3, "", ""), ObjectOptions{}); err != nil {
		t.Fatal(err)
	}
	s := newUsageSystem(api)
	if err = s.refresh(ctx, bucket, map[string]bool{"obj": false}); err != nil {
		t.Fatal(err)
	}
	tx, err := s.open(ctx, bucket)
	if err != nil {
		t.Fatal(err)
	}
	v, err := tx.get("d")
	if err != nil || tx.manifest.Generation == "" || v.Count != 1 || v.Bytes != 3 {
		t.Fatal(v, err)
	}
}
