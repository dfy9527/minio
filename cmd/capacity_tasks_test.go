package cmd

import (
	"context"
	"errors"
	"fmt"

	"strings"

	"testing"
	"time"
)

func TestSharedCapacityDelete(t *testing.T) {
	t.Run("single-pool", func(t *testing.T) { testSharedCapacityDelete(t, false) })
	t.Run("two-pools", func(t *testing.T) { testSharedCapacityDelete(t, true) })
}

func testSharedCapacityDelete(t *testing.T, multiPool bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	var api ObjectLayer
	var roots []string
	var err error
	if multiPool {
		roots, err = getRandomDisks(8)
		check(err)
		endpoints := mustGetPoolEndpoints(0, roots[:4]...)
		endpoints = append(endpoints, mustGetPoolEndpoints(1, roots[4:]...)...)
		api, _, err = initObjectLayer(ctx, endpoints)
	} else {
		api, roots, err = prepareErasure(ctx, 4)
	}
	check(err)
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const bucket = "shared-delete-test"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	s := newUsageSystem(api)
	previous := activeUsage.Swap(s)
	defer activeUsage.Store(previous)
	go s.writeLoop(ctx)
	check(s.initialize(ctx, bucket, false))

	put := func(k, v string) error {
		_, err := api.PutObject(ctx, bucket, k, mustGetPutObjReader(t, strings.NewReader(v), int64(len(v)), "", ""), ObjectOptions{})
		return err
	}
	next := newUsageSystem(api)
	drain := func() { t.Helper(); _, e := next.drain(ctx); check(e) }
	verify := func(key string, size, count int64) {
		t.Helper()
		tx, e := next.open(ctx, bucket)
		check(e)
		v, e := tx.directoryValue(key)
		check(e)
		if v.Bytes != size || v.Count != count {
			t.Fatalf("%s: got %+v want %d/%d", key, v, size, count)
		}
	}
	check(put("a/b/sub/file", "123"))
	check(put("a/b/y", "4567"))
	check(put("a/b2/keep", "!"))
	check(put("a/empty", ""))
	drain()
	verify("", 8, 4)
	check(put("a/b/pending", "later"))
	id := mustGetUUID()
	broken := newUsageSystem(failingUsageStore{api, "/manifest"})
	if _, err = broken.submitDelete(ctx, bucket, id, []string{"a/b/"}); err == nil {
		t.Fatal("expected failure")
	}
	verify("", 8, 4)
	probe := &capacityProbe{ObjectLayer: api, bucket: bucket}
	j, err := newUsageSystem(probe).submitDelete(ctx, bucket, id, []string{"a/b/", "a/b/y"})
	check(err)
	if j.State != "accepted" || j.Applied != 0 || j.Bytes != 0 || probe.scanned {
		t.Fatal(j)
	}
	verify("", 8, 4)
	check(next.cleanDelete(ctx, bucket, id))
	check(put("a/b/sub/new", "ok"))
	drain()
	verify("", 15, 6)
	if _, err = broken.applyDelete(ctx, bucket, id); err == nil {
		t.Fatal("expected batch failure")
	}
	verify("", 15, 6)
	pending, err := next.deleteTask(ctx, bucket, id)
	check(err)
	if pending.Applied != 0 {
		t.Fatal(pending)
	}
	_, err = next.applyDelete(ctx, bucket, id)
	check(err)
	j, err = s.deleteTask(ctx, bucket, id)
	check(err)
	if j.Bytes != 12 || j.Files != 3 || probe.scanned || j.State != "cleaning" {
		t.Fatal(j, probe.scanned)
	}
	verify("", 3, 3)
	verify("a/b/", 2, 1)
	_, err = api.GetObjectInfo(ctx, bucket, "a/b/y", ObjectOptions{})
	check(err)
	check(put("a/b/y", "replacement"))
	check(put("a/b/sub/new", "ok"))
	check(put("a/b2/new", "ok"))
	drain()
	verify("", 16, 5)
	verify("a/b/", 13, 2)
	verify("a/b/sub/", 2, 1)
	retry, err := next.submitDelete(ctx, bucket, id, []string{"a/b/"})
	check(err)
	if retry.Token != j.Token {
		t.Fatal("duplicate acceptance")
	}
	for _, key := range []string{"a/", "a/b/sub/", "a/b/y"} {
		if _, err = next.submitDelete(ctx, bucket, mustGetUUID(), []string{key}); !errors.Is(err, errScopeFrozen) {
			t.Fatal(key, err)
		}
	}
	if err = newUsageSystem(probe).cleanDelete(ctx, bucket, id); !isErrReadQuorum(err) {
		t.Fatal("lost quorum error", err)
	}
	if err = broken.cleanDelete(ctx, bucket, id); err == nil {
		t.Fatal("expected final publish failure")
	}
	check(put("a/b/sub/new", "ok"))
	check(next.cleanDelete(ctx, bucket, id))
	for _, key := range []string{"a/b/sub/file", "a/b/pending"} {
		_, err = api.GetObjectInfo(ctx, bucket, key, ObjectOptions{})
		if !isErrObjectNotFound(err) {
			t.Fatal(key, err)
		}
	}
	verify("a/b/sub/", 2, 1)
	for _, k := range []string{"a/b/y", "a/b/sub/new"} {
		o, e := api.GetObjectInfo(ctx, bucket, k, ObjectOptions{})
		check(e)
		if o.beforeCleanup(j.Cutoff) {
			t.Fatal("replacement classified as old", o)
		}
	}
	check(next.cleanDelete(ctx, bucket, id))
	retry, err = next.submitDelete(ctx, bucket, id, []string{"a/b/"})
	check(err)
	if retry.State != "done" {
		t.Fatal(retry)
	}
	drain()
	verify("", 16, 5)
	keys := []string{"a/b/y", "a/empty"}
	for i := 0; i < 999; i++ {
		keys = append(keys, fmt.Sprintf("z/%04d", i))
	}
	exact, err := s.submitDelete(ctx, bucket, mustGetUUID(), keys)
	check(err)
	more, err := next.applyDelete(ctx, bucket, exact.ID)
	check(err)
	if !more {
		t.Fatal("missing next batch")
	}
	check(next.cleanDelete(ctx, bucket, exact.ID))
	if _, err = api.GetObjectInfo(ctx, bucket, "a/b/y", ObjectOptions{}); err != nil {
		t.Fatal("early physical deletion", err)
	}
	mid, err := s.deleteTask(ctx, bucket, exact.ID)
	check(err)
	if mid.State != "applying" || mid.Applied != 1000 {
		t.Fatal(mid)
	}
	more, err = newUsageSystem(api).applyDelete(ctx, bucket, exact.ID)
	check(err)
	if more {
		t.Fatal("unexpected next batch")
	}
	verify("", 5, 3)
	check(next.cleanDelete(ctx, bucket, exact.ID))
	verify("", 5, 3)
}

type capacityProbe struct {
	ObjectLayer
	bucket  string
	scanned bool
}

func (f *capacityProbe) Walk(ctx context.Context, b, p string, out chan<- itemOrErr[ObjectInfo], opts WalkOptions) error {
	if b == f.bucket {
		f.scanned = true
	}
	return f.ObjectLayer.Walk(ctx, b, p, out, opts)
}
func (f *capacityProbe) GetObjectInfo(ctx context.Context, b, k string, opts ObjectOptions) (ObjectInfo, error) {
	if b == f.bucket {
		f.scanned = true
	}
	return f.ObjectLayer.GetObjectInfo(ctx, b, k, opts)
}
func (f *capacityProbe) DeleteObject(ctx context.Context, b, k string, opts ObjectOptions) (ObjectInfo, error) {
	if b == f.bucket {
		return ObjectInfo{}, InsufficientReadQuorum{Type: RQInconsistentMeta}
	}
	return f.ObjectLayer.DeleteObject(ctx, b, k, opts)
}
func TestNormalizeDeleteKeys(t *testing.T) {
	keys, digest, err := normalizeDeleteKeys([]string{"b", "a/x", "a/", "a/"})
	if err != nil || len(keys) != 2 || keys[0] != "a/" || keys[1] != "b" {
		t.Fatal(keys, err)
	}
	_, other, err := normalizeDeleteKeys([]string{"a/", "b"})
	if err != nil || digest != other {
		t.Fatal("noncanonical digest", err)
	}
	for _, bad := range [][]string{nil, {""}, {"/"}, {strings.Repeat("x", 1025)}} {
		if _, _, err = normalizeDeleteKeys(bad); !errors.Is(err, errInvalidArgument) {
			t.Fatal("invalid input accepted", bad)
		}
	}
}

func TestCapacityTimeBoundary(t *testing.T) {
	const cutoff = 1000001
	for _, tc := range []struct {
		stamp string
		mod   int64
		want  bool
	}{
		{"1000000", 2000000, true}, {"1000001", 1, false}, {"1000002", 1, false}, {"invalid", 1, false}, {"", 1000000, true}, {"", 1000001, false},
	} {
		o := ObjectInfo{capacityTime: tc.stamp, ModTime: time.Unix(0, tc.mod)}
		if o.beforeCleanup(cutoff) != tc.want {
			t.Fatal(tc)
		}
	}
}
