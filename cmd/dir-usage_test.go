package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type failingUsageStore struct {
	ObjectLayer
	reject string
}

func (f failingUsageStore) PutObject(ctx context.Context, bucket, key string, data *PutObjReader, opts ObjectOptions) (ObjectInfo, error) {
	if bucket == minioMetaBucket && strings.Contains(key, f.reject) {
		return ObjectInfo{}, errors.New("injected usage persistence failure")
	}
	return f.ObjectLayer.PutObject(ctx, bucket, key, data, opts)
}

func TestDirUsageRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const bucket = "usage-test"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	put := func(key, value string) {
		t.Helper()
		_, e := api.PutObject(ctx, bucket, key, mustGetPutObjReader(t, strings.NewReader(value), int64(len(value)), "", ""), ObjectOptions{})
		check(e)
	}
	put("a/b/f", "old")
	s := newUsageSystem(api)
	old := activeUsage.Swap(s)
	defer activeUsage.Store(old)
	go s.writeLoop(ctx)
	check(s.initialize(ctx, bucket, false))
	reader := s
	verify := func(p string, n, c int64) {
		t.Helper()
		tx, e := reader.open(ctx, bucket)
		check(e)
		v, e := tx.get("d" + p)
		check(e)
		if v.Bytes != n || v.Count != c {
			t.Fatalf("%q got %+v want %d/%d", p, v, n, c)
		}
	}
	verify("", 3, 1)
	blocked := newUsageSystem(failingUsageStore{api, usageWAL})
	go blocked.writeLoop(ctx)
	activeUsage.Store(blocked)
	_, err = api.PutObject(ctx, bucket, "a/b/f", mustGetPutObjReader(t, strings.NewReader("lost"), 4, "", ""), ObjectOptions{})
	activeUsage.Store(s)
	if err == nil {
		t.Fatal("object committed without durable WAL")
	}
	current, err := api.GetObjectInfo(ctx, bucket, "a/b/f", ObjectOptions{})
	check(err)
	if current.Size != 3 {
		t.Fatal("failed registration changed the object")
	}
	check(s.checkpoint(ctx, bucket))
	put("a/b/f", "longer")
	put("a/b/f", "12345")
	put("a/root", "")
	put("ab/f", "xyz")
	// Simulate lost notifications and a fresh process with no in-memory state.
	recovered := newUsageSystem(api)
	defer recovered.index.close()
	broken := newUsageSystem(failingUsageStore{api, "/manifest"})
	if _, err = broken.drain(ctx); err == nil {
		t.Fatal("expected manifest failure")
	}
	verify("", 3, 1)
	drain := func() {
		t.Helper()
		n, e := recovered.drain(ctx)
		check(e)
		if n == 0 {
			t.Fatal("expected durable pending records")
		}
	}
	drain()
	reader = recovered
	verify("", 8, 3)
	verify("a/", 5, 2)
	verify("a/b/", 5, 1)
	verify("ab/", 3, 1)
	// Crash after snapshot publication but before acknowledgment.
	check(recovered.refresh(ctx, bucket, map[string]bool{"a/b/f": false}))
	verify("", 8, 3)
	_, err = api.DeleteObject(ctx, bucket, "a/b/f", ObjectOptions{})
	check(err)
	drain()
	verify("a/b/", 0, 0)
	verify("a/", 0, 1)
	verify("", 3, 2)
	_, errs := api.DeleteObjects(ctx, bucket, []ObjectToDelete{{ObjectV: ObjectV{ObjectName: "a/root"}}, {ObjectV: ObjectV{ObjectName: "ab/f"}}}, ObjectOptions{})
	for _, e := range errs {
		check(e)
	}
	drain()
	verify("", 0, 0)
	n, e := recovered.drain(ctx)
	check(e)
	if n != 0 {
		t.Fatal("acknowledged WAL not removed")
	}
	// Concurrent producers share ancestors and may be grouped into one WAL.
	const writers = 16
	start := make(chan struct{})
	results := make(chan error, writers)
	for i := range writers {
		reader := mustGetPutObjReader(t, strings.NewReader("abc"), 3, "", "")
		go func() {
			<-start
			_, e := api.PutObject(ctx, bucket, "shared/sub/"+strconv.Itoa(i), reader, ObjectOptions{})
			results <- e
		}()
	}
	close(start)
	var writeErr error
	for range writers {
		writeErr = errors.Join(writeErr, <-results)
	}
	check(writeErr)
	drain()
	verify("shared/sub/", 3*writers, writers)
	verify("shared/", 3*writers, writers)
	verify("", 3*writers, writers)
	// A pending write from a deleted bucket may be replayed after recreation.
	put("old/file", "old")
	check(api.DeleteBucket(ctx, bucket, DeleteBucketOptions{Force: true}))
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{VersioningEnabled: true}))
	key := "new/file"
	versioned := ObjectOptions{Versioned: true}
	upload := func(value string) ObjectInfo {
		o, e := api.PutObject(ctx, bucket, key, mustGetPutObjReader(t, strings.NewReader(value), int64(len(value)), "", ""), versioned)
		check(e)
		return o
	}
	upload("first")
	newest := upload("second")
	drain()
	verify("", 6, 1)
	_, err = api.DeleteObject(ctx, bucket, key, ObjectOptions{Versioned: true, VersionID: newest.VersionID})
	check(err)
	drain()
	verify("", 5, 1)
	marker, e := api.DeleteObject(ctx, bucket, key, versioned)
	check(e)
	drain()
	verify("", 0, 0)
	_, err = api.DeleteObject(ctx, bucket, key, ObjectOptions{Versioned: true, VersionID: marker.VersionID})
	check(err)
	drain()
	verify("", 5, 1)
}

type usageCountingStore struct {
	ObjectLayer
	stats atomic.Int64
}

func (s *usageCountingStore) GetObjectInfo(ctx context.Context, bucket, key string, opts ObjectOptions) (ObjectInfo, error) {
	if bucket == "usage-count" && opts.capacityReadOnly {
		s.stats.Add(1)
	}
	return s.ObjectLayer.GetObjectInfo(ctx, bucket, key, opts)
}

func TestDirUsageCoalescedRefresh(t *testing.T) {
	ctx := t.Context()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const bucket = "usage-count"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	store := &usageCountingStore{ObjectLayer: api}
	s := newUsageSystem(store)
	check(s.initialize(ctx, bucket, true))
	put := func(key, data string) {
		_, e := api.PutObject(ctx, bucket, key, mustGetPutObjReader(t, strings.NewReader(data), int64(len(data)), "", ""), ObjectOptions{})
		check(e)
	}
	put("a/x", "123")
	keys := make([]string, 1000)
	for i := range keys {
		keys[i] = "a/x"
	}
	data, e := json.Marshal([]usageRecord{{Bucket: bucket, Keys: keys}})
	check(e)
	for _, id := range []string{"first", "second"} {
		check(saveConfig(ctx, api, usageWAL+id, data))
	}
	n, e := s.drain(ctx)
	check(e)
	if n != 2 || store.stats.Load() != 1 {
		t.Fatal(n, store.stats.Load())
	}
	first, e := s.open(ctx, bucket)
	check(e)
	root := "d"
	old, e := first.get(root)
	check(e)
	if old.Bytes != 3 {
		t.Fatal(old)
	}
	put("a/y", "12")
	check(s.refresh(ctx, bucket, map[string]bool{"a/y": false}))
	if old.Bytes != 3 {
		t.Fatal("mutated pinned snapshot")
	}
	second, e := s.open(ctx, bucket)
	check(e)
	put("a/y", "123")
	put("a/x", "12")
	check(s.refresh(ctx, bucket, map[string]bool{"a/x": false, "a/y": false}))
	third, e := s.open(ctx, bucket)
	check(e)
	if third.manifest.Index.Head == second.manifest.Index.Head {
		t.Fatal("new generation missing")
	}
	put("a/y", "123456")
	check(newUsageSystem(api).refresh(ctx, bucket, map[string]bool{"a/y": false}))
	latest, e := s.open(ctx, bucket)
	check(e)
	part, e := latest.get(root)
	check(e)
	if part.Bytes != 8 || part.Count != 2 {
		t.Fatal("stale cache", part)
	}
}
