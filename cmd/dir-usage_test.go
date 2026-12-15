package cmd

import (
	"context"
	"errors"
	"strconv"
	"strings"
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
	verify := func(p string, n, c int64) {
		t.Helper()
		tx, e := newUsageSystem(api).open(ctx, bucket)
		check(e)
		m, e := tx.part(usageShard("d", p))
		check(e)
		if v := m[p]; v != (usageValue{n, c}) {
			t.Fatalf("%q got %+v want %d/%d", p, v, n, c)
		}
	}
	verify("", 3, 1)
	boot := UTCNow()
	before, err := s.open(ctx, bucket)
	check(err)
	check(s.rebuild(ctx, boot))
	after, err := s.open(ctx, bucket)
	check(err)
	if before.manifest.Generation == after.manifest.Generation {
		t.Fatal("existing snapshot was not rebuilt")
	}
	check(newUsageSystem(api).rebuild(ctx, boot))
	again, err := s.open(ctx, bucket)
	check(err)
	if again.manifest.Generation != after.manifest.Generation {
		t.Fatal("duplicate cluster rebuild")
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
	put("a/b/f", "longer")
	put("a/b/f", "12345")
	put("a/root", "")
	put("ab/f", "xyz")
	// Simulate lost notifications and a fresh process with no in-memory state.
	recovered := newUsageSystem(api)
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
	verify("", 8, 3)
	verify("a/", 5, 2)
	verify("a/b/", 5, 1)
	verify("ab/", 3, 1)
	// Crash after snapshot publication but before acknowledgment.
	check(recovered.refresh(ctx, bucket, []usageRecord{{Bucket: bucket, Keys: []string{"a/b/f", "a/b/f"}}}))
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
