package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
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
	boot, err := s.initMarker(ctx)
	check(err)
	before, err := s.open(ctx, bucket)
	check(err)
	check(s.rebuild(ctx, boot, ""))
	after, err := s.open(ctx, bucket)
	check(err)
	if before.manifest.Generation == after.manifest.Generation {
		t.Fatal("existing snapshot was not rebuilt")
	}
	check(newUsageSystem(api).rebuild(ctx, boot, ""))
	again, err := s.open(ctx, bucket)
	check(err)
	if again.manifest.Generation != after.manifest.Generation {
		t.Fatal("duplicate cluster rebuild")
	}
	verify("", 3, 1)
	// Reuse one explicit rebuild ID across non-overlapping restarts.
	observed, e := s.initMarker(ctx)
	check(e)
	check(s.rebuild(ctx, observed, "rolling"))
	rolled, e := s.open(ctx, bucket)
	check(e)
	if rolled.manifest.Generation == again.manifest.Generation {
		t.Fatal("fresh ID skipped")
	}
	observed, e = s.initMarker(ctx)
	check(e)
	check(newUsageSystem(api).rebuild(ctx, observed, "rolling"))
	latest, e := s.open(ctx, bucket)
	check(e)
	if latest.manifest.Generation != rolled.manifest.Generation {
		t.Fatal("rolling ID rebuilt twice")
	}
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
	// A new consumer must collect shards left by the failed publication.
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
	live, err := recovered.open(ctx, bucket)
	check(err)
	count := 0
	check(recovered.walk(ctx, minioMetaBucket, live.base, func(o ObjectInfo) error { count++; return nil }))
	if count != len(live.manifest.Parts)+1 {
		t.Fatalf("orphan shards: %d vs %d", count, len(live.manifest.Parts)+1)
	}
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

type usageFaultAPI struct{ ObjectLayer }

func (f usageFaultAPI) PutObject(ctx context.Context, bucket, key string, data *PutObjReader, opts ObjectOptions) (ObjectInfo, error) {
	if strings.HasPrefix(key, usageWAL) && !strings.HasSuffix(key, "-retry") {
		return ObjectInfo{}, errors.New("primary placement offline")
	}
	return f.ObjectLayer.PutObject(ctx, bucket, key, data, opts)
}
func (f usageFaultAPI) GetObjectInfo(ctx context.Context, bucket, key string, opts ObjectOptions) (ObjectInfo, error) {
	if key == "offline" {
		return ObjectInfo{}, errors.New("offline object")
	}
	return f.ObjectLayer.GetObjectInfo(ctx, bucket, key, opts)
}
func TestDirUsageRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	s := newUsageSystem(usageFaultAPI{api})
	old := activeUsage.Swap(s)
	defer activeUsage.Store(old)
	go s.writeLoop(ctx)
	const bucket = "retry-test"
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	_, err = api.PutObject(ctx, bucket, "good", mustGetPutObjReader(t, strings.NewReader("ok"), 2, "", ""), ObjectOptions{})
	check(err)
	// Eight bad segments fill a window. A healthy segment must still advance.
	keys := make([]string, 125)
	for i := range keys {
		keys[i] = "offline"
	}
	data, err := json.Marshal([]usageRecord{{Bucket: bucket, Keys: keys}})
	check(err)
	for i := range 8 {
		check(saveConfig(ctx, api, usageWAL+"!"+strconv.Itoa(i), data))
	}
	if n, e := s.drain(ctx); e == nil || n != 0 {
		t.Fatalf("bad WAL acknowledged: %d %v", n, e)
	}
	n, e := s.drain(ctx)
	check(e)
	if n != 1 {
		t.Fatalf("healthy retry blocked: %d", n)
	}
	tx, e := s.open(ctx, bucket)
	check(e)
	root, e := tx.part(usageShard("d", ""))
	check(e)
	if root[""] != (usageValue{2, 1}) {
		t.Fatal(root)
	}
	n, e = newUsageSystem(api).drain(ctx)
	check(e)
	if n != 8 {
		t.Fatalf("recovery did not drain %d", n)
	}
}

func TestDirUsageSpill(t *testing.T) { checkUsageSpill(t, 12000) }

func BenchmarkDirUsageMillion(b *testing.B) {
	for i := 0; i < b.N; i++ {
		checkUsageSpill(b, 1000000)
	}
}

func checkUsageSpill(t testing.TB, n int) {
	t.Helper()
	tx := &usageTxn{loaded: map[string]usagePart{}, changed: map[string]bool{}}
	defer func() {
		if tx.spill != nil {
			tx.spill.close()
		}
	}()
	for i := 0; i < n; i++ {
		key := "dir/sub/" + strconv.Itoa(i)
		if err := tx.set(key, usageValue{3, 1}); err != nil {
			t.Fatal(err)
		}
		if (i+1)%10000 == 0 {
			if err := tx.flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tx.flush(); err != nil {
		t.Fatal(err)
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	t.Logf("%d rows, temporary bytes %d, heap snapshot %d", n, tx.spill.pos, mem.HeapAlloc)
	files := 0
	for id := range tx.changed {
		m, e := tx.spill.reduce(id, nil)
		if e != nil {
			t.Fatal(e)
		}
		if strings.HasPrefix(id, "f-") {
			files += len(m)
		} else {
			for p, v := range m {
				if v != (usageValue{int64(3 * n), int64(n)}) {
					t.Fatal(p, v)
				}
			}
		}
	}
	if files != n {
		t.Fatal(files)
	}
}
