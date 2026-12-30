package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

type failedAckStore struct{ ObjectLayer }

func TestCapacityBusySegmentDoesNotBlockReady(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const bucket = "capacity-busy"
	if err = api.MakeBucket(ctx, bucket, MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}
	s := newUsageSystem(api)
	defer s.index.close()
	if err = s.initialize(ctx, bucket, true); err != nil {
		t.Fatal(err)
	}
	_, unlock, err := s.lock(ctx, "batch/busy", false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if unlock != nil {
			unlock()
		}
	}()
	for _, id := range []string{"busy", "ready"} {
		data, _ := json.Marshal([]usageRecord{{Bucket: bucket, Keys: []string{id}}})
		if err = saveConfig(ctx, api, usageWAL+id, data); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []int{1, 0} {
		if n, e := s.drain(ctx); e != nil || n != want {
			t.Fatalf("drain while locked: got %d, %v; want %d", n, e, want)
		}
	}
	if _, err = readConfig(ctx, api, usageWAL+"busy"); err != nil {
		t.Fatal(err)
	}
	unlock()
	unlock = nil
	if n, e := s.drain(ctx); e != nil || n != 1 {
		t.Fatalf("drain after release: got %d, %v", n, e)
	}
}

func (s failedAckStore) DeleteObjects(_ context.Context, _ string, keys []ObjectToDelete, _ ObjectOptions) ([]DeletedObject, []error) {
	errs := make([]error, len(keys))
	errs[0] = errDiskNotFound
	return nil, errs
}

func TestCapacityReplayAfterAckFailure(t *testing.T) {
	ctx := t.Context()
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	api, roots, e := prepareErasure(ctx, 4)
	check(e)
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const bucket = "capacity-ack"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	first := newUsageSystem(failedAckStore{api})
	defer first.index.close()
	check(first.initialize(ctx, bucket, true))
	_, e = api.PutObject(ctx, bucket, "x", mustGetPutObjReader(t, strings.NewReader("x"), 1, "", ""), ObjectOptions{})
	check(e)
	raw, e := json.Marshal([]usageRecord{{Bucket: bucket, Keys: []string{"x"}}})
	check(e)
	check(saveConfig(ctx, api, usageWAL+"pending", raw))
	if _, e = first.drain(ctx); !errors.Is(e, errDiskNotFound) {
		t.Fatalf("ack error: %v", e)
	}
	check(checkConfig(ctx, api, usageWAL+"pending"))
	check(first.checkpoint(ctx, bucket))
	old, e := first.open(ctx, bucket)
	check(e)
	next := newUsageSystem(api)
	defer next.index.close()
	n, e := next.drain(ctx)
	check(e)
	tx, e := next.open(ctx, bucket)
	check(e)
	v, e := tx.directoryValue("")
	check(e)
	if n != 1 || tx.manifest.Generation != old.manifest.Generation || v.Count != 1 || v.Bytes != 1 {
		t.Fatalf("non-idempotent replay: %d %+v", n, v)
	}
}

func TestCapacityCommittedHints(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	api, roots, e := prepareErasure(ctx, 4)
	check(e)
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const b = "capacity-hints"
	const k = "album/photo"
	check(api.MakeBucket(ctx, b, MakeBucketOptions{}))
	counts := &capacityCounts{ObjectLayer: api}
	s := newUsageSystem(counts)
	defer s.index.close()
	check(s.initialize(ctx, b, true))
	old := activeUsage.Swap(s)
	defer activeUsage.Store(old)
	go s.writeLoop(ctx)
	defer func() { cancel(); <-s.stopped }()
	reader := func(value string) *PutObjReader {
		return mustGetPutObjReader(t, strings.NewReader(value), int64(len(value)), "", "")
	}
	put := func(value string) { _, err := api.PutObject(ctx, b, k, reader(value), ObjectOptions{}); check(err) }
	verify := func(size, reads int64) {
		t.Helper()
		n, err := s.drain(ctx)
		check(err)
		if n == 0 {
			t.Fatal("missing registration")
		}
		tx, err := s.open(ctx, b)
		check(err)
		v, err := tx.directoryValue("album/")
		check(err)
		if v.Bytes != size || v.Count != 1 || counts.reads.Swap(0) != reads {
			t.Fatalf("unexpected result %+v; expected size=%d reads=%d", v, size, reads)
		}
	}
	put("first")
	verify(5, 0)
	put("new")
	put("last")
	verify(4, 1)
	put("switch")
	s.leader.Store(&capacityOwner{Term: "new"})
	verify(6, 1)
	mp, err := api.NewMultipartUpload(ctx, b, k, ObjectOptions{})
	check(err)
	part, err := api.PutObjectPart(ctx, b, k, mp.UploadID, 1, reader("multipart"), ObjectOptions{})
	check(err)
	if n, err := s.drain(ctx); n != 0 || err != nil {
		t.Fatalf("uncommitted parts visible: %d %v", n, err)
	}
	_, err = api.CompleteMultipartUpload(ctx, b, k, mp.UploadID, []CompletePart{{PartNumber: 1, ETag: part.ETag}}, ObjectOptions{})
	check(err)
	verify(9, 0)
	put("pending")
	_, err = api.DeleteObject(ctx, b, k, ObjectOptions{})
	check(err)
	_, err = s.drain(ctx)
	check(err)
	tx, err := s.open(ctx, b)
	check(err)
	v, err := tx.directoryValue("")
	check(err)
	if v.Count != 0 || v.Bytes != 0 {
		t.Fatal(v)
	}
}

func TestCapacityPrefixRefreshPages(t *testing.T) {
	ctx := t.Context()
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	api, roots, e := prepareErasure(ctx, 4)
	check(e)
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const b = "prefix-pages"
	check(api.MakeBucket(ctx, b, MakeBucketOptions{}))
	store := &cleanupTestStore{ObjectLayer: api, bucket: b, retained: map[string]ObjectInfo{"a//0000": {Name: "a//0000", Size: 3}, "a//1000": {Name: "a//1000", Size: 7}}}
	s := newUsageSystem(store)
	defer s.index.close()
	check(s.initialize(ctx, b, true))
	tx, e := s.open(ctx, b)
	check(e)
	for i := range capacityBatchSize + 2 {
		check(tx.set(fmt.Sprintf("a//%04d", i), usageValue{Count: 1, Bytes: 1}))
	}
	check(tx.set("a/other", usageValue{Count: 1, Bytes: 5}))
	check(tx.publish())
	check(s.refresh(ctx, b, map[string]bool{"a//": true}))
	tx, e = s.open(ctx, b)
	check(e)
	v, e := tx.directoryValue("")
	check(e)
	if v.Count != 3 || v.Bytes != 15 {
		t.Fatal(v)
	}
}
