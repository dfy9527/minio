package cmd

import (
	"context"
	"github.com/google/uuid"
	"strings"
	"testing"
	"time"
)

func TestCapacityV2(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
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
	const bucket = "capacity-v2-test"
	dir := t.TempDir()
	s, e := openCapacity(dir, bucket, api)
	check(e)
	prev := capacityCurrent.Swap(s)
	defer func() {
		capacityCurrent.Store(prev)
		if s != nil {
			check(s.db.Close())
		}
	}()
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	put := func(k, v string) string {
		t.Helper()
		o, e := api.PutObject(ctx, bucket, k, mustGetPutObjReader(t, strings.NewReader(v), int64(len(v)), "", ""), ObjectOptions{})
		check(e)
		if o.capacityWriteID == "" {
			t.Fatal("missing WriteID")
		}
		return o.capacityWriteID
	}
	verify := func(p string, size, count int64) {
		t.Helper()
		for {
			again, e := s.drain(ctx)
			check(e)
			if !again {
				break
			}
		}
		n, e := capDir(s.db, p)
		check(e)
		if n.size != size || n.count != count {
			t.Fatalf("%s: got %+v, want %d/%d", p, n, size, count)
		}
	}
	put("a/b/x", "123")
	put("a/b/y", "4567")
	put("a/c/z", "")
	verify("a/", 7, 3)
	queries := []dirUsageQuery{{bucket, []string{"a", "a/", "missing"}}, {bucket, []string{"a/b", ""}}}
	results := newUsageSystem(api).queryBatch(ctx, queries)
	if results[0].Status != "ready" || results[1].Status != "ready" || results[0].Items[0].Size != 7 || results[0].Items[1] != results[0].Items[0] || results[0].Items[2].Count != 0 || results[1].Items[0].Count != 2 || results[1].Items[1].Count != 3 {
		t.Fatalf("batch: %+v", results)
	}
	old := put("a/b/x", "12345")
	verify("", 9, 3)
	id := uuid.NewString()
	_, e = s.submit(id, []string{"a/b/", "a/b/y", "a/b/"})
	check(e)
	verify("", 0, 1)
	j, e := capTaskRead(s.db, id)
	check(e)
	if j.Bytes != 9 || j.Files != 2 {
		t.Fatal(j)
	}
	check(s.db.Close())
	s, e = openCapacity(dir, bucket, api)
	check(e)
	capacityCurrent.Store(s)
	current := put("a/b/x", "12345")
	if old == current {
		t.Fatal("reused WriteID")
	}
	verify("", 5, 2)
	_, e = s.submit(id, []string{"a/b/"})
	check(e)
	for i := 0; i < 12; i++ {
		more, e := s.clean(ctx)
		check(e)
		if !more {
			break
		}
	}
	o, e := api.GetObjectInfo(ctx, bucket, "a/b/x", ObjectOptions{})
	check(e)
	if o.capacityWriteID != current {
		t.Fatal("new upload lost")
	}
	_, e = api.GetObjectInfo(ctx, bucket, "a/b/y", ObjectOptions{})
	if !isErrObjectNotFound(e) {
		t.Fatal("old upload still present", e)
	}
	verify("", 5, 2)
	_, e = api.DeleteObject(ctx, bucket, "a/b/x", ObjectOptions{})
	check(e)
	verify("", 0, 1)
	put("q/01/x", "11")
	put("q/02/y", "222")
	put("q/03/z", "1234")
	put("q/04", "1")
	verify("q/", 10, 4)
	_, e = s.submit(uuid.NewString(), []string{"q/03/", "q/01/", "q/04", "q/05/"})
	check(e)
	verify("q/", 3, 1)
	// An undecided PUT must not allow the queue to overtake it.
	token := put("q/02/y", "abcdef")
	finish, e := s.prepare("q/02/y", uuid.MustParse(token))
	check(e)
	_, e = s.submit(uuid.NewString(), []string{"q/02/y"})
	check(e)
	verify("q/", 6, 1)
	check(finish(false, 0))
	verify("q/", 0, 0)
}
