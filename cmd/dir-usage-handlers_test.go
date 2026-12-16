package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDirUsageQueryFormat(t *testing.T) {
	for _, bad := range []string{"[]", "null", "[null]", `{"bucket":"test","prefixes":[]}`, `[{"bucket":".minio.sys","prefixes":[""]}]`, `{"bucket":"test","prefixes":[""]} {}`} {
		if _, _, err := decodeUsageQueries(strings.NewReader(bad)); err == nil {
			t.Fatal(bad)
		}
	}
	q, b, err := decodeUsageQueries(strings.NewReader("  " + `{"bucket":"test","prefixes":[""]}`))
	if err != nil || b || len(q) != 1 {
		t.Fatal(q, b, err)
	}
	large := make([]dirUsageQuery, 101)
	for i := range large {
		large[i] = dirUsageQuery{fmt.Sprintf("bucket-%d", i), []string{""}}
	}
	large[0].Prefixes = strings.Split(strings.Repeat(strings.Repeat("x", 800)+",", 3000), ",")
	data, _ := json.Marshal(large)
	q, b, err = decodeUsageQueries(strings.NewReader(" \n" + string(data)))
	if err != nil || !b || len(q) != 101 || len(q[0].Prefixes) != 3001 {
		t.Fatal("large batch", err)
	}
}

type usageQueryFault struct{ ObjectLayer }

func (f usageQueryFault) GetBucketInfo(ctx context.Context, b string, opts BucketOptions) (BucketInfo, error) {
	if b == "broken" {
		return BucketInfo{}, errors.New("offline")
	}
	return f.ObjectLayer.GetBucketInfo(ctx, b, opts)
}

func TestDirUsageBatch(t *testing.T) {
	ctx := t.Context()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	s := newUsageSystem(usageQueryFault{api})
	for i, b := range []string{"first", "second", "legacy"} {
		if err = api.MakeBucket(ctx, b, MakeBucketOptions{}); err != nil {
			t.Fatal(err)
		}
		if b == "legacy" {
			continue
		}
		data := strings.Repeat("x", i+1)
		if _, err = api.PutObject(ctx, b, "a/b/file", mustGetPutObjReader(t, strings.NewReader(data), int64(len(data)), "", ""), ObjectOptions{}); err != nil {
			t.Fatal(err)
		}
		if err = s.initialize(ctx, b, false); err != nil {
			t.Fatal(err)
		}
	}
	q := []dirUsageQuery{{"second", []string{"a", "a/", "missing"}}, {"legacy", []string{""}}, {"first", []string{""}}, {"absent", []string{""}}, {"second", []string{"a/b/"}}, {"broken", []string{""}}}
	got := s.queryBatch(ctx, q)
	for i, want := range []string{"ready", "uninitialized", "ready", "not_found", "ready", "error"} {
		if got[i].Bucket != q[i].Bucket || got[i].Status != want {
			t.Fatalf("%d: %+v", i, got)
		}
	}
	if got[0].Items[0] != (dirUsageItem{"a/", 2, 1}) || got[0].Items[1] != got[0].Items[0] || got[0].Items[2] != (dirUsageItem{"missing/", 0, 0}) || got[2].Items[0] != (dirUsageItem{"", 1, 1}) || got[4].Items[0] != (dirUsageItem{"a/b/", 2, 1}) {
		t.Fatal(got)
	}
}

func TestDirUsageHTTP(t *testing.T) {
	ctx := t.Context()
	bed, err := prepareAdminErasureTestBed(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer bed.TearDown()
	s := newUsageSystem(bed.objLayer)
	for _, name := range []string{"bucket-one", "bucket-two"} {
		if err = bed.objLayer.MakeBucket(ctx, name, MakeBucketOptions{}); err != nil {
			t.Fatal(err)
		}
		if err = s.initialize(ctx, name, true); err != nil {
			t.Fatal(err)
		}
	}
	old := activeUsage.Swap(s)
	defer activeUsage.Store(old)
	send := func(body string) string {
		t.Helper()
		req, e := newTestSignedRequestV4("POST", "/minio/admin/v3/directory-usage", int64(len(body)), strings.NewReader(body), globalActiveCred.AccessKey, globalActiveCred.SecretKey, nil)
		if e != nil {
			t.Fatal(e)
		}
		w := httptest.NewRecorder()
		bed.router.ServeHTTP(w, req)
		if w.Code != 200 {
			t.Fatalf("%d %.500s", w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	const single = `{"bucket":"bucket-one","prefixes":[""]}`
	var legacy map[string]any
	if err = json.Unmarshal([]byte(send(single)), &legacy); err != nil || legacy["generation"] == nil || legacy["updatedAt"] == nil || legacy["bucket"] != nil {
		t.Fatal(err, legacy)
	}
	body := "[" + single + `,{"bucket":"bucket-two","prefixes":["dir"]}]`
	var got []dirUsageResult
	if err = json.Unmarshal([]byte(send(body)), &got); err != nil || len(got) != 2 || got[1].Items[0].Prefix != "dir/" {
		t.Fatal(err, got)
	}
}

type usageFixture struct {
	ObjectLayer
	locks *nsLockMap
	data  map[string][]byte
	reads atomic.Int64
	hook  func(context.Context, string) error
}

func (f *usageFixture) NewNSLock(b string, paths ...string) RWLocker {
	return f.locks.NewNSLock(nil, b, paths...)
}
func (f *usageFixture) GetObjectNInfo(ctx context.Context, b, path string, _ *HTTPRangeSpec, _ http.Header, _ ObjectOptions) (*GetObjectReader, error) {
	id := path[strings.LastIndexByte(path, '/')+1:]
	if id != "manifest" {
		f.reads.Add(1)
		if f.hook != nil {
			if err := f.hook(ctx, id); err != nil {
				return nil, err
			}
		}
	}
	return &GetObjectReader{Reader: bytes.NewReader(f.data[id])}, nil
}
func usageDataset(t testing.TB, n int) (*usageFixture, []dirUsageQuery) {
	t.Helper()
	f := &usageFixture{locks: newNSLock(false), data: map[string][]byte{}}
	m := usageManifest{Generation: "v1", Parts: map[string]string{}}
	parts := map[string]usagePart{}
	p := make([]string, n)
	for i := range p {
		p[i] = fmt.Sprintf("folder/%d/", i)
		id := usageShard("d", p[i])
		if parts[id] == nil {
			parts[id] = usagePart{}
			m.Parts[id] = id
		}
		parts[id][p[i]] = usageValue{int64(i + 1), 1}
	}
	save := func(id string, v any) {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		f.data[id] = data
	}
	for id, part := range parts {
		save(id, part)
	}
	save("manifest", m)
	return f, []dirUsageQuery{{"test", p}}
}
func BenchmarkDirUsage(b *testing.B) {
	for _, n := range []int{1, 10000, 50000, 100000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			f, q := usageDataset(b, max(n, 10000))
			q[0].Prefixes = q[0].Prefixes[:n]
			s := newUsageSystem(f)
			run := func() {
				r := s.queryBatch(b.Context(), q)
				if len(r[0].Items) != n || r[0].Items[n-1].Size != int64(n) {
					b.Fatal(r[0].Status)
				}
			}
			run()
			f.reads.Store(0)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				run()
			}
			b.StopTimer()
			b.ReportMetric(float64(f.reads.Load())/float64(b.N), "shards/op")
		})
	}
}

func TestDirUsageQueryShards(t *testing.T) {
	f, q := usageDataset(t, 3000)
	s := newUsageSystem(f)
	q = append(q, dirUsageQuery{"test", []string{"folder/0", "folder/0/"}})
	for i := 1; i <= 2; i++ {
		out := s.queryBatch(t.Context(), q)
		if out[0].Status != "ready" || out[1].Items[1] != out[0].Items[0] || f.reads.Load() != int64(i*(len(f.data)-1)) {
			t.Fatal("unexpected shard reuse", f.reads.Load())
		}
	}
	bad := usageShard("d", "folder/0/")
	f.hook = func(ctx context.Context, id string) error {
		if id == bad {
			return errors.New("shard unavailable")
		}
		return nil
	}
	good := "folder/1/"
	if usageShard("d", good) == bad {
		t.Fatal("test needs distinct shards")
	}
	got := s.queryBatch(t.Context(), append(q, dirUsageQuery{"other", []string{good}}))
	if got[0].Status != "error" || got[1].Status != "error" || got[2].Status != "ready" || len(s.querySlots) != 0 {
		t.Fatal("shard failure not isolated")
	}
}

func TestDirUsageQueryCancel(t *testing.T) {
	for _, buckets := range []int{1, 4} {
		f, q := usageDataset(t, 500)
		s := newUsageSystem(f)
		for i := 1; i < buckets; i++ {
			q = append(q, dirUsageQuery{fmt.Sprintf("test-%d", i), q[0].Prefixes})
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		limit := min(buckets*16, 32)
		f.hook = func(ctx context.Context, id string) error {
			if f.reads.Load() >= int64(limit) {
				cancel()
			}
			<-ctx.Done()
			return ctx.Err()
		}
		s.queryBatch(ctx, q)
		if ctx.Err() != context.Canceled || f.reads.Load() != int64(limit) || len(s.querySlots) != 0 {
			t.Fatalf("limit %d, reads %d, ctx %v", limit, f.reads.Load(), ctx.Err())
		}
	}
}

func TestDirUsageQueryDuringRefresh(t *testing.T) {
	ctx := t.Context()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	s := newUsageSystem(api)
	const b = "query-refresh"
	if err = api.MakeBucket(ctx, b, MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}
	if err = s.initialize(ctx, b, true); err != nil {
		t.Fatal(err)
	}
	q := []dirUsageQuery{{b, []string{"", "a/", "a/b/"}}}
	for i := 1; i <= 4; i++ {
		data := strings.Repeat("x", i)
		if _, err = api.PutObject(ctx, b, "a/b/f", mustGetPutObjReader(t, strings.NewReader(data), int64(i), "", ""), ObjectOptions{}); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- s.refresh(ctx, b, []usageRecord{{Bucket: b, Keys: []string{"a/b/f"}}}) }()
		during := s.queryBatch(ctx, q)[0]
		if err = <-done; err != nil {
			t.Fatal(err)
		}
		after := s.queryBatch(ctx, q)[0]
		if len(during.Items) != 3 || len(after.Items) != 3 {
			t.Fatal(during, after)
		}
		size := during.Items[0].Size
		for j, item := range during.Items {
			if size < int64(i-1) || size > int64(i) || item.Size != size || item.Count != min(size, 1) || after.Items[j].Size != int64(i) || after.Items[j].Count != 1 {
				t.Fatal(during, after)
			}
		}
	}
}
