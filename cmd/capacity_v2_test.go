package cmd

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func drainCapacity(t testing.TB, s *capacityStore) {
	t.Helper()
	for {
		more, e := s.consume(t.Context())
		if e != nil {
			t.Fatal(e)
		}
		if !more {
			return
		}
	}
}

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
		drainCapacity(t, s)
		n, e := capDir(s.db, "Mroot", p)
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
	results, _, e := s.queryBatch(ctx, queries)
	check(e)
	if results[0].Status != "ready" || results[1].Status != "ready" || results[0].Items[0].Size != 7 || results[0].Items[1] != results[0].Items[0] || results[0].Items[2].Count != 0 || results[1].Items[0].Count != 2 || results[1].Items[1].Count != 3 {
		t.Fatalf("batch: %+v", results)
	}
	old := put("a/b/x", "12345")
	verify("", 9, 3)
	id := uuid.NewString()
	e = s.submit(id, []string{"a/b/", "a/b/y", "a/b/"})
	check(e)
	verify("", 0, 1)
	check(s.db.Close())
	s, e = openCapacity(dir, bucket, api)
	check(e)
	capacityCurrent.Store(s)
	current := put("a/b/x", "12345")
	if old == current {
		t.Fatal("reused WriteID")
	}
	verify("", 5, 2)
	e = s.submit(id, []string{"a/b/"})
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
	e = s.submit(uuid.NewString(), []string{"q/03/", "q/01/", "q/04", "q/05/"})
	check(e)
	verify("q/", 3, 1)
	// A failed accounting commit leaves a durable intent. Simulate a crash
	// after an object write by removing its index entry and reopening.
	token := put("q/02/y", "abcdef")
	verify("q/", 6, 1)
	tnx, e := capBegin(s.db)
	check(e)
	_, e = tnx.change("Mroot", "q/02/y", false, nil)
	check(e)
	check(tnx.commit())
	check(tnx.b.Close())
	_, e = s.prepare(s.bucket, []string{"q/02/y"}, uuid.MustParse(token))
	check(e)
	s.order.Unlock()
	check(s.db.Close())
	s, e = openCapacity(dir, bucket, api)
	check(e)
	capacityCurrent.Store(s)
	if s.ready.Load() {
		t.Fatal("unrecovered index marked ready")
	}
	drainCapacity(t, s)
	if !s.ready.Load() {
		t.Fatal("recovered index unavailable")
	}
	verify("q/", 6, 1)
	qid := uuid.NewString()
	e = s.submit(qid, []string{"q/02/y"})
	check(e)
	drainCapacity(t, s)
	verify("q/", 0, 0)

	put("batch/a", "abc")
	put("batch/b", "defg")
	_, errs := api.DeleteObjects(ctx, bucket, []ObjectToDelete{{ObjectV: ObjectV{ObjectName: "batch/a"}}, {ObjectV: ObjectV{ObjectName: "batch/b"}}}, ObjectOptions{})
	for _, err := range errs {
		check(err)
	}
	verify("batch/", 0, 0)

	// Exercise both sides of the consumer batch boundary and unmatched entries.
	keys := make([]string, 1003)
	for i := range keys {
		keys[i] = fmt.Sprintf("many/%04d", i)
	}
	put(keys[999], "old")
	put(keys[1001], "remove")
	id = uuid.NewString()
	drainCapacity(t, s)
	e = s.submit(id, keys)
	check(e)
	more, e := s.replay(ctx)
	if k, err := capFirst(s.db, "C"+id); err != nil || k == "" {
		t.Fatal("missing staged target", k, err)
	}
	if k, err := capFirst(s.db, "R"+id); err != nil || k != "" {
		t.Fatal("early cleanup", k, err)
	}
	check(e)
	if !more {
		t.Fatal("expected a second block")
	}
	if n, err := capDir(s.db, "Mroot", "many/"); err != nil || n.size != 6 {
		t.Fatal(n, err)
	}
	check(s.db.Close())
	s, e = openCapacity(dir, bucket, api)
	check(e)
	capacityCurrent.Store(s)
	drainCapacity(t, s)
	if k, err := capFirst(s.db, "R"+id); err != nil || k == "" {
		t.Fatal("cleanup not released", err)
	}
	verify("many/", 0, 0)
	put(keys[999], "new")
	e = s.submit(id, keys)
	check(e)
	if e = s.submit(id, []string{"many/"}); e == nil {
		t.Fatal("accepted conflicting request")
	}
	for {
		more, e := s.clean(ctx)
		check(e)
		if !more {
			break
		}
	}
	verify("many/", 3, 1)
	if _, e = api.GetObjectInfo(ctx, bucket, keys[999], ObjectOptions{}); e != nil {
		t.Fatal(e)
	}
	if _, e = api.GetObjectInfo(ctx, bucket, keys[1001], ObjectOptions{}); !isErrObjectNotFound(e) {
		t.Fatal(e)
	}
	drainCapacity(t, s)
	for _, prefix := range []string{"W", "L", "C", "R"} {
		key, e := capFirst(s.db, prefix)
		check(e)
		if key != "" {
			t.Fatalf("leftover record %q", key)
		}
	}

	// Concurrent independent keys share the same parent and bucket totals.
	writes := make(chan error, 8)
	for i := 0; i < cap(writes); i++ {
		reader := mustGetPutObjReader(t, strings.NewReader("data"), 4, "", "")
		go func() {
			_, err := api.PutObject(ctx, bucket, fmt.Sprintf("parallel/%d", i), reader, ObjectOptions{})
			writes <- err
		}()
	}
	for i := 0; i < cap(writes); i++ {
		check(<-writes)
	}
	verify("parallel/", 32, 8)
	verify("a/c/", 0, 1) // Zero-byte objects still count.
	verify("", 35, 10)

	// Invalid explicit versions must never debit the live object.
	put("v/a", "abc")
	put("v/b", "b")
	_, errs = api.DeleteObjects(ctx, bucket, []ObjectToDelete{{ObjectV: ObjectV{ObjectName: "v/a", VersionID: uuid.NewString()}}, {ObjectV: ObjectV{ObjectName: "v/b", VersionID: nullVersionID}}}, ObjectOptions{})
	if errs[0] == nil || errs[1] != nil {
		t.Fatal(errs)
	}
	verify("v/", 3, 1)
	_, e = api.GetObjectInfo(ctx, bucket, "v/a", ObjectOptions{})
	check(e)

	// Reproduce loss of three metadata copies, then clean the last dangling copy.
	const dangling = "damaged/item"
	put(dangling, "data")
	verify("damaged/", 4, 1)
	er := api.(*erasureServerPools).serverPools[0].getHashedSet(dangling)
	disks := er.getDisks()
	meta := make([]FileInfo, len(disks))
	faults := make([]error, len(disks))
	meta[0], e = disks[0].ReadVersion(ctx, "", bucket, dangling, "", ReadOptions{})
	check(e)
	for i := 1; i < len(disks); i++ {
		check(disks[i].DeleteVersion(ctx, bucket, dangling, FileInfo{}, false, DeleteOptions{}))
		faults[i] = errFileNotFound
	}
	_, e = er.deleteIfDangling(ctx, bucket, dangling, meta, faults, nil, ObjectOptions{})
	check(e)
	s.api = capacityQuorumFailure{api}
	if _, err := s.consume(ctx); err == nil || s.ready.Load() {
		t.Fatal("ambiguous read consumed")
	}
	if key, err := capFirst(s.db, "W"); err != nil || key == "" {
		t.Fatal("lost recovery record", err)
	}
	s.api = api
	verify("damaged/", 0, 0)

	// No drain between put, manifest and overwrite. Crash after acceptance.
	put("ordered/x", "first")
	put("direct/x", "123")
	e = s.submit(uuid.NewString(), []string{"ordered/", "direct/x"})
	check(e)
	replacement := put("ordered/x", "second")
	check(s.db.Close())
	s, e = openCapacity(dir, bucket, api)
	check(e)
	capacityCurrent.Store(s)
	verify("ordered/", 6, 1)
	verify("direct/", 0, 0)
	for {
		more, e := s.clean(ctx)
		check(e)
		if !more {
			break
		}
	}
	o, e = api.GetObjectInfo(ctx, bucket, "ordered/x", ObjectOptions{})
	check(e)
	if o.capacityWriteID != replacement {
		t.Fatal("cleanup removed replacement")
	}

	// A new empty database for an existing bucket must not disable accounting.
	check(s.db.Close())
	s, e = openCapacity(t.TempDir(), bucket, api)
	check(e)
	capacityCurrent.Store(s)
	_, e = api.PutObject(ctx, bucket, "untracked", mustGetPutObjReader(t, strings.NewReader("x"), 1, "", ""), ObjectOptions{})
	if e == nil {
		t.Fatal("write accepted without an initialized index")
	}
	if _, e = api.GetObjectInfo(ctx, bucket, "untracked", ObjectOptions{}); !isErrObjectNotFound(e) {
		t.Fatal(e)
	}
}

func TestCapacityDeleteHTTP(t *testing.T) {
	ctx := t.Context()
	bed, err := prepareAdminErasureTestBed(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer bed.TearDown()
	const bucket = "capacity-http"
	const other = "capacity-other"
	dir := t.TempDir()
	s, err := openCapacity(dir, bucket+","+other, bed.objLayer)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { s.db.Close() }()
	prev := capacityCurrent.Swap(s)
	defer capacityCurrent.Store(prev)
	if err = bed.objLayer.MakeBucket(ctx, bucket, MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err = bed.objLayer.PutObject(ctx, bucket, "a/x", mustGetPutObjReader(t, strings.NewReader("abc"), 3, "", ""), ObjectOptions{}); err != nil {
		t.Fatal(err)
	}
	requestID := ""
	send := func(endpoint, body string, compressed ...bool) *httptest.ResponseRecorder {
		t.Helper()
		if len(compressed) > 0 && compressed[0] {
			var buf bytes.Buffer
			gz := gzip.NewWriter(&buf)
			_, _ = gz.Write([]byte(body))
			if err := gz.Close(); err != nil {
				t.Fatal(err)
			}
			body = buf.String()
		}
		headers := map[string]string{"Content-Type": "application/json"}
		if requestID != "" {
			headers["Idempotency-Key"] = requestID
		}
		if len(compressed) > 0 {
			headers["Content-Encoding"] = "gzip"
		}
		req, e := newTestSignedRequestV4("POST", "/minio/admin/v3/"+endpoint, int64(len(body)), strings.NewReader(body), globalActiveCred.AccessKey, globalActiveCred.SecretKey, headers)
		if e != nil {
			t.Fatal(e)
		}

		w := httptest.NewRecorder()
		bed.router.ServeHTTP(w, req)
		return w
	}
	query := func(size int64) {
		w := send("directory-usage", `[{"bucket":"capacity-http","prefixes":["","a"]},{"bucket":"another","prefixes":[""]}]`)
		var got []dirUsageResult
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || len(got) != 2 || len(got[0].Items) != 2 || got[0].Items[0].Size != size || got[0].Items[1].Size != size || got[1].Status != "uninitialized" {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	query(0)
	drainCapacity(t, s)
	query(3)
	base := `{"Bucket":"capacity-http","RequestID":"` + uuid.NewString() + `"`
	body := base + `,"Keys":["a/"]}`
	if w := send("directory-delete", body, false); w.Code < 400 {
		t.Fatal("invalid gzip accepted")
	}
	var broken bytes.Buffer
	gz := gzip.NewWriter(&broken)
	_, _ = gz.Write([]byte(body))
	if err = gz.Close(); err != nil {
		t.Fatal(err)
	}
	if w := send("directory-delete", broken.String()[:broken.Len()-2], false); w.Code < 400 {
		t.Fatal("truncated gzip accepted")
	}
	// A valid JSON followed by gzip-compressed whitespace still counts
	// against the expanded size limit. No rejected request may enter the WAL.
	broken.Reset()
	gz.Reset(&broken)
	_, _ = gz.Write([]byte(body))
	padding := bytes.Repeat([]byte(" "), 1<<20)
	for range 128 {
		_, _ = gz.Write(padding)
	}
	if err = gz.Close(); err != nil {
		t.Fatal(err)
	}
	if w := send("directory-delete", broken.String(), false); w.Code < 400 {
		t.Fatal("oversized gzip accepted")
	}
	if k, e := capFirst(s.db, "W"); e != nil || k != "" {
		t.Fatal("invalid request logged", k, e)
	}
	for _, compressed := range [][]bool{{true}, nil} {
		w := send("directory-delete", body, compressed...)
		if w.Code != 200 || w.Body.String() != "success" {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	query(3)
	drainCapacity(t, s)
	query(0)
	if w := send("directory-delete", base+`,"Keys":["other"]}`); w.Code < 400 {
		t.Fatal("conflicting ID accepted")
	}
	if w := send("directory-delete", base+"}"); w.Code < 400 {
		t.Fatal("accepted empty delete", w.Code)
	}
	if err = bed.objLayer.MakeBucket(ctx, other, MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, b := range []string{bucket, other} {
		for _, key := range []string{"same/x", "same/y"} {
			if _, err = bed.objLayer.PutObject(ctx, b, key, mustGetPutObjReader(t, strings.NewReader("abc"), 3, "", ""), ObjectOptions{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	drainCapacity(t, s)
	requestID = uuid.NewString()
	const batch = `[{"Bucket":"capacity-other","Paths":["same/x"]},{"Bucket":"capacity-http","Paths":["same/x","same/"]},{"Bucket":"capacity-other","Paths":["same/x"]}]`
	if w := send("directory-delete", strings.ReplaceAll(batch, other, "unknown")); w.Code < 400 {
		t.Fatal(w.Code)
	}
	if k, e := capFirst(s.db, "W"); e != nil || k != "" {
		t.Fatal(k, e)
	}
	before := s.seq
	for _, raw := range []string{batch, `[{"Bucket":"capacity-http","Paths":["same/"]},{"Bucket":"capacity-other","Paths":["same/x"]}]`} {
		if w := send("directory-delete", raw, true); w.Code != 200 || w.Body.String() != "success" {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	if s.seq-before != 2 {
		t.Fatal("expected exactly two normalized targets", s.seq-before)
	}
	if err = s.db.Close(); err != nil {
		t.Fatal(err)
	}
	if bad, e := openCapacity(dir, bucket, bed.objLayer); e == nil {
		bad.db.Close()
		t.Fatal("lost bucket accepted")
	}
	reopened, e := openCapacity(dir, other+","+bucket, bed.objLayer)
	if e != nil {
		t.Fatal(e)
	}
	s = reopened
	capacityCurrent.Store(s)
	drainCapacity(t, s)
	w := send("directory-usage", `[{"bucket":"capacity-http","prefixes":["","same/"]},{"bucket":"capacity-other","prefixes":["","same/"]}]`)
	var results []dirUsageResult
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &results) != nil || len(results) != 2 {
		t.Fatal(w.Code, w.Body.String())
	}
	for i, r := range results {
		if len(r.Items) != 2 || r.Items[0].Size != int64(i*3) || r.Items[1].Size != int64(i*3) {
			t.Fatal(results)
		}
	}
	for {
		more, e := s.clean(ctx)
		if e != nil {
			t.Fatal(e)
		}
		if !more {
			break
		}
	}
	for _, b := range []string{bucket, other} {
		for _, key := range []string{"same/x", "same/y"} {
			_, e := bed.objLayer.GetObjectInfo(ctx, b, key, ObjectOptions{})
			if b == other && key == "same/y" {
				if e != nil {
					t.Fatal(e)
				}
			} else if !isErrObjectNotFound(e) {
				t.Fatal(b, key, e)
			}
		}
	}
	requestID = ""
	if w := send("directory-delete", batch); w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}

}

type capacityQuorumFailure struct{ ObjectLayer }

func (f capacityQuorumFailure) GetObjectInfo(ctx context.Context, bucket, key string, opts ObjectOptions) (ObjectInfo, error) {
	if !opts.capacityStrict {
		return ObjectInfo{}, ObjectNotFound{Bucket: bucket, Object: key}
	}
	return ObjectInfo{}, InsufficientReadQuorum{Type: RQInconsistentMeta}
}

func TestCapacityBatchLimit(t *testing.T) {
	s, e := openCapacity(t.TempDir(), "capacity-limit", nil)
	if e != nil {
		t.Fatal(e)
	}
	defer s.db.Close()
	if e = s.initBucket(s.bucket); e != nil {
		t.Fatal(e)
	}
	keys := make([]string, 1001)
	for i := range keys {
		keys[i] = fmt.Sprintf("x/%d", i)
	}
	if e = s.logObjects(s.bucket, 0, keys, uuid.New(), make([]error, len(keys)), 1); e != nil {
		t.Fatal(e)
	}
	if more, err := s.consume(t.Context()); err != nil || !more {
		t.Fatal(more, err)
	}
	if n, err := capDir(s.db, "Mroot", ""); err != nil || n.count != 1000 {
		t.Fatal(n, err)
	}
	s.seq = 1001
	s.start(t.Context())
	defer func() { s.cancel(); s.workers.Wait() }()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		n, err := capDir(s.db, "Mroot", "")
		if err != nil {
			t.Fatal(err)
		}
		if n.count == 1001 {
			if s.seq == 1001 {
				done, e := s.prepare(s.bucket, []string{"x/0"}, uuid.Nil)
				if e != nil {
					t.Fatal(e)
				}
				if e = done([]error{nil}, 0); e != nil {
					t.Fatal(e)
				}
			}
		} else if n.count == 1000 && s.seq > 1001 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("worker did not drain partial batch")
}

func (s *capacityStore) submit(id string, keys []string) error {
	paths := make([]string, len(keys))
	for i, k := range keys {
		paths[i] = s.bucket + "/" + k
	}
	return s.submitPaths(id, paths)
}

func TestCapacityBucketOrder(t *testing.T) {
	dir := t.TempDir()
	const names = "bucket-one,bucket-two"
	s, e := openCapacity(dir, names, nil)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.initBucket("bucket-two"); e != nil {
		t.Fatal(e)
	}
	if e = s.db.Close(); e != nil {
		t.Fatal(e)
	}
	s, e = openCapacity(dir, names, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer s.db.Close()
	if _, e = s.prepare("bucket-one", []string{"a"}, uuid.New()); e == nil {
		t.Fatal("uninitialized bucket accepted")
	}
	if e = s.initBucket("bucket-one"); e != nil {
		t.Fatal(e)
	}
	for b, id := range map[string]uint64{"bucket-one": 1, "bucket-two": 2} {
		n, err := capNode(s.db, s.roots[b])
		if err != nil || n.id != id {
			t.Fatal(b, n, err)
		}
	}
}

func TestCapacityPendingLegacyManifest(t *testing.T) {
	dir := t.TempDir()
	s, e := openCapacity(dir, "capacity-old", nil)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.db.Set([]byte("Lold"), []byte{1}, nil); e != nil {
		t.Fatal(e)
	}
	if e = s.db.Close(); e != nil {
		t.Fatal(e)
	}
	if s, e = openCapacity(dir, "capacity-old", nil); e == nil {
		s.db.Close()
		t.Fatal("accepted unfinished legacy manifest")
	}
}
