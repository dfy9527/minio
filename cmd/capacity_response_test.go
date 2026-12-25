package cmd

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestCapacityDeleteSuccessResponse(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	bed, err := prepareAdminErasureTestBed(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer bed.TearDown()
	const bucket = "delete-response-test"
	if err = bed.objLayer.MakeBucket(ctx, bucket, MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}
	s := newUsageSystem(bed.objLayer)
	previous := activeUsage.Swap(s)
	defer activeUsage.Store(previous)
	if err = s.initialize(ctx, bucket, true); err != nil {
		t.Fatal(err)
	}
	id := mustGetUUID()
	signed := func(body string, encodings ...string) *http.Request {
		t.Helper()
		req, e := newTestRequest(http.MethodPost, adminPathPrefix+adminAPIVersionPrefix+"/directory-delete", int64(len(body)), strings.NewReader(body))
		if e != nil {
			t.Fatal(e)
		}
		for _, enc := range encodings {
			req.Header.Add("Content-Encoding", enc)
		}
		if err := signRequestV4(req, globalActiveCred.AccessKey, globalActiveCred.SecretKey); err != nil {
			t.Fatal(err)
		}
		return req
	}
	send := func(req *http.Request) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		bed.router.ServeHTTP(rec, req)
		return rec
	}
	request := func(body string, encodings ...string) *httptest.ResponseRecorder {
		return send(signed(body, encodings...))
	}
	body := `{"Bucket":"` + bucket + `","RequestID":"` + id + `","Keys":["a/file"]}`
	for i := 0; i < 2; i++ {
		rec := request(body)
		if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `"success"` {
			t.Fatalf("submission %d: status=%d body=%s", i, rec.Code, rec.Body.String())
		}
	}
	rec := request(`{"Bucket":"` + bucket + `","RequestID":"` + id + `","Keys":[]}`)
	var progress struct {
		ID, State string
		Total     int
	}
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &progress) != nil || progress.ID != id || progress.Total != 1 {
		t.Fatalf("query: status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = request(`{"Bucket":"` + bucket + `","RequestID":"` + id + `","Keys":["different"]}`)
	if rec.Code == http.StatusOK || strings.TrimSpace(rec.Body.String()) == `"success"` {
		t.Fatalf("conflicting retry accepted: status=%d body=%s", rec.Code, rec.Body.String())
	}
	compress := func(data string) string {
		var buf bytes.Buffer
		z := gzip.NewWriter(&buf)
		if _, err := z.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.String()
	}
	largeID := mustGetUUID()
	keys := make([]string, 50000)
	for i := range keys {
		keys[i] = fmt.Sprintf("archive/2026/12/24/documents/file-%06d.pdf", i)
	}
	data, err := json.Marshal(map[string]any{"Bucket": bucket, "RequestID": largeID, "Keys": keys})
	if err != nil {
		t.Fatal(err)
	}
	packed := compress(string(data))
	if len(data) <= 1<<20 || len(packed) >= len(data) {
		t.Fatal("expected compressible request above 1 MiB")
	}
	rec = request(packed, "gzip")
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `"success"` {
		t.Fatalf("gzip (%d -> %d): status=%d body=%s", len(data), len(packed), rec.Code, rec.Body.String())
	}
	rec = request(`{"Bucket":"` + bucket + `","RequestID":"` + largeID + `","Keys":[]}`)
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &progress) != nil || progress.ID != largeID || progress.Total != len(keys) {
		t.Fatalf("large query: status=%d body=%s", rec.Code, rec.Body.String())
	}
	checkTasks := func() string {
		t.Helper()
		tx, err := s.open(ctx, bucket)
		if err != nil {
			t.Fatal(err)
		}
		tasks := tx.manifest.DeleteTasks
		if len(tasks) != 2 || tasks[id].Total != 1 || tasks[largeID].Total != len(keys) || tasks[largeID].Token == "" {
			t.Fatalf("unexpected task manifest: count=%d", len(tasks))
		}
		return tasks[largeID].Token
	}
	token := checkTasks()
	for _, retry := range []*http.Request{
		signed(string(data)), signed(string(data), "identity"),
		signed(compress(`{"Bucket":"`+bucket+`","RequestID":"`+id+`","Prefix":"a/","Keys":["file"]}`), "GZip"),
	} {
		if rec := send(retry); rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `"success"` || checkTasks() != token {
			t.Fatalf("retry: status=%d body=%s", rec.Code, rec.Body.String())
		}
	}
	fresh := strings.Replace(body, id, mustGetUUID(), 1)
	fresh = strings.Replace(fresh, "a/file", "other/file", 1)
	z := compress(fresh)
	for _, tc := range []struct {
		name, body, encoding string
		limit                int
	}{
		{"plain", fresh, "", len(fresh)},
		{"wire", compress("{}"), "gzip", len(compress("{}"))},
		{"decoded", compress(fresh + strings.Repeat(" ", 1024)), "gzip", len(fresh) + 1024},
	} {
		for _, n := range []int{tc.limit, tc.limit - 1} {
			r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
			r.Header.Set("Content-Encoding", tc.encoding)
			err := decodeDeleteRequest(httptest.NewRecorder(), r, new(any), int64(n))
			if (err == nil) != (n == tc.limit) {
				t.Fatalf("%s limit=%d: %v", tc.name, n, err)
			}
		}
	}
	corrupt := []byte(z)
	corrupt[len(z)-8] ^= 1
	for name, req := range map[string]*http.Request{
		"unknown":        signed(fresh, "br"),
		"list":           signed(fresh, "identity,gzip"),
		"repeated":       signed(z, "gzip", "gzip"),
		"bad header":     signed(fresh, "gzip"),
		"checksum":       signed(string(corrupt), "gzip"),
		"truncated":      signed(z[:len(z)-1], "gzip"),
		"extra member":   signed(z+compress(""), "gzip"),
		"extra bytes":    signed(z+" ", "gzip"),
		"extra JSON":     signed(compress(fresh+"{}"), "gzip"),
		"plain trailing": signed(fresh + "x"),
	} {
		if rec := send(req); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status=%d body=%s", name, rec.Code, rec.Body.String())
		}
	}
	badSig := signed(z, "gzip")
	badSig.Header.Set("Authorization", badSig.Header.Get("Authorization")+"0")
	if rec := send(badSig); rec.Code != http.StatusForbidden {
		t.Errorf("bad signature: %d %s", rec.Code, rec.Body.String())
	}
	// Changing MTIME preserves the decoded JSON but invalidates the wire hash.
	tampered := signed(z, "gzip")
	changed := []byte(z)
	changed[4] ^= 1
	tampered.Body = io.NopCloser(bytes.NewReader(changed))
	if rec := send(tampered); rec.Code != http.StatusBadRequest {
		t.Errorf("wire hash: %d %s", rec.Code, rec.Body.String())
	}
	if checkTasks() != token {
		t.Fatal("task replaced")
	}
}
