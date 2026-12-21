package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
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
	request := func(body string) *httptest.ResponseRecorder {
		t.Helper()
		req, e := buildAdminRequest(url.Values{}, http.MethodPost, "/directory-delete", int64(len(body)), bytes.NewReader([]byte(body)))
		if e != nil {
			t.Fatal(e)
		}
		rec := httptest.NewRecorder()
		bed.router.ServeHTTP(rec, req)
		return rec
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
}
