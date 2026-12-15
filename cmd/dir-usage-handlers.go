package cmd

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/minio/pkg/v3/policy"
)

type dirUsageItem struct {
	Prefix string `json:"prefix"`
	Size   int64  `json:"size"`
	Count  int64  `json:"count"`
}

func (a adminAPIHandlers) DirectoryUsageHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	api, _ := validateAdminReq(ctx, w, r, policy.DataUsageInfoAdminAction)
	if api == nil {
		return
	}
	var req struct {
		Bucket   string
		Prefixes []string
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20))
	if dec.Decode(&req) != nil || dec.Decode(new(any)) != io.EOF || !IsValidBucketName(req.Bucket) || isMinioMetaBucketName(req.Bucket) || len(req.Prefixes) == 0 || len(req.Prefixes) > 1000 {
		writeErrorResponseJSON(ctx, w, toAdminAPIErr(ctx, errInvalidArgument), r.URL)
		return
	}
	fail := func(err error) { writeErrorResponseJSON(ctx, w, toAdminAPIErr(ctx, err), r.URL) }
	s := activeUsage.Load()
	if s == nil {
		fail(errServerNotInitialized)
		return
	}
	ctx, release, err := s.lock(ctx, "view/"+req.Bucket, true)
	if err != nil {
		fail(err)
		return
	}
	defer release()
	t, err := s.open(ctx, req.Bucket)
	if err != nil {
		fail(err)
		return
	}
	if t.manifest.Generation == "" {
		// GetBucketInfo fans out to every peer, including offline nodes.
		// Existing snapshots are protected by the bucket deletion barrier.
		if _, err := api.GetBucketInfo(ctx, req.Bucket, BucketOptions{}); err != nil {
			fail(err)
			return
		}

		writeSuccessResponseJSON(w, []byte(`{"status":"uninitialized"}`))
		return
	}
	t.readOnly = true
	items := make([]dirUsageItem, 0, len(req.Prefixes))
	for _, p := range req.Prefixes {
		if p != "" && !strings.HasSuffix(p, "/") {
			p += "/"
		}
		m, e := t.part(usageShard("d", p))
		if e != nil {
			fail(e)
			return
		}
		v := m[p]
		items = append(items, dirUsageItem{p, v.Bytes, v.Count})
	}
	data, err := json.Marshal(map[string]any{"status": "ready", "generation": t.manifest.Generation, "updatedAt": t.manifest.UpdatedAt, "items": items})
	if err != nil {
		fail(err)
		return
	}
	writeSuccessResponseJSON(w, data)
}
