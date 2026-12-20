package cmd

import (
	"bufio"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/minio/pkg/v3/policy"
)

type dirUsageItem struct {
	Prefix string `json:"prefix"`
	Size   int64  `json:"size"`
	Count  int64  `json:"count"`
}
type dirUsageQuery struct {
	Bucket   string   `json:"bucket"`
	Prefixes []string `json:"prefixes"`
}
type dirUsageResult struct {
	Bucket string         `json:"bucket,omitempty"`
	Status string         `json:"status"`
	Items  []dirUsageItem `json:"items,omitempty"`
}

func decodeUsageQueries(body io.Reader) ([]dirUsageQuery, bool, error) {
	r := bufio.NewReader(body)
	for {
		b, err := r.Peek(1)
		if err != nil {
			return nil, false, errInvalidArgument
		}
		if !strings.ContainsRune(" \r\n\t", rune(b[0])) {
			break
		}
		_, _ = r.ReadByte()
	}
	first, _ := r.Peek(1)
	batch := first[0] == '['
	dec := json.NewDecoder(r)
	var queries []dirUsageQuery
	var err error
	if batch {
		err = dec.Decode(&queries)
	} else {
		queries = make([]dirUsageQuery, 1)
		err = dec.Decode(&queries[0])
	}
	if err != nil || len(queries) == 0 || dec.Decode(new(any)) != io.EOF {
		return nil, batch, errInvalidArgument
	}
	for _, q := range queries {
		if !IsValidBucketName(q.Bucket) || isMinioMetaBucketName(q.Bucket) || len(q.Prefixes) == 0 {
			return nil, batch, errInvalidArgument
		}
	}
	return queries, batch, nil
}

type usageManifest struct {
	Generation string
	UpdatedAt  time.Time
}

func (a adminAPIHandlers) DirectoryUsageHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	api, _ := validateAdminReq(ctx, w, r, policy.DataUsageInfoAdminAction)
	if api == nil {
		return
	}
	fail := func(err error) { writeErrorResponseJSON(ctx, w, toAdminAPIErr(ctx, err), r.URL) }
	queries, batch, err := decodeUsageQueries(r.Body)
	if err != nil {
		fail(err)
		return
	}
	s := capacityCurrent.Load()
	if s == nil {
		writeErrorResponseJSON(ctx, w, errorCodes.ToAPIErr(ErrNotImplemented), r.URL)
		return
	}
	out, manifest, err := s.queryBatch(ctx, queries)
	if err != nil {
		fail(err)
		return
	}
	var response any = out
	if !batch {
		if out[0].Status != "ready" {
			writeErrorResponseJSON(ctx, w, errorCodes.ToAPIErr(ErrNotImplemented), r.URL)
			return
		}
		response = map[string]any{"status": "ready", "generation": manifest.Generation, "updatedAt": manifest.UpdatedAt, "items": out[0].Items}
	}
	data, err := json.Marshal(response)
	if err != nil {
		fail(err)
		return
	}
	writeSuccessResponseJSON(w, data)
}
