package cmd

import (
	"bufio"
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

func (a adminAPIHandlers) DirectoryUsageHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	api, _ := validateAdminReq(ctx, w, r, policy.DataUsageInfoAdminAction)
	if api == nil {
		return
	}
	fail := func(err error) { writeErrorResponseJSON(ctx, w, toAdminAPIErr(ctx, err), r.URL) }
	if s := activeUsage.Load(); s != nil && s.index.dir != "" {
		owner, e := s.owner(ctx)
		if e != nil {
			writeErrorResponseJSON(ctx, w, errorCodes.ToAPIErr(ErrServerNotInitialized), r.URL)
			return
		}
		if globalIsDistErasure && owner.Node != GetProxyEndpointLocalIndex(globalProxyEndpoints) {
			if r.Header.Get("X-Minio-Usage-Forwarded") == "" {
				r.Header.Set("X-Minio-Usage-Forwarded", "1")
				if proxied, ok := proxyRequestByNodeIndex(ctx, w, r, owner.Node, false); proxied && ok {
					return
				}
			}
			writeErrorResponseJSON(ctx, w, errorCodes.ToAPIErr(ErrServerNotInitialized), r.URL)
			return
		}
		s.index.readers.RLock()
		defer s.index.readers.RUnlock()
		if recovery := s.recovering.Load(); recovery != nil && *recovery == owner {
			queries, batch, err := decodeUsageQueries(r.Body)
			if err != nil {
				fail(err)
				return
			}
			out := make([]dirUsageResult, len(queries))
			for i, q := range queries {
				out[i] = dirUsageResult{Bucket: q.Bucket, Status: "recovering"}
			}
			var result any = out
			if !batch {
				result = out[0]
			}
			raw, err := json.Marshal(result)
			if err != nil {
				fail(err)
				return
			}
			writeSuccessResponseJSON(w, raw)
			return
		}
		if local := s.leader.Load(); local == nil || *local != owner {
			writeErrorResponseJSON(ctx, w, errorCodes.ToAPIErr(ErrServerNotInitialized), r.URL)
			return
		}
	}
	queries, batch, err := decodeUsageQueries(r.Body)
	if err != nil {
		fail(err)
		return
	}
	s := activeUsage.Load()
	if s == nil {
		writeErrorResponseJSON(ctx, w, errorCodes.ToAPIErr(ErrNotImplemented), r.URL)
		return
	}
	out := make([]dirUsageResult, len(queries))
	var manifest usageManifest
	for i, q := range queries {
		if _, err := api.GetBucketInfo(ctx, q.Bucket, BucketOptions{}); err != nil {
			fail(err)
			return
		}
		locked, release, err := s.lock(ctx, "snapshot/"+q.Bucket, true)
		if err != nil {
			fail(err)
			return
		}
		t, err := s.open(locked, q.Bucket)
		if err == nil {
			out[i] = dirUsageResult{Bucket: q.Bucket, Status: "uninitialized"}
			if t.manifest.Generation != "" {

				out[i].Status = "ready"
				for _, p := range q.Prefixes {
					if p != "" && !strings.HasSuffix(p, "/") {
						p += "/"
					}
					var v usageValue
					v, err = t.directoryValue(p)
					if err != nil {
						break
					}
					out[i].Items = append(out[i].Items, dirUsageItem{p, v.Bytes, v.Count})
				}
			}
		}
		if err == nil {
			err = t.queryRevision()
			manifest = t.manifest
		}
		release()
		if err != nil {
			fail(err)
			return
		}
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

func (t *usageTxn) directoryValue(key string) (usageValue, error) {
	v, err := t.get("d" + key)
	if err != nil {
		return usageValue{}, err
	}

	task, applied, err := t.boundary(key)
	if err != nil {
		return usageValue{}, err
	}
	if applied {
		v = v.visibleAfter(task.Token)
	}
	return v, nil
}
