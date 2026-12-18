package cmd

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/minio/pkg/v3/policy"
	"golang.org/x/sync/errgroup"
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

// Pin the manifest until all shard readers have stopped.
func (s *usageSystem) queryGroup(ctx context.Context, queries []dirUsageQuery, indices []int, out []dirUsageResult) (usageManifest, error) {
	bucket := queries[indices[0]].Bucket
	if c := capacityFor(bucket); c != nil {
		return c.queryGroup(ctx, queries, indices, out)
	}
	ctx, release, err := s.lock(ctx, "view/"+bucket, true)
	if err != nil {
		return usageManifest{}, err
	}
	defer release()
	tx, err := s.open(ctx, bucket)
	if err != nil {
		return usageManifest{}, err
	}
	if tx.manifest.Generation == "" {
		_, err = s.api.GetBucketInfo(ctx, bucket, BucketOptions{})
		if err != nil {
			return usageManifest{}, err
		}
		for _, i := range indices {
			out[i] = dirUsageResult{Bucket: bucket, Status: "uninitialized"}
		}
		return tx.manifest, nil
	}
	seen := make(map[string]*dirUsageItem, len(queries[indices[0]].Prefixes))
	groups := make(map[string][]*dirUsageItem)
	var duplicates [][2]*dirUsageItem
	for _, i := range indices {
		items := make([]dirUsageItem, len(queries[i].Prefixes))
		for j, p := range queries[i].Prefixes {
			if err := ctx.Err(); err != nil {
				return usageManifest{}, err
			}
			if p != "" && !strings.HasSuffix(p, "/") {
				p += "/"
			}
			if first := seen[p]; first != nil {
				duplicates = append(duplicates, [2]*dirUsageItem{&items[j], first})
				continue
			}
			items[j].Prefix = p
			seen[p] = &items[j]
			id := usageShard("d", p)
			if tx.manifest.Parts[id] != "" {
				groups[id] = append(groups[id], &items[j])
			}
		}
		out[i] = dirUsageResult{bucket, "ready", items}
	}
	// Each task owns disjoint output slots. Copy duplicates only after the join.
	g, readCtx := errgroup.WithContext(ctx)
	g.SetLimit(16)
	for id, items := range groups {
		if readCtx.Err() != nil {
			break
		}
		g.Go(func() error {
			select {
			case s.querySlots <- struct{}{}:
				defer func() { <-s.querySlots }()
			case <-readCtx.Done():
				return readCtx.Err()
			}
			if err := readCtx.Err(); err != nil {
				return err
			}
			part, err := tx.readPart(readCtx, id)
			if err != nil {
				return err
			}
			for _, item := range items {
				v := part[item.Prefix]
				item.Size, item.Count = v.Bytes, v.Count
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return usageManifest{}, err
	}
	for _, pair := range duplicates {
		*pair[0] = *pair[1]
	}
	return tx.manifest, ctx.Err()
}
func (s *usageSystem) queryBatch(ctx context.Context, queries []dirUsageQuery) []dirUsageResult {
	groups := make(map[string][]int)
	for i, q := range queries {
		groups[q.Bucket] = append(groups[q.Bucket], i)
	}
	out := make([]dirUsageResult, len(queries))
	jobs := make(chan []int)
	var wg sync.WaitGroup
	for range min(8, len(groups)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for indices := range jobs {
				if _, err := s.queryGroup(ctx, queries, indices, out); err != nil {
					status := "error"
					if isErrBucketNotFound(err) {
						status = "not_found"
					}
					for _, i := range indices {
						out[i] = dirUsageResult{Bucket: queries[i].Bucket, Status: status}
					}
				}
			}
		}()
	}
send:
	for _, indices := range groups {
		select {
		case jobs <- indices:
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	wg.Wait()
	return out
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
	s := activeUsage.Load()
	if s == nil {
		fail(errServerNotInitialized)
		return
	}
	var response any
	if batch {
		response = s.queryBatch(ctx, queries)
		if ctx.Err() != nil {
			return
		}
	} else {
		out := make([]dirUsageResult, 1)
		manifest, e := s.queryGroup(ctx, queries, []int{0}, out)
		if e != nil {
			fail(e)
			return
		}
		if manifest.Generation == "" {
			response = dirUsageResult{Status: "uninitialized"}
		} else {
			response = map[string]any{"status": "ready", "generation": manifest.Generation, "updatedAt": manifest.UpdatedAt, "items": out[0].Items}
		}
	}
	data, err := json.Marshal(response)
	if err != nil {
		fail(err)
		return
	}
	writeSuccessResponseJSON(w, data)
}
