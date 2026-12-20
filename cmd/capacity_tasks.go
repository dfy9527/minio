package cmd

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/google/uuid"
	"github.com/minio/pkg/v3/policy"
)

func startCapacity(z *erasureServerPools) error {
	dir, bucket := os.Getenv("MINIO_CAPACITY_PATH"), os.Getenv("MINIO_CAPACITY_BUCKET")
	if dir == "" && bucket == "" {
		return nil
	}
	if globalIsDistErasure || len(z.serverPools) != 1 {
		return errors.New("capacity requires single node and pool")
	}
	s, e := openCapacity(dir, bucket, z)
	if e != nil {
		return e
	}
	capacityCurrent.Store(s)
	s.start(GlobalContext)
	return nil
}
func stopCapacity(z *erasureServerPools) {
	s := capacityCurrent.Load()
	if s != nil && s.api == z && capacityCurrent.CompareAndSwap(s, nil) {
		s.cancel()
		s.workers.Wait()
		scannerLogIf(context.Background(), s.db.Close())
	}
}
func (s *capacityStore) queryBatch(ctx context.Context, queries []dirUsageQuery) ([]dirUsageResult, usageManifest, error) {
	if !s.ready.Load() {
		return nil, usageManifest{}, errCapacityCorrupt
	}
	snap := s.db.NewSnapshot()
	defer snap.Close()
	var manifest usageManifest
	stamp, e := capRead(snap, "Mupdated")
	if e != nil {
		return nil, manifest, e
	}
	manifest.Generation = string(stamp)
	manifest.UpdatedAt, e = time.Parse(time.RFC3339Nano, string(stamp))
	if e != nil {
		return nil, manifest, e
	}
	seen := map[string]dirUsageItem{}
	out := make([]dirUsageResult, len(queries))
	for i, q := range queries {
		root := s.roots[q.Bucket]
		n, err := capNode(snap, root)
		if err != nil {
			return nil, manifest, err
		}
		if root == "" || n.id == 0 {
			out[i] = dirUsageResult{Bucket: q.Bucket, Status: "uninitialized"}
			continue
		}
		items := make([]dirUsageItem, len(queries[i].Prefixes))
		for j, p := range queries[i].Prefixes {
			if err := ctx.Err(); err != nil {
				return nil, manifest, err
			}
			if p != "" && !strings.HasSuffix(p, "/") {
				p += "/"
			}
			if item, ok := seen[q.Bucket+"/"+p]; ok {
				items[j] = item
				continue
			}
			n, e := capDir(snap, root, p)
			if e != nil {
				return nil, manifest, e
			}
			items[j] = dirUsageItem{p, n.size, n.count}
			seen[q.Bucket+"/"+p] = items[j]
		}
		out[i] = dirUsageResult{q.Bucket, "ready", items}
	}
	return out, manifest, nil
}

// Retain the previous digest format for retries after an upgrade.
type deleteReceipt struct {
	Digest string
	Multi  bool
}
type capTarget struct {
	Bucket, Path string
	Dir          uint64
	Write        uuid.UUID
}

func manifestDigest(list []string, bucket string, multi bool) string {
	h := sha256.New()
	for _, k := range list {
		if !multi {
			k = strings.TrimPrefix(k, bucket+"/")
		}
		io.WriteString(h, capNumber(uint64(len(k)))+k)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}
func (s *capacityStore) submitPaths(id string, keys []string) error {
	if _, e := uuid.Parse(id); e != nil || len(id) != 36 || len(keys) == 0 || len(keys) > 1000000 {
		return errInvalidArgument
	}
	sort.Strings(keys)
	list := keys[:0]
	prefix := ""
	lastBucket := ""
	for _, key := range keys {
		bucket, path, _ := strings.Cut(key, "/")
		if s.roots[bucket] == "" || path == "" || path == "/" || len(path) > 1024 || !IsValidObjectName(path) && !IsValidObjectName(strings.TrimSuffix(path, "/")) {
			return errInvalidArgument
		}
		if bucket != lastBucket {
			n, e := capNode(s.db, s.roots[bucket])
			if e != nil {
				return e
			}
			if n.id == 0 {
				return errInvalidArgument
			}
			lastBucket = bucket
		}
		if prefix != "" && strings.HasPrefix(key, prefix) || len(list) > 0 && list[len(list)-1] == key {
			continue
		}
		if strings.HasSuffix(key, "/") {
			prefix = key
		}
		list = append(list, key)
	}
	multi := !strings.HasPrefix(list[0], s.bucket+"/") || !strings.HasPrefix(list[len(list)-1], s.bucket+"/")
	receipt := deleteReceipt{Digest: manifestDigest(list, s.bucket, multi), Multi: multi}
	s.order.Lock()
	defer s.finishCommit()
	if !s.ready.Load() || s.dirty {
		return errCapacityCorrupt
	}
	raw, e := capRead(s.db, "Q"+id)
	if e != nil {
		return e
	}
	if raw != nil {
		var prev deleteReceipt
		if json.Unmarshal(raw, &prev) != nil {
			return errCapacityCorrupt
		}
		if prev != receipt {
			return errInvalidArgument
		}
		return nil
	}
	b := s.db.NewBatch()
	defer b.Close()
	raw, e = json.Marshal(receipt)
	if e != nil {
		return e
	}
	if e = b.Set([]byte("Q"+id), raw, nil); e != nil {
		return e
	}
	// The last entry publishes cleanup even when its own path is absent.
	for i, key := range list {
		op := "X"
		if i == len(list)-1 {
			op = "Z"
		}
		if e = b.Set([]byte("W"+capNumber(s.seq)), []byte(op+id+key), nil); e != nil {
			return e
		}
		s.seq++
	}
	e = b.Commit(pebble.Sync)
	s.dirty = e != nil
	return e
}

func (s *capacityStore) applyDelete(t *capTxn, key, v []byte) error {
	if len(v) <= 37 || len(key) != 9 {
		return errCapacityCorrupt
	}
	id := string(v[1:37])
	bucket, path, _ := strings.Cut(string(v[37:]), "/")
	if s.roots[bucket] == "" || path == "" {
		return errCapacityCorrupt
	}
	old, e := t.change(s.roots[bucket], path, strings.HasSuffix(path, "/"), nil)
	if e != nil {
		return e
	}
	if old.id != 0 || old.write != uuid.Nil {
		raw, e := json.Marshal(capTarget{bucket, path, old.id, old.write})
		if e != nil {
			return e
		}
		if e = t.b.Set([]byte("C"+id+string(key[1:])), raw, nil); e != nil {
			return e
		}
	}
	if v[0] == 'Z' {
		return t.b.Set([]byte("R"+id), []byte{1}, nil)
	}
	return nil
}

func capFirst(r pebble.Reader, p string, after ...string) (string, error) {
	lower := p
	if len(after) > 0 {
		lower = max(p, after[0])
	}
	it, e := r.NewIter(&pebble.IterOptions{LowerBound: []byte(lower)})
	if e != nil {
		return "", e
	}
	defer it.Close()
	if it.First() && strings.HasPrefix(string(it.Key()), p) {
		return string(it.Key()), nil
	}
	return "", it.Error()
}

// Resume by walking only the detached tree. Each removed edge is a durable cursor.
func (s *capacityStore) clean(ctx context.Context) (bool, error) {
	// After a failure, try the next ready task before retrying this one.
	if !s.ready.Load() {
		return false, nil
	}
	ready, e := capFirst(s.db, "R", s.retryAfter)
	if e == nil && ready == "" && s.retryAfter != "" {
		ready, e = capFirst(s.db, "R")
	}
	s.retryAfter = ""
	if e != nil || ready == "" {
		return false, e
	}
	s.retryAfter = ready + "\x00"
	id := ready[1:]
	k, e := capFirst(s.db, "C"+id)
	if e != nil {
		return false, e
	}
	b := s.db.NewBatch()
	defer b.Close()
	if k == "" {
		if e = b.Delete([]byte(ready), nil); e != nil {
			return false, e
		}
	} else {
		if len(k) != 1+len(id)+8 {
			return false, errCapacityCorrupt
		}
		data, e := capRead(s.db, k)
		if e != nil {
			return false, e
		}
		var target capTarget
		if json.Unmarshal(data, &target) != nil || target.Path == "" {
			return false, errCapacityCorrupt
		}
		bucket := target.Bucket
		if bucket == "" {
			bucket = s.bucket
		}
		edge := k
		for target.Dir != 0 {
			child, e := capFirst(s.db, "N"+capNumber(target.Dir))
			if e != nil {
				return false, e
			}
			if child == "" {
				break
			}
			if len(child) < 10 {
				return false, errCapacityCorrupt
			}
			n, e := capNode(s.db, child)
			if e != nil {
				return false, e
			}
			edge = child
			target.Path += child[10:]
			target.Dir = n.id
			target.Write = n.write
			if n.id != 0 {
				target.Path += "/"
			}
		}
		if target.Dir == 0 {
			// Keep physical cleanup below 500 object attempts/s per worker.
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-time.After(2 * time.Millisecond):
			}
			if target.Write == uuid.Nil || capacityFor(bucket) != s {
				return false, errCapacityCorrupt
			}
			_, e = s.api.DeleteObject(ctx, bucket, target.Path, ObjectOptions{capacityExpectedID: target.Write.String()})
			if e != nil && !isErrObjectNotFound(e) {
				return false, e
			}
		}
		if e = b.Delete([]byte(edge), nil); e != nil {
			return false, e
		}
	}
	if e = b.Commit(pebble.Sync); e != nil {
		return false, e
	}
	s.retryAfter = ""
	return true, nil
}

func (a adminAPIHandlers) CapacityDeleteHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	api, cred := validateAdminReq(ctx, w, r, policy.DataUsageInfoAdminAction)
	if api == nil {
		return
	}
	if cred.AccessKey != globalActiveCred.AccessKey {
		writeErrorResponseJSON(ctx, w, errorCodes.ToAPIErr(ErrAccessDenied), r.URL)
		return
	}
	var req struct {
		Bucket, RequestID, Prefix string
		Keys                      []string
	}
	fail := func(e error) {
		if errors.Is(e, errCapacityCorrupt) {
			writeErrorResponseJSON(ctx, w, errorCodes.ToAPIErr(ErrServerNotInitialized), r.URL)
			return
		}
		writeErrorResponseJSON(ctx, w, toAdminAPIErr(ctx, e), r.URL)
	}
	body := http.MaxBytesReader(w, r.Body, 128<<20)
	switch strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding"))) {
	case "", "identity":
	case "gzip":
		gz, e := gzip.NewReader(body)
		if e != nil {
			fail(errInvalidArgument)
			return
		}
		defer gz.Close()
		body = http.MaxBytesReader(w, gz, 128<<20)
	default:
		fail(errInvalidArgument)
		return
	}
	reader := bufio.NewReader(body)
	first, e := reader.ReadByte()
	for e == nil && strings.ContainsRune(" \t\r\n", rune(first)) {
		first, e = reader.ReadByte()
	}
	if e != nil || reader.UnreadByte() != nil {
		fail(errInvalidArgument)
		return
	}
	dec := json.NewDecoder(reader)
	dec.DisallowUnknownFields()
	type group struct {
		Bucket string
		Paths  []string
	}
	var groups []group
	id := r.Header.Get("Idempotency-Key")
	if first == '[' {
		if dec.Decode(&groups) != nil {
			fail(errInvalidArgument)
			return
		}
		if id == "" {
			id = uuid.NewString()
		}
	} else {
		// Compatibility with previously signed single-bucket requests.
		if dec.Decode(&req) != nil || id != "" && id != req.RequestID || req.Prefix != "" && !strings.HasSuffix(req.Prefix, "/") {
			fail(errInvalidArgument)
			return
		}
		id = req.RequestID
		groups = []group{{req.Bucket, req.Keys}}
	}
	s := capacityCurrent.Load()
	if s == nil || len(groups) == 0 || dec.Decode(new(any)) != io.EOF {
		fail(errInvalidArgument)
		return
	}
	count := 0

	checked := map[string]bool{}
	for _, g := range groups {
		count += len(g.Paths)
		if count > 1000000 || len(g.Paths) == 0 || s.roots[g.Bucket] == "" {
			fail(errInvalidArgument)
			return
		}
		if !checked[g.Bucket] {
			if globalBucketVersioningSys.Enabled(g.Bucket) || globalBucketVersioningSys.Suspended(g.Bucket) {
				fail(errInvalidArgument)
				return
			}
			checked[g.Bucket] = true
		}

	}
	keys := make([]string, 0, count)
	total := 0
	for _, g := range groups {
		prefix := g.Bucket + "/" + req.Prefix
		for _, k := range g.Paths {
			total += len(req.Prefix) + len(k)
			if k == "" || total > 128<<20 {
				fail(errInvalidArgument)
				return
			}
			keys = append(keys, prefix+k)
		}
	}
	e = s.submitPaths(id, keys)
	if e != nil {
		fail(e)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	io.WriteString(w, "success")
}
