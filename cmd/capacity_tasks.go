package cmd

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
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
func (s *capacityStore) prepareDelete(key string) (func(bool, int64) error, error) {
	return s.prepare(key, uuid.Nil)
}
func (s *capacityStore) queryGroup(ctx context.Context, queries []dirUsageQuery, indices []int, out []dirUsageResult) (usageManifest, error) {
	snap := s.db.NewSnapshot()
	defer snap.Close()
	var manifest usageManifest
	stamp, e := capRead(snap, "Mupdated")
	if e != nil {
		return manifest, e
	}
	manifest.Generation = string(stamp)
	manifest.UpdatedAt, e = time.Parse(time.RFC3339Nano, string(stamp))
	if e != nil {
		return manifest, e
	}
	seen := map[string]dirUsageItem{}
	for _, i := range indices {
		items := make([]dirUsageItem, len(queries[i].Prefixes))
		for j, p := range queries[i].Prefixes {
			if err := ctx.Err(); err != nil {
				return manifest, err
			}
			if p != "" && !strings.HasSuffix(p, "/") {
				p += "/"
			}
			if item, ok := seen[p]; ok {
				items[j] = item
				continue
			}
			n, e := capDir(snap, p)
			if e != nil {
				return manifest, e
			}
			items[j] = dirUsageItem{p, n.size, n.count}
			seen[p] = items[j]
		}
		out[i] = dirUsageResult{s.bucket, "ready", items}
	}
	return manifest, nil
}

type capTask struct {
	ID                      string
	Digest                  string
	State                   string
	Total, Applied, Cleaned int
	Bytes, Files            int64
}

func capTaskRead(r pebble.Reader, id string) (capTask, error) {
	var job capTask
	v, e := capRead(r, "Q"+id)
	if e == nil && v != nil {
		e = json.Unmarshal(v, &job)
	}
	return job, e
}
func capTaskSave(b *pebble.Batch, j capTask) error {
	raw, e := json.Marshal(j)
	if e != nil {
		return e
	}
	return b.Set([]byte("Q"+j.ID), raw, nil)
}
func (s *capacityStore) submit(id string, keys []string) (capTask, error) {
	var empty capTask
	if _, e := uuid.Parse(id); e != nil || len(id) != 36 || len(keys) == 0 || len(keys) > 1000000 {
		return empty, errInvalidArgument
	}
	sort.Strings(keys)
	list := keys[:0]
	prefix := ""
	for _, key := range keys {
		if key == "" || key == "/" || len(key) > 1024 || !IsValidObjectName(key) && !IsValidObjectName(strings.TrimSuffix(key, "/")) {
			return empty, errInvalidArgument
		}
		if prefix != "" && strings.HasPrefix(key, prefix) || len(list) > 0 && list[len(list)-1] == key {
			continue
		}
		if strings.HasSuffix(key, "/") {
			prefix = key
		}
		list = append(list, key)
	}
	h := sha256.New()
	for _, k := range list {
		io.WriteString(h, capNumber(uint64(len(k)))+k)
	}
	digest := fmt.Sprintf("%x", h.Sum(nil))
	s.submitMu.Lock()
	defer s.submitMu.Unlock()
	prev, e := capTaskRead(s.db, id)
	if e != nil {
		return empty, e
	}
	if prev.ID != "" {
		if prev.Digest != digest {
			return empty, errInvalidArgument
		}
		return prev, nil
	}
	job := capTask{ID: id, Digest: digest, State: "accepted", Total: len(list)}
	// Stage immutable chunks before the small, atomic acceptance record.
	for i := 0; i < len(list); i += 4096 {
		var raw []byte
		previous := ""
		for _, path := range list[i:min(i+4096, len(list))] {
			common := 0
			for common < len(previous) && common < len(path) && previous[common] == path[common] {
				common++
			}
			raw = binary.BigEndian.AppendUint16(raw, uint16(common))
			raw = binary.BigEndian.AppendUint16(raw, uint16(len(path)-common))
			raw = append(raw, path[common:]...)
			previous = path
		}
		if e = s.db.Set([]byte("L"+id+digest+capNumber(uint64(i))), raw, pebble.Sync); e != nil {
			return empty, e
		}
	}
	b := s.db.NewBatch()
	defer b.Close()
	if e = capTaskSave(b, job); e != nil {
		return empty, e
	}
	s.order.Lock()
	defer s.order.Unlock()
	if e = b.Set([]byte("W"+capNumber(s.seq.Add(1))), []byte("Q"+id), nil); e != nil {
		return empty, e
	}
	return job, b.Commit(pebble.Sync)
}

type capTarget struct {
	Path  string
	Dir   uint64
	Write uuid.UUID
}

func (s *capacityStore) detach(t *capTxn, k, id string) error {
	j, e := capTaskRead(t.b, id)
	if e != nil {
		return e
	}
	if j.ID == "" {
		return errCapacityCorrupt
	}
	key := "L" + id + j.Digest + capNumber(uint64(j.Applied))
	raw, e := capRead(t.b, key)
	if e != nil {
		return e
	}
	if len(raw) == 0 {
		return errCapacityCorrupt
	}
	t.scan, e = s.db.NewIter(nil)
	if e != nil {
		return e
	}
	defer t.scan.Close()
	p := ""
	for len(raw) > 0 {
		if len(raw) < 4 {
			return errCapacityCorrupt
		}
		common, n := int(binary.BigEndian.Uint16(raw)), int(binary.BigEndian.Uint16(raw[2:]))
		raw = raw[4:]
		if common > len(p) || n > len(raw) || n == 0 || common+n > 1024 {
			return errCapacityCorrupt
		}
		p = p[:common] + string(raw[:n])
		raw = raw[n:]
		old, e := t.change(p, strings.HasSuffix(p, "/"), nil)
		if e != nil {
			return e
		}
		if old != (capacityNode{}) {
			v, e := json.Marshal(capTarget{p, old.id, old.write})
			if e != nil {
				return e
			}
			if e = t.b.Set([]byte("C"+id+capNumber(uint64(j.Applied))), v, nil); e != nil {
				return e
			}
			j.Bytes += old.size
			j.Files += old.count
		}
		j.Applied++
	}
	if e = t.b.Delete([]byte(key), nil); e != nil {
		return e
	}
	j.State = "applying"
	if j.Applied == j.Total {
		if e = t.b.Delete([]byte(k), nil); e != nil {
			return e
		}
		j.State = "cleaning"
		if e = t.b.Set([]byte("R"+id), []byte{1}, nil); e != nil {
			return e
		}
	}
	if e = capTaskSave(t.b, j); e != nil {
		return e
	}
	if e = t.b.Set([]byte("Mupdated"), []byte(time.Now().UTC().Format(time.RFC3339Nano)), nil); e != nil {
		return e
	}
	return t.commit()
}
func capFirst(r pebble.Reader, p string) (string, error) {
	it, e := r.NewIter(&pebble.IterOptions{LowerBound: []byte(p)})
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
	ready, e := capFirst(s.db, "R")
	if e != nil || ready == "" {
		return false, e
	}
	id := ready[1:]
	j, e := capTaskRead(s.db, id)
	if e != nil {
		return false, e
	}
	k, e := capFirst(s.db, "C"+id)
	if e != nil {
		return false, e
	}
	b := s.db.NewBatch()
	defer b.Close()
	if k == "" {
		j.State = "done"
		j.Cleaned = j.Total
		if e = b.Delete([]byte(ready), nil); e != nil {
			return false, e
		}
	} else {
		data, e := capRead(s.db, k)
		if e != nil {
			return false, e
		}
		var target capTarget
		if e = json.Unmarshal(data, &target); e != nil {
			return false, e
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
			if target.Write == uuid.Nil || capacityFor(s.bucket) != s {
				return false, errCapacityCorrupt
			}
			_, e = s.api.DeleteObject(ctx, s.bucket, target.Path, ObjectOptions{capacityExpectedID: target.Write.String()})
			if e != nil && !isErrObjectNotFound(e) {
				return false, e
			}
		}
		if e = b.Delete([]byte(edge), nil); e != nil {
			return false, e
		}
		if edge == k {
			j.Cleaned = int(binary.BigEndian.Uint64([]byte(k[len(k)-8:]))) + 1
		}
	}
	if e = capTaskSave(b, j); e != nil {
		return false, e
	}
	return true, b.Commit(pebble.Sync)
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
	fail := func(e error) { writeErrorResponseJSON(ctx, w, toAdminAPIErr(ctx, e), r.URL) }
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128<<20))
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil || dec.Decode(new(any)) != io.EOF {
		fail(errInvalidArgument)
		return
	}
	s := capacityFor(req.Bucket)
	if s == nil || globalBucketVersioningSys.Enabled(req.Bucket) || globalBucketVersioningSys.Suspended(req.Bucket) {
		fail(errInvalidArgument)
		return
	}
	var j capTask
	var e error
	if len(req.Keys) == 0 {
		j, e = capTaskRead(s.db, req.RequestID)
	} else {
		if req.Prefix != "" && !strings.HasSuffix(req.Prefix, "/") {
			fail(errInvalidArgument)
			return
		}
		total := 0
		for i, k := range req.Keys {
			total += len(req.Prefix) + len(k)
			if k == "" || total > 128<<20 {
				fail(errInvalidArgument)
				return
			}
			req.Keys[i] = req.Prefix + k
		}
		j, e = s.submit(req.RequestID, req.Keys)
	}
	if e != nil {
		fail(e)
		return
	}
	if j.ID == "" {
		fail(errInvalidArgument)
		return
	}
	data, _ := json.Marshal(j)
	writeSuccessResponseJSON(w, data)
}
