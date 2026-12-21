package cmd

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"

	"github.com/google/uuid"
	"github.com/minio/pkg/v3/policy"
)

var errCapacityCorrupt = errors.New("invalid shared deletion record")
var errScopeFrozen = errors.New("directory deletion in progress")

type cleanupContextKey struct{}

// Roots are canonical, sorted and non-overlapping. Only trailing slashes
// denote subtrees. Token distinguishes task incarnations across bucket reuse.
type capTask struct {
	Chunks   []planChunk `json:",omitempty"`
	Marker   string      `json:",omitempty"`
	Verified int         `json:",omitempty"`

	Cutoff                  int64
	ID, Digest, State       string
	Total, Applied, Cleaned int
	Bytes, Files            int64
	Roots                   []string `json:",omitempty"`
	External                bool     `json:",omitempty"`
	paths                   []string
	Token                   string
}

func (j capTask) roots() []string {
	if j.External {
		return j.paths
	}
	return j.Roots
}
func (j capTask) index(key string) int {
	roots := j.roots()
	i := sort.SearchStrings(roots, key)
	if i < len(roots) && roots[i] == key {
		return i
	}
	if i > 0 && strings.HasSuffix(roots[i-1], "/") && strings.HasPrefix(key, roots[i-1]) {
		return i - 1
	}
	return -1
}
func (j capTask) covers(key string) bool { return j.index(key) >= 0 }
func (j capTask) overlaps(key string) bool {
	if j.covers(key) {
		return true
	}
	roots := j.roots()
	i := sort.SearchStrings(roots, key)
	return strings.HasSuffix(key, "/") && i < len(roots) && strings.HasPrefix(roots[i], key)
}
func (t *usageTxn) boundary(key string) (int64, bool, error) {
	for _, j := range t.manifest.DeleteTasks {
		if j.State == "done" {
			continue
		}
		i, e := t.lookup(j, key, false)
		if e != nil {
			return 0, false, e
		}
		if i >= 0 {
			return j.Cutoff, i < j.Applied, nil
		}
	}
	return 0, false, nil
}
func (s *usageSystem) checkScope(ctx context.Context, bucket string, keys []string, prefix bool, token string) error {
	t, e := s.open(ctx, bucket)
	if e != nil {
		return e
	}
	for _, key := range keys {
		if prefix && !strings.HasSuffix(key, "/") {
			key += "/"
		}
		allowed := false
		for _, j := range t.manifest.DeleteTasks {
			if j.State != "cleaning" || token == "" || token != j.Token {
				continue
			}
			i, err := t.lookup(j, key, false)
			if err != nil {
				return err
			}
			allowed = i >= 0
		}
		if !allowed {
			return errScopeFrozen
		}
	}
	return nil
}

func normalizeDeleteKeys(keys []string) ([]string, string, error) {
	if len(keys) == 0 || len(keys) > 1000000 {
		return nil, "", errInvalidArgument
	}
	keys = append([]string(nil), keys...)
	sort.Strings(keys)
	list := keys[:0]
	prefix := ""
	for _, key := range keys {
		if key == "" || key == "/" || len(key) > 1024 || (!IsValidObjectName(key) && !IsValidObjectName(strings.TrimSuffix(key, "/"))) {
			return nil, "", errInvalidArgument
		}
		if (prefix != "" && strings.HasPrefix(key, prefix)) || (len(list) > 0 && list[len(list)-1] == key) {
			continue
		}
		if strings.HasSuffix(key, "/") {
			prefix = key
		}
		list = append(list, key)
	}
	raw, _ := json.Marshal(list)
	return list, fmt.Sprintf("%x", sha256.Sum256(raw)), nil
}

func validDeleteID(id string) bool {
	u, err := uuid.Parse(id)
	return err == nil && u.String() == id
}

func (s *usageSystem) deleteTask(ctx context.Context, bucket, id string) (capTask, error) {
	if !validDeleteID(id) {
		return capTask{}, errInvalidArgument
	}
	ctx, release, err := s.lock(ctx, "snapshot/"+bucket, true)
	if err != nil {
		return capTask{}, err
	}
	defer release()
	t, err := s.open(ctx, bucket)
	if err != nil {
		return capTask{}, err
	}
	j, ok := t.manifest.DeleteTasks[id]
	if !ok {
		j, err = s.archivedDelete(ctx, bucket, id)
		if errors.Is(err, errConfigNotFound) {
			return capTask{}, errInvalidArgument
		}
		return j, err
	}
	return j, nil
}

func (s *usageSystem) archivedDelete(ctx context.Context, bucket, id string) (capTask, error) {
	var j capTask
	raw, err := readConfig(ctx, s.api, bucketMetaPrefix+"/"+bucket+"/.dir-usage-v1/completed/"+id)
	if err == nil {
		err = json.Unmarshal(raw, &j)
		if err == nil && (j.ID != id || j.State != "done") {
			err = errCapacityCorrupt
		}
	}
	return j, err
}

func (s *usageSystem) submitDelete(ctx context.Context, bucket, id string, keys []string) (capTask, error) {
	var empty capTask
	if !validDeleteID(id) {
		return empty, errInvalidArgument
	}
	keys, digest, err := normalizeDeleteKeys(keys)
	if err != nil {
		return empty, err
	}
	// Serialize submissions without stopping writes during path staging.
	ctx, release, err := s.lock(ctx, "prepare/"+bucket, false)
	if err != nil {
		return empty, err
	}
	defer release()
	t, err := s.open(ctx, bucket)
	if err != nil {
		return empty, err
	}
	if previous, ok := t.manifest.DeleteTasks[id]; ok {
		if previous.Digest != digest {
			return empty, errInvalidArgument
		}
		return previous, nil
	}
	if previous, e := s.archivedDelete(ctx, bucket, id); e == nil {
		if previous.Digest != digest {
			return empty, errInvalidArgument
		}
		return previous, nil
	} else if !errors.Is(e, errConfigNotFound) {
		return empty, e
	}
	if globalBucketVersioningSys.Enabled(bucket) || globalBucketVersioningSys.Suspended(bucket) {
		return empty, errInvalidArgument
	}
	// A missing baseline must be initialized separately. Never walk the bucket
	// or interpret missing statistics as zero during submission.
	if t.manifest.Generation == "" {
		return empty, errServerNotInitialized
	}
	for _, other := range t.manifest.DeleteTasks {
		if other.State == "done" {
			continue
		}
		for _, key := range keys {
			i, e := t.lookup(other, key, true)
			if e != nil {
				return empty, e
			}
			if i >= 0 {
				return empty, errScopeFrozen
			}
		}
	}
	j := capTask{ID: id, Digest: digest, State: "accepted", Token: mustGetUUID(), External: true, Total: len(keys)}
	before, err := s.api.GetBucketInfo(ctx, bucket, BucketOptions{})
	if err != nil {
		return empty, err
	}
	if err = s.enqueue(ctx, bucket, j); err != nil {
		return empty, err
	}
	if err = s.stagePaths(ctx, t.base, &j, keys); err != nil {
		return empty, err
	}
	ctx, unlock, err := s.exclusive(ctx, bucket)
	if err != nil {
		return empty, err
	}
	defer unlock()
	after, err := s.api.GetBucketInfo(ctx, bucket, BucketOptions{})
	if err != nil {
		return empty, err
	}
	if !before.Created.Equal(after.Created) || after.Versioning || globalBucketVersioningSys.Suspended(bucket) {
		return empty, errInvalidArgument
	}
	t, err = s.open(ctx, bucket)
	if err != nil {
		return empty, err
	}
	if t.manifest.Generation == "" {
		return empty, errServerNotInitialized
	}
	// Persist the boundary before publishing the task. An interrupted
	// submission can advance the clock, but cannot authorize a deletion.
	if j.Cutoff, err = s.advanceCutoff(ctx, bucket); err != nil {
		return empty, err
	}
	if t.manifest.DeleteTasks == nil {
		t.manifest.DeleteTasks = map[string]capTask{}
	}
	t.manifest.HighWater = j.Cutoff
	t.manifest.DeleteTasks[id] = j
	t.metadataChanged = true
	if err = t.publish(); err != nil {
		return empty, err
	}
	return j, nil
}

// checkpointDelete only advances durable cleanup progress after deletion and
// retained-object reconciliation have both succeeded. Replaying an uncommitted
// batch is safe; skipping reconciliation after a crash is not.
func (s *usageSystem) checkpointDelete(ctx context.Context, bucket string, progress capTask) error {
	ctx, release, err := s.lock(ctx, "publish/"+bucket, false)
	if err != nil {
		return err
	}
	defer release()
	t, err := s.open(ctx, bucket)
	if err != nil {
		return err
	}
	current, ok := t.manifest.DeleteTasks[progress.ID]
	if !ok || current.Token != progress.Token || current.State != "cleaning" {
		return errScopeFrozen
	}
	if progress.Cleaned < current.Cleaned || progress.Cleaned > current.Total || progress.Verified < current.Verified || progress.Verified > 1024 {
		return errCapacityCorrupt
	}
	current.Cleaned, current.Marker, current.Verified = progress.Cleaned, progress.Marker, progress.Verified
	t.manifest.DeleteTasks[current.ID] = current
	t.metadataChanged = true
	return t.publish()
}

// cleanupShard pins exactly one current snapshot while copying candidate keys.
// Never delete or reconcile under the snapshot read lock: reconciliation publishes.
func (s *usageSystem) cleanupShard(ctx context.Context, bucket string, j capTask, shard string) ([]string, error) {
	ctx, release, err := s.lock(ctx, "snapshot/"+bucket, true)
	if err != nil {
		return nil, err
	}
	defer release()
	t, err := s.open(ctx, bucket)
	if err != nil {
		return nil, err
	}
	if current := t.manifest.DeleteTasks[j.ID]; current.Token != j.Token || current.State != "cleaning" {
		return nil, errScopeFrozen
	}
	files, err := t.part(shard)
	if err != nil {
		return nil, err
	}
	var keys []string
	for key := range files {
		i, err := t.lookup(j, key, false)
		if err != nil {
			return nil, err
		}
		if i >= 0 {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys, nil
}

const cleanupBatchSize = 128

// Replaying a timestamp-bounded root after a crash is safe. The object layer
// revalidates Token under the mutation gate before every physical deletion.
func (s *usageSystem) cleanDelete(ctx context.Context, bucket, id string) error {
	ctx, release, e := s.lock(ctx, "delete/"+bucket+"/"+id, false)
	if e != nil {
		return e
	}
	defer release()
	j, e := s.deleteTask(ctx, bucket, id)
	if e != nil {
		return e
	}
	if j.State == "done" {
		return s.archiveDelete(ctx, bucket, id)
	}
	if j.State == "accepted" || j.State == "applying" {
		return nil
	}
	if j.Cutoff <= 0 || j.State != "cleaning" || j.Applied != j.Total || !validDeleteID(j.Token) || j.Total <= 0 || j.Cleaned < 0 || j.Cleaned > j.Total || j.Verified < 0 || j.Verified > 1024 {
		return errCapacityCorrupt
	}
	if (len(j.Chunks) == 0 && len(j.roots()) != j.Total) || (len(j.Chunks) > 0 && len(j.Chunks) != (j.Total+deletePathChunk-1)/deletePathChunk) {
		return errCapacityCorrupt
	}
	// Plan chunks are immutable and do not need to pin a mutable usage snapshot.
	plan := &usageTxn{sys: s, ctx: ctx, base: bucketMetaPrefix + "/" + bucket + "/.dir-usage-v1/"}
	var retained []string
	reconcile := func() error {
		if len(retained) == 0 {
			return nil
		}
		if err := s.refresh(ctx, bucket, []usageRecord{{Bucket: bucket, Keys: retained}}); err != nil {
			return err
		}
		retained = retained[:0]
		return nil
	}
	remove := func(key string) error {
		i, err := plan.lookup(j, key, false)
		if err != nil {
			return err
		}
		if i < 0 {
			return errCapacityCorrupt
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		kept, err := s.api.DeleteObject(ctx, bucket, key, ObjectOptions{cleanupToken: j.Token, cleanupBefore: j.Cutoff})
		if err == nil && kept.Name != "" {
			retained = append(retained, key)
		}
		if isErrObjectNotFound(err) {
			return nil
		}
		return err
	}
	// Keep deletion ordered: a failed batch can safely replay from its last
	// durable cursor. Reconcile retained new objects before publishing progress.
	pending := 0
	checkpoint := func() error {
		if err := reconcile(); err != nil {
			return err
		}
		if err := s.checkpointDelete(ctx, bucket, j); err != nil {
			return err
		}
		pending = 0
		return nil
	}
	for j.Cleaned < j.Total {
		root, err := plan.pathAt(j, j.Cleaned)
		if err != nil {
			return err
		}
		if j.Marker != "" && (!strings.HasSuffix(root, "/") || !strings.HasPrefix(j.Marker, root)) {
			return errCapacityCorrupt
		}
		if strings.HasSuffix(root, "/") {
			if e = s.walkFrom(ctx, bucket, root, j.Marker, func(o ObjectInfo) error {
				if err := remove(o.Name); err != nil {
					return err
				}
				j.Marker = o.Name
				pending++
				if pending >= cleanupBatchSize {
					return checkpoint()
				}
				return nil
			}); e != nil {
				return e
			}
		}
		if e = remove(root); e != nil {
			return e
		}
		j.Cleaned++
		j.Marker = ""
		pending++
		if pending >= cleanupBatchSize || j.Cleaned == j.Total {
			if e = checkpoint(); e != nil {
				return e
			}
		}
	}
	// A fixed shard order makes verification progress stable across manifest
	// generations and map iteration orders. Reopen under a read pin per shard.
	for j.Verified < 1024 {
		keys, err := s.cleanupShard(ctx, bucket, j, fmt.Sprintf("f-%03x", j.Verified))
		if err != nil {
			return err
		}
		for _, key := range keys {
			if err = remove(key); err != nil {
				return err
			}
			if len(retained) >= cleanupBatchSize {
				if err = reconcile(); err != nil {
					return err
				}
			}
		}
		j.Verified++
		// Empty shards need no per-shard manifest write, but commit periodically.
		if len(keys) > 0 || j.Verified%64 == 0 || j.Verified == 1024 {
			if e = checkpoint(); e != nil {
				return e
			}
		}
	}
	if e = reconcile(); e != nil {
		return e
	}
	return s.finishDelete(ctx, bucket, j)
}

// Purge stale index rows without applying a second delta. Lock the gate only
// for the final switch so no delayed cleanup can outlive its authorization.
func (s *usageSystem) finishDelete(ctx context.Context, bucket string, j capTask) error {
	ctx, release, e := s.lock(ctx, "publish/"+bucket, false)
	if e != nil {
		return e
	}
	defer release()
	t, e := s.open(ctx, bucket)
	if e != nil {
		return e
	}
	if current := t.manifest.DeleteTasks[j.ID]; current.Token != j.Token || current.State != "cleaning" {
		return errScopeFrozen
	}
	for shard := range t.manifest.Parts {
		part, err := t.part(shard)
		if err != nil {
			return err
		}
		for key := range part {
			i, err := t.lookup(j, key, false)
			if err != nil {
				return err
			}
			if i >= 0 {
				v := part[key].visibleAfter(j.Cutoff)
				if v.Count == 0 {
					delete(part, key)
				} else {
					v.Boundary = 0
					part[key] = v
				}
				t.changed[shard] = true
			}
		}
		if !t.changed[shard] {
			delete(t.loaded, shard)
		}
	}
	j.State = "done"
	j.Cleaned = j.Total
	j.Roots = nil
	j.paths = nil
	t.manifest.DeleteTasks[j.ID] = j
	t.metadataChanged = true
	t.reopen = true
	return t.publish()
}

func (s *usageSystem) archiveDelete(ctx context.Context, bucket, id string) error {
	ctx, release, err := s.lock(ctx, "publish/"+bucket, false)
	if err != nil {
		return err
	}
	defer release()
	t, err := s.open(ctx, bucket)
	if err != nil {
		return err
	}
	j, ok := t.manifest.DeleteTasks[id]
	if !ok {
		return nil
	}
	if j.State != "done" {
		return errCapacityCorrupt
	}
	raw, err := json.Marshal(j)
	if err != nil {
		return err
	}
	if err = saveConfig(ctx, s.api, t.base+"completed/"+id, raw); err != nil {
		return err
	}
	delete(t.manifest.DeleteTasks, id)
	t.metadataChanged = true
	if err = t.publish(); err != nil {
		return err
	}

	return nil
}

func (s *usageSystem) deleteLoop(ctx context.Context) { s.queueLoop(ctx, true) }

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
		if errors.Is(e, errScopeFrozen) {
			writeErrorResponseJSON(ctx, w, errorCodes.ToAPIErr(ErrDirectoryFrozen), r.URL)
			return
		}
		if errors.Is(e, errCapacityCorrupt) {
			writeErrorResponseJSON(ctx, w, APIError{Code: "InvalidDeletionTask", Description: "Invalid shared deletion task.", HTTPStatusCode: http.StatusConflict}, r.URL)
			return
		}
		writeErrorResponseJSON(ctx, w, toAdminAPIErr(ctx, e), r.URL)
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128<<20))
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil || dec.Decode(new(any)) != io.EOF || !IsValidBucketName(req.Bucket) || isMinioMetaBucketName(req.Bucket) {
		fail(errInvalidArgument)
		return
	}
	s := activeUsage.Load()
	if s == nil {
		fail(errServerNotInitialized)
		return
	}
	if _, err := api.GetBucketInfo(ctx, req.Bucket, BucketOptions{}); err != nil {
		fail(err)
		return
	}
	var j capTask
	var err error
	if len(req.Keys) == 0 {
		j, err = s.deleteTask(ctx, req.Bucket, req.RequestID)
	} else {
		if req.Prefix != "" && !strings.HasSuffix(req.Prefix, "/") {
			fail(errInvalidArgument)
			return
		}
		total := 0
		for i, key := range req.Keys {
			total += len(req.Prefix) + len(key)
			if key == "" || total > 128<<20 {
				fail(errInvalidArgument)
				return
			}
			req.Keys[i] = req.Prefix + key
		}
		j, err = s.submitDelete(ctx, req.Bucket, req.RequestID, req.Keys)
	}
	if err != nil {
		fail(err)
		return
	}
	if len(req.Keys) > 0 {
		writeSuccessResponseJSON(w, []byte(`"success"`))
		return
	}
	data, err := json.Marshal(struct {
		ID, Digest, State       string
		Total, Applied, Cleaned int
		Bytes, Files            int64
	}{j.ID, j.Digest, j.State, j.Total, j.Applied, j.Cleaned, j.Bytes, j.Files})
	if err != nil {
		fail(err)
		return
	}
	writeSuccessResponseJSON(w, data)
}
