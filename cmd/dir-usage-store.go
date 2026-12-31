package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/minio/minio/internal/logger"
	"golang.org/x/sync/errgroup"
)

// Only the manifest is overwritten. Readers hold the snapshot lock.
// The small shared head and synced local rows precede WAL acknowledgement.
type usageManifest struct {
	Generation  string
	LocalHead   string `json:",omitempty"`
	UpdatedAt   time.Time
	Parts       map[string]string  `json:",omitempty"` // migration only
	Index       *capacityHistory   `json:",omitempty"`
	DeleteTasks map[string]capTask `json:",omitempty"`
}

type usageValue struct {
	BoundaryToken string `json:"boundaryToken,omitempty"`
	FreshToken    string `json:"freshToken,omitempty"`
	ObjectTime    int64  `json:"objectTime,omitempty"`
	Pending       bool   `json:"pending,omitempty"`
	FreshBytes    int64  `json:"freshBytes,omitempty"`
	FreshCount    int64  `json:"freshCount,omitempty"`
	Bytes         int64  `json:"bytes"`
	Count         int64  `json:"count"`
}

// While a root awaits its batch, raw counters include both sides of the
// boundary. Keep a subtotal for writes that must survive the deduction.
func (v usageValue) visibleAfter(token string) usageValue {
	if v.BoundaryToken == token {
		return v
	}
	if v.FreshToken == token {
		return usageValue{Bytes: v.FreshBytes, Count: v.FreshCount, BoundaryToken: token}
	}
	return usageValue{}
}

type usagePart map[string]usageValue
type usageTxn struct {
	sys             *usageSystem
	ctx             context.Context
	bucket          string
	base            string
	manifest        usageManifest
	changes         usagePart
	totals          usagePart
	local           *bucketIndex
	original        string
	staged          int
	scratch         bool
	ack             []pendingEntry
	rebuilt         bool
	transferTerm    string
	metadataChanged bool
	reopen          bool
}

func (s *usageSystem) open(ctx context.Context, bucket string) (*usageTxn, error) {
	t := &usageTxn{bucket: bucket, sys: s, ctx: ctx, base: bucketMetaPrefix + "/" + bucket + "/.dir-usage-v1/", changes: usagePart{}}
	data, err := readConfig(ctx, s.api, t.base+"manifest")
	if errors.Is(err, errConfigNotFound) {
		t.manifest.Index = &capacityHistory{}
		return t, nil
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(data, &t.manifest); err != nil {
		return nil, err
	}
	// Older binaries reject manifests with neither Parts nor Index rather
	// than treating a new local-only generation as an empty shared image.
	if t.manifest.LocalHead != "" {
		if t.manifest.Index != nil || t.manifest.Parts != nil {
			return nil, errCapacityCorrupt
		}
		t.manifest.Index = &capacityHistory{Head: t.manifest.LocalHead, Local: true}
	}
	t.original = t.manifest.Generation
	if t.manifest.Generation == "" || (t.manifest.Parts == nil && t.manifest.Index == nil) {
		return nil, errors.New("invalid directory usage manifest")
	}
	for id, j := range t.manifest.DeleteTasks {
		if !j.External {
			continue
		}
		if j.State == "done" || len(j.Chunks) > 0 {
			continue
		}
		j.paths, err = s.loadPaths(ctx, t.base, j)
		if err != nil {
			return nil, err
		}
		t.manifest.DeleteTasks[id] = j
	}
	return t, nil
}

func (t *usageTxn) set(key string, next usageValue) error {
	old, err := t.get("f" + key)
	if err != nil {
		return err
	}
	task, applied, e := t.boundary(key)
	if e != nil {
		return e
	}
	if applied {
		if old.BoundaryToken != task.Token {
			old = usageValue{}
		}
		if next.Count != 0 {
			next.BoundaryToken = task.Token
		}
	}
	if old == next {
		return nil
	}
	t.changes["f"+key] = next
	return t.adjust(key, old, next)
}

func (t *usageTxn) adjust(key string, old, next usageValue) error {
	// Preserve literal S3 key boundaries, including consecutive slashes.
	for i := -1; i < len(key); i++ {
		if i >= 0 && key[i] != '/' {
			continue
		}
		dir := key[:i+1]
		v, e := t.get("d" + dir)
		if e != nil {
			return e
		}
		task, applied, e := t.boundary(dir)
		if e != nil {
			return e
		}
		if task.Cutoff > 0 {
			if applied {
				v = v.visibleAfter(task.Token)
				v.BoundaryToken = task.Token
			} else {
				if v.FreshToken != task.Token {
					v.FreshToken = task.Token
					v.FreshBytes = 0
					v.FreshCount = 0
				}
				if old.BoundaryToken == task.Token {
					v.FreshBytes -= old.Bytes
					v.FreshCount -= old.Count
				}
				if next.BoundaryToken == task.Token {
					v.FreshBytes += next.Bytes
					v.FreshCount += next.Count
				}
			}
		}
		v.Bytes += next.Bytes - old.Bytes
		v.Count += next.Count - old.Count
		if v.Count < 0 || v.Bytes < 0 || (v.Count == 0 && v.Bytes != 0) {
			return errors.New("inconsistent directory usage")
		}
		if t.totals == nil {
			t.totals = usagePart{}
		}
		t.totals["d"+dir] = v
	}
	return nil
}

func visibleUsage(o ObjectInfo) (usageValue, error) {
	if o.DeleteMarker {
		return usageValue{}, nil
	}
	n, err := o.GetActualSize()
	if err != nil {
		return usageValue{}, err
	}
	if n < 0 {
		return usageValue{}, errors.New("invalid logical size")
	}
	return usageValue{Bytes: n, Count: 1, ObjectTime: o.objectTime()}, nil
}

func (s *usageSystem) refresh(ctx context.Context, bucket string, keys map[string]bool) error {
	return s.refreshBatch(ctx, bucket, keys, nil)
}

func (s *usageSystem) refreshBatch(ctx context.Context, bucket string, keys map[string]bool, ids map[string]string) error {
	for key, prefix := range keys {
		if !prefix {
			continue
		}
		ids = nil
		root := "f" + strings.TrimSuffix(key, "/") + "/"
		if key == "" {
			root = "f"
		}
		marker := root
		for {
			page := make(map[string]bool)
			pin, release, err := s.lock(ctx, "snapshot/"+bucket, true)
			if err != nil {
				return err
			}
			t, err := s.open(pin, bucket)
			truncated := false
			if err == nil && t.manifest.Generation != "" {
				full := errors.New("prefix page full")
				size := 0
				err = t.scanFrom(root, marker, func(k string, _ usageValue) error {
					page[k[1:]] = false
					size += pendingKeySize(k)
					if len(page) == capacityBatchSize || size >= pendingBudget {
						marker = k + "\x00"
						return full
					}
					return nil
				})
				if err == full {
					truncated = true
					err = nil
				}
			}
			release()
			if err != nil {
				return err
			}
			if len(page) == 0 {
				break
			}
			if err = s.refreshKeys(ctx, bucket, page, nil); err != nil {
				return err
			}
			if !truncated {
				break
			}
		}
	}
	if ids == nil && ctx.Value(pendingAckKey{}) != nil {
		ids = map[string]string{}
	}
	return s.refreshKeys(ctx, bucket, keys, ids)
}

func (s *usageSystem) refreshKeys(ctx context.Context, bucket string, keys map[string]bool, ids map[string]string) error {
	ctx, release, err := s.lock(ctx, "publish/"+bucket, false)
	if err != nil {
		return err
	}
	defer release()
	t, err := s.open(ctx, bucket)
	if err != nil {
		return err
	}
	if t.manifest.Generation == "" {
		if s.pending != nil {
			if _, e := s.api.GetBucketInfo(ctx, bucket, BucketOptions{}); e != nil {
				if !isErrBucketNotFound(e) {
					return e
				}
				// Bucket deletion/recreation also holds publish. New registrations
				// have different IDs and cannot be erased by this acknowledgement.
				rows, _ := ctx.Value(pendingAckKey{}).([]pendingEntry)
				batch := s.index.db.NewBatch()
				defer batch.Close()
				return s.fence(ctx, func(c context.Context) error { return s.retirePending(c, batch, rows) })
			}
		}
		// Publish the initial scan before acknowledging this bucket's changes.
		err = s.baseline(ctx, bucket, false)
		if isErrBucketNotFound(err) {
			return nil
		} // The bucket was removed.
		return err
	}
	if ids != nil {
		t.ack, _ = ctx.Value(pendingAckKey{}).([]pendingEntry)
	}
	type result struct {
		key   string
		value usageValue
	}
	values := make([]result, 0, len(keys))
	for k := range keys {
		if k != "" {
			values = append(values, result{key: k})
		}
	}
	// A map loses the ordered pending iterator's locality.
	slices.SortFunc(values, func(a, b result) int { return strings.Compare(a.key, b.key) })
	saved := make(map[string]*completionHint)
	for _, r := range t.ack {
		if r.hint != nil && ids[r.key] == r.id {
			saved[r.key] = r.hint
		}
	}
	started := time.Now()
	memory, disk := 0, 0
	var reads errgroup.Group
	reads.SetLimit(8)
	for i := range values {
		k := values[i].key
		v, ok := s.takeHint(bucket, k, ids[k])
		cached := ok
		if hint := saved[k]; !ok && s.validCompletion(bucket, k, hint) {
			v = usageValue{Count: 1, Bytes: hint.Size, ObjectTime: hint.Stamp}
			ok = true
		}
		if ok {
			// Only a deletion covering this key affects its cutoff.
			task, _, e := t.boundary(k)
			if e != nil {
				return e
			}
			if task.Cutoff == 0 {
				values[i].value = v
				if cached {
					memory++
				} else {
					disk++
				}
				continue
			}
		}
		reads.Go(func() error {
			o, e := s.api.GetObjectInfo(ctx, bucket, k, ObjectOptions{NoAuditLog: true, capacityReadOnly: true})
			var v usageValue
			if e == nil {
				task, applied, err := t.boundary(k)
				if err != nil {
					return err
				}
				v, e = visibleUsage(o)
				if task.Cutoff > 0 && !beforeBoundary(v.ObjectTime, task.Cutoff) {
					v.BoundaryToken = task.Token
				} else if applied {
					// Verify late replacements even when the cleanup cursor already passed.
					v.Pending = true
				}
			} else if isErrObjectNotFound(e) {
				e = nil
			}
			if e != nil {
				return e
			}
			values[i].value = v
			return nil
		})
	}
	if err := reads.Wait(); err != nil {
		return err
	}
	indexed := time.Now()
	for _, item := range values {
		if item.value.Pending {
			if err := t.set(item.key, usageValue{}); err != nil {
				return err
			}
			t.changes["f"+item.key] = item.value
			continue
		}
		if e := t.set(item.key, item.value); e != nil {
			return e
		}
	}
	publishing := time.Now()
	err = t.publish()
	if p := s.pending; p != nil && time.Since(started) >= time.Second {
		now := time.Now()
		if last := p.lastSlow.Load(); now.Unix()-last >= 30 && p.lastSlow.CompareAndSwap(last, now.Unix()) {
			logger.Info("Capacity refresh keys=%d memoryHints=%d diskHints=%d objectReads=%d resolve=%s index=%s publish=%s", len(values), memory, disk, len(values)-memory-disk, indexed.Sub(started), publishing.Sub(indexed), now.Sub(publishing))
		}
	}
	return err
}

func (s *usageSystem) exclusive(ctx context.Context, bucket string) (context.Context, func(), error) {
	ctx, release, err := s.lock(ctx, "publish/"+bucket, false)
	if err != nil {
		return nil, nil, err
	}
	ctx, unlock, err := s.lock(ctx, "gate/"+bucket, false)
	if err != nil {
		release()
		return nil, nil, err
	}
	return ctx, func() { unlock(); release() }, nil
}

func (s *usageSystem) initialize(ctx context.Context, bucket string, empty bool) error {
	ctx, release, err := s.lock(ctx, "publish/"+bucket, false)
	if err != nil {
		return err
	}
	defer release()
	return s.baseline(ctx, bucket, empty)
}

func (s *usageSystem) baseline(ctx context.Context, bucket string, empty bool) error {
	t, err := s.open(ctx, bucket)
	if err != nil {
		return err
	}
	// This marker survives loss of the manifest. Only an explicit bucket
	// creation may reset an initialized bucket without restoring its history.
	marker := t.base + "initialized"
	mark := func() error {
		return s.fence(ctx, func(c context.Context) error {
			return saveConfig(c, s.api, marker, []byte(t.manifest.Generation))
		})
	}
	if !empty {
		err = checkConfig(ctx, s.api, marker)
		if err != nil && !errors.Is(err, errConfigNotFound) {
			return err
		}
		if t.manifest.Generation != "" {
			if s.pending != nil && s.pending.cold && ctx.Value(capacityTermKey{}) != nil {
				// No ancestry proof. Old local rows and legacy shared history may
				// both predate the last writer. Keep the durable deletion plan.
				b, e := s.index.bucket(bucket)
				if e != nil {
					return e
				}
				b.Lock()
				head := t.manifest.LocalHead
				t.transferTerm = s.pending.previous
				e = t.recoverLocal(b, head)
				b.Unlock()
				if e != nil {
					return e
				}
				t.local = b
			} else if e := t.ensure(); e != nil {
				return e
			}
			if t.rebuilt {
				if e := t.publish(); e != nil {
					return e
				}
			}
			if err != nil {
				// Upgrade an older bucket or finish an interrupted bootstrap.
				return mark()
			}
			return nil
		}
		if err == nil {
			// A delayed WAL entry may refer to a bucket already removed.
			if _, e := s.api.GetBucketInfo(ctx, bucket, BucketOptions{}); e != nil {
				return e
			}
			return errCapacityCorrupt
		}
		// The publish lock keeps WAL replay behind initial enumeration.
		// Concurrent writes remain logged and reconcile any listing races.
		err = s.walk(ctx, bucket, "", func(o ObjectInfo) error {
			v, e := visibleUsage(o)
			if e != nil {
				return e
			}
			if e = t.set(o.Name, v); e != nil {
				return e
			}
			if len(t.changes)+len(t.totals) >= 4096 {
				return t.stageRows(true)
			}
			return nil
		})
		if err != nil {
			return err
		}
	} else {
		t.original = ""
		t.manifest = usageManifest{Index: &capacityHistory{}}
	}
	if err = t.publish(); err != nil {
		return err
	}
	return mark()
}
