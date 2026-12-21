package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/cespare/xxhash/v2"
	"golang.org/x/sync/errgroup"
)

// Only the manifest is overwritten. A reader pins it with the publish lock.
// A WAL segment is acknowledged only after all its snapshots are durable.
type usageManifest struct {
	HighWater   int64 `json:",omitempty"`
	Generation  string
	UpdatedAt   time.Time
	Parts       map[string]string
	DeleteTasks map[string]capTask `json:",omitempty"`
}
type usageValue struct {
	FreshAt    int64 `json:"freshAt,omitempty"`
	FreshBytes int64 `json:"freshBytes,omitempty"`
	FreshCount int64 `json:"freshCount,omitempty"`
	Boundary   int64 `json:"boundary,omitempty"`
	Bytes      int64 `json:"bytes"`
	Count      int64 `json:"count"`
}

// While a root awaits its batch, raw counters include both sides of the
// boundary. Keep a subtotal for writes that must survive the deduction.
func (v usageValue) visibleAfter(cutoff int64) usageValue {
	if v.Boundary == cutoff {
		return v
	}
	if v.FreshAt == cutoff {
		return usageValue{Bytes: v.FreshBytes, Count: v.FreshCount, Boundary: cutoff}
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
	loaded          map[string]usagePart
	changed         map[string]bool
	metadataChanged bool
	reopen          bool
	readOnly        bool
}

func (s *usageSystem) open(ctx context.Context, bucket string) (*usageTxn, error) {
	t := &usageTxn{bucket: bucket, sys: s, ctx: ctx, base: bucketMetaPrefix + "/" + bucket + "/.dir-usage-v1/", loaded: map[string]usagePart{}, changed: map[string]bool{}}
	data, err := readConfig(ctx, s.api, t.base+"manifest")
	if errors.Is(err, errConfigNotFound) {
		t.manifest.Parts = map[string]string{}
		return t, nil
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(data, &t.manifest); err != nil {
		return nil, err
	}
	if t.manifest.Generation == "" || t.manifest.Parts == nil {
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
func usageShard(kind, key string) string {
	return fmt.Sprintf("%s-%03x", kind, xxhash.Sum64String(key)%1024)
}
func (t *usageTxn) part(id string) (usagePart, error) {
	if m := t.loaded[id]; m != nil {
		return m, nil
	}
	m := usagePart{}
	if path := t.manifest.Parts[id]; path != "" {
		if t.readOnly {
			t.sys.cacheMu.Lock()
			cached := t.sys.cache[t.base+path]
			t.sys.cacheMu.Unlock()
			if cached != nil {
				t.loaded[id] = cached
				return cached, nil
			}
		}
		data, err := readConfig(t.ctx, t.sys.api, t.base+path)
		if err != nil {
			return nil, err
		}
		if err = json.Unmarshal(data, &m); err != nil {
			return nil, err
		}
		if m == nil {
			return nil, errors.New("invalid directory usage shard")
		}
		if t.readOnly && len(m) <= 65536 {
			t.sys.cacheMu.Lock()
			if len(t.sys.cache) >= 1024 || t.sys.cacheEntries+len(m) > 65536 {
				clear(t.sys.cache)
				t.sys.cacheEntries = 0
			}
			if _, ok := t.sys.cache[t.base+path]; !ok {
				t.sys.cache[t.base+path] = m
				t.sys.cacheEntries += len(m)
			}
			t.sys.cacheMu.Unlock()
		}
	}
	t.loaded[id] = m
	return m, nil
}

func (t *usageTxn) set(key string, next usageValue) error {
	id := usageShard("f", key)
	files, err := t.part(id)
	if err != nil {
		return err
	}
	old := files[key]
	cutoff, applied, e := t.boundary(key)
	if e != nil {
		return e
	}
	if applied {
		if old.Boundary != cutoff {
			old = usageValue{}
		}
		if next.Count != 0 {
			next.Boundary = cutoff
		}
	}
	if old == next {
		return nil
	}
	if next.Count == 0 {
		delete(files, key)
	} else {
		files[key] = next
	}
	t.changed[id] = true
	return t.adjust(key, old, next)
}

func (t *usageTxn) adjust(key string, old, next usageValue) error {
	// Preserve literal S3 key boundaries, including consecutive slashes.
	for i := -1; i < len(key); i++ {
		if i >= 0 && key[i] != '/' {
			continue
		}
		dir := key[:i+1]
		shard := usageShard("d", dir)
		dirs, e := t.part(shard)
		if e != nil {
			return e
		}
		v := dirs[dir]
		cutoff, applied, e := t.boundary(dir)
		if e != nil {
			return e
		}
		if cutoff > 0 {
			if applied {
				v = v.visibleAfter(cutoff)
				v.Boundary = cutoff
			} else {
				if v.FreshAt != cutoff {
					v.FreshAt = cutoff
					v.FreshBytes = 0
					v.FreshCount = 0
				}
				if old.Boundary == cutoff {
					v.FreshBytes -= old.Bytes
					v.FreshCount -= old.Count
				}
				if next.Boundary == cutoff {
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
		if v.Count == 0 {
			delete(dirs, dir)
		} else {
			dirs[dir] = v
		}
		t.changed[shard] = true
	}
	return nil
}

func (t *usageTxn) publish() error {
	if len(t.changed) == 0 && !t.metadataChanged && t.manifest.Generation != "" {
		return nil
	}
	gen := mustGetUUID()
	var obsolete []string
	var writes errgroup.Group
	writes.SetLimit(8)
	for id := range t.changed {
		if path := t.manifest.Parts[id]; path != "" {
			obsolete = append(obsolete, path)
		}
		if len(t.loaded[id]) == 0 {
			delete(t.manifest.Parts, id)
			continue
		}
		path := id + "-" + gen
		writes.Go(func() error {
			data, err := json.Marshal(t.loaded[id])
			if err != nil {
				return err
			}
			return saveConfig(t.ctx, t.sys.api, t.base+path, data)
		})
		t.manifest.Parts[id] = path
	}
	if err := writes.Wait(); err != nil {
		return err
	}
	t.manifest.Generation = gen
	t.manifest.UpdatedAt = UTCNow()
	data, err := json.Marshal(t.manifest)
	if err != nil {
		return err
	}
	// Writers serialize on publish. Readers pin only the committed snapshot,
	// so building shards never blocks capacity queries.
	if t.reopen {
		gated, unlock, e := t.sys.lock(t.ctx, "gate/"+t.bucket, false)
		if e != nil {
			return e
		}
		defer unlock()
		t.ctx = gated
	}
	locked, release, err := t.sys.lock(t.ctx, "snapshot/"+t.bucket, false)
	if err != nil {
		return err
	}
	err = saveConfig(locked, t.sys.api, t.base+"manifest", data)
	release()
	if err != nil {
		return err
	}
	for _, path := range obsolete {
		writes.Go(func() error { scannerLogIf(t.ctx, deleteConfig(t.ctx, t.sys.api, t.base+path)); return nil })
	}
	return writes.Wait()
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
	return usageValue{Bytes: n, Count: 1}, nil
}
func (s *usageSystem) refresh(ctx context.Context, bucket string, records []usageRecord) error {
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
		return nil
	} // No baseline for historical buckets.
	keys := map[string]bool{}
	for _, r := range records {
		for _, k := range r.Keys {
			keys[k] = true
			if !r.Prefix {
				continue
			}
			prefix := strings.TrimSuffix(k, "/") + "/"
			for id := range t.manifest.Parts {
				if !strings.HasPrefix(id, "f-") {
					continue
				}
				files, e := t.part(id)
				if e != nil {
					return e
				}
				for name := range files {
					if strings.HasPrefix(name, prefix) {
						keys[name] = true
					}
				}
			}
		}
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
	var reads errgroup.Group
	reads.SetLimit(8)
	for i := range values {
		reads.Go(func() error {
			k := values[i].key
			o, e := s.api.GetObjectInfo(ctx, bucket, k, ObjectOptions{NoAuditLog: true, capacityReadOnly: true})
			var v usageValue
			if e == nil {
				cutoff, applied, err := t.boundary(k)
				if err != nil {
					return err
				}
				fresh := cutoff > 0 && !o.beforeCleanup(cutoff)
				if !applied || fresh {
					v, e = visibleUsage(o)
					if fresh {
						v.Boundary = cutoff
					}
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
	for _, item := range values {
		if e := t.set(item.key, item.value); e != nil {
			return e
		}
	}
	return t.publish()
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
	ctx, release, err := s.exclusive(ctx, bucket)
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
	if !empty {
		if t.manifest.Generation != "" {
			return nil
		}
		err = s.walk(ctx, bucket, "", func(o ObjectInfo) error {
			v, e := visibleUsage(o)
			if e != nil {
				return e
			}
			return t.set(o.Name, v)
		})
		if err != nil {
			return err
		}
	} else {
		for id := range t.manifest.Parts {
			t.changed[id] = true
		}
		t.manifest.Generation = ""
	}
	return t.publish()
}

func (s *usageSystem) initializeAll(ctx context.Context) {
	buckets, err := s.api.ListBuckets(ctx, BucketOptions{})
	if err != nil {
		scannerLogIf(ctx, err)
		return
	}
	for _, b := range buckets {
		if ctx.Err() != nil {
			return
		}
		scannerLogIf(ctx, s.initialize(ctx, b.Name, false))
	}
}
