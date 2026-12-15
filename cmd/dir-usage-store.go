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
	Generation string
	UpdatedAt  time.Time
	Parts      map[string]string
}
type usageValue struct {
	Bytes int64 `json:"bytes"`
	Count int64 `json:"count"`
}
type usagePart map[string]usageValue
type usageTxn struct {
	sys      *usageSystem
	ctx      context.Context
	base     string
	manifest usageManifest
	loaded   map[string]usagePart
	changed  map[string]bool
	readOnly bool
}

func (s *usageSystem) open(ctx context.Context, bucket string) (*usageTxn, error) {
	t := &usageTxn{sys: s, ctx: ctx, base: bucketMetaPrefix + "/" + bucket + "/.dir-usage-v1/", loaded: map[string]usagePart{}, changed: map[string]bool{}}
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
	if old == next {
		return nil
	}
	if next.Count == 0 {
		delete(files, key)
	} else {
		files[key] = next
	}
	t.changed[id] = true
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
	if len(t.changed) == 0 && t.manifest.Generation != "" {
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
	if err = saveConfig(t.ctx, t.sys.api, t.base+"manifest", data); err != nil {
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
	return usageValue{n, 1}, nil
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
			o, e := s.api.GetObjectInfo(ctx, bucket, k, ObjectOptions{NoAuditLog: true})
			var v usageValue
			if e == nil {
				v, e = visibleUsage(o)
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
	// Start with an empty view. Keep the old paths solely for cleanup
	// after the replacement manifest has been published successfully.
	old := t.manifest.Parts
	t.manifest = usageManifest{Parts: make(map[string]string)}
	if !empty {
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
	}
	for id, path := range old {
		t.changed[id] = true
		t.manifest.Parts[id] = path
	}
	return t.publish()
}

// Nodes whose boot times precede the same successful completion share a run.
func (s *usageSystem) initializeAll(ctx context.Context) {
	for ctx.Err() == nil {
		err := s.rebuild(ctx, globalBootTime)
		if err == nil {
			return
		}
		scannerLogIf(ctx, err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func (s *usageSystem) rebuild(ctx context.Context, boot time.Time) error {
	ctx, release, err := s.lock(ctx, "initialize", false)
	if err != nil {
		return err
	}
	defer release()
	const marker = "dir-usage/v1/initialized"
	data, err := readConfig(ctx, s.api, marker)
	if err == nil {
		var completed time.Time
		if json.Unmarshal(data, &completed) == nil && !completed.Before(boot) {
			return nil
		}
	} else if !errors.Is(err, errConfigNotFound) {
		return err
	}
	buckets, err := s.api.ListBuckets(ctx, BucketOptions{})
	if err != nil {
		return err
	}
	for _, b := range buckets {
		if err = s.initialize(ctx, b.Name, false); err != nil && !isErrBucketNotFound(err) {
			return err
		}
	}
	data, err = json.Marshal(UTCNow())
	if err != nil {
		return err
	}
	return saveConfig(ctx, s.api, marker, data)
}
