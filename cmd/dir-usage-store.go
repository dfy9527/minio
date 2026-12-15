package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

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
	bucket   string
	spill    *usageSpill
}

func (s *usageSystem) open(ctx context.Context, bucket string) (*usageTxn, error) {
	t := &usageTxn{bucket: bucket, sys: s, ctx: ctx, base: bucketMetaPrefix + "/" + bucket + "/.dir-usage-v1/", loaded: map[string]usagePart{}, changed: map[string]bool{}}
	data, _, err := readConfigWithMetadata(ctx, s.api, t.base+"manifest", ObjectOptions{NoLock: true})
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
		data, _, err := readConfigWithMetadata(t.ctx, t.sys.api, t.base+path, ObjectOptions{NoLock: true})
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
	// The writer lock serializes staging. Do not hold the reader barrier
	// while fetching object metadata, writing shards or retiring old files.
	if t.spill != nil {
		writes.SetLimit(2)
	}
	committed := false
	defer func() {
		if !committed {
			t.sys.cleaned.Delete(t.bucket)
		}
	}()
	for id := range t.changed {
		if path := t.manifest.Parts[id]; path != "" {
			obsolete = append(obsolete, path)
		}
		if len(t.loaded[id]) == 0 && !t.spill.has(id) {
			delete(t.manifest.Parts, id)
			continue
		}
		path := id + "-" + gen
		writes.Go(func() error {
			part, err := t.spill.reduce(id, t.loaded[id])
			if err != nil {
				return err
			}
			data, err := json.Marshal(part)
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
	c, unlock, err := t.sys.lock(t.ctx, "view/"+t.bucket, false)
	if err != nil {
		return err
	}
	err = saveConfig(c, t.sys.api, t.base+"manifest", data)
	unlock()
	if err != nil {
		return err
	}
	committed = true
	for _, path := range obsolete {
		writes.Go(func() error {
			if e := deleteConfig(t.ctx, t.sys.api, t.base+path); e != nil && !errors.Is(e, errConfigNotFound) {
				t.sys.cleaned.Delete(t.bucket)
				scannerLogIf(t.ctx, e)
			}
			return nil
		})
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
	t.sweep()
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
		err   error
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
			values[i].err = e
			values[i].value = v
			return nil
		})
	}
	if err := reads.Wait(); err != nil {
		return err
	}
	var failed error
	for _, item := range values {
		if item.err != nil {
			failed = item.err
			continue
		}
		if e := t.set(item.key, item.value); e != nil {
			return e
		}
	}
	if err := t.publish(); err != nil {
		return err
	}
	return failed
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
	t.sweep()
	old := t.manifest.Parts
	t.manifest = usageManifest{Parts: make(map[string]string)}
	if !empty {
		defer func() {
			if t.spill != nil {
				t.spill.close()
			}
		}()
		bytes := 0
		err = s.walk(ctx, bucket, "", func(o ObjectInfo) error {
			v, e := visibleUsage(o)
			if e != nil {
				return e
			}
			if e = t.set(o.Name, v); e != nil {
				return e
			}
			bytes += len(o.Name) + 96
			for i := range o.Name {
				if o.Name[i] == '/' {
					bytes += i + 96
				}
			}
			if bytes >= 8<<20 {
				bytes = 0
				return t.flush()
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	if t.spill != nil {
		if e := t.flush(); e != nil {
			return e
		}
	}
	for id, path := range old {
		t.changed[id] = true
		t.manifest.Parts[id] = path
	}
	return t.publish()
}

const usageInitMarker = "dir-usage/v1/initialized"

// Concurrent starters observe the same marker before competing for the lock.
// An explicit ID also deduplicates non-overlapping rolling restarts.
func (s *usageSystem) initMarker(ctx context.Context) (string, error) {
	data, err := readConfig(ctx, s.api, usageInitMarker)
	if errors.Is(err, errConfigNotFound) {
		return "", nil
	}
	return string(data), err
}

func (s *usageSystem) initializeAll(ctx context.Context) {
	var observed string
	var sampled bool
	id := os.Getenv("MINIO_DIR_USAGE_INIT_ID")
	for ctx.Err() == nil {
		var err error
		if !sampled {
			observed, err = s.initMarker(ctx)
			sampled = err == nil
		}
		if err == nil {
			err = s.rebuild(ctx, observed, id)
		}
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

func (s *usageSystem) rebuild(ctx context.Context, observed, id string) error {
	ctx, release, err := s.lock(ctx, "initialize", false)
	if err != nil {
		return err
	}
	defer release()
	current, err := s.initMarker(ctx)
	if err != nil {
		return err
	}
	if current != observed || (id != "" && current == "id:"+id) {
		return nil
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
	marker := "run:" + mustGetUUID()
	if id != "" {
		marker = "id:" + id
	}
	return saveConfig(ctx, s.api, usageInitMarker, []byte(marker))
}

// Reduce sorted Walk contributions in bounded runs. There is exactly one
// visible object per key. Directory contributions are additive across runs.
// Temporary state is local to the rebuilding node and never published.
type usageSpan struct{ off, n int64 }
type usageSpill struct {
	file  *os.File
	spans map[string][]usageSpan
	pos   int64
}

func (t *usageTxn) flush() error {
	if t.spill == nil {
		f, err := os.CreateTemp("", "minio-dir-usage-*")
		if err != nil {
			return err
		}
		t.spill = &usageSpill{file: f, spans: make(map[string][]usageSpan)}
	}
	sp := t.spill
	for id, part := range t.loaded {
		data, err := json.Marshal(part)
		if err != nil {
			return err
		}
		n, err := sp.file.Write(data)
		if err != nil {
			return err
		}
		sp.spans[id] = append(sp.spans[id], usageSpan{sp.pos, int64(n)})
		sp.pos += int64(n)
	}
	clear(t.loaded)
	return nil
}
func (sp *usageSpill) close() {
	sp.file.Close()
	os.Remove(sp.file.Name())
}
func (sp *usageSpill) has(id string) bool { return sp != nil && len(sp.spans[id]) != 0 }
func (sp *usageSpill) reduce(id string, current usagePart) (usagePart, error) {
	if !sp.has(id) {
		return current, nil
	}
	part := usagePart{}
	for _, span := range sp.spans[id] {
		var run usagePart
		if err := json.NewDecoder(io.NewSectionReader(sp.file, span.off, span.n)).Decode(&run); err != nil {
			return nil, err
		}
		for key, v := range run {
			if id[0] == 'd' {
				prev := part[key]
				v.Bytes += prev.Bytes
				v.Count += prev.Count
			}
			part[key] = v
		}
	}
	return part, nil
}

// Called with the bucket writer lock held. Collect only generated shards,
// never WAL or user objects. Retry after failed publication or restart.
func (t *usageTxn) sweep() {
	if _, ok := t.sys.cleaned.Load(t.bucket); ok {
		return
	}
	live := make(map[string]bool, len(t.manifest.Parts))
	for _, p := range t.manifest.Parts {
		live[p] = true
	}
	var stale []string
	err := t.sys.walk(t.ctx, minioMetaBucket, t.base, func(o ObjectInfo) error {
		p := strings.TrimPrefix(o.Name, t.base)
		if !live[p] && len(p) == 42 && (strings.HasPrefix(p, "f-") || strings.HasPrefix(p, "d-")) && p[5] == '-' && !strings.Contains(p, "/") {
			stale = append(stale, o.Name)
		}
		return nil
	})
	if err != nil {
		scannerLogIf(t.ctx, err)
		return
	}
	if len(stale) > 0 {
		_, unlock, e := t.sys.lock(t.ctx, "view/"+t.bucket, false)
		if e != nil {
			return
		}
		unlock()
	}
	for _, path := range stale {
		if e := deleteConfig(t.ctx, t.sys.api, path); e != nil && !errors.Is(e, errConfigNotFound) {
			scannerLogIf(t.ctx, e)
			return
		}
	}
	t.sys.cleaned.Store(t.bucket, true)
}
