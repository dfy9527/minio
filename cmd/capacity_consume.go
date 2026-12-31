package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

// A hint is useful only on a single server: every later mutation then passes
// through the same map before changing the object. Losing the map is safe.
type usageHint struct {
	id    string
	term  *capacityOwner
	value usageValue
}
type hintKey struct{ bucket, key string }
type usageHints struct {
	sync.Mutex
	items map[hintKey]usageHint
	completionCache
}

func (s *usageSystem) invalidateHints(bucket string, keys []string, prefix bool, id string) {
	if globalIsDistErasure {
		return
	}
	h := &s.hints
	h.Lock()
	defer h.Unlock()
	if prefix {
		clear(h.items)
		h.epoch++
		clear(h.dirty)
		return
	}
	for _, key := range keys {
		delete(h.items, hintKey{bucket, key})
		if h.versions != nil {
			h.versions[hintSlot(bucket, key)]++
		}
	}
	if len(keys) == 1 && id != "" {
		if h.items == nil {
			h.items = make(map[hintKey]usageHint)
		}
		// A miss is resolved from object metadata. Evict just one hint,
		// not every in-flight upload when the cache reaches its bound.
		if len(h.items) >= 4*capacityBatchSize {
			for k := range h.items {
				delete(h.items, k)
				break
			}
		}
		h.items[hintKey{bucket, strings.Clone(keys[0])}] = usageHint{id: id, term: s.leader.Load()}
	}
}

func rememberUsage(ctx context.Context, o ObjectInfo) {
	if globalIsDistErasure || o.capacityCommit == "" || o.VersionID != "" || !o.IsLatest || ctx.Err() != nil || len(globalEndpoints) > 1 {
		return
	}
	s := activeUsage.Load()
	if s == nil {
		return
	}
	id := usageSegmentID(ctx)
	if id == "" {
		return
	}
	v, err := visibleUsage(o)
	if err != nil {
		return
	}
	h := &s.hints
	h.Lock()
	defer h.Unlock()
	k := hintKey{o.Bucket, o.Name}
	r := h.items[k]
	if r.id == id {
		r.value = v
		h.items[k] = r
		if s.pending != nil && r.term != nil && r.term == s.leader.Load() && v.Count == 1 && v.ObjectTime > 0 {
			h.enqueue(k, r)
		}
	}
}

func (s *usageSystem) takeHint(bucket, key, id string) (usageValue, bool) {
	if id == "" || globalIsDistErasure {
		return usageValue{}, false
	}
	h := &s.hints
	h.Lock()
	defer h.Unlock()
	k := hintKey{bucket, key}
	r := h.items[k]
	if r.id != id {
		return usageValue{}, false
	}
	delete(h.items, k)
	return r.value, r.value.Count == 1 && r.term == s.leader.Load()
}

type usageSegment struct {
	name    string
	records []usageRecord
	err     error
}

func (s *usageSystem) readSegment(ctx context.Context, name string) ([]usageRecord, error) {
	ok, err := s.segmentDone(ctx, strings.TrimPrefix(name, usageWAL))
	if !ok || err != nil {
		return nil, err
	}
	data, err := readConfig(ctx, s.api, name)
	if errors.Is(err, errConfigNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var records []usageRecord
	if err = json.Unmarshal(data, &records); err != nil {
		return nil, err
	}
	if len(records) == 0 {
		return nil, errCapacityCorrupt
	}
	return records, nil
}

// Notifications are hints. A periodic durable sweep also handles remote
// writers, dropped notifications, lease changes and process crashes.
func (s *usageSystem) consumeReady(ctx context.Context) (int, error) {
	if s.walMarker != "" || !time.Now().Before(s.walSweep) {
		n, e := s.drain(ctx)
		if s.walMarker == "" {
			interval := 2 * time.Second
			if globalIsDistErasure || e != nil {
				interval = 250 * time.Millisecond
			}
			s.walSweep = time.Now().Add(interval)
		}
		return n, e
	}
	names := make([]string, 0, min(len(s.walReady), capacityBatchSize))
	for len(names) < cap(names) {
		names = append(names, <-s.walReady)
	}
	return s.consumeSegments(ctx, names, false, false)
}

// A marker is only a fairness cursor. Wrap around even on failure; the
// existence of the immutable segment is the only durable pending state.
func (s *usageSystem) drain(ctx context.Context) (int, error) {
	var names []string
	full := errors.New("capacity page full")
	err := s.walkFrom(ctx, minioMetaBucket, usageWAL, s.walMarker, func(o ObjectInfo) error {
		if strings.HasPrefix(o.Name, usageWAL) {
			names = append(names, o.Name)
		}
		if len(names) == 1000 {
			return full
		}
		return nil
	})
	if err != nil && err != full {
		return 0, err
	}
	s.walMarker = ""
	return s.consumeSegments(ctx, names, err == full, true)
}

func (s *usageSystem) consumeSegments(ctx context.Context, names []string, full, listed bool) (int, error) {
	type group struct {
		keys map[string]bool
		ids  map[string]string
		err  error
	}
	groups := map[string]*group{}
	var ready []usageSegment
	var failed error
	count, raw := 0, 0
	// Bound read-ahead even when each segment is a full multi-delete.
	for len(names) > 0 {
		page := make([]usageSegment, min(8, len(names)))
		var reads sync.WaitGroup
		for i := range page {
			reads.Add(1)
			go func() {
				defer reads.Done()
				p := &page[i]
				p.name = names[i]
				p.records, p.err = s.readSegment(ctx, p.name)
			}()
		}
		reads.Wait()
		names = names[len(page):]
		for _, p := range page {
			if p.err != nil {
				failed = p.err
				continue
			}
			if len(p.records) == 0 {
				continue
			}
			for _, r := range p.records {
				g := groups[r.Bucket]
				if g == nil {
					g = &group{keys: map[string]bool{}, ids: map[string]string{}}
					groups[r.Bucket] = g
				}
				raw += len(r.Keys)
				before := len(g.keys)
				for _, k := range r.Keys {
					if !globalIsDistErasure {
						if _, dup := g.keys[k]; dup || r.Prefix {
							delete(g.ids, k)
						} else {
							g.ids[k] = strings.TrimPrefix(p.name, usageWAL)
						}
					}
					g.keys[k] = g.keys[k] || r.Prefix
				}
				count += len(g.keys) - before
			}
			ready = append(ready, p)
		}
		if (len(names) > 0 && (count >= capacityBatchSize || raw >= 4*capacityBatchSize)) || (len(names) == 0 && full) {
			if listed {
				s.walMarker = page[len(page)-1].name
			} else {
				s.walSweep = time.Time{}
			}
			break
		}
	}
	var jobs errgroup.Group
	jobs.SetLimit(4)
	for bucket, g := range groups {
		jobs.Go(func() error { g.err = s.refreshBatch(ctx, bucket, g.keys, g.ids); return g.err })
	}
	if e := jobs.Wait(); e != nil {
		failed = e
	}
	var ack []ObjectToDelete
next:
	for _, p := range ready {
		for _, r := range p.records {
			if groups[r.Bucket].err != nil {
				continue next
			}
		}
		ack = append(ack, ObjectToDelete{ObjectV: ObjectV{ObjectName: p.name}})
	}
	if len(ack) > 0 {
		if e := s.fence(ctx, func(c context.Context) error {
			_, errs := s.api.DeleteObjects(c, minioMetaBucket, ack, ObjectOptions{NoAuditLog: true})
			if len(errs) != len(ack) {
				return errCapacityCorrupt
			}
			for _, e := range errs {
				if e != nil && !isErrObjectNotFound(e) {
					return e
				}
			}
			return nil
		}); e != nil {
			return 0, e
		}
	}
	return len(ack), failed
}

func (s *usageSystem) segmentDone(ctx context.Context, id string) (bool, error) {
	// Try a single distributed quorum round. A failed probe never authorizes
	// reading or acknowledging the segment; the next pass will retry it.
	l := s.api.NewNSLock(minioMetaBucket, "dir-usage/v1/locks/batch/"+id)
	budget := 5 * time.Millisecond
	if globalIsDistErasure {
		budget = time.Second
	}
	probe := newDynamicTimeoutWithOpts(dynamicTimeoutOpts{timeout: budget, minimum: budget, retryInterval: -1})
	c, err := l.GetRLock(ctx, probe)
	if err != nil {
		if errors.Is(err, OperationTimedOut{}) {
			return false, ctx.Err()
		}
		return false, err
	}
	l.RUnlock(c)
	return true, nil
}
