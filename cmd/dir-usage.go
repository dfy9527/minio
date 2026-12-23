package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const usageWAL = "dir-usage/v1/wal/"

var activeUsage atomic.Pointer[usageSystem]
var enableUsage atomic.Bool

type usageSystem struct {
	api         ObjectLayer
	deleteReady chan deleteTicket
	requests    chan usageRequest
	stopped     chan struct{}
	wake        chan struct{}
	planMu      sync.Mutex
	plans       map[string][]string
	index       capacityIndex
	leader      atomic.Pointer[capacityOwner]
}
type usageRequest struct {
	record usageRecord
	ready  chan usageLease
	done   chan struct{}
}
type usageLease struct {
	ctx context.Context
	err error
}
type usageRecord struct {
	Bucket string
	Keys   []string
	Prefix bool
}

func newUsageSystem(api ObjectLayer) *usageSystem {
	return &usageSystem{api: api, stopped: make(chan struct{}), deleteReady: make(chan deleteTicket, 256), requests: make(chan usageRequest, 1024), wake: make(chan struct{}, 1)}
}
func (s *usageSystem) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}
func (s *usageSystem) lock(ctx context.Context, name string, shared bool) (context.Context, func(), error) {
	l := s.api.NewNSLock(minioMetaBucket, "dir-usage/v1/locks/"+name)
	if shared {
		c, e := l.GetRLock(ctx, globalOperationTimeout)
		if e != nil {
			return ctx, nil, e
		}
		return c.Context(), func() { l.RUnlock(c) }, nil
	}
	c, e := l.GetLock(ctx, globalOperationTimeout)
	if e != nil {
		return ctx, nil, e
	}
	return c.Context(), func() { l.Unlock(c) }, nil
}

// The caller holds the returned lease until the underlying mutation finishes,
// including ambiguous failures. WAL records are invalidations, not deltas.
func beginUsage(ctx context.Context, bucket string, prefix bool, keys ...string) (context.Context, func(), error) {
	s := activeUsage.Load()
	if s == nil || isMinioMetaBucketName(bucket) || len(keys) == 0 {
		return ctx, func() {}, nil
	}
	ctx, release, err := s.lock(ctx, "gate/"+bucket, true)
	if err != nil {
		return ctx, nil, err
	}
	r := usageRequest{record: usageRecord{Bucket: bucket, Prefix: prefix, Keys: make([]string, len(keys))}, ready: make(chan usageLease, 1), done: make(chan struct{})}
	for i, k := range keys {
		r.record.Keys[i] = decodeDirObject(k)
	}
	if token, _ := ctx.Value(cleanupContextKey{}).(string); token != "" {
		if err = s.checkScope(ctx, bucket, r.record.Keys, prefix, token); err != nil {
			release()
			return ctx, nil, err
		}
		return ctx, release, nil
	}
	finish := func() { close(r.done); release() }
	select {
	case s.requests <- r:
	case <-s.stopped:
		release()
		return ctx, nil, context.Canceled
	case <-ctx.Done():
		release()
		return ctx, nil, ctx.Err()
	}
	select {
	case <-s.stopped:
		err = context.Canceled
	case lease := <-r.ready:
		err = lease.err
		if err == nil {
			// Stop the underlying mutation if either lock loses quorum.
			op, cancel := context.WithCancel(ctx)
			stop := context.AfterFunc(lease.ctx, cancel)
			if lease.ctx.Err() == nil && op.Err() == nil {
				return context.WithValue(op, usageWriteKey{}, true), func() { stop(); cancel(); finish() }, nil
			}
			stop()
			cancel()
			err = context.Canceled
		}
	case <-ctx.Done():
		err = ctx.Err()
	}
	finish()
	return ctx, nil, err
}

func (s *usageSystem) walk(ctx context.Context, bucket, prefix string, fn func(ObjectInfo) error) error {
	return s.walkFrom(ctx, bucket, prefix, "", fn)
}
func (s *usageSystem) walkFrom(ctx context.Context, bucket, prefix, marker string, fn func(ObjectInfo) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch := make(chan itemOrErr[ObjectInfo], 64)
	if err := s.api.Walk(ctx, bucket, prefix, ch, WalkOptions{LatestOnly: true, AskDisks: "strict", Marker: marker}); err != nil {
		return err
	}
	for r := range ch {
		if r.Err != nil {
			return r.Err
		}
		if !r.Item.DeleteMarker {
			if err := fn(r.Item); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func (s *usageSystem) run(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := s.drain(ctx)
		if err != nil {
			scannerLogIf(ctx, err)
		}
		if n > 0 && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
		case <-s.wake:
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (s *usageSystem) drain(ctx context.Context) (int, error) {
	var names []string
	limit := errors.New("batch full")
	err := s.walk(ctx, minioMetaBucket, usageWAL, func(o ObjectInfo) error {
		if strings.HasPrefix(o.Name, usageWAL) {
			names = append(names, o.Name)
		}
		if len(names) >= 1000 {
			return limit
		}
		return nil
	})
	if err != nil && err != limit {
		return 0, err
	}
	groups := make(map[string]map[string]bool)
	ready := make(map[string]map[string]bool)
	var failed error
	// Bound the batch by distinct invalidations, not repeated overwrites.
	count, rawCount := 0, 0
	for _, name := range names {
		id := strings.TrimPrefix(name, usageWAL)
		_, release, e := s.lock(ctx, "batch/"+id, true)
		if e != nil {
			failed = e
			continue
		}
		release()
		data, e := readConfig(ctx, s.api, name)
		if errors.Is(e, errConfigNotFound) {
			continue
		}
		var records []usageRecord
		if e == nil {
			e = json.Unmarshal(data, &records)
		}
		if e != nil {
			failed = e
			continue
		}
		buckets := map[string]bool{}
		for _, r := range records {
			buckets[r.Bucket] = true
			rawCount += len(r.Keys)
			keys := groups[r.Bucket]
			if keys == nil {
				keys = make(map[string]bool)
				groups[r.Bucket] = keys
			}
			before := len(keys)
			for _, key := range r.Keys {
				keys[key] = keys[key] || r.Prefix
			}
			count += len(keys) - before
		}
		ready[name] = buckets
		// Keep segments whole, but bound the work even when one key is very hot.
		if count >= capacityBatchSize || rawCount >= 4*capacityBatchSize {
			break
		}
	}
	for bucket, keys := range groups {
		if err = s.refresh(ctx, bucket, keys); err != nil {
			failed = err
			for name, buckets := range ready {
				if buckets[bucket] {
					delete(ready, name)
				}
			}
		}
	}
	if len(ready) > 0 {
		if e := s.fence(ctx, func(c context.Context) error {
			for name := range ready {
				if e := deleteConfig(c, s.api, name); e != nil && !errors.Is(e, errConfigNotFound) {
					return e
				}
			}
			return nil
		}); e != nil {
			return 0, e
		}
	}
	return len(ready), failed
}
