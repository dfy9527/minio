package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"golang.org/x/sync/errgroup"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const usageWAL = "dir-usage/v1/wal/"

var activeUsage atomic.Pointer[usageSystem]
var enableUsage atomic.Bool

type usageSystem struct {
	api      ObjectLayer
	requests chan usageRequest
	local    chan usageSegment
	// Cache immutable directory shards by unique object path. Never share
	// mutable file maps between a publisher and an API reader.
	cacheMu      sync.Mutex
	cache        map[string]usagePart
	cacheEntries int
	// Only the active consumer advances this cursor. Replays are idempotent.
	cursor  string
	cleaned sync.Map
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
	return &usageSystem{api: api, requests: make(chan usageRequest, 1024), local: make(chan usageSegment, 256), cache: make(map[string]usagePart)}
}

type usageSegment struct {
	name    string
	records []usageRecord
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
	finish := func() { close(r.done); release() }
	select {
	case s.requests <- r:
	case <-ctx.Done():
		release()
		return ctx, nil, ctx.Err()
	}
	select {
	case lease := <-r.ready:
		err = lease.err
		if err == nil {
			// Stop the underlying mutation if either lock loses quorum.
			op, cancel := context.WithCancel(ctx)
			stop := context.AfterFunc(lease.ctx, cancel)
			if lease.ctx.Err() == nil && op.Err() == nil {
				return op, func() { stop(); cancel(); finish() }, nil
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

// Each immutable segment has a unique lock. A recovering consumer must pass
// this barrier before reading the keys. No shared append pointer is required.
func (s *usageSystem) writeLoop(ctx context.Context) {
	for {
		var first usageRequest
		select {
		case <-ctx.Done():
			return
		case first = <-s.requests:
		}
		batch := []usageRequest{first}
		timer := time.NewTimer(time.Millisecond)
	collect:
		for n := len(first.record.Keys); n < 1000; {
			select {
			case r := <-s.requests:
				batch = append(batch, r)
				n += len(r.record.Keys)
			case <-timer.C:
				break collect
			case <-ctx.Done():
				break collect
			}
		}
		timer.Stop()
		s.register(ctx, batch)
	}
}
func (s *usageSystem) register(ctx context.Context, batch []usageRequest) {
	id := mustGetUUID()
	name := usageWAL + id
	var records []usageRecord
	c, unlock, err := s.lock(ctx, "batch/"+id, false)
	if err == nil {
		records = make([]usageRecord, len(batch))
		for i, r := range batch {
			records[i] = r.record
		}
		var data []byte
		data, err = json.Marshal(records)
		if err == nil {
			err = saveConfig(c, s.api, name, data)
			// A second placement can survive an unavailable erasure set.
			// Both names share the original barrier, even on ambiguous failure.
			if err != nil && c.Err() == nil {
				name += "-retry"
				err = saveConfig(c, s.api, name, data)
			}
		}
		if err != nil {
			unlock()
		}
	}
	for _, r := range batch {
		r.ready <- usageLease{c, err}
	}
	if err != nil {
		return
	}
	go func() {
		// Only notify after all operations finish and the barrier is released.
		// The durable record remains discoverable if this queue fills.
		complete := false
		defer func() {
			if complete {
				select {
				case s.local <- usageSegment{name, records}:
				default:
				}
			}
		}()
		defer unlock()
		for _, r := range batch {
			select {
			case <-r.done:
			case <-c.Done():
				return
			}
		}
		complete = true
	}()
}

func (s *usageSystem) walk(ctx context.Context, bucket, prefix string, fn func(ObjectInfo) error) error {
	return s.walkFrom(ctx, bucket, prefix, "", fn)
}
func (s *usageSystem) walkFrom(ctx context.Context, bucket, prefix, marker string, fn func(ObjectInfo) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch := make(chan itemOrErr[ObjectInfo], 64)
	if err := s.api.Walk(ctx, bucket, prefix, ch, WalkOptions{Marker: marker, LatestOnly: true, AskDisks: "strict"}); err != nil {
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

// Producers can reconcile their completed batches immediately, including
// during leader failover. Only the leader scans for lost notifications.
// Both paths serialize per bucket and re-read current object contributions.
func (s *usageSystem) run(ctx context.Context) {
	go s.recoverWAL(ctx)
	for {
		var first usageSegment
		select {
		case <-ctx.Done():
			return
		case first = <-s.local:
		}
		ready := map[string][]usageRecord{first.name: first.records}
		timer := time.NewTimer(10 * time.Millisecond)
	collect:
		for count := len(first.records); count < 1000 && len(ready) < 128; {
			select {
			case seg := <-s.local:
				ready[seg.name] = seg.records
				for _, r := range seg.records {
					count += len(r.Keys)
				}
			case <-timer.C:
				break collect
			case <-ctx.Done():
				timer.Stop()
				return
			}
		}
		timer.Stop()
		if _, err := s.apply(ctx, ready); err != nil {
			scannerLogIf(ctx, err)
		}
	}
}

func (s *usageSystem) recoverWAL(ctx context.Context) {
	for ctx.Err() == nil {
		c, cancel := globalLeaderLock.GetLock(ctx)
		for c.Err() == nil {
			n, err := s.drain(c)
			if err != nil {
				scannerLogIf(c, err)
			}
			if n > 0 {
				continue
			}
			select {
			case <-c.Done():
			case <-time.After(500 * time.Millisecond):
			}
		}
		cancel()
	}
}

func (s *usageSystem) drain(ctx context.Context) (int, error) {
	var names []string
	limit := errors.New("batch full")
	err := s.walkFrom(ctx, minioMetaBucket, usageWAL, s.cursor, func(o ObjectInfo) error {
		if strings.HasPrefix(o.Name, usageWAL) && o.Name > s.cursor {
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
	// Advance past failed batches, then wrap to retry. A restart simply
	// starts at the beginning. Never delete a failed record.
	if len(names) == 0 && s.cursor != "" {
		s.cursor = ""
		return s.drain(ctx)
	}

	ready := make(map[string][]usageRecord)
	var failed error
	count := 0
	// Bound in-flight reads, including the per-segment producer barriers.
	// Finish every started window before advancing the cursor.
	for len(names) > 0 && count < 1000 {
		batch := names[:min(len(names), 8)]
		names = names[len(batch):]
		entries := make([][]usageRecord, len(batch))
		var reads errgroup.Group
		for i, name := range batch {
			reads.Go(func() error {
				id := strings.TrimSuffix(strings.TrimPrefix(name, usageWAL), "-retry")
				_, release, e := s.lock(ctx, "batch/"+id, true)
				if e != nil {
					return e
				}
				release()
				data, e := readConfig(ctx, s.api, name)
				if errors.Is(e, errConfigNotFound) {
					return nil
				}
				if e != nil {
					return e
				}
				var records []usageRecord
				if e = json.Unmarshal(data, &records); e != nil {
					return e
				}
				if len(records) == 0 {
					return errors.New("empty directory WAL")
				}
				entries[i] = records
				return nil
			})
		}
		if e := reads.Wait(); e != nil {
			failed = e
		}
		for i, name := range batch {
			s.cursor = name
			if entries[i] == nil {
				continue
			}
			for _, r := range entries[i] {

				count += len(r.Keys)
			}
			ready[name] = entries[i]
		}
	}
	if err == nil && len(names) == 0 {
		s.cursor = ""
	}
	n, e := s.apply(ctx, ready)
	return n, errors.Join(failed, e)
}

func (s *usageSystem) apply(ctx context.Context, ready map[string][]usageRecord) (int, error) {
	groups := make(map[string][]usageRecord)
	for _, entries := range ready {
		for _, r := range entries {
			groups[r.Bucket] = append(groups[r.Bucket], r)
		}
	}
	var failed error
	for bucket, records := range groups {
		if err := s.refresh(ctx, bucket, records); err != nil {
			failed = err
			for name, batch := range ready {
				for _, record := range batch {
					if record.Bucket == bucket {
						delete(ready, name)
						break
					}
				}
			}
		}
	}
	var ack atomic.Int32
	var deletes errgroup.Group
	deletes.SetLimit(8)
	for name := range ready {
		deletes.Go(func() error {
			if e := deleteConfig(ctx, s.api, name); e != nil && !errors.Is(e, errConfigNotFound) {
				return e
			}
			ack.Add(1)
			return nil
		})
	}
	returnAfterDelete := deletes.Wait()
	return int(ack.Load()), errors.Join(failed, returnAfterDelete)
}
