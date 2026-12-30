package cmd

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

const usageWAL = "dir-usage/v1/wal/"

var activeUsage atomic.Pointer[usageSystem]
var enableUsage atomic.Bool

type usageSystem struct {
	api         ObjectLayer
	pending     *pendingStore
	handoff     chan capacityHandoff
	deleteReady chan deleteTicket
	requests    chan usageRequest
	stopped     chan struct{}
	wake        chan struct{}
	planMu      sync.Mutex
	plans       map[string][]string
	index       capacityIndex
	leader      atomic.Pointer[capacityOwner]
	recovering  atomic.Pointer[capacityOwner]
	hints       usageHints
	walReady    chan string
	walSweep    time.Time
	walMarker   string // owned by the single drain loop
}
type usageRequest struct {
	cost   int64
	record usageRecord
	ready  chan usageLease
	done   chan struct{}
}
type usageLease struct {
	ctx context.Context
	id  string
	err error
}
type usageRecord struct {
	Bucket string
	Keys   []string
	Prefix bool
}

func newPendingUsage(api ObjectLayer) *usageSystem {
	s := newUsageSystem(api)
	s.pending = &pendingStore{rpc: make(chan struct{}, walWorkers)}
	return s
}

func newUsageSystem(api ObjectLayer) *usageSystem {
	return &usageSystem{
		api: api, stopped: make(chan struct{}), handoff: make(chan capacityHandoff),
		walReady: make(chan string, 1024), deleteReady: make(chan deleteTicket, 256),
		requests: make(chan usageRequest, 1024), wake: make(chan struct{}, 1),
	}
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
	// Bound copied keys in the admission queue, including multi-delete requests.
	var cost int64
	if s.pending != nil {
		cost = int64(256 + len(bucket))
		for _, k := range keys {
			cost += int64(64 + len(k))
		}
		if !s.pending.reserve(cost) {
			return ctx, nil, errServerNotInitialized
		}
		defer func() {
			if cost != 0 {
				s.pending.queued.Add(-cost)
			}
		}()
	}
	record := usageRecord{Bucket: bucket, Prefix: prefix, Keys: make([]string, len(keys))}
	for i, k := range keys {
		record.Keys[i] = decodeDirObject(k)
	}
	if token, _ := ctx.Value(cleanupContextKey{}).(string); token != "" {
		ctx, release, err := s.lock(ctx, "gate/"+bucket, true)
		if err != nil {
			return ctx, nil, err
		}
		if err = s.checkScope(ctx, bucket, record.Keys, prefix, token); err != nil {
			release()
			return ctx, nil, err
		}
		s.invalidateHints(bucket, record.Keys, prefix, "")
		return ctx, release, nil
	}
	// Include requests waiting for queue space. Consumption of persisted WAL
	// does not count as foreground work.
	capacityForeground.Add(1)
	defer capacityForeground.Add(-1)
	r := usageRequest{cost: cost, record: record, ready: make(chan usageLease, 1), done: make(chan struct{})}
	select {
	case s.requests <- r:
		cost = 0 // the queue owns the reservation, including after cancellation
	case <-s.stopped:
		return ctx, nil, context.Canceled
	case <-ctx.Done():
		return ctx, nil, ctx.Err()
	}
	var err error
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
				s.invalidateHints(bucket, record.Keys, prefix, lease.id)
				op = context.WithValue(op, usageSegmentKey{}, lease.id)
				return context.WithValue(op, usageWriteKey{}, true), func() {
					if prefix {
						s.invalidateHints(bucket, nil, true, "")
					}
					stop()
					cancel()
					close(r.done)
				}, nil
			}
			stop()
			cancel()
			err = context.Canceled
		}
	case <-ctx.Done():
		err = ctx.Err()
	}
	close(r.done)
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
	if s.pending != nil {
		s.runPending(ctx)
		return
	}
	for ctx.Err() == nil {
		_, err := s.consumeReady(ctx)
		if err != nil {
			scannerLogIf(ctx, err)
		}
		// A full page may contain only busy segments. Finish this pass before
		// waiting, but never spin on an all-busy set after wraparound.
		if (len(s.walReady) >= capacityBatchSize || s.walMarker != "") && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
		case <-s.wake:
			// Amortize listing and manifest publication over a burst. Once
			// there is backlog the loop above drains without waiting.
			select {
			case <-ctx.Done():
			case <-time.After(100 * time.Millisecond):
			}
		case <-time.After(500 * time.Millisecond):
		}
	}
}
