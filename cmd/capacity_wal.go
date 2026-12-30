package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

const (
	walWorkers = 4
	walWindow  = 3 * time.Millisecond
	walKeys    = 1000
	walBytes   = 1 << 20
)

type usageSegmentKey struct{}

// A multi-segment operation has no single segment to associate with a hint.
func usageSegmentID(ctx context.Context) string {
	id, _ := ctx.Value(usageSegmentKey{}).(string)
	return id
}

// Only the matching delete fan-out inherits coverage. Direct set and disk-group
// entry points still register, and unrelated writes never inherit a bypass.
type deleteUsageKey struct{}
type deleteCoverage struct {
	bucket string
	prefix string
	bulk   bool
	keys   map[string]struct{}
}

func beginPrefixUsage(ctx context.Context, bucket, prefix string) (context.Context, func(), error) {
	if activeUsage.Load() == nil || isMinioMetaBucketName(bucket) {
		return ctx, func() {}, nil
	}
	if c, ok := ctx.Value(deleteUsageKey{}).(deleteCoverage); ok && !c.bulk && c.bucket == bucket && c.prefix == prefix {
		return ctx, func() {}, nil
	}
	op, finish, err := beginUsage(ctx, bucket, true, prefix)
	if err != nil {
		return op, finish, err
	}
	return context.WithValue(op, deleteUsageKey{}, deleteCoverage{bucket: bucket, prefix: prefix}), finish, nil
}

func beginDeleteUsage(ctx context.Context, bucket string, objects []ObjectToDelete) (context.Context, func(), error) {
	if activeUsage.Load() == nil || isMinioMetaBucketName(bucket) || len(objects) == 0 {
		return ctx, func() {}, nil
	}
	if c, ok := ctx.Value(deleteUsageKey{}).(deleteCoverage); ok && c.bulk && c.bucket == bucket {
		for _, o := range objects {
			if _, covered := c.keys[o.ObjectName]; !covered {
				return ctx, nil, errInvalidArgument
			}
		}
		return ctx, func() {}, nil
	}
	c := deleteCoverage{bucket: bucket, bulk: true, keys: make(map[string]struct{}, len(objects))}
	keys := make([]string, 0, len(objects))
	for _, o := range objects {
		if _, duplicate := c.keys[o.ObjectName]; !duplicate {
			c.keys[o.ObjectName] = struct{}{}
			keys = append(keys, o.ObjectName)
		}
	}
	op, finish, err := beginUsage(ctx, bucket, false, keys...)
	if err != nil {
		return op, nil, err
	}
	return context.WithValue(op, deleteUsageKey{}, c), finish, nil
}

type walBatch struct {
	requests []usageRequest
	keys     map[string]bool
	rawKeys  int
}

// Let a burst share a single quorum write. While the workers are occupied,
// keep grouping by bucket, bounding both hot-key and many-bucket backlogs.
func (s *usageSystem) writeLoop(ctx context.Context) {
	jobs := make(chan *walBatch)
	var wg sync.WaitGroup
	for range walWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range jobs {
				s.register(ctx, b)
			}
		}()
	}
	defer func() {
		close(s.stopped)
		close(jobs)
		wg.Wait()
	}()
	pending := make(map[string]*walBatch)
	var order []string
	count := 0
	for ctx.Err() == nil {
		var r usageRequest
		if count == 0 {
			select {
			case <-ctx.Done():
				return
			case r = <-s.requests:
			}
			// Pending uploads batch only requests already available.
			if s.pending == nil && len(r.record.Keys) < walKeys && len(s.requests) == 0 {
				time.Sleep(walWindow)
			}
		} else {
			var in <-chan usageRequest
			if count < walKeys {
				in = s.requests
			}
			select {
			case r = <-in:
			default:
				bucket := order[0]
				b := pending[bucket]
				select {
				case <-ctx.Done():
					return
				case jobs <- b:
					delete(pending, bucket)
					order = order[1:]
					count -= b.rawKeys
					continue
				case r = <-in:
				}
			}
		}
		select {
		case <-r.done:
			if r.cost != 0 {
				s.pending.queued.Add(-r.cost)
			}
			continue
		default:
		}
		bucket := r.record.Bucket
		b := pending[bucket]
		if b == nil {
			b = &walBatch{keys: make(map[string]bool)}
			pending[bucket] = b
			order = append(order, bucket)
		}
		b.requests = append(b.requests, r)
		for _, key := range r.record.Keys {
			b.keys[key] = b.keys[key] || r.record.Prefix
		}
		b.rawKeys += len(r.record.Keys)
		count += len(r.record.Keys)
	}
}

// Lock exactly one bucket gate, then fresh segment IDs. Never acquire a
// second gate while holding the first, even for interleaved buckets.
func (s *usageSystem) register(ctx context.Context, b *walBatch) {
	bucket := b.requests[0].record.Bucket
	deadline := time.Now().Add(5 * time.Second)
	free := func() {
		for _, r := range b.requests {
			if r.cost != 0 {
				s.pending.queued.Add(-r.cost)
			}
		}
	}
	for !s.registerOnce(ctx, b, bucket, deadline, free) {
		// Drop both the upload gate and the election barrier between retries.
		select {
		case <-ctx.Done():
			free()
			return
		case <-time.After(150 * time.Millisecond):
		}
	}
}
func (s *usageSystem) registerOnce(ctx context.Context, b *walBatch, bucket string, deadline time.Time, free func()) bool {
	c, cancel := context.WithCancel(ctx)
	c, gate, err := s.lock(c, "gate/"+bucket, true)
	var releases []func()
	var epoch capacityOwner
	if err == nil && s.pending != nil {
		var release func()
		var permit context.Context
		permit, release, epoch, err = s.admit(c)
		if err == nil {
			releases = append(releases, release)
			c = permit
		}
	}
	locks := len(releases)
	var id string
	persist := func(records []usageRecord, data []byte) error {
		name := mustGetUUID()
		locked, release, err := s.lock(c, "batch/"+name, false)
		if err != nil {
			return err
		}
		releases = append(releases, release)
		id = name
		c = locked
		if s.pending != nil {
			return s.sendPending(c, epoch, name, records)
		}
		return saveConfig(c, s.api, usageWAL+name, data)
	}
	if err == nil {
		var exact, prefixes []string
		for key, prefix := range b.keys {
			if prefix {
				prefixes = append(prefixes, key)
			} else {
				exact = append(exact, key)
			}
		}
		err = splitUsageWAL(bucket, exact, prefixes, persist)
	}
	if len(releases)-locks != 1 {
		id = ""
	}
	if err == nil {
		err = c.Err()
	}
	release := func() {
		for i := len(releases) - 1; i >= 0; i-- {
			releases[i]()
		}
		if gate != nil {
			gate()
		}
		cancel()
	}
	if errors.Is(err, errServerNotInitialized) && s.pending != nil && time.Now().Before(deadline) {
		release()
		return false
	}
	for _, r := range b.requests {
		r.ready <- usageLease{ctx: c, id: id, err: err}
	}
	if err != nil {
		release()
		free()
		return true
	}
	go func() {
		// Cancellation invalidates the permit, but does not mean the operation
		// has returned. Only the mutation's completion closes done.
		for _, r := range b.requests {
			<-r.done
		}
		release()
		free()
		if s.pending == nil && id != "" && s.leader.Load() != nil {
			select {
			case s.walReady <- usageWAL + id:
			default:
			}
		}
		s.signal()
	}()
	return true
}

func splitUsageWAL(bucket string, exact, prefixes []string, persist func([]usageRecord, []byte) error) error {
	for len(exact)+len(prefixes) > 0 {
		n := min(len(exact)+len(prefixes), walKeys)
		for {
			a := min(n, len(exact))
			var records []usageRecord
			if a > 0 {
				records = append(records, usageRecord{Bucket: bucket, Keys: exact[:a]})
			}
			if n > a {
				records = append(records, usageRecord{Bucket: bucket, Keys: prefixes[:n-a], Prefix: true})
			}
			data, err := json.Marshal(records)
			if err != nil {
				return err
			}
			if len(data) <= walBytes {
				if err = persist(records, data); err != nil {
					return err
				}
				exact, prefixes = exact[a:], prefixes[n-a:]
				break
			}
			if n == 1 {
				return errors.New("capacity WAL key exceeds segment limit")
			}
			n /= 2
		}
	}
	return nil
}
