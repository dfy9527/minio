package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type walProbe struct {
	ObjectLayer
	entered  chan chan error
	locks    chan context.CancelFunc
	unlocked chan struct{}
}

type walProbeLock struct {
	RWLocker
	probe *walProbe
}

func (p *walProbe) NewNSLock(bucket string, paths ...string) RWLocker {
	l := p.ObjectLayer.NewNSLock(bucket, paths...)
	if strings.Contains(paths[0], "/batch/") {
		return walProbeLock{l, p}
	}
	return l
}
func (l walProbeLock) GetLock(ctx context.Context, d *dynamicTimeout) (LockContext, error) {
	lock, e := l.RWLocker.GetLock(ctx, d)
	if e == nil {
		var cancel context.CancelFunc
		lock.ctx, cancel = context.WithCancel(lock.ctx)
		l.probe.locks <- cancel
	}
	return lock, e
}
func (l walProbeLock) Unlock(c LockContext) { l.RWLocker.Unlock(c); l.probe.unlocked <- struct{}{} }
func (p *walProbe) PutObject(ctx context.Context, bucket, key string, data *PutObjReader, opts ObjectOptions) (ObjectInfo, error) {
	if strings.HasPrefix(key, usageWAL) {
		ch := make(chan error, 1)
		p.entered <- ch
		select {
		case err := <-ch:
			if err != nil {
				return ObjectInfo{}, err
			}
		case <-ctx.Done():
			return ObjectInfo{}, ctx.Err()
		}
	}
	return p.ObjectLayer.PutObject(ctx, bucket, key, data, opts)
}

func TestUsageWALConcurrentFailureAndCancellation(t *testing.T) {
	api, roots, err := prepareErasure(t.Context(), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(context.Background())
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	p := &walProbe{api, make(chan chan error, 8), make(chan context.CancelFunc, 8), make(chan struct{}, 8)}
	s := newUsageSystem(p)
	old := activeUsage.Swap(s)
	defer activeUsage.Store(old)
	go s.writeLoop(ctx)
	type result struct {
		op     context.Context
		finish func()
		err    error
	}
	launch := func(c context.Context, key string) (chan result, chan error, context.CancelFunc) {
		out := make(chan result, 1)
		go func() { op, finish, e := beginUsage(c, "wal-test", false, key); out <- result{op, finish, e} }()
		select {
		case ch := <-p.entered:
			return out, ch, <-p.locks
		case <-ctx.Done():
			t.Fatal("no independent WAL worker")
			return nil, nil, nil
		}
	}
	wait := func(out chan result) result {
		select {
		case r := <-out:
			return r
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return result{}
		}
	}
	a, first, _ := launch(ctx, "a")
	b, second, lose := launch(ctx, "b")
	second <- nil
	ok := wait(b)
	if ok.err != nil {
		t.Fatal(ok.err)
	}
	select {
	case <-a:
		t.Fatal("released before persistence")
	default:
	}
	lose()
	select {
	case <-ok.op.Done():
	case <-ctx.Done():
		t.Fatal("lock loss did not cancel mutation")
	}
	select {
	case <-p.unlocked:
		t.Fatal("released while mutation still active")
	default:
	}
	ok.finish()
	select {
	case <-p.unlocked:
	case <-ctx.Done():
		t.Fatal("lock leaked")
	}
	first <- errors.New("batch failed")
	if wait(a).err == nil {
		t.Fatal("failed WAL permitted mutation")
	}
	child, stop := context.WithCancel(ctx)
	out, third, _ := launch(child, "c")
	stop()
	if !errors.Is(wait(out).err, context.Canceled) {
		t.Fatal("cancellation lost")
	}
	third <- nil
	d, fourth, _ := launch(ctx, "d")
	fourth <- nil
	last := wait(d)
	if last.err != nil {
		t.Fatal(last.err)
	}
	last.finish()
	for range 3 {
		select {
		case <-p.unlocked:
		case <-ctx.Done():
			t.Fatal("batch lock leaked")
		}
	}
}

func TestUsageWALSegmentLimits(t *testing.T) {
	r := usageRecord{Bucket: "test", Prefix: true, Keys: make([]string, 2001)}
	for i := range r.Keys {
		r.Keys[i] = strings.Repeat("<", 500)
	}
	n := 0
	err := splitUsageWAL(r.Bucket, nil, r.Keys, func(_ []usageRecord, data []byte) error {
		var records []usageRecord
		if len(data) > walBytes || json.Unmarshal(data, &records) != nil || len(records) != 1 || len(records[0].Keys) > walKeys || !records[0].Prefix {
			t.Fatal("invalid segment")
		}
		n += len(records[0].Keys)
		return nil
	})
	if err != nil || n != len(r.Keys) {
		t.Fatal(err, n)
	}
}

type walBatchProbe struct {
	ObjectLayer
	ns       *nsLockMap
	gates    atomic.Int32
	released chan string
	segments chan []usageRecord
}

type walGateProbe struct {
	RWLocker
	name     string
	released chan string
}

func (l walGateProbe) RUnlock(c LockContext) {
	l.RWLocker.RUnlock(c)
	l.released <- l.name
}

func (p *walBatchProbe) NewNSLock(bucket string, paths ...string) RWLocker {
	l := p.ns.NewNSLock(nil, bucket, paths...)
	if _, name, ok := strings.Cut(paths[0], "/gate/"); ok {
		p.gates.Add(1)
		return walGateProbe{l, name, p.released}
	}
	return l
}

func (p *walBatchProbe) PutObject(ctx context.Context, bucket, key string, data *PutObjReader, opts ObjectOptions) (ObjectInfo, error) {
	var records []usageRecord
	if err := json.NewDecoder(data.Reader).Decode(&records); err != nil {
		return ObjectInfo{}, err
	}
	p.segments <- records
	return ObjectInfo{}, nil
}

func TestUsageWALBucketGateAndDedup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p := &walBatchProbe{ns: newNSLock(false), released: make(chan string, 4), segments: make(chan []usageRecord, 4)}
	s := newUsageSystem(p)
	enqueue := func(bucket string, prefix bool, keys ...string) usageRequest {
		r := usageRequest{record: usageRecord{bucket, keys, prefix}, ready: make(chan usageLease, 1), done: make(chan struct{})}
		s.requests <- r
		return r
	}
	a := enqueue("first", false, "same", "same", "tree/")
	b := enqueue("other", false, "same")
	c := enqueue("first", true, "tree/")
	go s.writeLoop(ctx)
	wait := func(r usageRequest) string {
		select {
		case lease := <-r.ready:
			if lease.err != nil || lease.id == "" {
				t.Fatalf("no single-segment lease: %+v", lease)
			}
			return lease.id
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return ""
		}
	}
	id := wait(a)
	if wait(b) == id || wait(c) != id || p.gates.Load() != 2 || len(p.segments) != 2 {
		t.Fatal("expected one independent gate and segment per bucket")
	}
	for range 2 {
		records := <-p.segments
		if records[0].Bucket == "other" {
			continue
		}
		if len(records) != 2 || records[0].Prefix || !records[1].Prefix || len(records[0].Keys) != 1 || records[0].Keys[0] != "same" || len(records[1].Keys) != 1 || records[1].Keys[0] != "tree/" {
			t.Fatalf("incorrect invalidations: %+v", records)
		}
	}
	checkRelease := func(want string) {
		select {
		case got := <-p.released:
			if got != want {
				t.Fatalf("released %s instead of %s", got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(a.done)
	close(b.done)
	checkRelease("other")
	close(c.done)
	checkRelease("first")
}
