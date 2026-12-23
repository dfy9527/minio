package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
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
	err := splitWAL(r, func(data []byte) error {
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
