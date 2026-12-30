package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

const capacityOwnerPath = "dir-usage/v2/owner"

type capacityOwner struct {
	Node int
	Term string
}

type capacityTermKey struct{}

func (s *usageSystem) owner(ctx context.Context) (capacityOwner, error) {
	var owner capacityOwner
	raw, e := readConfig(ctx, s.api, capacityOwnerPath)
	if e == nil {
		e = json.Unmarshal(raw, &owner)
	}
	return owner, e
}

func (s *usageSystem) claim(ctx context.Context) (context.Context, error) {
	acquire := ctx
	if s.pending != nil {
		// Drain old permits before publishing a new owner. This lock is never
		// held exclusively across a listing, replay or checkpoint export.
		barrier, release, e := s.lock(ctx, "admission", false)
		if e != nil {
			return nil, e
		}
		defer release()
		acquire = barrier
		prev, e := s.owner(barrier)
		if e != nil && !errors.Is(e, errConfigNotFound) {
			return nil, e
		}
		if e = s.preparePending(prev); e != nil {
			return nil, e
		}
	}
	c, unlock, e := s.lock(acquire, "owner", false)
	if e != nil {
		return nil, e
	}
	defer unlock()
	owner := capacityOwner{GetProxyEndpointLocalIndex(globalProxyEndpoints), mustGetUUID()}
	raw, _ := json.Marshal(owner)
	if e = saveConfig(c, s.api, capacityOwnerPath, raw); e != nil {
		return nil, e
	}
	if s.pending != nil {
		s.pending.accepting.Store(&owner)
	}
	return context.WithValue(ctx, capacityTermKey{}, owner), nil
}

// Serialize a term change with publication. Ordinary submissions use the
// bucket publish lock and do not require an available capacity leader.
func (s *usageSystem) fence(ctx context.Context, fn func(context.Context) error) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	term, ok := ctx.Value(capacityTermKey{}).(capacityOwner)
	if !ok {
		return fn(ctx)
	}
	c, unlock, e := s.lock(ctx, "owner", true)
	if e != nil {
		return e
	}
	defer unlock()
	current, e := s.owner(c)
	if e != nil {
		return e
	}
	if current != term {
		return errServerNotInitialized
	}
	return fn(c)
}

func (s *usageSystem) lead(ctx context.Context) {
	defer s.index.close()
	for ctx.Err() == nil {
		var c context.Context
		var cancel context.CancelFunc
		select {
		case <-ctx.Done():
			return
		case elected := <-globalLeaderLock.lockContext:
			c, cancel = mergeContext(elected.Context(), ctx)
		}
		term, e := s.claim(c)
		if e == nil {
			s.serveTerm(term)
		} else {
			scannerLogIf(c, e)
			select {
			case <-c.Done():
			case <-time.After(time.Second):
			}
		}
		cancel()
	}
}

func (s *usageSystem) serveTerm(ctx context.Context) {
	o := ctx.Value(capacityTermKey{}).(capacityOwner)
	if s.pending != nil {
		defer s.stopAdmission(o)
	}
	s.recovering.Store(&o)
	defer s.recovering.Store(nil)
	// Recover every bucket before allowing physical deletes.
	for ctx.Err() == nil {
		e := s.restoreAll(ctx)
		if e == nil {
			if s.pending != nil {
				e = s.markReady(ctx, o)
			} else {
				_, e = s.drain(ctx)
			}
		}
		if e == nil {
			break
		}
		scannerLogIf(ctx, e)
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
	if ctx.Err() != nil {
		return
	}
	s.leader.Store(&o)
	s.recovering.Store(nil)
	defer s.leader.Store(nil)
	work, stop := context.WithCancel(ctx)
	defer stop()
	var wg sync.WaitGroup
	for _, fn := range []func(context.Context){s.run, s.applyLoop, s.deleteLoop} {
		wg.Add(1)
		go func() { defer wg.Done(); fn(work) }()
	}
	select {
	case <-ctx.Done():
		stop()
		wg.Wait()
	case req := <-s.handoff:
		stop()
		wg.Wait()
		func() {
			defer close(req.done)
			c, cancel := context.WithCancel(ctx)
			defer context.AfterFunc(req.ctx, cancel)()
			defer cancel()
			if s.pending != nil {
				if e := s.sealPending(c, o); e != nil {
					scannerLogIf(c, e)
					return
				}
			}
			buckets, e := s.api.ListBuckets(c, BucketOptions{})
			if e != nil {
				scannerLogIf(c, e)
				return
			}
			for _, b := range buckets {
				if c.Err() != nil {
					return
				}
				scannerLogIf(c, s.checkpoint(c, b.Name))
			}
		}()
		<-ctx.Done()
	}
}

func (s *usageSystem) restoreAll(ctx context.Context) error {
	buckets, e := s.api.ListBuckets(ctx, BucketOptions{})
	if e != nil {
		return e
	}
	for _, b := range buckets {
		if e = s.initialize(ctx, b.Name, false); e != nil && !isErrBucketNotFound(e) {
			return e
		}
	}
	return nil
}

type capacityHandoff struct {
	ctx  context.Context
	done chan struct{}
}

// Called only during distributed graceful shutdown. Failure to export is
// harmless: a later leader can always reconstruct capacity from objects.
func (s *usageSystem) prepareHandoff(ctx context.Context) {
	if s.leader.Load() == nil {
		return
	}
	req := capacityHandoff{ctx, make(chan struct{})}
	select {
	case s.handoff <- req:
	case <-ctx.Done():
		return
	}
	select {
	case <-req.done:
	case <-ctx.Done():
	}
}
