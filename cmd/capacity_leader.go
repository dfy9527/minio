package cmd

import (
	"context"
	"encoding/json"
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
	c, unlock, e := s.lock(ctx, "owner", false)
	if e != nil {
		return nil, e
	}
	defer unlock()
	owner := capacityOwner{GetProxyEndpointLocalIndex(globalProxyEndpoints), mustGetUUID()}
	raw, _ := json.Marshal(owner)
	if e = saveConfig(c, s.api, capacityOwnerPath, raw); e != nil {
		return nil, e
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

func (s *usageSystem) commitManifest(ctx context.Context, t *usageTxn, raw []byte) error {
	return s.fence(ctx, func(c context.Context) error {
		return saveConfig(c, s.api, t.base+"manifest", raw)
	})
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
	// Rebuild from the current cluster manifest before allowing physical deletes.
	for ctx.Err() == nil {
		e := s.restoreAll(ctx)
		if e == nil {
			_, e = s.drain(ctx)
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
	o := ctx.Value(capacityTermKey{}).(capacityOwner)
	s.leader.Store(&o)
	defer s.leader.Store(nil)
	var wg sync.WaitGroup
	for _, fn := range []func(context.Context){s.run, s.applyLoop, s.deleteLoop, s.snapshotLoop} {
		wg.Add(1)
		go func() { defer wg.Done(); fn(ctx) }()
	}
	wg.Wait()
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

func (s *usageSystem) snapshotLoop(ctx context.Context) {
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		buckets, e := s.api.ListBuckets(ctx, BucketOptions{})
		if e != nil {
			scannerLogIf(ctx, e)
			continue
		}
		for _, b := range buckets {
			if ctx.Err() != nil {
				return
			}
			scannerLogIf(ctx, s.checkpoint(ctx, b.Name, false))
		}
	}
}
