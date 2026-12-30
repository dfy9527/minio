package cmd

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

type pendingProbe struct {
	ObjectLayer
	entered, resume chan struct{}
	bucket          string
}

func (p *pendingProbe) Walk(ctx context.Context, b, prefix string, out chan<- itemOrErr[ObjectInfo], opts WalkOptions) error {
	if b == p.bucket && prefix == "" && p.entered != nil {
		close(p.entered)
		select {
		case <-p.resume:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return p.ObjectLayer.Walk(ctx, b, prefix, out, opts)
}

func TestPendingFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	api, roots, e := prepareErasure(ctx, 4)
	check(e)
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const bucket = "pending-rebuild"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	a := newPendingUsage(api)
	defer a.index.close()
	first, e := a.claim(ctx)
	check(e)
	check(a.restoreAll(first))
	term := first.Value(capacityTermKey{}).(capacityOwner)
	check(a.markReady(first, term))
	prev := activeUsage.Swap(a)
	defer activeUsage.Store(prev)
	go a.writeLoop(ctx)
	defer func() { cancel(); <-a.stopped }()
	put := func(k, data string) error {
		_, err := api.PutObject(ctx, bucket, k, mustGetPutObjReader(t, strings.NewReader(data), int64(len(data)), "", ""), ObjectOptions{})
		return err
	}
	verify := func(s *usageSystem, n, size int64) {
		t.Helper()
		tx, e := s.open(ctx, bucket)
		check(e)
		v, e := tx.directoryValue("")
		check(e)
		if v.Count != n || v.Bytes != size {
			t.Fatalf("got %+v; want count=%d bytes=%d", v, n, size)
		}
	}
	drain := func(s *usageSystem, c context.Context) {
		t.Helper()
		for {
			n, e := s.drainPending(c)
			check(e)
			_, pending, e := s.readPending(c)
			check(e)
			if len(pending) == 0 {
				return
			}
			if n == 0 {
				time.Sleep(time.Millisecond)
			}
		}
	}
	check(put("dir/old", "xxx"))
	check(put("dir/same", "zz"))
	drain(a, first)
	verify(a, 2, 5)
	j, e := a.submitDelete(ctx, bucket, []string{"dir/"})
	check(e)
	_, e = a.applyDelete(first, bucket, j.ID)
	check(e)
	verify(a, 0, 0)
	check(put("dir/same", "new"))
	// The old process loses all unconsumed local records. New admission
	// must work even though a full walk is deliberately blocked.
	probe := &pendingProbe{api, make(chan struct{}), make(chan struct{}), bucket}
	b := newPendingUsage(probe)
	defer b.index.close()
	a.stopAdmission(term)
	second, e := b.claim(ctx)
	check(e)
	activeUsage.Store(b)
	go b.writeLoop(ctx)
	defer func() { cancel(); <-b.stopped }()
	restored := make(chan error, 1)
	go func() { restored <- b.restoreAll(second) }()
	select {
	case <-probe.entered:
	case <-ctx.Done():
		t.Fatal("no rebuild")
	}
	check(put("more", "12345"))
	close(probe.resume)
	check(<-restored)
	check(b.markReady(second, second.Value(capacityTermKey{}).(capacityOwner)))
	drain(b, second)
	verify(b, 2, 8)
	check(b.cleanDelete(second, bucket, j.ID))
	verify(b, 2, 8)
	if _, err := api.GetObjectInfo(ctx, bucket, "dir/old", ObjectOptions{}); !isErrObjectNotFound(err) {
		t.Fatal(err)
	}
	_, e = api.GetObjectInfo(ctx, bucket, "dir/same", ObjectOptions{})
	check(e)
	if e = b.persistPending(ctx, pendingRequest{term.Term, mustGetUUID(), []usageRecord{{bucket, []string{"more"}, false}}}); !errors.Is(e, errServerNotInitialized) {
		t.Fatal("stale registration", e)
	}
	check(b.walk(ctx, minioMetaBucket, usageWAL, func(o ObjectInfo) error { return fmt.Errorf("unexpected legacy WAL %s", o.Name) }))
}

func TestPendingRestartAndLateAck(t *testing.T) {
	ctx := t.Context()
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	api, roots, e := prepareErasure(ctx, 4)
	check(e)
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const bucket = "pending-cas"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	path := t.TempDir()
	node := func() *usageSystem {
		s := newPendingUsage(api)
		check(s.setIndexPath([]string{path}))
		t.Cleanup(s.index.close)
		return s
	}
	a := node()
	first, e := a.claim(ctx)
	check(e)
	check(a.restoreAll(first))
	owner := first.Value(capacityTermKey{}).(capacityOwner)
	check(a.markReady(first, owner))
	req := pendingRequest{owner.Term, mustGetUUID(), []usageRecord{{bucket, []string{"same"}, false}}}
	check(a.persistPending(ctx, req))
	_, rows, e := a.readPending(ctx)
	check(e)
	if len(rows) != 1 {
		t.Fatal(rows)
	}
	want := make(map[string]bool)
	for range 10 {
		req.ID = mustGetUUID()
		want[req.ID] = true
		check(a.persistPending(ctx, req))
	}
	batch := a.index.db.NewBatch()
	check(a.retirePending(ctx, batch, rows))
	batch.Close()
	a.stopAdmission(owner)
	a.index.close()
	b := node()
	second, e := b.claim(ctx)
	check(e)
	if b.pending.cold {
		t.Fatal("unexpected cold start")
	}
	check(b.restoreAll(second))
	_, rows, e = b.readPending(ctx)
	check(e)
	for _, row := range rows {
		if !want[row.id] {
			t.Fatal("unexpected batch", row)
		}
		delete(want, row.id)
	}
	if len(want) != 0 {
		t.Fatal("late ack erased newer record", rows)
	}
	n, e := b.drainPending(second)
	check(e)
	if n != 10 {
		t.Fatal(n)
	}
	_, rows, e = b.readPending(ctx)
	check(e)
	if len(rows) != 0 {
		t.Fatal(rows)
	}
	if !b.pending.reserve(pendingBudget) || b.pending.reserve(1) {
		t.Fatal("unbounded request budget")
	}
	b.pending.queued.Add(-pendingBudget)
}

func TestPendingHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	api, roots, e := prepareErasure(ctx, 4)
	check(e)
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const bucket = "pending-handoff"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	a := newPendingUsage(api)
	defer a.index.close()
	first, e := a.claim(ctx)
	check(e)
	check(a.restoreAll(first))
	owner := first.Value(capacityTermKey{}).(capacityOwner)
	check(a.markReady(first, owner))
	prev := activeUsage.Swap(a)
	defer activeUsage.Store(prev)
	go a.writeLoop(ctx)
	defer func() { cancel(); <-a.stopped }()
	_, e = api.PutObject(ctx, bucket, "keep", mustGetPutObjReader(t, strings.NewReader("123"), 3, "", ""), ObjectOptions{})
	check(e)
	check(a.sealPending(first, owner))
	check(a.checkpoint(first, bucket))
	probe := &capacityProbe{ObjectLayer: api, bucket: bucket}
	b := newPendingUsage(probe)
	defer b.index.close()
	second, e := b.claim(ctx)
	check(e)
	check(b.restoreAll(second))
	if probe.scanned {
		t.Fatal("sealed transfer not reused")
	}
	tx, e := b.open(second, bucket)
	check(e)
	v, e := tx.directoryValue("")
	check(e)
	if v.Count != 1 || v.Bytes != 3 {
		t.Fatal(v)
	}
	// A later failover cannot reuse a checkpoint from two terms ago even
	// though the shared head did not change during ordinary updates.
	c := newPendingUsage(probe)
	defer c.index.close()
	third, e := c.claim(ctx)
	check(e)
	check(c.restoreAll(third))
	if !probe.scanned {
		t.Fatal("accepted stale transfer")
	}
}

func TestPendingOverlappingWriters(t *testing.T) {
	ctx := t.Context()
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	api, roots, e := prepareErasure(ctx, 4)
	check(e)
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const bucket = "pending-overlap"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	s := newPendingUsage(api)
	defer s.index.close()
	term, e := s.claim(ctx)
	check(e)
	check(s.restoreAll(term))
	id := mustGetUUID()
	_, release, e := s.lock(ctx, "batch/"+id, false)
	check(e)
	req := pendingRequest{term.Value(capacityTermKey{}).(capacityOwner).Term, id, []usageRecord{{bucket, []string{"key"}, false}}}
	check(s.persistPending(ctx, req))
	req.ID = mustGetUUID()
	check(s.persistPending(ctx, req))
	n, e := s.drainPending(term)
	check(e)
	if n != 1 {
		t.Fatalf("consumed %d records while first mutation active", n)
	}
	_, rows, e := s.readPending(ctx)
	check(e)
	if len(rows) != 1 || rows[0].id != id {
		t.Fatal(rows)
	}
	release()
	n, e = s.drainPending(term)
	check(e)
	if n != 1 {
		t.Fatal(n)
	}
}

func TestPendingBoundedPagesAndBarrier(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	api, roots, e := prepareErasure(ctx, 4)
	check(e)
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	a, b := newPendingUsage(api), newPendingUsage(api)
	defer a.index.close()
	defer b.index.close()
	term, e := a.claim(ctx)
	check(e)
	owner := term.Value(capacityTermKey{}).(capacityOwner)
	const bucket = "pending-pages"
	keys := make([]string, walKeys)
	for j := range 12 {
		for i := range keys {
			keys[i] = fmt.Sprintf("files/%05d", j*len(keys)+i)
		}
		check(a.persistPending(ctx, pendingRequest{owner.Term, mustGetUUID(), []usageRecord{{bucket, keys, false}}}))
	}
	for i := range 12 {
		_, rows, e := a.readPending(ctx)
		check(e)
		if len(rows) != capacityBatchSize || rows[0].key != fmt.Sprintf("files/%05d", i*walKeys) {
			t.Fatal(i, len(rows))
		}
	}
	// A deleted bucket cannot leave an endlessly retried page.
	n, e := a.drainPending(term)
	check(e)
	if n != capacityBatchSize {
		t.Fatal(n)
	}
	// Claim must wait for in-flight permits even after the old RPC listener stops.
	_, release, _, e := a.admit(ctx)
	check(e)
	a.stopAdmission(owner)
	elected := make(chan error, 1)
	go func() { _, err := b.claim(ctx); elected <- err }()
	select {
	case err := <-elected:
		release()
		t.Fatal("term crossed outstanding permit", err)
	case <-time.After(30 * time.Millisecond):
	}
	release()
	check(<-elected)
}
