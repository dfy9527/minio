package cmd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"
)

func TestCapacityLeaderRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	api, disks, e := prepareErasure(ctx, 4)
	check(e)
	defer removeRoots(disks)
	defer api.Shutdown(ctx)
	const bucket = "leader-switch"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	node := func() *usageSystem {
		s := newUsageSystem(api)
		check(s.setIndexPath([]string{t.TempDir()}))
		t.Cleanup(s.index.close)
		return s
	}
	a, b := node(), node()
	lease := api.NewNSLock(minioMetaBucket, "test.capacity.leader")
	lock, e := lease.GetLock(ctx, globalOperationTimeout)
	check(e)
	first, e := a.claim(lock.Context())
	check(e)
	check(a.initialize(first, bucket, true))
	prev := activeUsage.Swap(a)
	defer activeUsage.Store(prev)
	go a.writeLoop(ctx)
	put := func(k, data string) {
		_, err := api.PutObject(ctx, bucket, k, mustGetPutObjReader(t, strings.NewReader(data), int64(len(data)), "", ""), ObjectOptions{})
		check(err)
	}
	drain := func(s *usageSystem, c context.Context) {
		n, e := s.drain(c)
		check(e)
		if n == 0 {
			t.Fatal("WAL not replayed")
		}
	}
	verify := func(s *usageSystem, want int64) {
		tx, e := s.open(ctx, bucket)
		check(e)
		v, e := tx.directoryValue("")
		check(e)
		if v.Bytes != want {
			t.Fatalf("got %v want %d", v, want)
		}
	}
	put("album/x", "abc")
	drain(a, first)
	check(a.checkpoint(first, bucket))
	put("album/x", "12345")
	drain(a, first)
	check(a.checkpoint(first, bucket))
	tx, e := a.open(first, bucket)
	check(e)
	h := tx.manifest.Index
	if !h.Local || len(h.Tail)+len(h.Bridge)+len(h.Base) != 0 {
		t.Fatal(h)
	}
	if _, err := os.Stat(filepath.Join(a.index.dir, "CURRENT")); err != nil {
		t.Fatal(err)
	}
	put("album/y", "99")
	drain(a, first)
	verify(a, 7)
	// Lose the leader's local disk and the newest cluster image.
	check(saveConfig(ctx, api, tx.transferPath(0), []byte("corrupt")))
	a.index.close()
	lease.Unlock(lock)
	put("album/z", "four")
	next := api.NewNSLock(minioMetaBucket, "test.capacity.leader")
	taken, e := next.GetLock(ctx, globalOperationTimeout)
	check(e)
	defer next.Unlock(taken)
	second, e := b.claim(taken.Context())
	check(e)
	stale, e := a.open(context.WithValue(ctx, capacityTermKey{}, first.Value(capacityTermKey{})), bucket)
	check(e)
	stale.metadataChanged = true
	if !errors.Is(stale.publish(), errServerNotInitialized) {
		t.Fatal("stale leader published")
	}
	check(b.restoreAll(second))
	verify(b, 11) // Rebuild already includes the unacknowledged upload.
	drain(b, second)
	verify(b, 11)
	// Same segment twice must not add an overwrite twice.
	check(b.checkpoint(second, bucket))
	put("album/z", "a")
	broken := newUsageSystem(failingUsageStore{api, "/manifest"})
	defer broken.index.close()
	if _, e = broken.drain(second); e == nil {
		t.Fatal("failed commit acknowledged")
	}
	verify(b, 11)
	drain(b, second)
	verify(b, 8)
	check(b.checkpoint(second, bucket))
	cold := node()
	verify(cold, 8)
	put("album/m", "1")
	drain(b, second)
	check(b.checkpoint(second, bucket))
	verify(node(), 9)
	if _, e = readConfig(ctx, api, tx.transferPath(1)); !errors.Is(e, errConfigNotFound) {
		t.Fatal("unexpected transfer page", e)
	}
}

func TestCapacityLocalPerformance(t *testing.T) {
	if os.Getenv("MINIO_TEST_CAPACITY_PERF") != "1" {
		t.Skip("opt-in disk timing")
	}
	for _, n := range []int{64, 128, 1000, 2400} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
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
			const bucket = "capacity-speed"
			check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
			s := newUsageSystem(api)
			check(s.setIndexPath(roots))
			defer s.index.close()
			prev := activeUsage.Swap(s)
			defer activeUsage.Store(prev)
			check(s.initialize(ctx, bucket, true))
			term, e := s.claim(ctx)
			check(e)
			var workers errgroup.Group
			for _, worker := range []func(context.Context){s.writeLoop, s.run, s.applyLoop} {
				workers.Go(func() error { worker(term); return nil })
			}
			defer func() { cancel(); workers.Wait() }()
			wait := func(count int) {
				for {
					check(ctx.Err())
					pin, unlock, e := s.lock(ctx, "snapshot/"+bucket, true)
					check(e)
					tx, e := s.open(pin, bucket)
					check(e)
					v, e := tx.directoryValue("")
					unlock()
					check(e)
					if v.Bytes == int64(count)*1024 && v.Count == int64(count) {
						return
					}
					time.Sleep(15 * time.Millisecond)
				}
			}
			data := strings.Repeat("a", 1024)
			paths := make([]string, n)
			var g errgroup.Group
			g.SetLimit(16)
			start := time.Now()
			for i := range n {
				paths[i] = fmt.Sprintf("photos/%06d", i)
				g.Go(func() error {
					_, err := api.PutObject(ctx, bucket, paths[i], mustGetPutObjReader(t, strings.NewReader(data), 1024, "", ""), ObjectOptions{})
					return err
				})
			}
			check(g.Wait())
			end := time.Now()
			wait(n)
			t.Logf("upload %d took %v, visibility lag %v", n, end.Sub(start), time.Since(end))
			for _, batch := range []int{128, 512, 1000} {
				if len(paths) < batch {
					break
				}
				start = time.Now()
				_, e = s.submitDelete(ctx, bucket, paths[:batch])
				check(e)
				end = time.Now()
				paths = paths[batch:]
				wait(len(paths))
				t.Logf("delete %d accepted in %v, visibility lag %v", batch, end.Sub(start), time.Since(end))
			}
		})
	}
}

func TestCapacityStreamedRecovery(t *testing.T) {
	ctx := t.Context()
	api, roots, e := prepareErasure(ctx, 4)
	if e != nil {
		t.Fatal(e)
	}
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const b = "streamed-test"
	check(api.MakeBucket(ctx, b, MakeBucketOptions{}))
	s := newUsageSystem(api)
	defer s.index.close()
	tx, e := s.open(ctx, b)
	check(e)
	for i := range 4200 {
		check(tx.set(fmt.Sprintf("a/%05d", i), usageValue{Count: 1, Bytes: 1}))
		if len(tx.changes) >= 4096 {
			check(tx.stageRows(true))
		}
	}
	check(tx.publish())
	check(s.checkpoint(ctx, b))
	purge, e := s.open(ctx, b)
	check(e)
	for i := range 4097 {
		check(purge.set(fmt.Sprintf("a/%05d", i), usageValue{}))
		if len(purge.changes) >= 4096 {
			check(purge.stageRows(false))
		}
	}
	check(purge.publish())
	check(s.checkpoint(ctx, b))
	cold := newUsageSystem(api)
	defer cold.index.close()
	for _, node := range []*usageSystem{s, cold} {
		view, e := node.open(ctx, b)
		check(e)
		v, e := view.directoryValue("")
		check(e)
		if v.Count != 103 || v.Bytes != 103 {
			t.Fatal(v)
		}
	}
}

func TestCapacityLegacyImportAndSnapshotRetry(t *testing.T) {
	ctx := t.Context()
	api, roots, e := prepareErasure(ctx, 4)
	if e != nil {
		t.Fatal(e)
	}
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const b = "legacy-test"
	check(api.MakeBucket(ctx, b, MakeBucketOptions{}))
	s := newUsageSystem(api)
	defer s.index.close()
	tx, e := s.open(ctx, b)
	check(e)
	check(saveConfig(ctx, api, tx.base+"d-old", []byte(`{"":{"bytes":7,"count":1}}`)))
	check(saveConfig(ctx, api, tx.base+"f-old", []byte(`{"old":{"bytes":7,"count":1}}`)))
	check(saveConfig(ctx, api, tx.base+"manifest", []byte(`{"Generation":"v1","Parts":{"d-000":"d-old","f-000":"f-old"}}`)))
	check(s.initialize(ctx, b, false))
	broken := newUsageSystem(failingUsageStore{api, "/transfer/head"})
	defer broken.index.close()
	if e = broken.checkpoint(ctx, b); e == nil {
		t.Fatal("expected publication failure")
	}
	prev, e := s.open(ctx, b)
	check(e)
	if prev.manifest.Generation != "v1" {
		t.Fatal("lost legacy generation")
	}
	check(s.checkpoint(ctx, b))
	cold := newUsageSystem(api)
	defer cold.index.close()
	view, e := cold.open(ctx, b)
	check(e)
	check(view.set("old", usageValue{Count: 1, Bytes: 7, ObjectTime: 1}))
	check(view.publish())
	if len(view.manifest.Parts) != 0 || !view.manifest.Index.Local {
		t.Fatal("legacy history retained after publication")
	}
	for _, key := range []string{"d", "fold"} {
		v, e := view.get(key)
		check(e)
		if v.Count != 1 || v.Bytes != 7 {
			t.Fatal(key, v)
		}
	}
}

// No planned handoff. Keep the old data on disk while the new leader
// reconstitutes only the logically visible subset of the directory.
func TestCapacityColdRebuildDeleteBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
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
	const bucket = "cold-boundary"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	a := newUsageSystem(api)
	defer a.index.close()
	check(a.initialize(ctx, bucket, true))
	old := activeUsage.Swap(a)
	defer activeUsage.Store(old)
	go a.writeLoop(ctx)
	defer func() { cancel(); <-a.stopped }()
	put := func(k, data string) {
		_, e := api.PutObject(ctx, bucket, k, mustGetPutObjReader(t, strings.NewReader(data), int64(len(data)), "", ""), ObjectOptions{})
		check(e)
	}
	put("album/old", "123")
	put("album/replace", "45")
	_, e = a.drain(ctx)
	check(e)
	j, e := a.submitDelete(ctx, bucket, []string{"album/"})
	check(e)
	_, e = a.applyDelete(ctx, bucket, j.ID)
	check(e)
	put("album/replace", "new-data")
	b := newUsageSystem(api)
	defer b.index.close()
	check(b.restoreAll(ctx))
	verify := func() {
		tx, e := b.open(ctx, bucket)
		check(e)
		for _, p := range []string{"", "album/"} {
			v, e := tx.directoryValue(p)
			check(e)
			if v.Count != 1 || v.Bytes != 8 {
				t.Fatalf("%q: %+v", p, v)
			}
		}
		if !tx.manifest.Index.Local || len(tx.manifest.Index.Tail) > 0 {
			t.Fatal("unexpected shared history")
		}
	}
	verify()
	_, e = b.drain(ctx)
	check(e)
	check(b.cleanDelete(ctx, bucket, j.ID))
	verify()
	_, e = api.GetObjectInfo(ctx, bucket, "album/replace", ObjectOptions{})
	check(e)
	if _, e = api.GetObjectInfo(ctx, bucket, "album/old", ObjectOptions{}); !isErrObjectNotFound(e) {
		t.Fatalf("old object still visible: %v", e)
	}
}

func TestCapacityGracefulTransfer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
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
	const bucket = "planned-handoff"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	a := newUsageSystem(api)
	defer a.index.close()
	term, e := a.claim(ctx)
	check(e)
	done := make(chan struct{})
	go func() { defer close(done); a.serveTerm(term) }()
	defer func() { cancel(); <-done }()
	for a.leader.Load() == nil {
		check(ctx.Err())
		time.Sleep(time.Millisecond)
	}
	a.prepareHandoff(ctx)
	check(ctx.Err())
	probe := &capacityProbe{ObjectLayer: api, bucket: bucket}
	b := newUsageSystem(probe)
	defer b.index.close()
	next, e := b.claim(ctx)
	check(e)
	check(b.restoreAll(next))
	if probe.scanned {
		t.Fatal("planned transfer listed user objects")
	}
}
