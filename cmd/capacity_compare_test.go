package cmd

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"
)

type capacityCounts struct {
	ObjectLayer
	segments, reads, publishes atomic.Int64
}

func (c *capacityCounts) PutObject(ctx context.Context, b, k string, r *PutObjReader, o ObjectOptions) (ObjectInfo, error) {
	if b == minioMetaBucket {
		if strings.HasPrefix(k, usageWAL) {
			c.segments.Add(1)
		}
		if strings.HasSuffix(k, "/manifest") {
			c.publishes.Add(1)
		}
	}
	return c.ObjectLayer.PutObject(ctx, b, k, r, o)
}
func (c *capacityCounts) GetObjectInfo(ctx context.Context, b, k string, o ObjectOptions) (ObjectInfo, error) {
	if o.capacityReadOnly {
		c.reads.Add(1)
	}
	return c.ObjectLayer.GetObjectInfo(ctx, b, k, o)
}

// Run the same harness on the baseline and candidate; no external endpoint is used.
func TestCapacityCompare(t *testing.T) {
	mode := os.Getenv("MINIO_TEST_CAPACITY_COMPARE")
	if mode != "native" && mode != "on" {
		t.Skip("opt-in local disk test")
	}
	for _, tc := range []struct{ size, workers, n, keys int }{{1, 16, 1024, 1024}, {1024, 1, 80, 80}, {1024, 16, 512, 512}, {65536, 16, 256, 256}, {1048576, 8, 64, 64}, {1024, 16, 256, 16}} {
		t.Run(fmt.Sprintf("%d-%d-%d", tc.size, tc.workers, tc.keys), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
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
			const bucket = "capacity-compare"
			check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
			c := &capacityCounts{ObjectLayer: api}
			s := newPendingUsage(c)
			check(s.setIndexPath(roots))
			defer s.index.close()
			previous := activeUsage.Swap(nil)
			defer activeUsage.Store(previous)
			if mode == "on" {
				check(s.initialize(ctx, bucket, true))
				term, e := s.claim(ctx)
				check(e)
				owner := term.Value(capacityTermKey{}).(capacityOwner)
				check(s.markReady(term, owner))
				s.leader.Store(&owner)
				activeUsage.Store(s)
				var jobs errgroup.Group
				for _, fn := range []func(context.Context){s.writeLoop, s.run, s.applyLoop, s.deleteLoop} {
					jobs.Go(func() error { fn(term); return nil })
				}
				defer func() { cancel(); jobs.Wait() }()
			}
			payload := strings.Repeat("a", tc.size)
			lat := make([]time.Duration, tc.n)
			var workers errgroup.Group
			workers.SetLimit(tc.workers)
			start := time.Now()
			for i := range tc.n {
				workers.Go(func() error {
					key := fmt.Sprintf("dir/%06d", i%tc.keys)
					r := mustGetPutObjReader(t, strings.NewReader(payload), int64(tc.size), "", "")
					begin := time.Now()
					_, err := api.PutObject(ctx, bucket, key, r, ObjectOptions{})
					lat[i] = time.Since(begin)
					return err
				})
			}
			check(workers.Wait())
			end := time.Now()
			if mode == "on" {
				for {
					check(ctx.Err())
					pin, release, e := s.lock(ctx, "snapshot/"+bucket, true)
					check(e)
					tx, e := s.open(pin, bucket)
					check(e)
					v, e := tx.directoryValue("dir/")
					release()
					check(e)
					if v.Count == int64(tc.keys) && v.Bytes == int64(tc.size*tc.keys) {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			lag := time.Since(end)
			sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
			t.Logf("RESULT mode=%s size=%d workers=%d keys=%d n=%d ops=%.1f p95_ms=%.2f lag_ms=%d segments=%d reads=%d publishes=%d", mode, tc.size, tc.workers, tc.keys, tc.n, float64(tc.n)/end.Sub(start).Seconds(), float64(lat[tc.n*95/100])/1e6, lag.Milliseconds(), c.segments.Load(), c.reads.Load(), c.publishes.Load())
		})
	}
}

func TestCapacityDrainAndClean(t *testing.T) {
	if os.Getenv("MINIO_TEST_CAPACITY_PERF") != "1" {
		t.Skip("opt-in disk test")
	}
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
	const bucket = "capacity-drain"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	c := &capacityCounts{ObjectLayer: api}
	s := newUsageSystem(c)
	check(s.setIndexPath(roots))
	defer s.index.close()
	check(s.initialize(ctx, bucket, true))
	term, e := s.claim(ctx)
	check(e)
	prev := activeUsage.Swap(s)
	defer activeUsage.Store(prev)
	go s.writeLoop(ctx)
	defer func() { cancel(); <-s.stopped }()
	put := func(key string) error {
		_, e := api.PutObject(ctx, bucket, key, mustGetPutObjReader(t, strings.NewReader("x"), 1, "", ""), ObjectOptions{})
		return e
	}
	query := func() (usageValue, error) {
		pin, release, e := s.lock(ctx, "snapshot/"+bucket, true)
		if e != nil {
			return usageValue{}, e
		}
		defer release()
		tx, e := s.open(pin, bucket)
		if e != nil {
			return usageValue{}, e
		}
		return tx.directoryValue("")
	}
	const n = 1024
	paths := make([]string, n)
	var writers errgroup.Group
	writers.SetLimit(16)
	begin := time.Now()
	for i := range paths {
		paths[i] = fmt.Sprintf("old/%06d", i)
		writers.Go(func() error { return put(paths[i]) })
	}
	check(writers.Wait())
	uploaded := time.Now()
	drain := func() {
		for {
			n, e := s.drain(term)
			check(e)
			if n == 0 && s.walMarker == "" {
				break
			}
		}
	}
	drain()
	drained := time.Now()
	v, e := query()
	check(e)
	if v.Count != n || v.Bytes != n {
		t.Fatal(v)
	}
	t.Logf("upload=%.1f/s drain=%.1f/s segments=%d reads=%d", n/uploaded.Sub(begin).Seconds(), n/drained.Sub(uploaded).Seconds(), c.segments.Load(), c.reads.Load())
	start := time.Now()
	task, e := s.submitDelete(ctx, bucket, paths)
	check(e)
	accepted := time.Now()
	for {
		more, e := s.applyDelete(term, bucket, task.ID)
		check(e)
		if !more {
			break
		}
	}
	v, e = query()
	check(e)
	if v.Count != 0 {
		t.Fatal(v)
	}
	applied := time.Now()
	var jobs errgroup.Group
	jobs.Go(func() error { return s.cleanDelete(term, bucket, task.ID) })
	var lat []time.Duration
	fg := time.Now()
	for i := range 64 {
		check(put(fmt.Sprintf("new/%04d", i)))
		q := time.Now()
		_, e = query()
		check(e)
		lat = append(lat, time.Since(q))
	}
	foreground := time.Since(fg)
	check(jobs.Wait())
	cleaned := time.Now()
	drain()
	v, e = query()
	check(e)
	if v.Count != 64 || v.Bytes != 64 {
		t.Fatal(v)
	}
	var listed int
	check(s.walk(ctx, bucket, "", func(o ObjectInfo) error {
		listed++
		if !strings.HasPrefix(o.Name, "new/") || o.Size != 1 {
			return fmt.Errorf("unexpected survivor %s", o.Name)
		}
		return nil
	}))
	if listed != 64 {
		t.Fatal(listed)
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	t.Logf("delete=%d accepted=%v logical=%v cleanup=%v foreground=%v query_p95=%v query_p99=%v", n, accepted.Sub(start), applied.Sub(start), cleaned.Sub(applied), foreground, lat[60], lat[63])
}

// Test immutable plan staging and logical deduction at scale, without
// pretending that synthetic index rows are physical S3 data.
func TestCapacitySyntheticDelete(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("MINIO_TEST_CAPACITY_SYNTHETIC"))
	if n < 1 || n > 1000000 {
		t.Skip("opt-in synthetic index test")
	}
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
	const bucket = "synthetic-delete"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	s := newUsageSystem(api)
	check(s.setIndexPath(roots))
	defer s.index.close()
	tx, e := s.open(ctx, bucket)
	check(e)
	paths := make([]string, n)
	start := time.Now()
	for i := range paths {
		paths[i] = fmt.Sprintf("data/%04d/%07d", i/1000, i)
		check(tx.set(paths[i], usageValue{Bytes: 64, Count: 1, ObjectTime: 1}))
		if len(tx.changes) >= 4096 {
			check(tx.stageRows(true))
		}
	}
	check(tx.publish())
	built := time.Now()
	task, e := s.submitDelete(ctx, bucket, paths)
	check(e)
	accepted := time.Now()
	for {
		more, e := s.applyDelete(ctx, bucket, task.ID)
		check(e)
		if !more {
			break
		}
	}
	tx, e = s.open(ctx, bucket)
	check(e)
	v, e := tx.directoryValue("")
	check(e)
	j := tx.manifest.DeleteTasks[task.ID]
	if v.Count != 0 || v.Bytes != 0 || j.Applied != n || j.State != "cleaning" {
		t.Fatalf("root=%v state=%s", v, j.State)
	}
	t.Logf("synthetic=%d build=%v accept=%v apply=%v", n, built.Sub(start), accepted.Sub(built), time.Since(accepted))
}
