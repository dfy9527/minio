package cmd

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestCapacityCompletion(t *testing.T) {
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
	const bucket = "completion-test"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	counts := &capacityCounts{ObjectLayer: api}
	s := newPendingUsage(counts)
	defer s.index.close()
	term, e := s.claim(ctx)
	check(e)
	check(s.restoreAll(term))
	owner := term.Value(capacityTermKey{}).(capacityOwner)
	s.leader.Store(&owner)
	prev := activeUsage.Swap(s)
	defer activeUsage.Store(prev)
	go s.writeLoop(ctx)
	defer func() { cancel(); <-s.stopped }()
	put := func(data string) {
		_, err := api.PutObject(ctx, bucket, "a/key", mustGetPutObjReader(t, strings.NewReader(data), int64(len(data)), "", ""), ObjectOptions{})
		check(err)
	}
	drain := func() {
		for {
			n, e := s.drainPending(term)
			check(e)
			if n != 0 {
				return
			}
			check(ctx.Err())
			time.Sleep(time.Millisecond)
		}
	}
	put("one")
	check(s.flushCompletions())
	s.hints.Lock()
	clear(s.hints.items)
	s.hints.Unlock()
	_, rows, e := s.readPending(ctx)
	check(e)
	if len(rows) != 1 || !s.validCompletion(bucket, "a/key", rows[0].hint) {
		t.Fatal("missing durable hint")
	}
	old := rows[0].hint
	s.leader.Store(&capacityOwner{Term: mustGetUUID()})
	if s.validCompletion(bucket, "a/key", old) {
		t.Fatal("accepted another term")
	}
	s.leader.Store(&owner)
	drain()
	if counts.reads.Load() != 0 {
		t.Fatal("read metadata after memory eviction")
	}
	put("second")
	if s.validCompletion(bucket, "a/key", old) {
		t.Fatal("accepted old size after overwrite")
	}
	// Prefix invalidation also covers delete plans. No hint may bypass a fresh read.
	check(s.flushCompletions())
	s.invalidateHints(bucket, nil, true, "")
	drain()
	if counts.reads.Load() != 1 {
		t.Fatal("missing metadata fallback", counts.reads.Load())
	}
	put("newest!")
	drain()
	check(s.flushCompletions())
	_, rows, e = s.readPending(ctx)
	check(e)
	if len(rows) != 0 {
		t.Fatal("late flush resurrected pending")
	}
	tx, e := s.open(ctx, bucket)
	check(e)
	v, e := tx.directoryValue("a/")
	check(e)
	if v.Count != 1 || v.Bytes != 7 {
		t.Fatal(v)
	}
}
