package cmd

import (
	"context"
	"errors"
	"testing"
)

func TestCapacityCutoffRecovery(t *testing.T) {
	ctx := t.Context()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(context.Background())
	const bucket = "cutoff-recovery-test"
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	s := newUsageSystem(api)
	check(s.initialize(ctx, bucket, true))
	first, err := s.advanceCutoff(ctx, bucket)
	check(err)
	tx, err := s.open(ctx, bucket)
	check(err)
	tx.manifest.HighWater = first
	tx.metadataChanged = true
	check(tx.publish())
	check(deleteConfig(ctx, api, cutoffPath(bucket)))
	recovered, err := s.readCutoff(ctx, bucket)
	check(err)
	if recovered != first {
		t.Fatalf("lost committed cutoff: got %d want %d", recovered, first)
	}
	check(saveConfig(ctx, api, cutoffPath(bucket), nil))
	recovered, err = s.readCutoff(ctx, bucket)
	check(err)
	if recovered != first {
		t.Fatal("empty cutoff lost committed boundary")
	}
	check(saveConfig(ctx, api, cutoffPath(bucket), []byte("invalid")))
	if _, err = s.readCutoff(ctx, bucket); !errors.Is(err, errCapacityCorrupt) {
		t.Fatalf("invalid boundary accepted: %v", err)
	}
}

func TestCapacityOrphanPlanReclaim(t *testing.T) {
	ctx := t.Context()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(context.Background())
	const bucket = "orphan-plan-test"
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	s := newUsageSystem(api)
	check(s.initialize(ctx, bucket, true))
	tx, err := s.open(ctx, bucket)
	check(err)
	j := capTask{ID: mustGetUUID(), Token: mustGetUUID(), Total: 1, External: true}
	check(s.enqueue(ctx, bucket, j))
	check(s.stagePaths(ctx, tx.base, &j, []string{"old/file"}))
	_, err = s.queueRound(ctx, true)
	check(err)
	if _, err = readConfig(ctx, api, j.chunkPath(tx.base, 0)); !errors.Is(err, errConfigNotFound) {
		t.Fatalf("orphan survived: %v", err)
	}
}
