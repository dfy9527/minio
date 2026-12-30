package cmd

import (
	"context"
	"errors"
	"testing"
)

func TestCapacityBaselineMarker(t *testing.T) {
	ctx := t.Context()
	api, roots, err := prepareErasure(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer removeRoots(roots)
	defer api.Shutdown(context.Background())
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const bucket = "baseline-marker"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	probe := &capacityProbe{ObjectLayer: api, bucket: bucket}
	s := newUsageSystem(probe)
	defer s.index.close()
	check(s.initialize(ctx, bucket, false))
	if !probe.scanned {
		t.Fatal("first bootstrap did not enumerate existing bucket")
	}
	tx, err := s.open(ctx, bucket)
	check(err)
	marker := tx.base + "initialized"
	check(checkConfig(ctx, api, marker))

	// Simulate an interrupted bootstrap or a pre-marker manifest.
	check(s.checkpoint(ctx, bucket))
	check(deleteConfig(ctx, api, marker))
	probe.scanned = false
	next := newUsageSystem(probe)
	defer next.index.close()
	check(next.restoreAll(ctx))
	check(checkConfig(ctx, api, marker))
	if probe.scanned {
		t.Fatal("marker repair scanned user objects")
	}

	check(deleteConfig(ctx, api, tx.base+"manifest"))
	if err = next.restoreAll(ctx); !errors.Is(err, errCapacityCorrupt) {
		t.Fatalf("restore with missing manifest: %v", err)
	}
	if err = next.refresh(ctx, bucket, map[string]bool{"obj": false}); !errors.Is(err, errCapacityCorrupt) {
		t.Fatalf("WAL replay with missing manifest: %v", err)
	}
	if probe.scanned {
		t.Fatal("lost manifest triggered object scan")
	}

	// Explicit same-name recreation must not inherit the previous marker.
	check(next.initialize(ctx, bucket, true))
	check(checkConfig(ctx, api, tx.base+"manifest"))
	check(checkConfig(ctx, api, marker))
	if probe.scanned {
		t.Fatal("new bucket triggered object scan")
	}
}
