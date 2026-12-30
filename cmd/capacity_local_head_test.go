package cmd

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
)

type capacityIndexReads struct {
	ObjectLayer
	blocks []string
	fail   string
}

func (s *capacityIndexReads) GetObjectNInfo(ctx context.Context, bucket, object string, rs *HTTPRangeSpec, h http.Header, opts ObjectOptions) (*GetObjectReader, error) {
	if _, hash, ok := strings.Cut(object, "/transfer/"); ok {
		s.blocks = append(s.blocks, hash)
		if hash == s.fail {
			return nil, errCapacityCorrupt
		}
	}
	return s.ObjectLayer.GetObjectNInfo(ctx, bucket, object, rs, h, opts)
}

func TestCapacityLocalHeadRecovery(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	api, roots, err := prepareErasure(ctx, 4)
	check(err)
	defer removeRoots(roots)
	defer api.Shutdown(ctx)
	const bucket = "local-head-test"
	check(api.MakeBucket(ctx, bucket, MakeBucketOptions{}))
	reads := &capacityIndexReads{ObjectLayer: api}
	local := newUsageSystem(reads)
	check(local.setIndexPath([]string{t.TempDir()}))
	defer local.index.close()
	writer := newUsageSystem(api)
	defer writer.index.close()
	check(local.initialize(ctx, bucket, true))
	put := func(s *usageSystem, size int64) *capacityHistory {
		t.Helper()
		tx, err := s.open(ctx, bucket)
		check(err)
		check(tx.set("file", usageValue{Count: 1, Bytes: size}))
		check(tx.publish())
		return tx.manifest.Index
	}
	verify := func(size int64, blocks ...string) {
		t.Helper()
		local.index.close()
		reads.blocks = nil
		tx, err := local.open(ctx, bucket)
		check(err)
		v, err := tx.get("d")
		check(err)
		if v.Count != 1 || v.Bytes != size || !slices.Equal(reads.blocks, blocks) {
			t.Fatalf("got %+v, read %v; want size %d, reads %v", v, reads.blocks, size, blocks)
		}
	}
	put(local, 1)
	verify(1) // Exact local head: no index downloads, even after restart.
	check(local.checkpoint(ctx, bucket))
	put(writer, 2)
	check(writer.checkpoint(ctx, bucket))
	verify(2, "head", "00000000")
	verify(2)
	// An unreadable transfer must fall back to the actual bucket, which
	// contains no objects (the rows above are synthetic).
	put(writer, 3)
	check(writer.checkpoint(ctx, bucket))
	reads.fail = "00000000"
	tx, err := local.open(ctx, bucket)
	check(err)
	v, err := tx.get("d")
	check(err)
	if v.Count != 0 {
		t.Fatal("partial transfer accepted", v)
	}
	reads.fail = ""
	put(writer, 4)
	check(writer.checkpoint(ctx, bucket))
	verify(4, "head", "00000000")
	verify(4)
}

func TestCapacityDeltaSuffix(t *testing.T) {
	h := capacityHistory{Head: "c", Bridge: []string{"legacy", "1", "2"}, Tail: []string{"3"}}
	if h.missing("a") != nil {
		t.Fatal("inferred ancestry for legacy manifest")
	}
	h.Deltas = []capacityDelta{{"a", "b", 2}, {"b", "c", 1}}
	if got := h.missing("a"); !slices.Equal(got, []string{"1", "2", "3"}) {
		t.Fatal(got)
	}
	h.Deltas[0].To = "unrelated"
	if h.missing("a") != nil || !slices.Equal(h.missing("b"), h.Tail) {
		t.Fatal("broken ancestry must not invalidate the continuous suffix")
	}
}
