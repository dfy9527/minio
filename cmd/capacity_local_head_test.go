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
	if _, hash, ok := strings.Cut(object, "/index/"); ok {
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
	put(writer, 2)
	check(writer.checkpoint(ctx, bucket, true))
	h := put(writer, 3)
	verify(3, h.Bridge[1], h.Tail[0]) // Skip the base and the first bridge block.
	verify(3)

	// Lose the last block after a partial application. Neither head is safe.
	put(writer, 4)
	h = put(writer, 5)
	reads.fail = h.Tail[2]
	tx, err := local.open(ctx, bucket)
	check(err)
	if err = tx.ensure(); err == nil {
		t.Fatal("incomplete replay succeeded")
	}
	local.index.close()
	b, err := local.index.bucket(bucket)
	check(err)
	if b.head != "" {
		t.Fatalf("partial image retained head %q", b.head)
	}
	reads.fail = ""
	verify(5, appendCopy(h.Base, h.Tail)...)
	verify(5)

	// Once both checkpoints have rotated, an old head has no ancestry proof.
	put(writer, 6)
	check(writer.checkpoint(ctx, bucket, true))
	put(writer, 7)
	check(writer.checkpoint(ctx, bucket, true))
	tx, err = writer.open(ctx, bucket)
	check(err)
	verify(7, tx.manifest.Index.Base...)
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
