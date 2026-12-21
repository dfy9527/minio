package cmd

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

type capacityPrefetchStore struct {
	ObjectLayer
	mu           sync.Mutex
	data         map[string]string
	reads        map[string]int
	active, peak int
	fail         string
	err          error
}

func (s *capacityPrefetchStore) GetObjectNInfo(ctx context.Context, bucket, key string, rs *HTTPRangeSpec, h http.Header, opts ObjectOptions) (*GetObjectReader, error) {
	s.mu.Lock()
	s.reads[key]++
	s.active++
	if s.active > s.peak {
		s.peak = s.active
	}
	s.mu.Unlock()
	defer func() { s.mu.Lock(); s.active--; s.mu.Unlock() }()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(time.Millisecond):
	}
	if key == s.fail {
		return nil, s.err
	}
	data, ok := s.data[key]
	if !ok {
		return nil, fmt.Errorf("unexpected shard read %s", key)
	}
	return NewGetObjectReaderFromReader(strings.NewReader(data), ObjectInfo{}, opts)
}

func TestCapacityPrefetchDelete(t *testing.T) {
	ctx := t.Context()
	keys := []string{"a//b/file", "a//b/other", "folder/", "root-file", "a//b/file"}
	store := &capacityPrefetchStore{data: map[string]string{}, reads: map[string]int{}}
	tx := &usageTxn{sys: newUsageSystem(store), ctx: ctx, base: "test/", manifest: usageManifest{Parts: map[string]string{}}, loaded: map[string]usagePart{}}
	want := map[string]bool{}
	// Enumerate expectations explicitly, independently of prefetch's traversal.
	for _, key := range []string{"a//b/file", "a//b/other", "root-file"} {
		want[usageShard("f", key)] = true
	}
	for _, key := range []string{"", "a/", "a//", "a//b/", "folder/"} {
		want[usageShard("d", key)] = true
	}
	for id := range want {
		tx.manifest.Parts[id] = id
		store.data[tx.base+id] = `{"entry":{"bytes":3,"count":1}}`
	}
	// Existing transaction maps must not be replaced or fetched again.
	root := usageShard("d", "")
	tx.loaded[root] = usagePart{"existing": {Bytes: 7, Count: 1}}
	if err := tx.prefetchDelete(keys); err != nil {
		t.Fatal(err)
	}
	if len(tx.loaded) != len(want) {
		t.Fatalf("loaded %d shards, want %d", len(tx.loaded), len(want))
	}
	if tx.loaded[root]["existing"].Bytes != 7 {
		t.Fatal("replaced existing shard")
	}
	for id := range want {
		if id == root {
			continue
		}
		if tx.loaded[id]["entry"].Bytes != 3 || store.reads[tx.base+id] != 1 {
			t.Fatalf("shard %s was not loaded exactly once", id)
		}
	}
	if store.reads[tx.base+root] != 0 {
		t.Fatal("reloaded existing shard")
	}
	if store.peak < 2 || store.peak > capacityPrefetchConcurrency {
		t.Fatalf("invalid parallelism %d", store.peak)
	}
	if err := tx.prefetchDelete(keys); err != nil {
		t.Fatal(err)
	}
	for _, count := range store.reads {
		if count != 1 {
			t.Fatal("duplicate read", count)
		}
	}
}

func TestCapacityPrefetchDeleteFailure(t *testing.T) {
	for _, tc := range []struct {
		name, data  string
		readFailure bool
	}{
		{name: "read", readFailure: true},
		{name: "malformed", data: "{"},
		{name: "null", data: "null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := usageShard("f", "file")
			failure := errors.New("prefetch read failure")
			store := &capacityPrefetchStore{data: map[string]string{"base/part": tc.data}, reads: map[string]int{}, err: failure}
			if tc.readFailure {
				store.fail = "base/part"
			}
			tx := &usageTxn{sys: newUsageSystem(store), ctx: t.Context(), base: "base/", manifest: usageManifest{Parts: map[string]string{id: "part"}}, loaded: map[string]usagePart{}}
			err := tx.prefetchDelete([]string{"file"})
			if err == nil {
				t.Fatal("expected prefetch failure")
			}
			if tc.readFailure && !errors.Is(err, failure) {
				t.Fatal(err)
			}
			if len(tx.loaded) != 0 {
				t.Fatal("merged partial results after failure")
			}
		})
	}
}

func TestCapacityPrefetchDeleteMissingShards(t *testing.T) {
	tx := &usageTxn{ctx: t.Context(), manifest: usageManifest{Parts: map[string]string{}}, loaded: map[string]usagePart{}}
	if err := tx.prefetchDelete([]string{"a/file"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{usageShard("f", "a/file"), usageShard("d", ""), usageShard("d", "a/")} {
		if tx.loaded[id] == nil || len(tx.loaded[id]) != 0 {
			t.Fatalf("missing empty shard %s", id)
		}
	}
}

func TestCapacityPrefetchDeleteBounded(t *testing.T) {
	store := &capacityPrefetchStore{data: map[string]string{}, reads: map[string]int{}}
	tx := &usageTxn{sys: newUsageSystem(store), ctx: t.Context(), base: "base/", manifest: usageManifest{Parts: map[string]string{}}, loaded: map[string]usagePart{}}
	var keys []string
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("file-%d", i)
		keys = append(keys, key)
		id := usageShard("f", key)
		tx.manifest.Parts[id] = id
		store.data[tx.base+id] = `{}`
	}
	if err := tx.prefetchDelete(keys); err != nil {
		t.Fatal(err)
	}
	if len(store.reads) <= capacityPrefetchConcurrency {
		t.Fatal("test must exceed prefetch concurrency")
	}
	if store.peak < 2 || store.peak > capacityPrefetchConcurrency {
		t.Fatalf("invalid parallelism %d", store.peak)
	}
	for key, count := range store.reads {
		if count != 1 {
			t.Fatalf("%s read %d times", key, count)
		}
	}
}
