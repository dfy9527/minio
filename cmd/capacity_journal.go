package cmd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/google/uuid"
)

const capWriteKey = ReservedMetadataPrefix + "Write-Id"

var capacityCurrent atomic.Pointer[capacityStore]

type capacityStore struct {
	db     *pebble.DB
	bucket string // legacy default for unqualified records
	roots  map[string]string
	api    ObjectLayer
	ready  atomic.Bool
	order  sync.Mutex // serializes object commits and changes to shared ancestors
	dirty  bool       // recovery required before accepting further mutations
	seq    uint64     // protected by order; startup drains pending records before reuse

	retryAfter string
	cancel     context.CancelFunc
	workers    sync.WaitGroup
}

func capacityFor(bucket string) *capacityStore {
	s := capacityCurrent.Load()
	if s == nil || s.roots[bucket] == "" {
		return nil
	}
	return s
}
func openCapacity(dir, bucket string, api ObjectLayer) (*capacityStore, error) {
	names := strings.Split(bucket, ",")
	roots := map[string]string{}
	for _, name := range names {
		name = strings.TrimSpace(name)
		if !filepath.IsAbs(dir) || !IsValidBucketName(name) || isMinioMetaBucketName(name) || roots[name] != "" {
			return nil, errors.New("capacity requires absolute index path and valid new bucket")
		}
		roots[name] = "B" + name
	}
	db, e := pebble.Open(dir, &pebble.Options{})
	if e != nil {
		return nil, e
	}
	s := &capacityStore{db: db, api: api, roots: roots, bucket: strings.TrimSpace(names[0])}
	// Legacy compressed manifests must drain before switching consumers.
	if k, err := capFirst(db, "L"); err != nil || k != "" {
		db.Close()
		if err != nil {
			return nil, err
		}
		return nil, errors.New("finish pending directory deletes with the previous MinIO build before upgrading")
	}
	raw, e := capRead(db, "Mbucket")
	if e == nil && raw != nil {
		root, err := capNode(db, "Mroot")
		if err != nil || root.id > 1 {
			e = errCapacityCorrupt
		} else if roots[string(raw)] == "" {
			e = errors.New("capacity database belongs to another bucket")
		} else {
			s.bucket = string(raw)
			s.ready.Store(true)
		}
	}
	roots[s.bucket] = "Mroot"
	if e == nil {
		for k, err := capFirst(db, "B"); ; k, err = capFirst(db, "B", k+"\x00") {
			if err != nil || k == "" {
				e = err
				break
			}
			if roots[k[1:]] != k {
				e = errors.New("capacity bucket missing from configuration: " + k[1:])
				break
			}
		}
	}
	if e == nil {
		var k string
		k, e = capFirst(db, "W")
		s.dirty = k != ""
	}
	if e == nil && s.dirty {
		if !s.ready.Load() {
			e = errCapacityCorrupt
		}
		s.ready.Store(false)
	}
	if e != nil {
		db.Close()
		return nil, e
	}
	return s, nil
}
func (s *capacityStore) initBucket(bucket string) error {
	s.order.Lock()
	defer s.order.Unlock()
	root := s.roots[bucket]
	n, err := capNode(s.db, root)
	if err != nil {
		return err
	}
	if root == "" || n.id != 0 || s.dirty {
		return errors.New("capacity bucket already registered")
	}
	b := s.db.NewBatch()
	defer b.Close()
	// Reserve ID 1 for the original bucket even if another is created first.
	next := uint64(1)
	if s.ready.Load() {
		raw, e := capRead(s.db, "Mnext")
		if e != nil {
			return e
		}
		if len(raw) != 8 {
			return errCapacityCorrupt
		}
		next = binary.BigEndian.Uint64(raw)
	}
	id := uint64(1)
	if root != "Mroot" {
		next++
		id = next
	}
	if e := capSave(b, root, capacityNode{id: id}); e != nil {
		return e
	}
	if e := b.Set([]byte("Mnext"), []byte(capNumber(next)), nil); e != nil {
		return e
	}
	if e := b.Set([]byte("Mupdated"), []byte(time.Now().UTC().Format(time.RFC3339Nano)), nil); e != nil {
		return e
	}
	if e := b.Set([]byte("Mbucket"), []byte(s.bucket), nil); e != nil {
		return e
	}
	if e := b.Commit(pebble.Sync); e != nil {
		return e
	}
	s.ready.Store(true)
	return nil
}

// Do not serve stale totals after a failed commit until recovery completes.
func (s *capacityStore) finishCommit() {
	if s.dirty {
		s.ready.Store(false)
	}
	s.order.Unlock()
}

// Requires order. A different bucket may already be serving requests.
func (s *capacityStore) canWrite(bucket string) bool {
	if !s.ready.Load() || s.dirty {
		return false
	}
	n, err := capNode(s.db, s.roots[bucket])
	return err == nil && n.id != 0
}

// The caller already owns the object locks. Keep the index in commit order
// until both the object and its accounting are durable. No file transfer here.
func (s *capacityStore) prepare(bucket string, paths []string, id uuid.UUID) (func([]error, int64) error, error) {
	s.order.Lock()
	if !s.canWrite(bucket) {
		s.order.Unlock()
		return nil, errCapacityCorrupt
	}
	first := s.seq
	s.seq += uint64(len(paths))
	if e := s.logObjects(bucket, first, paths, id, nil, 0); e != nil {
		s.finishCommit()
		return nil, e
	}
	return func(results []error, size int64) error {
		defer s.finishCommit()
		return s.logObjects(bucket, first, paths, id, results, size)
	}, nil
}

// Replace each intent in place with its final result. An ambiguous operation
// stays pending and must be reconciled before another mutation can overtake it.
func (s *capacityStore) logObjects(bucket string, first uint64, paths []string, id uuid.UUID, results []error, size int64) error {
	b := s.db.NewBatch()
	defer b.Close()
	s.dirty = true
	pending := false
	for i, path := range paths {
		if path == "" {
			continue
		}
		record := append([]byte{'P'}, id[:]...)
		record = append(record, path...)
		if results != nil {
			if results[i] != nil || size < 0 {
				pending = true
				continue
			}
			record[0] = 'S'
			if id == uuid.Nil {
				record[0] = 'D'
			}
			record = binary.BigEndian.AppendUint64(record, uint64(size))
		}
		if bucket != s.bucket {
			record = append([]byte("B"+bucket+"/"), record...)
		}
		if e := b.Set([]byte("W"+capNumber(first+uint64(i))), record, nil); e != nil {
			return e
		}
	}
	if b.Count() > 0 {
		if e := b.Commit(pebble.Sync); e != nil {
			return e
		}
	}
	s.dirty = pending
	return nil
}

func beginCapPut(bucket, key string, meta map[string]string, opts ObjectOptions, info *ObjectInfo, result *error) (func(), error) {
	s := capacityFor(bucket)
	if s == nil || opts.DataMovement {
		return func() {}, nil
	}
	if opts.Versioned || opts.VersionSuspended || opts.VersionID != "" || opts.ReplicationRequest {
		return nil, errInvalidArgument
	}
	id := uuid.New()
	finish, e := s.prepare(bucket, []string{decodeDirObject(key)}, id)
	if e != nil {
		return nil, e
	}
	meta[capWriteKey] = id.String()
	return func() {
		size, e := info.GetActualSize()
		if *result == nil {
			*result = e
		}
		if err := finish([]error{*result}, size); err != nil && *result == nil {
			*result = err
		}
	}, nil
}
func (s *capacityStore) apply(ctx context.Context, t *capTxn, key, v []byte) error {
	if v[0] == 'X' || v[0] == 'Z' {
		return s.applyDelete(t, key, v)
	}
	bucket := s.bucket
	if len(v) > 0 && v[0] == 'B' {
		i := bytes.IndexByte(v, '/')
		if i <= 1 {
			return errCapacityCorrupt
		}
		bucket = string(v[1:i])
		v = v[i+1:]
	}
	if s.roots[bucket] == "" || len(v) < 18 {
		return errCapacityCorrupt
	}
	var id uuid.UUID
	copy(id[:], v[1:17])
	path := string(v[17:])
	var next *capacityNode
	switch v[0] {
	case 'S', 'D':
		if len(v) < 26 {
			return errCapacityCorrupt
		}
		path = string(v[17 : len(v)-8])
		if v[0] == 'S' {
			next = &capacityNode{write: id, count: 1, size: int64(binary.BigEndian.Uint64(v[len(v)-8:]))}
		}
	case 'P':
		o, e := s.api.GetObjectInfo(ctx, bucket, path, ObjectOptions{NoAuditLog: true, NoLock: true, capacityStrict: true})
		if e != nil && !isErrObjectNotFound(e) {
			return e
		}
		if id == uuid.Nil {
			if e == nil {
				return nil
			}
		} else {
			if e != nil || o.capacityWriteID != id.String() {
				return nil
			}
			size, e := o.GetActualSize()
			if e != nil {
				return e
			}
			next = &capacityNode{write: id, count: 1, size: size}
		}
	default:
		return errCapacityCorrupt
	}
	_, e := t.change(s.roots[bucket], path, false, next)
	return e
}

// Replay interrupted operations (including completed records from older builds).
// NoLock in apply avoids reversing object-lock -> order while commits are stopped.
// Only the consumer writes the live index. Release order between batches.
func (s *capacityStore) consume(ctx context.Context) (bool, error) {
	s.order.Lock()
	defer s.order.Unlock()
	more, e := s.replay(ctx)
	if e != nil {
		s.dirty = true
		s.ready.Store(false)
	} else if !more && s.dirty {
		s.dirty = false
		s.ready.Store(true)
	}
	return more, e
}
func (s *capacityStore) replay(ctx context.Context) (bool, error) {
	it, e := s.db.NewIter(&pebble.IterOptions{LowerBound: []byte("W"), UpperBound: []byte("X")})
	if e != nil {
		return false, e
	}
	defer it.Close()
	if !it.First() {
		return false, it.Error()
	}
	t, e := capBegin(s.db)
	if e != nil {
		return false, e
	}
	defer t.b.Close()
	var n int
	for ok := true; ok && n < 1000; ok = it.Next() {
		if len(it.Value()) == 0 {
			return false, errCapacityCorrupt
		}
		if e = s.apply(ctx, t, it.Key(), it.Value()); e != nil {
			return false, e
		}
		if e = t.b.Delete(it.Key(), nil); e != nil {
			return false, e
		}
		n++
	}
	if e = it.Error(); e != nil {
		return false, e
	}
	// Poll once more immediately. Sleep only after an empty read.
	return true, t.commit()
}
func (s *capacityStore) start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	s.cancel = cancel
	for _, fn := range []func(context.Context) (bool, error){s.consume, s.clean} {
		s.workers.Add(1)
		go func() {
			defer s.workers.Done()
			for ctx.Err() == nil {
				more, e := fn(ctx)
				if e == nil && more {
					continue
				}
				delay := 200 * time.Millisecond
				if e != nil {
					scannerLogIf(ctx, fmt.Errorf("capacity %s: %w", s.bucket, e))
					delay = time.Second
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
			}
		}()
	}
}
