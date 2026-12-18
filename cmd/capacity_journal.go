package cmd

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/google/uuid"
)

const capWriteKey = ReservedMetadataPrefix + "Write-Id"

var capacityCurrent atomic.Pointer[capacityStore]

type capacityStore struct {
	db              *pebble.DB
	bucket          string
	api             ObjectLayer
	ready           atomic.Bool
	inflight        map[string]bool
	order, submitMu sync.Mutex
	seq             atomic.Uint64

	cancel  context.CancelFunc
	workers sync.WaitGroup
}

func capacityFor(bucket string) *capacityStore {
	s := capacityCurrent.Load()
	if s == nil || s.bucket != bucket || !s.ready.Load() {
		return nil
	}
	return s
}
func openCapacity(dir, bucket string, api ObjectLayer) (*capacityStore, error) {
	if !filepath.IsAbs(dir) || !IsValidBucketName(bucket) || isMinioMetaBucketName(bucket) {
		return nil, errors.New("capacity requires absolute index path and valid new bucket")
	}
	db, e := pebble.Open(dir, &pebble.Options{})
	if e != nil {
		return nil, e
	}
	s := &capacityStore{db: db, api: api, bucket: bucket}
	raw, e := capRead(db, "Mbucket")
	if e == nil && raw != nil {
		if string(raw) != bucket {
			e = errors.New("capacity database belongs to another bucket")
		} else {
			s.ready.Store(true)
		}
	}
	if e == nil {
		var it *pebble.Iterator
		it, e = db.NewIter(&pebble.IterOptions{LowerBound: []byte("W"), UpperBound: []byte("X")})
		if e == nil {
			if it.Last() {
				if len(it.Key()) != 9 {
					e = errCapacityCorrupt
				} else {
					s.seq.Store(binary.BigEndian.Uint64(it.Key()[1:]))
				}
			}
			e = errors.Join(e, it.Close())
		}
	}
	if e != nil {
		db.Close()
		return nil, e
	}
	return s, nil
}
func (s *capacityStore) initBucket() error {
	if s.ready.Load() {
		return errors.New("capacity bucket already registered")
	}
	b := s.db.NewBatch()
	defer b.Close()
	if e := capSave(b, "Mroot", capacityNode{id: 1}); e != nil {
		return e
	}
	if e := b.Set([]byte("Mnext"), []byte(capNumber(1)), nil); e != nil {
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

// Pebble's synchronous WAL persists both the intent and its resolution.
// A pending record blocks consumption past its position, never a snapshot read.
func (s *capacityStore) prepare(path string, id uuid.UUID) (func(bool, int64) error, error) {

	s.order.Lock()
	defer s.order.Unlock()
	k := "W" + capNumber(s.seq.Add(1))

	if s.inflight == nil {
		s.inflight = map[string]bool{}
	}
	s.inflight[k] = true
	record := append([]byte{'P'}, id[:]...)
	record = append(record, path...)
	if e := s.db.Set([]byte(k), record, pebble.Sync); e != nil {
		delete(s.inflight, k)
		return nil, e
	}
	return func(success bool, size int64) error {
		defer func() { s.order.Lock(); delete(s.inflight, k); s.order.Unlock() }()
		if !success || size < 0 {
			return nil
		} // reconcile ambiguous results by identity
		record[0] = 'S'
		if id == uuid.Nil {
			record[0] = 'D'
		}
		return s.db.Set([]byte(k), binary.BigEndian.AppendUint64(record, uint64(size)), pebble.Sync)
	}, nil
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
	finish, e := s.prepare(decodeDirObject(key), id)
	if e != nil {
		return nil, e
	}
	meta[capWriteKey] = id.String()
	return func() {
		size, e := info.GetActualSize()
		if err := finish(*result == nil && e == nil, size); err != nil && *result == nil {
			*result = err
		}
	}, nil
}
func (s *capacityStore) apply(ctx context.Context, t *capTxn, v []byte) error {
	if len(v) < 18 {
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
		o, e := s.api.GetObjectInfo(ctx, s.bucket, path, ObjectOptions{NoAuditLog: true})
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
	_, e := t.change(path, false, next)
	return e
}
func (s *capacityStore) drain(ctx context.Context) (bool, error) {
	// Limit each snapshot to the completed prefix, even under sustained writes.
	s.order.Lock()
	end := "X"
	for k := range s.inflight {
		if k < end {
			end = k
		}
	}
	snap := s.db.NewSnapshot()
	s.order.Unlock()
	defer snap.Close()
	it, e := snap.NewIter(&pebble.IterOptions{LowerBound: []byte("W"), UpperBound: []byte(end)})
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
	for ok := true; ok && n < 4096; ok = it.Next() {
		if len(it.Value()) == 0 {
			return false, errCapacityCorrupt
		}
		if it.Value()[0] == 'Q' {
			if n > 0 {
				break
			}
			return true, s.detach(t, string(it.Key()), string(it.Value()[1:]))
		}
		if e = s.apply(ctx, t, it.Value()); e != nil {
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
	if e = t.b.Set([]byte("Mupdated"), []byte(time.Now().UTC().Format(time.RFC3339Nano)), nil); e != nil {
		return false, e
	}
	return it.Valid(), t.commit()
}
func (s *capacityStore) start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	s.cancel = cancel
	for _, fn := range []func(context.Context) (bool, error){s.drain, s.clean} {
		s.workers.Add(1)
		go func() {
			defer s.workers.Done()
			for ctx.Err() == nil {
				delay := 100 * time.Millisecond
				if s.ready.Load() {
					more, e := fn(ctx)
					if e != nil {
						scannerLogIf(ctx, fmt.Errorf("capacity %s: %w", s.bucket, e))
						delay = time.Second
					} else if more {
						continue
					}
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
