package cmd

import (
	"bufio"
	"context"
	"encoding/binary"
	"math"
	"math/bits"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/minio/minio/internal/config/api"
)

// Both byte counters are charged in one critical section. Never wait while
// holding an object reader or a partial reservation.
type batchGetNode struct {
	sync.Mutex
	active  int
	bytes   int64
	changed chan struct{}
}

type batchGetLimits struct {
	api.BatchGetConfig
	node *batchGetNode
}

func newBatchGetLimits(cfg api.BatchGetConfig, old *batchGetLimits) *batchGetLimits {
	node := &batchGetNode{}
	if old != nil {
		node = old.node
	}
	return &batchGetLimits{cfg, node}
}

type batchGetRequest struct {
	*batchGetLimits
	bytes int64 // guarded by node
}

func (n *batchGetNode) wake() {
	if n.changed != nil {
		close(n.changed)
		n.changed = nil
	}
}

// Waiting acquires a worker and its reservation together. An active worker
// may only try to grow its reservation without blocking.
func (q *batchGetRequest) acquire(ctx context.Context, size int64, wait bool) bool {
	n := q.node
	n.Lock()
	defer n.Unlock()
	for ctx.Err() == nil {
		if q.bytes+size <= int64(q.BufferMiB)<<20 && n.bytes+size <= int64(q.NodeBufferMiB)<<20 &&
			(!wait || n.active < q.NodeWorkers) {
			if wait {
				n.active++
			}
			if size > 0 {
				n.bytes += size
				q.bytes += size
			}
			return true
		}
		if !wait {
			return false
		}
		if n.changed == nil {
			n.changed = make(chan struct{})
		}
		ch := n.changed
		n.Unlock()
		select {
		case <-ctx.Done():
		case <-ch:
		}
		n.Lock()
	}
	return false
}

func (q *batchGetRequest) release(size int64, worker bool) {
	n := q.node
	n.Lock()
	if worker {
		n.active--
	}
	n.bytes -= size
	q.bytes -= size
	n.wake()
	n.Unlock()
}

var batchGetPools [22]sync.Pool // powers of two through 2 MiB

func (q *batchGetRequest) capacity(size int64) int64 {
	if size < 0 || size > math.MaxUint32 || size > math.MaxInt || size > int64(min(q.BufferMiB, q.NodeBufferMiB))<<20 {
		return -1
	}
	if size > 0 && size <= 1<<20 {
		return 1 << bits.Len64(uint64(size-1))
	}
	return size
}

func batchGetBuffer(size, capacity int64) []byte {
	if capacity > 0 && capacity <= 2<<20 && capacity&(capacity-1) == 0 {
		if b := batchGetPools[bits.TrailingZeros64(uint64(capacity))].Get(); b != nil {
			return b.([]byte)[:size]
		}
	}
	return make([]byte, size, capacity)
}

func (q *batchGetRequest) recycle(b []byte) {
	if cap(b) > 0 && cap(b) <= 2<<20 && cap(b)&(cap(b)-1) == 0 {
		batchGetPools[bits.TrailingZeros(uint(cap(b)))].Put(b[:cap(b)])
	}
	q.release(int64(cap(b)), false)
}

type batchGetFrame struct {
	index uint32
	data  []byte
}

func (q *batchGetRequest) stream(ctx context.Context, w http.ResponseWriter, count int, read func(context.Context, int) []byte) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "no-store")
	ctl := http.NewResponseController(w)
	if _, err := w.Write([]byte("BGET\x00")); err != nil {
		return err
	}
	if err := ctl.Flush(); err != nil {
		return err
	}

	var next atomic.Int64
	var wg sync.WaitGroup
	results := make(chan batchGetFrame)
	for range min(count, q.Workers) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				i := int(next.Add(1) - 1)
				if i >= count {
					return
				}
				b := read(ctx, i)
				if b == nil {
					continue
				}
				select {
				case results <- batchGetFrame{uint32(i), b}:
				case <-ctx.Done():
					q.recycle(b)
					return
				}
			}
		}()
	}
	go func() { wg.Wait(); close(results) }()
	defer func() { cancel(); wg.Wait() }()

	out := bufio.NewWriterSize(w, q.FlushKiB<<10)
	var header [8]byte
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	first := true
	var deadline <-chan time.Time
	flush := func() error {
		timer.Stop()
		deadline = nil
		if err := out.Flush(); err != nil {
			return err
		}
		return ctl.Flush()
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline:
			if err := flush(); err != nil {
				return err
			}
		case f, ok := <-results:
			if !ok {
				if err := ctx.Err(); err != nil {
					return err
				}
				binary.BigEndian.PutUint64(header[:], 0xffffffff00000000)
				if _, err := out.Write(header[:]); err != nil {
					return err
				}
				return flush()
			}
			full := 8+len(f.data) >= out.Available()
			binary.BigEndian.PutUint32(header[:4], f.index)
			binary.BigEndian.PutUint32(header[4:], uint32(len(f.data)))
			_, err := out.Write(header[:])
			if err == nil {
				_, err = out.Write(f.data)
			}
			q.recycle(f.data)
			if err != nil {
				return err
			}
			// The first complete object should not wait for a second frame.
			if first || full {
				first = false
				if err := flush(); err != nil {
					return err
				}
			} else if deadline == nil {
				timer.Reset(time.Duration(q.FlushMS) * time.Millisecond)
				deadline = timer.C
			}
		}
	}
}
