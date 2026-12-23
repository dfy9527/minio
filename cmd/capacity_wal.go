package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
)

const (
	walWorkers = 4
	walKeys    = 1000
	walBytes   = 1 << 20
)

type walBatch struct {
	requests []usageRequest
	data     []byte
	keys     int
}

// The worker handoff is unbuffered: while all writers are busy the
// collector can still grow one batch, up to the encoded byte/key limits.
func (s *usageSystem) writeLoop(ctx context.Context) {
	jobs := make(chan walBatch)
	var wg sync.WaitGroup
	for range walWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range jobs {
				s.register(ctx, b)
			}
		}()
	}
	defer func() {
		close(s.stopped)
		close(jobs)
		wg.Wait()
	}()
	var b walBatch
	var pending usageRequest
	for ctx.Err() == nil {
		var r usageRequest
		if pending.ready != nil {
			r = pending
			pending = usageRequest{}
		} else if len(b.requests) == 0 {
			select {
			case <-ctx.Done():
				return
			case r = <-s.requests:
			}
		} else {
			select {
			case r = <-s.requests:
			default:
				select {
				case <-ctx.Done():
					return
				case jobs <- b:
					b = walBatch{}
					continue
				case r = <-s.requests:
				}
			}
		}
		select {
		case <-r.done:
			continue
		default:
		}
		raw, err := json.Marshal(r.record)
		if err != nil {
			r.ready <- usageLease{err: err}
			continue
		}
		size := len(raw) + 2
		if len(b.requests) > 0 && (b.keys+len(r.record.Keys) > walKeys || len(b.data)+size > walBytes) {
			pending = r
		} else {
			if len(b.requests) == 0 {
				b.data = append(b.data, '[')
			} else {
				b.data = append(b.data, ',')
			}
			b.data = append(b.data, raw...)
			b.requests = append(b.requests, r)
			b.keys += len(r.record.Keys)
			if b.keys < walKeys && len(b.data)+1 < walBytes {
				continue
			}
		}
		select {
		case <-ctx.Done():
			return
		case jobs <- b:
			b = walBatch{}
		}
	}
}

// A single multi-delete can exceed the segment limit. Keep every segment
// locked and grant a single lease only after all its writes succeed.
func (s *usageSystem) register(ctx context.Context, b walBatch) {
	c, cancel := context.WithCancel(ctx)
	var releases []func()
	persist := func(data []byte) error {
		id := mustGetUUID()
		locked, release, err := s.lock(c, "batch/"+id, false)
		if err != nil {
			return err
		}
		releases = append(releases, release)
		c = locked
		return saveConfig(c, s.api, usageWAL+id, data)
	}
	var err error
	if b.keys > walKeys || len(b.data)+1 > walBytes {
		err = splitWAL(b.requests[0].record, persist)
	} else {
		err = persist(append(b.data, ']'))
	}
	if err == nil {
		err = c.Err()
	}
	for _, r := range b.requests {
		r.ready <- usageLease{ctx: c, err: err}
	}
	release := func() {
		for i := len(releases) - 1; i >= 0; i-- {
			releases[i]()
		}
		cancel()
	}
	if err != nil {
		release()
		return
	}
	go func() {
		// Cancellation invalidates the permit, but does not mean the operation
		// has returned. Only the mutation's completion closes done.
		for _, r := range b.requests {
			<-r.done
		}
		release()
		s.signal()
	}()
}

func splitWAL(r usageRecord, persist func([]byte) error) error {
	keys := r.Keys
	for len(keys) > 0 {
		n := min(len(keys), walKeys)
		for {
			r.Keys = keys[:n]
			data, err := json.Marshal([]usageRecord{r})
			if err != nil {
				return err
			}
			if len(data) <= walBytes {
				if err = persist(data); err != nil {
					return err
				}
				keys = keys[n:]
				break
			}
			if n == 1 {
				return errors.New("capacity WAL key exceeds segment limit")
			}
			n /= 2
		}
	}
	return nil
}
