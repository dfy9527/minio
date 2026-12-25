package cmd

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const deleteQueue = "dir-usage/v1/delete-queue/"

// An immutable ticket precedes staging. Its token identifies only this
// submission, including attempts that crashed before manifest publication.
func (s *usageSystem) enqueue(ctx context.Context, bucket string, j capTask) error {
	name := fmt.Sprintf("%s%s/%s/%s/%d", deleteQueue, bucket, j.ID, j.Token, j.Total)
	return saveConfig(ctx, s.api, name, []byte("1"))
}

func (s *usageSystem) reclaim(ctx context.Context, bucket, id, token, name string, total int) error {
	ctx, release, e := s.lock(ctx, "prepare/"+bucket, false)
	if e != nil {
		return e
	}
	defer release()
	t, e := s.open(ctx, bucket)
	if e != nil {
		return e
	}
	if t.manifest.DeleteTasks[id].Token == token {
		return nil
	}
	// Never reclaim an active plan. If the manifest vanished, distinguish
	// bucket removal from a damaged or temporarily unavailable snapshot.
	if t.manifest.Generation == "" {
		_, err := s.api.GetBucketInfo(ctx, bucket, BucketOptions{})
		if err == nil {
			return errCapacityCorrupt
		}
		if !isErrBucketNotFound(err) {
			return err
		}
	}
	j := capTask{Token: token}
	for start := 0; start < total; start += deletePathChunk {
		if err := deleteConfig(ctx, s.api, j.chunkPath(t.base, start)); err != nil && !errors.Is(err, errConfigNotFound) {
			return err
		}
	}
	return deleteConfig(ctx, s.api, name)
}

func (s *usageSystem) queueRound(ctx context.Context, clean bool) (bool, error) {
	return s.scanTickets(ctx, clean, s.applyTicket)
}
func (s *usageSystem) scanTickets(ctx context.Context, clean bool, apply func(context.Context, deleteTicket) (bool, error)) (bool, error) {
	var failed error
	more := false
	// Enumerate tickets only. Bucket scans are reserved for upgrade recovery.
	var names []string
	err := s.walk(ctx, minioMetaBucket, deleteQueue, func(o ObjectInfo) error { names = append(names, o.Name); return nil })
	if err != nil {
		return false, err
	}
	for _, name := range names {
		// Yield only the physical queue. Logical deductions must keep up even
		// when uploads never stop; empty queues need no peer status request.
		if clean && s.cleanupBusy(ctx) {
			break
		}
		f := strings.Split(strings.TrimPrefix(name, deleteQueue), "/")
		if len(f) != 4 || !IsValidBucketName(f[0]) || isMinioMetaBucketName(f[0]) || !validDeleteID(f[1]) || !validDeleteID(f[2]) {
			failed = errCapacityCorrupt
			continue
		}
		total, e := strconv.Atoi(f[3])
		if e != nil || total <= 0 || total > 1000000 {
			failed = errCapacityCorrupt
			continue
		}
		b, id, token := f[0], f[1], f[2]
		t, e := s.open(ctx, b)
		if e != nil {
			failed = errors.Join(failed, e)
			continue
		}
		j := t.manifest.DeleteTasks[id]
		switch {
		case j.Token != token:
			if clean {
				e = s.reclaim(ctx, b, id, token, name, total)
			}
		case clean && (j.State == "cleaning" || j.State == "done"):
			e = s.cleanDelete(ctx, b, id)
		case !clean && (j.State == "accepted" || j.State == "applying"):
			var pending bool
			pending, e = apply(ctx, deleteTicket{b, id, token})
			more = more || pending
		}
		failed = errors.Join(failed, e)
	}
	return more, failed
}

func (s *usageSystem) recoverTickets(ctx context.Context) error {
	buckets, e := s.api.ListBuckets(ctx, BucketOptions{})
	if e != nil {
		return e
	}
	var failed error
	for _, b := range buckets {
		t, e := s.open(ctx, b.Name)
		if e != nil {
			failed = errors.Join(failed, e)
			continue
		}
		for _, j := range t.manifest.DeleteTasks {
			if len(j.Chunks) == 0 {
				failed = errors.Join(failed, s.enqueue(ctx, b.Name, j))
			}
		}
	}
	return failed
}

func (s *usageSystem) queueLoop(ctx context.Context, clean bool) {
	for ctx.Err() == nil {
		_, err := s.queueRound(ctx, clean)
		scannerLogIf(ctx, err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

type deleteTicket struct{ bucket, id, token string }

func (s *usageSystem) readyDelete(v deleteTicket) {
	select {
	case s.deleteReady <- v:
	default:
	} // Durable scan covers overflow.
}

func (s *usageSystem) consumeDeletes(ctx context.Context) {
	var queue []deleteTicket
	queued := map[deleteTicket]bool{}
	push := func(v deleteTicket) {
		if !queued[v] {
			queue = append(queue, v)
			queued[v] = true
		}
	}
	var recovery, scan time.Time
	for ctx.Err() == nil {
		if time.Now().After(recovery) {
			err := s.recoverTickets(ctx)
			scannerLogIf(ctx, err)
			recovery = time.Now().Add(time.Hour)
			if err != nil {
				recovery = time.Now().Add(time.Minute)
			}
		}
		for n := len(s.deleteReady); n > 0; n-- {
			push(<-s.deleteReady)
		}
		if time.Now().After(scan) {
			_, err := s.scanTickets(ctx, false, func(_ context.Context, v deleteTicket) (bool, error) { push(v); return false, nil })
			scannerLogIf(ctx, err)
			scan = time.Now().Add(200 * time.Millisecond)
		}
		if len(queue) == 0 {
			select {
			case <-ctx.Done():
				return
			case v := <-s.deleteReady:
				push(v)
			case <-time.After(time.Until(scan)):
			}
			continue
		}
		v := queue[0]
		queue = queue[1:]
		delete(queued, v)
		more, err := s.applyTicket(ctx, v)
		scannerLogIf(ctx, err)
		if more {
			push(v)
		}
	}
}
