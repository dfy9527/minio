package cmd

import (
	"context"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Count outstanding uploads and WAL registrations. Only the zero transition
// matters; an upload can also have an outstanding registration.
var capacityForeground atomic.Int64

const peerCapacityActivity = "/capacity-activity"

func (s *peerRESTServer) capacityActivityHandler(w http.ResponseWriter, r *http.Request) {
	if !s.IsValid(w, r) {
		s.writeErrorResponse(w, errInvalidArgument)
		return
	}
	if capacityForeground.Load() != 0 {
		_, _ = w.Write([]byte{1})
		return
	}
	_, _ = w.Write([]byte{0})
}

// Poll only from the cleanup path, never on a foreground request. Unknown
// peers (including old binaries) defer cleanup until all report idle.
func peersBusy(ctx context.Context, peers []*peerRESTClient) bool {
	if len(peers) == 0 {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var busy atomic.Bool
	var wg sync.WaitGroup
	for _, peer := range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body, err := peer.callWithContext(ctx, peerCapacityActivity, nil, nil, 0)
			if err != nil {
				busy.Store(true)
				return
			}
			defer body.Close()
			b, err := io.ReadAll(io.LimitReader(body, 2))
			if err != nil || len(b) != 1 || b[0] != 0 {
				busy.Store(true)
			}
		}()
	}
	wg.Wait()
	return busy.Load() || ctx.Err() != nil
}

var cleanupActivity struct {
	sync.Mutex
	term  *capacityOwner
	until time.Time
	busy  bool
}

func (s *usageSystem) cleanupBusy(ctx context.Context) bool {
	if capacityForeground.Load() != 0 || ctx.Err() != nil {
		return true
	}
	if !globalIsDistErasure {
		return false
	}
	if globalNotificationSys == nil {
		return true
	}
	a := &cleanupActivity
	a.Lock()
	defer a.Unlock()
	term := s.leader.Load()
	// Cache busy responses only. An old idle response must never admit a new batch.
	if !a.busy || a.term != term || time.Now().After(a.until) {
		a.term = term
		a.busy = peersBusy(ctx, globalNotificationSys.peerClients)
		a.until = time.Now().Add(100 * time.Millisecond)
	}
	return a.busy || capacityForeground.Load() != 0 || ctx.Err() != nil
}
