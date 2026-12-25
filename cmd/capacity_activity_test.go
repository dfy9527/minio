package cmd

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/minio/minio/internal/rest"
)

func TestCapacityActivityRegistration(t *testing.T) {
	s := newUsageSystem(nil)
	defer activeUsage.Store(activeUsage.Swap(s))
	for _, abort := range []bool{true, false} {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, finish, err := beginUsage(ctx, "bucket", false, "object")
			if err == nil {
				finish()
			}
			done <- err
		}()
		r := <-s.requests
		if !s.cleanupBusy(ctx) {
			t.Error("registration should suppress cleanup")
		}
		if abort {
			cancel()
		} else {
			r.ready <- usageLease{ctx: ctx}
		}
		err := <-done
		cancel()
		if abort && !errors.Is(err, context.Canceled) || !abort && err != nil {
			t.Fatalf("abort=%t: %v", abort, err)
		}
		if capacityForeground.Load() != 0 {
			t.Fatal("foreground count leaked after registration")
		}
	}
}

func TestCapacityActivityPeers(t *testing.T) {
	ctx := context.Background()
	peer := func(value string) *peerRESTClient {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != peerCapacityActivity {
				t.Errorf("unexpected path: %s", r.URL.Path)
			}
			_, _ = w.Write([]byte(value))
		}))
		t.Cleanup(srv.Close)
		u, err := url.Parse(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		return &peerRESTClient{restClient: rest.NewClient(u, srv.Client().Transport, func() string { return "test" })}
	}
	idle := peer("\x00")
	if peersBusy(ctx, []*peerRESTClient{idle}) {
		t.Error("idle peer blocked cleanup")
	}
	for _, other := range []*peerRESTClient{nil, peer("\x01"), peer(""), peer("\x00\x00")} {
		if !peersBusy(ctx, []*peerRESTClient{idle, other}) {
			t.Error("busy or unknown peer permitted cleanup")
		}
	}
}
