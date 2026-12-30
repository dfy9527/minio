//go:build integration

// Package minioplus tests the exported image in disposable Docker containers.
package minioplus

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7/pkg/signer"
	"golang.org/x/sync/errgroup"
)

const user = "plustest"

func docker(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("docker %s: %v", args[0], err)
	}
	return strings.TrimSpace(string(out))
}

func launch(t *testing.T, flags []string, storage string) string {
	t.Helper()
	image := os.Getenv("PLUS_IMAGE")
	if image == "" {
		image = "minio-plus:latest"
	}
	args := []string{"run", "-d", "-p", "127.0.0.1::9000", "-e", "MINIO_ROOT_USER=" + user, "-e", "MINIO_ROOT_PASSWORD", "-e", "GOMAXPROCS=2"}
	args = append(args, flags...)
	id := docker(t, append(args, image, "server", storage)...)
	t.Cleanup(func() {
		defer docker(t, "rm", "-fv", id)
		if t.Failed() {
			t.Logf("container %s: %s", id, docker(t, "logs", "--tail", "25", id))
		}
	})
	return id
}

func endpoint(t *testing.T, id, health string) string {
	t.Helper()
	url := "http://" + docker(t, "port", id, "9000/tcp")
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	client := http.Client{Timeout: 3 * time.Second}
	for ctx.Err() == nil {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/minio/health/"+health, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return url
			}
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("%s did not become %s", url, health)
	return ""
}

func TestImageReady(t *testing.T) {
	t.Setenv("MINIO_ROOT_PASSWORD", rand.Text())
	var flags []string
	if arch := os.Getenv("ARCH"); arch != "" {
		flags = []string{"--platform", "linux/" + arch}
	}
	endpoint(t, launch(t, flags, "/data"), "ready")
}

func request(ctx context.Context, method, url, body string) ([]byte, error) {
	timeout := time.Minute
	if method == http.MethodPost {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte(body))
	req.Header.Set("X-Amz-Content-Sha256", hex.EncodeToString(sum[:]))
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	req = signer.SignV4(*req, user, os.Getenv("MINIO_ROOT_PASSWORD"), "", "us-east-1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("%s %s: %s %.400s", method, url, resp.Status, data)
	}
	return data, nil
}

// Only readiness probes and the idempotent delete after node loss may
// retry while write quorum or the capacity leader is unavailable.
func transientWriteError(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "503 Service Unavailable") &&
		(strings.Contains(msg, "<Code>SlowDownWrite</Code>") ||
			strings.Contains(msg, "<Code>XMinioServerNotInitialized</Code>"))
}

func deleteAfterNodeLoss(ctx context.Context, url string) error {
	// A killed leader cannot release its lease. Allow lock expiry and
	// re-election before requiring the surviving nodes to accept writes.
	ctx, cancel := context.WithTimeout(ctx, 240*time.Second)
	defer cancel()
	for {
		_, err := request(ctx, http.MethodDelete, url, "")
		if err == nil || !transientWriteError(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("writes did not recover: %w", err)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// Cluster health can pass before every peer connection used by writes is
// established. Exercise the same capacity registration and object commit path as the workload.
func waitWritable(ctx context.Context, url string) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	for _, method := range []string{http.MethodPut, http.MethodDelete} {
		for {
			_, err := request(ctx, method, url, "ready")
			if err == nil {
				break
			}
			if !transientWriteError(err) {
				return err
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("write readiness did not recover: %w", err)
			case <-time.After(500 * time.Millisecond):
			}
		}
	}
	return nil
}

func TestClusterRecovery(t *testing.T) {
	t.Setenv("MINIO_ROOT_PASSWORD", rand.Text())
	network := "plus-test-" + strings.ToLower(rand.Text())
	docker(t, "network", "create", network)
	t.Cleanup(func() { docker(t, "network", "rm", network) })
	var ids, urls [4]string
	for i := range ids {
		name := fmt.Sprintf("node%d", i)
		ids[i] = launch(t, []string{"--network", network, "--network-alias", name, "--hostname", name}, "http://node{0...3}:9000/data")
	}
	for i, id := range ids {
		urls[i] = endpoint(t, id, "cluster")
	}
	mutate := func(i int, method, path, data string) {
		t.Helper()
		if _, err := request(t.Context(), method, urls[i]+"/plus-test"+path, data); err != nil {
			t.Fatal(err)
		}
	}
	mutate(0, http.MethodPut, "", "")
	for i, url := range urls {
		if err := waitWritable(t.Context(), fmt.Sprintf("%s/plus-test/readiness-%d", url, i)); err != nil {
			t.Fatal(err)
		}
	}
	g, ctx := errgroup.WithContext(t.Context())
	g.SetLimit(8)
	for i := range 16 {
		g.Go(func() error {
			_, err := request(ctx, http.MethodPut, fmt.Sprintf("%s/plus-test/a/b/%d", urls[i%4], i), strings.Repeat("x", i+1))
			return err
		})
	}
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}
	verify := func(url string, changed bool) {
		t.Helper()
		for i := range 16 {
			path := fmt.Sprintf("%s/plus-test/a/b/%d", url, i)
			data, err := request(t.Context(), http.MethodGet, path, "")
			if changed && i == 1 {
				if err == nil || !strings.Contains(err.Error(), "404 Not Found") {
					t.Fatalf("expected deleted key, got %v", err)
				}
				continue
			}
			want := strings.Repeat("x", i+1)
			if changed && i == 0 {
				want = "xyz"
			}
			if err != nil || string(data) != want {
				t.Fatalf("GET %s: got %q, %v", path, data, err)
			}
		}
	}
	verify(urls[1], false)
	usage := func(url string, want int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 240*time.Second)
		defer cancel()
		var raw []byte
		var err error
		for ctx.Err() == nil {
			raw, err = request(ctx, http.MethodPost, url+"/minio/admin/v3/directory-usage", `{"bucket":"plus-test","prefixes":["","a/b/"]}`)
			var result struct{ Items []struct{ Count, Size int } }
			if err == nil && json.Unmarshal(raw, &result) == nil && len(result.Items) == 2 && result.Items[0].Count == want && result.Items[1].Count == want && result.Items[0].Size == 136 && result.Items[1].Size == 136 {
				return
			}
			time.Sleep(250 * time.Millisecond)
		}
		t.Fatalf("capacity did not converge on %s: %s %v", url, raw, err)
	}
	for _, url := range urls {
		usage(url, 16)
	}
	// Only the elected consumer opens the on-disk index in a fresh cluster.
	leader := -1
	for i, id := range ids {
		if exec.CommandContext(t.Context(), "docker", "cp", id+":/data/.minio.sys/capacity-pebble-v2/CURRENT", "-").Run() == nil {
			if leader >= 0 {
				t.Fatal("multiple initial indexes")
			}
			leader = i
		}
	}
	if leader < 0 {
		t.Fatal("leader index missing")
	}
	mutate(2, http.MethodPut, "/a/b/0", "xyz")
	t.Logf("stopping leader node%d; verifying reads on node%d", leader, (leader+2)%4)
	docker(t, "kill", ids[leader])
	if err := deleteAfterNodeLoss(t.Context(), urls[(leader+1)%4]+"/plus-test/a/b/1"); err != nil {
		t.Fatal(err)
	}
	verify(urls[(leader+2)%4], true)
	usage(urls[(leader+3)%4], 15)
	docker(t, "start", ids[leader])
	restarted := endpoint(t, ids[leader], "cluster")
	verify(restarted, true)
	usage(restarted, 15)
}

func TestWaitWritable(t *testing.T) {
	for _, code := range []string{"SlowDownWrite", "XMinioServerNotInitialized", "SlowDownRead"} {
		t.Run(code, func(t *testing.T) {
			var methods []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				methods = append(methods, r.Method)
				if len(methods) == 1 || len(methods) == 3 {
					w.WriteHeader(http.StatusServiceUnavailable)
					fmt.Fprintf(w, "<Error><Code>%s</Code></Error>", code)
				}
			}))
			defer srv.Close()
			err := waitWritable(t.Context(), srv.URL+"/bucket/probe")
			if code == "SlowDownWrite" || code == "XMinioServerNotInitialized" {
				if err != nil || strings.Join(methods, ",") != "PUT,PUT,DELETE,DELETE" {
					t.Fatal(err, methods)
				}
			} else if err == nil || len(methods) != 1 {
				t.Fatal("unexpected retry", err, methods)
			}
		})
	}
	t.Run("cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if waitWritable(ctx, "http://127.0.0.1:1/bucket/probe") == nil {
			t.Fatal("cancelled probe succeeded")
		}
	})
}

func TestDeleteAfterNodeLoss(t *testing.T) {
	for _, code := range []string{"SlowDownWrite", "XMinioServerNotInitialized", "SlowDownRead"} {
		t.Run(code, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					fmt.Fprintf(w, "<Error><Code>%s</Code></Error>", code)
				}
			}))
			defer srv.Close()
			err := deleteAfterNodeLoss(t.Context(), srv.URL+"/bucket/key")
			if code == "SlowDownWrite" || code == "XMinioServerNotInitialized" {
				if err != nil || calls.Load() != 2 {
					t.Fatal(err, calls.Load())
				}
			} else if err == nil || calls.Load() != 1 {
				t.Fatal("unexpected retry", err)
			}
		})
	}
}
