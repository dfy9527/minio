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
	"os"
	"os/exec"
	"slices"
	"strings"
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
	id := docker(t, append(args, image, "server", storage, "--dir-usage-init")...)
	t.Cleanup(func() {
		defer docker(t, "rm", "-fv", id)
		if t.Failed() {
			docker(t, "logs", "--tail", "25", id)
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

type item struct {
	Prefix      string
	Size, Count int
}

func verify(t *testing.T, url string, size, count int) {
	t.Helper()
	want := []item{{"", size, count}, {"a/", size, count}, {"a/b/", size, count}, {"ab/", 0, 0}}
	const query = `{"bucket":"plus-test","prefixes":["","a/","a/b/","ab/"]}`
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	start := time.Now()
	var last string
	for ctx.Err() == nil {
		data, err := request(ctx, http.MethodPost, url+"/minio/admin/v3/directory-usage", query)
		if err != nil {
			last = err.Error()
			t.Log(last)
		} else {
			var got struct {
				Status string
				Items  []item
			}
			if err = json.Unmarshal(data, &got); err != nil {
				t.Fatal(err)
			}
			if got.Status == "ready" && slices.Equal(got.Items, want) {
				t.Logf("verified %d bytes, %d objects after %s", size, count, time.Since(start))
				return
			}
			last = string(data)
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("expected %v; last result %s", want, last)
}

func TestClusterRecovery(t *testing.T) {
	t.Setenv("MINIO_ROOT_PASSWORD", rand.Text())
	network := "plus-test-" + strings.ToLower(rand.Text())
	docker(t, "network", "create", network)
	t.Cleanup(func() { docker(t, "network", "rm", network) })
	var ids, urls [4]string
	for i := range ids {
		name := fmt.Sprintf("node%d", i)
		ids[i] = launch(t, []string{"--network", network, "--network-alias", name, "--hostname", name, "-e", "MINIO_DIR_USAGE_INIT_ID=" + network}, "http://node{0...3}:9000/data")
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
	verify(t, urls[1], 136, 16)
	if _, err := request(t.Context(), http.MethodPut, urls[0]+"/plus-empty", ""); err != nil {
		t.Fatal(err)
	}
	const batch = `[{"bucket":"plus-test","prefixes":["a","a/"]},{"bucket":"plus-empty","prefixes":[""]},{"bucket":"plus-missing","prefixes":[""]},{"bucket":"plus-test","prefixes":[""]}]`
	data, err := request(t.Context(), http.MethodPost, urls[2]+"/minio/admin/v3/directory-usage", batch)
	if err != nil {
		t.Fatal(err)
	}
	var got []struct {
		Bucket, Status string
		Items          []item
	}
	if err = json.Unmarshal(data, &got); err != nil || len(got) != 4 || got[0].Bucket != "plus-test" || !slices.Equal(got[0].Items, []item{{"a/", 136, 16}, {"a/", 136, 16}}) || !slices.Equal(got[1].Items, []item{{"", 0, 0}}) || got[2].Status != "not_found" || !slices.Equal(got[3].Items, []item{{"", 136, 16}}) {
		t.Fatalf("unexpected multi-bucket response: %s", data)
	}
	mutate(2, http.MethodPut, "/a/b/0", "xyz")
	docker(t, "kill", ids[0])
	mutate(3, http.MethodDelete, "/a/b/1", "")
	verify(t, urls[2], 136, 15)
	docker(t, "start", ids[0])
	verify(t, endpoint(t, ids[0], "cluster"), 136, 15)
}
