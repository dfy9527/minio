package cmd

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio/internal/auth"
	"github.com/minio/minio/internal/config/api"
	"github.com/minio/minio/internal/logger"
	"github.com/minio/pkg/v3/policy"
)

func batchTestRequest() *batchGetRequest {
	return &batchGetRequest{batchGetLimits: newBatchGetLimits(api.BatchGetConfig{Workers: 4, NodeWorkers: 4, BufferMiB: 1, NodeBufferMiB: 2, FlushKiB: 1, FlushMS: 2}, nil)}
}

func checkBatchFrames(t *testing.T, body []byte, want map[uint32]string) {
	t.Helper()
	if !bytes.HasPrefix(body, []byte("BGET\x00")) {
		t.Fatalf("missing header: %.200q", body)
	}
	body = body[5:]
	for len(body) >= 8 {
		idx, n := binary.BigEndian.Uint32(body), binary.BigEndian.Uint32(body[4:])
		body = body[8:]
		if idx == 0xffffffff && n == 0 && len(body) == 0 && len(want) == 0 {
			return
		}
		s, ok := want[idx]
		if !ok || int(n) != len(s) || len(body) < len(s) || string(body[:n]) != s {
			t.Fatalf("unexpected frame %d, length %d, pending %v", idx, n, want)
		}
		delete(want, idx)
		body = body[n:]
	}
	t.Fatal("missing end frame")
}

func TestBatchGetHandler(t *testing.T) {
	ExecObjectLayerAPITest(ExecObjectLayerAPITestArgs{t: t, endpoints: []string{"GetObject"}, objAPITest: func(obj ObjectLayer, _ string, bucket string, _ http.Handler, cred auth.Credentials, t *testing.T) {
		router := initTestAPIEndPoints(obj, nil)
		for key, data := range map[string]string{"a": "abc", "empty": ""} {
			_, err := obj.PutObject(context.Background(), bucket, key, mustGetPutObjReader(t, strings.NewReader(data), int64(len(data)), "", ""), ObjectOptions{})
			if err != nil {
				t.Fatal(err)
			}
		}
		run := func(body string, anonymous, tamper bool) *httptest.ResponseRecorder {
			ak, sk := cred.AccessKey, cred.SecretKey
			if anonymous {
				ak, sk = "", ""
			}
			req, err := newTestSignedRequestV4(http.MethodPost, "/"+bucket+"?batch-get", int64(len(body)), strings.NewReader(body), ak, sk, map[string]string{"Content-Type": "application/json", "Accept-Encoding": "gzip"})
			if err != nil {
				t.Fatal(err)
			}
			if anonymous {
				req.Header.Set("Content-Type", "application/json")
			}
			if tamper {
				req.Body = io.NopCloser(strings.NewReader(`["b"]`))
			}
			req.RequestURI = req.URL.RequestURI()
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			return w
		}
		w := run(`["a","empty","missing","a"]`, false, false)
		if w.Code != 200 || w.Header().Get("Content-Encoding") != "" {
			t.Fatalf("%d %.500s", w.Code, w.Body.String())
		}
		checkBatchFrames(t, w.Body.Bytes(), map[uint32]string{0: "abc", 1: "", 3: "abc"})
		checkBatchFrames(t, run(`["a"]`, true, false).Body.Bytes(), nil)
		secret, err := getTokenSigningKey()
		if err != nil {
			t.Fatal(err)
		}
		session := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::` + bucket + `/*"},{"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::` + bucket + `/empty"}]}`
		temp, err := auth.GetNewCredentialsWithMetadata(map[string]any{"exp": time.Now().Add(time.Hour).Unix(), parentClaim: cred.AccessKey, policy.SessionPolicyName: base64.StdEncoding.EncodeToString([]byte(session))}, secret)
		if err != nil {
			t.Fatal(err)
		}
		temp.ParentUser = cred.AccessKey
		if _, err = globalIAMSys.SetTempUser(context.Background(), temp.AccessKey, temp, ""); err != nil {
			t.Fatal(err)
		}
		body := `["empty","a","a"]`
		req, err := newTestSignedRequestV4(http.MethodPost, "/"+bucket+"?batch-get", int64(len(body)), strings.NewReader(body), temp.AccessKey, temp.SecretKey, map[string]string{"Content-Type": "application/json", "X-Amz-Security-Token": temp.SessionToken})
		if err != nil {
			t.Fatal(err)
		}
		req.RequestURI = req.URL.RequestURI()
		w = httptest.NewRecorder()
		router.ServeHTTP(w, req)
		checkBatchFrames(t, w.Body.Bytes(), map[uint32]string{1: "abc", 2: "abc"})

		policyJSON, err := json.Marshal(getAnonReadOnlyObjectPolicy(bucket, "a"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = globalBucketMetadataSys.Update(context.Background(), bucket, bucketPolicyConfig, policyJSON); err != nil {
			t.Fatal(err)
		}
		checkBatchFrames(t, run(`["empty","a"]`, true, false).Body.Bytes(), map[uint32]string{1: "abc"})
		many := run("["+strings.Repeat(`"missing",`, 1000)+`"missing"]`, false, false)
		if many.Code != http.StatusOK {
			t.Fatalf("large batch rejected: %d", many.Code)
		}
		checkBatchFrames(t, many.Body.Bytes(), nil)
		testBatchGetReopen(t, bucket)
		for _, w := range []*httptest.ResponseRecorder{run(`["a"]`, false, true), run("[]", false, false), run(`[1]`, false, false), run(`["../key"]`, false, false)} {
			if w.Code < 400 || strings.HasPrefix(w.Body.String(), "BGET") {
				t.Fatalf("bad request accepted: %d %q", w.Code, w.Body.String())
			}
		}
	}})
}

// Changing the object during a budget wait must invalidate the old size.
type batchReopenLayer struct {
	ObjectLayer
	opens, closes int
	q             *batchGetRequest
}

func (o *batchReopenLayer) GetObjectNInfo(ctx context.Context, bucket, key string, rs *HTTPRangeSpec, h http.Header, opts ObjectOptions) (*GetObjectReader, error) {
	o.opens++
	value := "abc"
	if o.opens > 1 {
		value = "changed"
	}
	oi := ObjectInfo{Bucket: bucket, Name: key, Size: int64(len(value))}
	return NewGetObjectReaderFromReader(strings.NewReader(value), oi, opts, func() {
		o.closes++
		if o.closes == 1 {
			o.q.release(1<<20, false)
		}
	})
}

func testBatchGetReopen(t *testing.T, bucket string) {
	q := batchTestRequest()
	obj := &batchReopenLayer{q: q}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ctx = logger.SetReqInfo(ctx, &logger.ReqInfo{BucketName: bucket})
	if !q.acquire(ctx, 1<<20, false) {
		t.Fatal("failed to reserve buffer")
	}
	req := httptest.NewRequest("POST", "/"+bucket+"?batch-get", nil)
	b := q.readObject(ctx, obj, req, "a")
	if string(b) != "changed" || obj.opens != 2 || obj.closes != 2 {
		t.Fatalf("reopened data %q, opens %d closes %d", b, obj.opens, obj.closes)
	}
	q.recycle(b)
	if q.bytes != 0 || q.node.bytes != 0 || q.node.active != 0 {
		t.Fatal("leaked reservation")
	}
}

func TestBatchGetBudget(t *testing.T) {
	q := batchTestRequest()
	other := &batchGetRequest{batchGetLimits: q.batchGetLimits}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	const mib = 1 << 20
	if q.capacity(mib+1) != -1 || !q.acquire(ctx, mib, true) || !other.acquire(ctx, mib, true) || q.acquire(ctx, 1, false) {
		t.Fatal("invalid admission")
	}
	done := make(chan bool, 1)
	go func() { done <- q.acquire(ctx, mib, true) }()
	q.release(mib, true)
	if !<-done {
		t.Fatal("waiter did not resume")
	}
	go func() { done <- other.acquire(ctx, mib, true) }()
	cancel()
	if <-done {
		t.Fatal("admitted canceled request")
	}
	q.release(mib, true)
	other.release(mib, true)
	if q.node.bytes != 0 || q.node.active != 0 {
		t.Fatal("leaked budget")
	}
}

type batchTestWriter struct {
	*httptest.ResponseRecorder
	flushed chan struct{}
	fail    bool
}

func (w *batchTestWriter) Flush() {
	if w.Body.Len() > 5 {
		select {
		case w.flushed <- struct{}{}:
		default:
		}
	}
}
func (w *batchTestWriter) Write(p []byte) (int, error) {
	if w.fail && w.Body.Len() >= 5 {
		return 0, io.ErrClosedPipe
	}
	return w.ResponseRecorder.Write(p)
}

func TestBatchGetStream(t *testing.T) {
	for _, fail := range []bool{false, true} {
		q := batchTestRequest()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		w := &batchTestWriter{httptest.NewRecorder(), make(chan struct{}, 1), fail}
		err := q.stream(ctx, w, 2, func(ctx context.Context, i int) []byte {
			if i == 0 {
				select {
				case <-w.flushed:
				case <-ctx.Done():
					return nil
				}
			}
			if !q.acquire(ctx, 1, true) {
				return nil
			}
			q.release(0, true)
			return []byte{byte('a' + i)}
		})
		cancel()
		if fail {
			if !errors.Is(err, io.ErrClosedPipe) || w.Body.Len() != 5 {
				t.Fatalf("write failure: %v, %q", err, w.Body.String())
			}
		} else {
			if err != nil || binary.BigEndian.Uint32(w.Body.Bytes()[5:]) != 1 {
				t.Fatalf("slow first object blocked stream: %v", err)
			}
			checkBatchFrames(t, w.Body.Bytes(), map[uint32]string{0: "a", 1: "b"})
		}
		if q.node.bytes != 0 || q.node.active != 0 {
			t.Fatal("leaked resources")
		}
	}
}

func TestBatchGetReadErrors(t *testing.T) {
	for _, s := range []string{"ab", "abcd"} {
		if readBatchGetData(strings.NewReader(s), make([]byte, 3)) == nil {
			t.Fatal("accepted incorrect length")
		}
	}
}
