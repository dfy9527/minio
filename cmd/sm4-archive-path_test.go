package cmd

import (
	"archive/zip"
	"bytes"
	"encoding/hex"
	"encoding/xml"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/minio/minio/internal/auth"
	"github.com/minio/minio/internal/crypto"
)

func TestSM4ZIPArchivePath(t *testing.T) {
	key, iv := []byte("0123456789abcdef"), []byte("fedcba9876543210")
	t.Setenv("MINIO_SM4_CTR_SECRET_KEY", hex.EncodeToString(key))
	t.Setenv("MINIO_SM4_CTR_SECRET_IV", hex.EncodeToString(iv))
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	// GBK encodes 中 as d6 d0 and 文 as ce c4. Put both aliases before the exact entry.
	for _, entry := range []struct{ name, body string }{
		{"exact/\xd6\xd0/文.txt", "alias one"},
		{"exact/中/\xce\xc4.txt", "alias two"},
		{"exact/中/文.txt", "exact"},
		{"unique/\xd6\xd0/文.txt", "mixed"},
		{"conflict/\xd6\xd0/文.txt", "first"},
		{"conflict/中/\xce\xc4.txt", "second"},
		{"directory/\xd6\xd0/文.txt", ""},
	} {
		h := &zip.FileHeader{Name: entry.name}
		if entry.body == "" {
			// Directory mode without a trailing slash also needs to be ignored.
			h.SetMode(fs.ModeDir | 0755)
		}
		f, err := zw.CreateHeader(h)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.Write([]byte(entry.body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	stream, err := crypto.NewCTRStreamAt(key, iv, 0)
	if err != nil {
		t.Fatal(err)
	}
	stream.XORKeyStream(buf.Bytes(), buf.Bytes())
	ExecObjectLayerAPITest(ExecObjectLayerAPITestArgs{t: t, endpoints: []string{"GetObject"}, objAPITest: func(api ObjectLayer, instance, bucket string, router http.Handler, cred auth.Credentials, t *testing.T) {
		reader := mustGetPutObjReader(t, bytes.NewReader(buf.Bytes()), int64(buf.Len()), "", "")
		if _, err := api.PutObject(t.Context(), bucket, "paths.enc", reader, ObjectOptions{UserDefined: map[string]string{"x-amz-meta-secret": "zip"}}); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			path   string
			status int
			want   string
		}{
			{"exact", http.StatusOK, "exact"},
			{"unique", http.StatusOK, "mixed"},
			{"conflict", http.StatusConflict, "XMinioAmbiguousArchivePath"},
			{"directory", http.StatusNotFound, "NoSuchKey"},
			{"missing", http.StatusNotFound, "NoSuchKey"},
		} {
			url := "/" + bucket + "/paths.enc/" + tc.path + "/中/文.txt"
			req, err := newTestSignedRequestV4(http.MethodGet, url, 0, nil, cred.AccessKey, cred.SecretKey, nil)
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			got := w.Body.String()
			if w.Code != http.StatusOK {
				var response APIErrorResponse
				if err := xml.Unmarshal(w.Body.Bytes(), &response); err != nil {
					t.Fatalf("%s %s: %v: %s", instance, url, err, got)
				}
				got = response.Code
			}
			if w.Code != tc.status || got != tc.want {
				t.Errorf("%s %s: got %d %q, want %d %q", instance, url, w.Code, got, tc.status, tc.want)
			}
		}
	}})
}
