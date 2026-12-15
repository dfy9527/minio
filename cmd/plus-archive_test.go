package cmd

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"hash/crc32"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/minio/minio/internal/auth"
	"github.com/minio/minio/internal/crypto"
)

func TestPlusArchive(t *testing.T) {
	key := []byte("0123456789abcdef")
	iv := []byte("fedcba9876543210")
	t.Setenv("MINIO_SM4_CTR_SECRET_KEY", hex.EncodeToString(key))
	t.Setenv("MINIO_SM4_CTR_SECRET_IV", hex.EncodeToString(iv))
	ExecObjectLayerAPITest(ExecObjectLayerAPITestArgs{t: t, endpoints: []string{"GetObject"}, objAPITest: func(api ObjectLayer, instance, bucket string, router http.Handler, cred auth.Credentials, t *testing.T) {
		check := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		const name = "inside/test.txt"
		const content = "MinIO Plus archive test"
		for _, kind := range []string{"tar", "zip"} {
			var buf bytes.Buffer
			if kind == "tar" {
				tw := tar.NewWriter(&buf)
				check(tw.WriteHeader(&tar.Header{Name: name, Mode: 0644, Size: int64(len(content))}))
				_, err := tw.Write([]byte(content))
				check(err)
				check(tw.Close())
			} else {
				zw := zip.NewWriter(&buf)
				file, err := zw.Create(name)
				check(err)
				_, err = file.Write([]byte(content))
				check(err)
				check(zw.Close())
			}
			put := func(path string, data []byte, meta map[string]string) {
				_, err := api.PutObject(t.Context(), bucket, path, mustGetPutObjReader(t, bytes.NewReader(data), int64(len(data)), "", ""), ObjectOptions{UserDefined: meta})
				check(err)
			}
			get := func(path string, signed bool, want int, body []byte) {
				t.Helper()
				url := "/" + bucket + "/" + path
				req, err := http.NewRequest(http.MethodGet, url, nil)
				check(err)
				if signed {
					req, err = newTestSignedRequestV4(http.MethodGet, url, 0, nil, cred.AccessKey, cred.SecretKey, nil)
					check(err)
				}
				w := httptest.NewRecorder()
				router.ServeHTTP(w, req)
				if w.Code != want || (body != nil && !bytes.Equal(w.Body.Bytes(), body)) {
					t.Fatalf("%s %s signed=%t got %d: %.300s", instance, path, signed, w.Code, w.Body.String())
				}
			}
			plain := "archive." + kind
			put(plain, buf.Bytes(), nil)
			get(plain+"/"+name+"?extract=true", true, 200, []byte(content))
			get(plain+"/"+name+"?extract=true", false, 403, nil)
			if kind == "tar" {
				var compressed bytes.Buffer
				gz := gzip.NewWriter(&compressed)
				_, err := gz.Write(buf.Bytes())
				check(err)
				check(gz.Close())
				for _, ext := range []string{".tar.gz", ".tgz"} {
					put("archive"+ext, compressed.Bytes(), nil)
					get("archive"+ext+"/"+name+"?extract=true", true, 200, []byte(content))
				}
			}
			ciphertext := make([]byte, buf.Len())
			ctr, err := crypto.NewCTRStreamAt(key, iv, 0)
			check(err)
			ctr.XORKeyStream(ciphertext, buf.Bytes())
			path := kind + ".enc"
			put(path, ciphertext, map[string]string{"x-amz-meta-secret": kind})
			get(path, true, 200, ciphertext)
			get(path+"/"+name, true, 200, []byte(content))
			get(path+"/"+name, false, 403, nil)
			if kind == "zip" {
				// Corrupt only the encrypted local header, leaving the directory intact.
				header := bytes.Clone(ciphertext)
				header[0] ^= 1
				put("bad-header.enc", header, map[string]string{"x-amz-meta-secret": "zip"})
				get("bad-header.enc/"+name, true, 400, nil)
				// Tamper with the central directory CRC and leave the compressed data intact.
				crc := bytes.Clone(ciphertext)
				pos := bytes.Index(buf.Bytes(), []byte{'P', 'K', 1, 2})
				if pos < 0 {
					t.Fatal("missing central directory")
				}
				crc[pos+16] ^= 1
				put("bad-crc.enc", crc, map[string]string{"x-amz-meta-secret": "zip"})
				get("bad-crc.enc/"+name, true, 400, nil)
			}
		}
	}})
}

func TestPlusZIPIntegrity(t *testing.T) {
	data := bytes.Repeat([]byte("abcd"), 65536)
	for _, bad := range []bool{false, true} {
		sum := crc32.ChecksumIEEE(data)
		if bad {
			sum++
		}
		var dst bytes.Buffer
		n, err := streamZIPEntry(&dst, bytes.NewReader(data), int64(len(data)), sum)
		if bad && (err == nil || n >= int64(len(data))) {
			t.Fatal("bad checksum accepted")
		}
		if !bad && (err != nil || !bytes.Equal(dst.Bytes(), data)) {
			t.Fatal("unexpected payload", err)
		}
	}
	var dst bytes.Buffer
	if _, err := streamZIPEntry(&dst, bytes.NewReader(data[:32]), 33, 0); err == nil {
		t.Fatal("short entry accepted")
	}
}
