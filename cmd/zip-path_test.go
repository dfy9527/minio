package cmd

import (
	"archive/zip"
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/minio/minio/internal/auth"
	"github.com/minio/zipindex"
	"golang.org/x/text/encoding/simplifiedchinese"
)

func TestArchiveSegments(t *testing.T) {
	if newArchiveMatcher("a//b/") != nil || newArchiveMatcher("\xff") != nil {
		t.Fatal("unexpected fallback")
	}
	gb, err := simplifiedchinese.GB18030.NewEncoder().String("😀")
	if err != nil || len(gb) != 4 {
		t.Fatal(gb, err)
	}
	raw := "/\xd6\xd0//文/" + gb + "/"
	const name = "/中//文/😀/"
	m := newArchiveMatcher(name)
	lo, hi := m.bounds()
	if !m.match(raw, false) || lo > raw || hi < raw || m.match(strings.TrimSuffix(raw, "/"), false) || m.match(strings.Replace(raw, "//", "/", 1), true) || !m.match(raw+"x", true) {
		t.Fatal("segment matching or bounds")
	}
	if s, ok := archiveDisplayName(raw); !ok || s != name {
		t.Fatal(s, ok)
	}
}

func TestZIPListingReadback(t *testing.T) {
	info := ObjectInfo{Name: "a.zip"}
	files := zipindex.Files{{Name: "\xd6\xd0/文字"}, {Name: "中/字"}, {Name: "\xff"}, {Name: "a"}, {Name: "\xce\xc4", UncompressedSize64: 1}, {Name: "文", UncompressedSize64: 2}}
	data, err := files.Serialize()
	if err != nil {
		t.Fatal(err)
	}
	page, err := listArchivePage(files, info, "b", "", "", "/", 1, "a.zip/a")
	if err != nil || len(page.Prefixes) != 1 || page.Prefixes[0] != "a.zip/中/" || !page.IsTruncated || page.NextContinuationToken != "a.zip/中/" {
		t.Fatalf("%+v %v", page, err)
	}
	page, err = listArchivePage(files, info, "b", "", page.NextContinuationToken, "/", 1, "")
	if err != nil || len(page.Objects) != 1 || page.Objects[0].Size != 2 || page.IsTruncated {
		t.Fatalf("%+v %v", page, err)
	}
	page, err = listArchivePage(files, info, "b", "中/文", "", "", 10, "")
	if err != nil || len(page.Objects) != 1 || page.Objects[0].Name != "a.zip/中/文字" {
		t.Fatalf("%+v %v", page, err)
	}
	f, err := findArchiveFile(data, strings.TrimPrefix(page.Objects[0].Name, "a.zip/"))
	if err != nil || f.Name != "\xd6\xd0/文字" {
		t.Fatal(f, err)
	}
	files = append(files, zipindex.File{Name: "中/\xce\xc4\xd7\xd6"})
	if _, err = listArchivePage(files, info, "b", "中/文", "", "", 10, ""); err != errAmbiguousArchivePath {
		t.Fatal(err)
	}
}

func TestZIPMixedGETHEAD(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, e := range []struct{ name, body string }{{"ascii", "first"}, {"文", "utf8"}, {"\xd6\xd0/文/\xd6\xd0", "mixed"}, {"\xd6\xd0/文", "one"}, {"中/\xce\xc4", "two"}, {"\xce\xc4", "alias"}, {"\xd6\xd0", "gbk"}} {
		w, err := zw.Create(e.name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = w.Write([]byte(e.body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	ExecObjectLayerAPITest(ExecObjectLayerAPITestArgs{t: t, endpoints: []string{"GetObject", "HeadObject"}, objAPITest: func(api ObjectLayer, instance, bucket string, router http.Handler, cred auth.Credentials, t *testing.T) {
		r := mustGetPutObjReader(t, bytes.NewReader(buf.Bytes()), int64(buf.Len()), "", "")
		if _, err := api.PutObject(t.Context(), bucket, "a.zip", r, ObjectOptions{UserDefined: map[string]string{}}); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name string
			code int
			want string
		}{{"ascii", 200, "first"}, {"文", 200, "utf8"}, {"中", 200, "gbk"}, {"中/文/中", 200, "mixed"}, {"中/文", 409, "XMinioAmbiguousArchivePath"}, {"中/x", 404, "NoSuchKey"}} {
			for _, method := range []string{"GET", "HEAD"} {
				req, err := newTestSignedRequestV4(method, "/"+bucket+"/a.zip/"+tc.name+"?extract=true", 0, nil, cred.AccessKey, cred.SecretKey, nil)
				if err != nil {
					t.Fatal(err)
				}
				w := httptest.NewRecorder()
				router.ServeHTTP(w, req)
				body := w.Body.String()
				if w.Code != tc.code || (method == "HEAD" && (body != "" || tc.code != 200 && w.Header().Get(xMinIOErrCodeHeader) != tc.want)) || (method == "GET" && (tc.code == 200 && body != tc.want || tc.code != 200 && !strings.Contains(body, "<Code>"+tc.want+"</Code>"))) {
					t.Errorf("%s %s %s: %d %q %s", instance, method, tc.name, w.Code, body, w.Header().Get(xMinIOErrCodeHeader))
				}
			}
		}
	}})
}
