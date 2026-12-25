// Copyright (c) 2026 MinIO, Inc.
//
// This file is part of MinIO Object Storage stack
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

package cmd

import (
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/minio/zipindex"
	"github.com/tinylib/msgp/msgp"
)

const (
	lookupUTF8 = "中文.txt"
	lookupGBK  = "\xd6\xd0\xce\xc4.txt"
)

func serializeLookupIndex(t *testing.T, files zipindex.Files, version byte) []byte {
	t.Helper()
	data, err := files.Serialize()
	if err != nil {
		t.Fatal(err)
	}
	if data[0] != version {
		t.Fatalf("got index V%d, want V%d", data[0], version)
	}
	return data
}

func TestFindArchiveFileVersions(t *testing.T) {
	want := zipindex.File{Name: lookupGBK, Offset: 1<<34 + 7, CRC32: 0xdeadbeef, CompressedSize64: 42,
		UncompressedSize64: 123, Method: 8, Flags: 8, Custom: map[string]string{"key": "value"}}
	for _, tc := range []struct {
		version byte
		size    int
	}{{1, 2}, {2, 2}, {3, 10}, {4, 25002}} {
		files := make(zipindex.Files, tc.size)
		for i := range files {
			files[i] = zipindex.File{Name: "a", Offset: int64(i) * 60, CompressedSize64: 7}
		}
		if tc.version == 2 {
			files[0].Name = strings.Repeat("a", 200)
		}
		files[len(files)-1] = want
		data := serializeLookupIndex(t, files, tc.version)
		for _, name := range []string{lookupUTF8, lookupGBK} {
			got, err := findArchiveFile(data, name)
			if err != nil || !reflect.DeepEqual(got, &want) {
				t.Fatalf("V%d lookup %q: got %+v, %v; want %+v", tc.version, name, got, err, want)
			}
		}
		for _, name := range []string{"missing", "中文", "\xff"} {
			if got, err := findArchiveFile(data, name); got != nil || err != io.EOF {
				t.Fatalf("V%d lookup %q: got %+v, %v; want miss", tc.version, name, got, err)
			}
		}
	}
}

func TestFindArchiveFilePriority(t *testing.T) {
	files := zipindex.Files{{Name: lookupGBK}, {Name: lookupGBK, Offset: 100}, {Name: lookupUTF8, Offset: 200}}
	got, err := findArchiveFile(serializeLookupIndex(t, files, 1), lookupUTF8)
	if err != nil || got.Name != lookupUTF8 || got.Offset != 200 {
		t.Fatalf("exact lookup got %+v, %v", got, err)
	}
	if got, err := findArchiveFile(serializeLookupIndex(t, files[:2], 1), lookupUTF8); got != nil || err != errAmbiguousArchivePath {
		t.Fatalf("duplicate lookup got %+v, %v", got, err)
	}
}

func TestFindArchiveFileAcrossChunks(t *testing.T) {
	// zipindex splits 25002 entries into two equal chunks by raw name.
	files := make(zipindex.Files, 25002)
	for i := range files {
		name := "a"
		if i == 12500 || i == 12501 {
			name = lookupGBK
		} else if i > 12501 {
			name = "\xff"
		}
		files[i] = zipindex.File{Name: name, Offset: int64(i) * 60}
	}
	if got, err := findArchiveFile(serializeLookupIndex(t, files, 4), lookupUTF8); got != nil || err != errAmbiguousArchivePath {
		t.Fatalf("cross-chunk duplicate got %+v, %v", got, err)
	}
}

func TestFindArchiveFileCorruption(t *testing.T) {
	chunk := func(name string, payload []byte) []byte {
		b := msgp.AppendMapHeader([]byte{4}, 4)
		b = msgp.AppendInt(msgp.AppendString(b, "Files"), 10)
		b = msgp.AppendString(msgp.AppendString(b, "First"), name)
		b = msgp.AppendString(msgp.AppendString(b, "Last"), name)
		return msgp.AppendBytes(msgp.AppendString(b, "Payload"), payload)
	}
	bad := []byte{3, 0xff}
	for _, data := range [][]byte{nil, {1}, {2, 0xff}, bad, {4, 0x80}, chunk(lookupGBK, nil), chunk(lookupGBK, []byte{2}), chunk(lookupGBK, bad)} {
		if got, err := findArchiveFile(data, lookupUTF8); got != nil || err == nil || err == io.EOF {
			t.Fatalf("corrupt index %x: got %+v, %v", data, got, err)
		}
	}
	// A bad compressed stream outside the candidate range must not be decoded.
	if got, err := findArchiveFile(chunk("a", bad), lookupUTF8); got != nil || err != io.EOF {
		t.Fatalf("unrelated chunk: got %+v, %v", got, err)
	}
}
