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
	"errors"
	"fmt"
	"io"

	"github.com/minio/zipindex"
	"github.com/tinylib/msgp/msgp"
)

// deserializeArchiveFiles keeps malformed indexes from panicking the caller:
// zipindex v0.4.0 indexes the V3 CRC column without checking its length.
func deserializeArchiveFiles(data []byte) (files zipindex.Files, err error) {
	defer func() {
		if r := recover(); r != nil {
			files, err = nil, fmt.Errorf("invalid ZIP index: %v", r)
		}
	}()
	files, err = zipindex.DeserializeFiles(data)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return files, err
}

// findArchiveFile reserves io.EOF for a miss. An exact byte match always wins,
// including when the archive contains duplicate names.
func findArchiveFile(data []byte, name string) (*zipindex.File, error) {
	f, err := zipindex.FindSerialized(data, name)
	if err != io.EOF {
		return f, err
	}
	m := newArchiveMatcher(name)
	if m == nil {
		return nil, io.EOF
	}

	var match *zipindex.File
	scan := func(payload []byte, count int) error {
		files, err := deserializeArchiveFiles(payload)
		if err != nil {
			return err
		}
		if count != 0 && count != len(files) {
			return errors.New("invalid ZIP index chunk file count")
		}
		for _, file := range files {
			if m.match(file.Name, false) {
				if match != nil {
					return errAmbiguousArchivePath
				}
				// Keep only the matching file, not the whole decoded chunk.
				found := file
				match = &found
			}
		}
		return nil
	}

	if data[0] == 4 {
		lo, hi := m.bounds()
		var last string
		var total int
		for rest := data[1:]; len(rest) > 0; {
			var c archiveIndexChunk
			rest, err = c.read(rest)
			if err != nil {
				return nil, fmt.Errorf("invalid ZIP index chunk: %w", err)
			}
			if c.first < last || c.files > zipindex.MaxFiles-total {
				return nil, errors.New("invalid ZIP index chunk order or file count")
			}
			last, total = c.last, total+c.files
			if c.last >= lo && c.first <= hi {
				if err := scan(c.payload, c.files); err != nil {
					return nil, err
				}
			}
		}
	} else if err := scan(data, 0); err != nil {
		return nil, err
	}
	if match == nil {
		return nil, io.EOF
	}
	return match, nil
}

// V4 is a sequence of MessagePack maps. Leave each embedded V3 index intact
// so zipindex handles all decompression and metadata reconstruction.
type archiveIndexChunk struct {
	files       int
	first, last string
	payload     []byte
}

func (c *archiveIndexChunk) read(b []byte) ([]byte, error) {
	n, b, err := msgp.ReadMapHeaderBytes(b)
	if err != nil {
		return nil, err
	}
	var seen uint8
	for ; n > 0; n-- {
		var key []byte
		key, b, err = msgp.ReadMapKeyZC(b)
		if err != nil {
			return nil, err
		}
		var field uint8
		switch string(key) {
		case "Files":
			field = 1
			c.files, b, err = msgp.ReadIntBytes(b)
		case "First":
			field = 2
			c.first, b, err = msgp.ReadStringBytes(b)
		case "Last":
			field = 4
			c.last, b, err = msgp.ReadStringBytes(b)
		case "Payload":
			field = 8
			c.payload, b, err = msgp.ReadBytesZC(b)
		default:
			b, err = msgp.Skip(b)
		}
		if err != nil {
			return nil, err
		}
		if seen&field != 0 {
			return nil, errors.New("duplicate chunk field")
		}
		seen |= field
	}
	if seen != 15 || c.files <= 0 || c.first > c.last || len(c.payload) == 0 || c.payload[0] != 3 {
		return nil, errors.New("invalid chunk header")
	}
	return b, nil
}
