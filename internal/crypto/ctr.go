// Copyright (c) 2015-2023 MinIO, Inc.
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

package crypto

import (
	"crypto/cipher"
	"encoding/hex"
	"errors"
	"io"
	"os"

	"github.com/emmansun/gmsm/sm4"
)

func ctrSecret(name string) []byte {
	b, err := hex.DecodeString(os.Getenv(name))
	if err != nil || len(b) != 16 {
		return nil
	}
	return b
}

func GetCTRSecretKey() []byte { return ctrSecret("MINIO_SM4_CTR_SECRET_KEY") }
func GetCTRSecretIV() []byte  { return ctrSecret("MINIO_SM4_CTR_SECRET_IV") }

// CTRDecryptReader 创建一个 SM4-CTR 解密读取器
func CTRDecryptReader(src io.ReadCloser, key, iv []byte) (io.ReadCloser, error) {
	if len(key) != 16 {
		return nil, errors.New("invalid key length: must be 16 bytes")
	}
	if len(iv) != sm4.BlockSize {
		return nil, errors.New("invalid IV length: must be 16 bytes")
	}

	block, err := sm4.NewCipher(key)
	if err != nil {
		return nil, err
	}

	return &ctrDecryptReader{
		src:    src,
		stream: cipher.NewCTR(block, iv),
	}, nil
}

type ctrDecryptReader struct {
	src    io.ReadCloser
	stream cipher.Stream
}

func (r *ctrDecryptReader) Read(p []byte) (n int, err error) {
	n, err = r.src.Read(p)
	if n > 0 {
		r.stream.XORKeyStream(p[:n], p[:n])
	}
	return n, err
}

func (r *ctrDecryptReader) Close() error {
	return r.src.Close()
}

// incrementCounter 将 128-bit big-endian counter 加 n（原地修改）
func incrementCounter(counter []byte, n uint64) {
	for i := len(counter) - 1; i >= 0; i-- {
		if n == 0 {
			break
		}
		nn := int(counter[i]) + int(n&0xFF)
		counter[i] = byte(nn)
		n >>= 8
		if nn > 0xFF {
			n++
		}
	}
}

// NewCTRStreamAt 创建定位在指定偏移量的 SM4-CTR cipher.Stream
// offset 是密文中的字节偏移量，支持随机访问解密
func NewCTRStreamAt(key, iv []byte, offset int64) (cipher.Stream, error) {
	if len(key) != 16 {
		return nil, errors.New("invalid key length: must be 16 bytes")
	}
	if len(iv) != sm4.BlockSize {
		return nil, errors.New("invalid IV length: must be 16 bytes")
	}

	block, err := sm4.NewCipher(key)
	if err != nil {
		return nil, err
	}

	blockIndex := offset / int64(sm4.BlockSize)
	byteInBlock := offset % int64(sm4.BlockSize)

	counter := make([]byte, sm4.BlockSize)
	copy(counter, iv)
	incrementCounter(counter, uint64(blockIndex))

	stream := cipher.NewCTR(block, counter)

	if byteInBlock > 0 {
		skip := make([]byte, byteInBlock)
		stream.XORKeyStream(skip, skip)
	}

	return stream, nil
}

// NewCTRDecryptReaderAt 创建从指定偏移量开始解密的读取器
// src 应提供从 offset 位置开始的密文数据（通过 HTTP Range 请求等）
func NewCTRDecryptReaderAt(src io.ReadCloser, key, iv []byte, offset int64) (io.ReadCloser, error) {
	stream, err := NewCTRStreamAt(key, iv, offset)
	if err != nil {
		return nil, err
	}
	return &ctrDecryptReader{src: src, stream: stream}, nil
}
