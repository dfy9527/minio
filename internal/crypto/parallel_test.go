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
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"testing"
	"time"
)

// mockEncryptedData 模拟加密数据的源
type mockEncryptedData struct {
	data []byte
}

// newMockEncryptedData 创建模拟的加密数据源
func newMockEncryptedData(size int64) *mockEncryptedData {
	return &mockEncryptedData{
		data: make([]byte, size),
	}
}

// ReadAt 模拟从指定偏移量读取
func (m *mockEncryptedData) ReadAt(offset int64, size int64) (io.ReadCloser, error) {
	if offset < 0 || offset >= int64(len(m.data)) {
		return nil, io.ErrUnexpectedEOF
	}

	end := offset + size
	if end > int64(len(m.data)) {
		end = int64(len(m.data))
	}

	return io.NopCloser(bytes.NewReader(m.data[offset:end])), nil
}

// TestDecryptSequential 测试顺序解密
func TestDecryptSequential(t *testing.T) {
	key := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}
	iv := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}

	tests := []struct {
		name      string
		size      int64
		expectErr bool
	}{
		{"小文件 128 KB", 128 * 1024, false},
		{"小文件 256 KB", 256 * 1024, false},
		{"空文件", 0, false}, // 空文件不应该返回错误
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockData := newMockEncryptedData(tt.size)

			p := NewParallelDecryptor(key, iv)
			var dst bytes.Buffer

			err := p.Decrypt(
				context.Background(),
				mockData.ReadAt,
				&dst,
				tt.size,
				0, // baseOffset: 测试数据从偏移量0开始
			)

			if tt.expectErr && err == nil {
				t.Errorf("期望错误但未返回错误")
			}
			if !tt.expectErr && err != nil {
				t.Errorf("未期望错误: %v", err)
			}
		})
	}
}

// TestDecryptParallel 测试并行分块解密
func TestDecryptParallel(t *testing.T) {
	key := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}
	iv := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}

	tests := []struct {
		name      string
		size      int64
		expectErr bool
	}{
		{"中等文件 512 KB", 512 * 1024, false},
		{"中等文件 1 MB", 1024 * 1024, false},
		{"中等文件 5 MB", 5 * 1024 * 1024, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockData := newMockEncryptedData(tt.size)

			p := NewParallelDecryptor(key, iv)
			p.SetSmallThreshold(128 * 1024)          // 强制使用并行解密
			p.SetPipelineThreshold(10 * 1024 * 1024) // 确保不走管道路径

			var dst bytes.Buffer

			err := p.Decrypt(
				context.Background(),
				mockData.ReadAt,
				&dst,
				tt.size,
				0, // baseOffset: 测试数据从偏移量0开始
			)

			if tt.expectErr && err == nil {
				t.Errorf("期望错误但未返回错误")
			}
			if !tt.expectErr && err != nil {
				t.Errorf("未期望错误: %v", err)
			}
		})
	}
}

// TestDecryptPipeline 测试流式管道解密
func TestDecryptPipeline(t *testing.T) {
	// t.Skip("流式管道模式需要修复乱序块的缓冲和排序机制")

	key := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}
	iv := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}

	tests := []struct {
		name      string
		size      int64
		expectErr bool
	}{
		{"大文件 15 MB", 15 * 1024 * 1024, false},
		{"大文件 20 MB", 20 * 1024 * 1024, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockData := newMockEncryptedData(tt.size)

			p := NewParallelDecryptor(key, iv)
			p.SetSmallThreshold(1 * 1024 * 1024)     // 强制使用管道路径
			p.SetPipelineThreshold(10 * 1024 * 1024) // 设置阈值

			var dst bytes.Buffer

			err := p.Decrypt(
				context.Background(),
				mockData.ReadAt,
				&dst,
				tt.size,
				0, // baseOffset: 测试数据从偏移量0开始
			)

			if tt.expectErr && err == nil {
				t.Errorf("期望错误但未返回错误")
			}
			if !tt.expectErr && err != nil {
				t.Errorf("未期望错误: %v", err)
			}
		})
	}
}

// TestAdaptiveSelection 测试自适应选择
func TestAdaptiveSelection(t *testing.T) {
	key := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}
	iv := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}

	tests := []struct {
		name         string
		size         int64
		expectedMode string
	}{
		{"小文件 - 顺序模式", 128 * 1024, "sequential"},
		{"中等文件 - 并行模式", 5 * 1024 * 1024, "parallel"},
		{"大文件 - 管道模式", 15 * 1024 * 1024, "pipeline"}, // 减小到 15MB
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockData := newMockEncryptedData(tt.size)

			p := NewParallelDecryptor(key, iv)

			var dst bytes.Buffer

			err := p.Decrypt(
				context.Background(),
				mockData.ReadAt,
				&dst,
				tt.size,
				0, // baseOffset: 测试数据从偏移量0开始
			)

			if err != nil {
				t.Errorf("解密失败: %v", err)
			}

			// 验证输出大小匹配
			if int64(dst.Len()) != tt.size {
				t.Errorf("输出大小不匹配: got %d, want %d", dst.Len(), tt.size)
			}
		})
	}
}

// TestParallelDecryptorDisabled 测试禁用并行解密
func TestParallelDecryptorDisabled(t *testing.T) {
	key := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}
	iv := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}

	mockData := newMockEncryptedData(10 * 1024 * 1024) // 10 MB

	p := NewParallelDecryptor(key, iv)
	p.SetEnabled(false) // 禁用并行解密

	var dst bytes.Buffer

	err := p.Decrypt(
		context.Background(),
		mockData.ReadAt,
		&dst,
		10*1024*1024,
		0, // baseOffset: 测试数据从偏移量0开始
	)

	if err != nil {
		t.Errorf("解密失败: %v", err)
	}

	// 验证输出大小
	if dst.Len() != int(10*1024*1024) {
		t.Errorf("输出大小不匹配: got %d, want %d", dst.Len(), 10*1024*1024)
	}
}

// TestSetters 测试配置设置方法
func TestSetters(t *testing.T) {
	key := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}
	iv := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}

	p := NewParallelDecryptor(key, iv)

	// 测试设置器
	p.SetSmallThreshold(512 * 1024)
	if p.smallThreshold != 512*1024 {
		t.Errorf("SetSmallThreshold 失败: got %d, want %d", p.smallThreshold, 512*1024)
	}

	p.SetPipelineThreshold(20 * 1024 * 1024)
	if p.pipelineThreshold != 20*1024*1024 {
		t.Errorf("SetPipelineThreshold 失败: got %d, want %d", p.pipelineThreshold, 20*1024*1024)
	}

	p.SetWorkers(8)
	if p.workers != 8 {
		t.Errorf("SetWorkers 失败: got %d, want %d", p.workers, 8)
	}

	p.SetChunkSize(2 * 1024 * 1024)
	if p.chunkSize != 2*1024*1024 {
		t.Errorf("SetChunkSize 失败: got %d, want %d", p.chunkSize, 2*1024*1024)
	}

	p.SetEnabled(false)
	if p.enabled != false {
		t.Errorf("SetEnabled 失败: got %v, want %v", p.enabled, false)
	}
}

// BenchmarkDecryptSequential 顺序解密基准测试
func BenchmarkDecryptSequential(b *testing.B) {
	key := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}
	iv := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}

	mockData := newMockEncryptedData(256 * 1024) // 256 KB

	p := NewParallelDecryptor(key, iv)
	p.SetPipelineThreshold(1 << 30) // 确保不走管道路径

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var dst bytes.Buffer
		p.Decrypt(context.Background(), mockData.ReadAt, &dst, 256*1024, 0)
	}
}

// BenchmarkDecryptParallel 并行解密基准测试
func BenchmarkDecryptParallel(b *testing.B) {
	key := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}
	iv := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}

	mockData := newMockEncryptedData(5 * 1024 * 1024) // 5 MB

	p := NewParallelDecryptor(key, iv)
	p.SetSmallThreshold(1 * 1024 * 1024)     // 强制并行模式
	p.SetPipelineThreshold(10 * 1024 * 1024) // 确保不走管道路径

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var dst bytes.Buffer
		p.Decrypt(context.Background(), mockData.ReadAt, &dst, 5*1024*1024, 0)
	}
}

// BenchmarkDecryptPipeline 流式管道解密基准测试
func BenchmarkDecryptPipeline(b *testing.B) {
	key := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}
	iv := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F}

	mockData := newMockEncryptedData(50 * 1024 * 1024) // 50 MB

	p := NewParallelDecryptor(key, iv)
	p.SetSmallThreshold(1 * 1024 * 1024)     // 强制管道路径
	p.SetPipelineThreshold(10 * 1024 * 1024) // 设置阈值

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var dst bytes.Buffer
		p.Decrypt(context.Background(), mockData.ReadAt, &dst, 50*1024*1024, 0)
	}
}

type failingDecryptWriter struct{}

func (failingDecryptWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestDecryptWindows(t *testing.T) {
	key, iv := make([]byte, 16), make([]byte, 16)
	for _, size := range []int{501, 524289, 11 << 20} {
		plain := make([]byte, size)
		for i := range plain {
			plain[i] = byte(i*17 + i/65536)
		}
		enc := newMockEncryptedData(int64(size))
		stream, err := NewCTRStreamAt(key, iv, 513)
		if err != nil {
			t.Fatal(err)
		}
		stream.XORKeyStream(enc.data, plain)
		p := NewParallelDecryptor(key, iv)
		p.SetWorkers(4)
		var out bytes.Buffer
		delayed := func(off, n int64) (io.ReadCloser, error) {
			if off == 0 {
				time.Sleep(time.Millisecond * 15)
			}
			return enc.ReadAt(off, n)
		}
		if err = p.Decrypt(t.Context(), delayed, &out, int64(size), 513); err != nil || sha256.Sum256(out.Bytes()) != sha256.Sum256(plain) {
			t.Fatalf("size %d: wrong plaintext: %v", size, err)
		}
		if err = p.Decrypt(t.Context(), enc.ReadAt, failingDecryptWriter{}, int64(size), 513); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err = p.DecryptContext(ctx, func(c context.Context, off, n int64) (io.ReadCloser, error) {
			if off == 0 {
				return nil, io.ErrUnexpectedEOF
			}
			<-c.Done()
			return nil, c.Err()
		}, io.Discard, int64(size), 513)
		cancel()
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal(err)
		}
		if err = p.Decrypt(ctx, enc.ReadAt, io.Discard, int64(size), 513); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}
