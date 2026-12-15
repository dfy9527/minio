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
	"context"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"

	"github.com/minio/minio/internal/ioutil"
	"golang.org/x/sync/errgroup"
)

// ParallelDecryptor 并行解密器，支持自适应选择最优解密策略
type ParallelDecryptor struct {
	key               []byte
	iv                []byte
	smallThreshold    int64 // 小文件阈值（默认 256 KB），低于此值使用顺序解密
	pipelineThreshold int64 // 大文件阈值（默认 10 MB），高于此值使用流式管道
	workers           int   // 并发 worker 数量（默认 NumCPU）
	chunkSize         int64 // 分段大小（默认 1 MB）
	enabled           bool  // 是否启用并行解密
}

// NewParallelDecryptor 创建并行解密器
func NewParallelDecryptor(key, iv []byte) *ParallelDecryptor {
	// 计算并发度：CPU 核心数 - 1（保留一个核心给系统）
	workers := runtime.NumCPU() - 1
	if workers < 1 {
		workers = 1 // 确保至少有 1 个 worker
	}

	return &ParallelDecryptor{
		key:               key,
		iv:                iv,
		smallThreshold:    256 * 1024,       // 256 KB
		pipelineThreshold: 10 * 1024 * 1024, // 10 MB
		workers:           workers,
		chunkSize:         int64(ioutil.MediumBlock), // 128 KB（匹配缓冲池大小）
		enabled:           true,
	}
}

// Decrypt preserves the legacy source callback. Storage callers use
// DecryptContext so that aborting a window also cancels outstanding reads.
func (p *ParallelDecryptor) Decrypt(ctx context.Context, src func(int64, int64) (io.ReadCloser, error), dst io.Writer, total, base int64) error {
	return p.DecryptContext(ctx, func(_ context.Context, off, n int64) (io.ReadCloser, error) { return src(off, n) }, dst, total, base)
}

func (p *ParallelDecryptor) DecryptContext(ctx context.Context, src func(context.Context, int64, int64) (io.ReadCloser, error), dst io.Writer, total, base int64) error {
	if total < 0 || base < 0 || base+total < 0 {
		return fmt.Errorf("invalid CTR range")
	}
	if err := ctx.Err(); err != nil || total == 0 {
		return err
	}
	if !p.enabled || total < p.smallThreshold {
		rc, err := src(ctx, 0, total)
		if err != nil {
			return err
		}
		defer rc.Close()
		r, err := NewCTRDecryptReaderAt(rc, p.key, p.iv, base)
		if err != nil {
			return err
		}
		_, err = io.CopyN(dst, r, total)
		if err != nil {
			return err
		}
		return ctx.Err()
	}
	// Only one window owns pooled buffers. Read failures cancel siblings.
	// Workers never write to the response or wait on an output channel.
	size := min(max(p.chunkSize, 1), int64(ioutil.MediumBlock))
	width := min(max(p.workers, 1), 8)
	if total >= p.pipelineThreshold {
		width = min(width, 4)
	}
	width = int(min(int64(width), 1+(total-1)/size))
	blocks := make([]*[]byte, width)
	for i := range blocks {
		blocks[i] = ioutil.ODirectPoolMedium.Get()
		defer ioutil.ODirectPoolMedium.Put(blocks[i])
	}
	for start := int64(0); start < total; {
		if err := ctx.Err(); err != nil {
			return err
		}
		g, c := errgroup.WithContext(ctx)
		count := int(min(int64(width), 1+(total-start-1)/size))
		for i := 0; i < count; i++ {
			off := start + int64(i)*size
			buf := (*blocks[i])[:min(size, total-off)]
			g.Go(func() error {
				rc, err := src(c, off, int64(len(buf)))
				if err != nil {
					return err
				}
				defer rc.Close()
				if _, err = io.ReadFull(rc, buf); err != nil {
					return err
				}
				stream, err := NewCTRStreamAt(p.key, p.iv, base+off)
				if err != nil {
					return err
				}
				stream.XORKeyStream(buf, buf)
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			return err
		}
		for _, block := range blocks[:count] {
			if err := ctx.Err(); err != nil {
				return err
			}
			buf := (*block)[:min(size, total-start)]
			n, err := dst.Write(buf)
			if err != nil {
				return err
			}
			if n != len(buf) {
				return io.ErrShortWrite
			}
			start += int64(n)
		}
	}
	return ctx.Err()
}

// SetSmallThreshold 设置小文件阈值
func (p *ParallelDecryptor) SetSmallThreshold(threshold int64) {
	p.smallThreshold = threshold
}

// SetPipelineThreshold 设置大文件阈值
func (p *ParallelDecryptor) SetPipelineThreshold(threshold int64) {
	p.pipelineThreshold = threshold
}

// SetWorkers 设置 worker 数量
func (p *ParallelDecryptor) SetWorkers(workers int) {
	p.workers = workers
}

// SetChunkSize 设置分段大小
func (p *ParallelDecryptor) SetChunkSize(chunkSize int64) {
	p.chunkSize = chunkSize
}

// SetEnabled 启用/禁用并行解密
func (p *ParallelDecryptor) SetEnabled(enabled bool) {
	p.enabled = enabled
}

// LoadConfigFromEnv 从环境变量加载配置
func LoadConfigFromEnv() (smallThreshold, pipelineThreshold int64, workers int, chunkSize int64, enabled bool) {
	// 默认值
	smallThreshold = 256 * 1024          // 256 KB
	pipelineThreshold = 10 * 1024 * 1024 // 10 MB
	// 默认并发度：CPU 核心数 - 1（保留一个核心给系统）
	workers = runtime.NumCPU() - 1
	if workers < 1 {
		workers = 1 // 确保至少有 1 个 worker
	}
	chunkSize = int64(ioutil.MediumBlock) // 128 KB（匹配缓冲池大小）
	enabled = true

	// MINIO_DECRYPT_SMALL_THRESHOLD
	if val := os.Getenv("MINIO_DECRYPT_SMALL_THRESHOLD"); val != "" {
		if n, err := strconv.ParseInt(val, 10, 64); err == nil && n > 0 {
			smallThreshold = n
		}
	}

	// MINIO_DECRYPT_PIPELINE_THRESHOLD
	if val := os.Getenv("MINIO_DECRYPT_PIPELINE_THRESHOLD"); val != "" {
		if n, err := strconv.ParseInt(val, 10, 64); err == nil && n > 0 {
			pipelineThreshold = n
		}
	}

	// MINIO_DECRYPT_MAX_WORKERS
	if val := os.Getenv("MINIO_DECRYPT_MAX_WORKERS"); val != "" {
		if n, err := strconv.Atoi(val); err == nil && n > 0 {
			workers = n
			// 限制最大值避免过多 goroutine
			if workers > 32 {
				workers = 32
			}
		}
	}

	// MINIO_DECRYPT_CHUNK_SIZE
	if val := os.Getenv("MINIO_DECRYPT_CHUNK_SIZE"); val != "" {
		if n, err := strconv.ParseInt(val, 10, 64); err == nil && n > 0 {
			// 确保是 16 的倍数（SM4 块大小）
			if n%16 == 0 && n <= int64(ioutil.MediumBlock) {
				// 确保不超过缓冲池大小
				chunkSize = n
			} else if n > int64(ioutil.MediumBlock) {
				// 如果配置值超过缓冲池大小，使用缓冲池大小
				chunkSize = int64(ioutil.MediumBlock)
			}
		}
	}

	// MINIO_DECRYPT_PARALLEL_ENABLED
	if val := os.Getenv("MINIO_DECRYPT_PARALLEL_ENABLED"); val != "" {
		enabled = val == "true" || val == "1" || val == "yes"
	}

	return
}

// NewParallelDecryptorFromEnv 从环境变量创建并行解密器
func NewParallelDecryptorFromEnv(key, iv []byte) *ParallelDecryptor {
	smallThreshold, pipelineThreshold, workers, chunkSize, enabled := LoadConfigFromEnv()

	p := NewParallelDecryptor(key, iv)
	p.SetSmallThreshold(smallThreshold)
	p.SetPipelineThreshold(pipelineThreshold)
	p.SetWorkers(workers)
	p.SetChunkSize(chunkSize)
	p.SetEnabled(enabled)

	return p
}
