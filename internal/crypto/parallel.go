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
	"sync"
	"sync/atomic"

	"github.com/minio/minio/internal/ioutil"
	"github.com/minio/pkg/v3/sync/errgroup"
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

// ParallelConfig 并行分块解密配置
type ParallelConfig struct {
	Workers   int   // 并发 workers（建议 NumCPU）
	ChunkSize int64 // 分段大小（建议 1 MB）
}

// PipelineConfig 流式管道解密配置
type PipelineConfig struct {
	IOWorkers      int   // I/O 预取 workers（建议 2）
	DecryptWorkers int   // 解密 workers（建议 NumCPU）
	ChunkSize      int64 // 分段大小（建议 1 MB）
	PrefetchBuf    int   // 预取缓冲（建议 3）
}

// ioChunk I/O 阶段的分块
type ioChunk struct {
	Index     int    // 分块索引
	Data      []byte // 密文数据
	BufferPtr *[]byte
	Offset    int64 // 在文件中的偏移量
}

// decryptedChunk 解密后的分块
type decryptedChunk struct {
	Index     int    // 分块索引
	Data      []byte // 明文数据
	BufferPtr *[]byte
}

// chunkResult 分块解密结果（用于并行分块模式）
type chunkResult struct {
	Index     int    // 分块索引
	Data      []byte // 明文数据
	BufferPtr *[]byte
	Error     error // 错误信息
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

// Decrypt 执行解密，自动选择最优策略
// totalSize: 要解密的数据总大小
// baseOffset: 密文数据在文件中的起始偏移量（用于CTR计数器的正确计算）
func (p *ParallelDecryptor) Decrypt(
	ctx context.Context,
	src func(offset int64, size int64) (io.ReadCloser, error),
	dst io.Writer,
	totalSize int64,
	baseOffset int64,
) error {
	// 如果未启用并行解密，使用顺序解密
	if !p.enabled {
		return p.decryptSequential(ctx, src, dst, totalSize, baseOffset)
	}

	// 确保 baseOffset 为非负值
	if baseOffset < 0 {
		return fmt.Errorf("invalid baseOffset: %d must be >= 0", baseOffset)
	}

	// 确保总大小至少为0
	if totalSize < 0 {
		return fmt.Errorf("invalid totalSize: %d must be >= 0", totalSize)
	}

	// 自适应选择策略
	if totalSize < p.smallThreshold {
		// 小文件：顺序解密
		return p.decryptSequential(ctx, src, dst, totalSize, baseOffset)
	} else if totalSize < p.pipelineThreshold {
		// 中等文件：并行分块
		return p.decryptParallel(ctx, src, dst, totalSize, baseOffset)
	} else {
		// 大文件：流式管道
		return p.decryptPipeline(ctx, src, dst, totalSize, baseOffset)
	}
}

// decryptSequential 顺序解密（小文件，< 256 KB）
func (p *ParallelDecryptor) decryptSequential(
	ctx context.Context,
	src func(offset int64, size int64) (io.ReadCloser, error),
	dst io.Writer,
	totalSize int64,
	baseOffset int64,
) error {
	// 处理空文件
	if totalSize == 0 {
		return nil
	}

	rc, err := src(0, totalSize)
	if err != nil {
		return fmt.Errorf("sequential decrypt: failed to read: %w", err)
	}
	defer rc.Close()

	// 使用 NewCTRDecryptReaderAt 而不是 CTRDecryptReader
	// 因为密文的实际偏移量可能不是0（如tar header之后的数据段）
	decryptReader, err := NewCTRDecryptReaderAt(rc, p.key, p.iv, baseOffset)
	if err != nil {
		return fmt.Errorf("sequential decrypt: failed to create decrypt reader: %w", err)
	}
	defer decryptReader.Close()

	_, err = ioutil.Copy(dst, decryptReader)
	if err != nil {
		return fmt.Errorf("sequential decrypt: copy failed: %w", err)
	}

	return nil
}

// decryptParallel 并行分块解密（中等文件，256 KB - 10 MB）
func (p *ParallelDecryptor) decryptParallel(
	ctx context.Context,
	src func(offset int64, size int64) (io.ReadCloser, error),
	dst io.Writer,
	totalSize int64,
	baseOffset int64,
) error {
	config := ParallelConfig{
		Workers:   p.workers,
		ChunkSize: p.chunkSize,
	}

	// 计算分段数量
	numChunks := int((totalSize + config.ChunkSize - 1) / config.ChunkSize)
	if numChunks == 0 {
		return nil
	}

	// 输出 channel（带缓冲，避免阻塞）
	outputChan := make(chan *chunkResult, numChunks)

	// 启动写入 goroutine
	var writeWg sync.WaitGroup
	var writeErr atomic.Value
	writeWg.Add(1)

	go func() {
		defer writeWg.Done()
		for i := 0; i < numChunks; i++ {
			result := <-outputChan
			if result.Error != nil {
				writeErr.Store(result.Error)
				// 清理剩余的缓冲区
				for j := i + 1; j < numChunks; j++ {
					result := <-outputChan
					if result.BufferPtr != nil {
						ioutil.ODirectPoolMedium.Put(result.BufferPtr)
					}
				}
				return
			}

			if _, err := dst.Write(result.Data); err != nil {
				writeErr.Store(err)
				ioutil.ODirectPoolMedium.Put(result.BufferPtr)
				// 清理剩余的缓冲区
				for j := i + 1; j < numChunks; j++ {
					result := <-outputChan
					if result.BufferPtr != nil {
						ioutil.ODirectPoolMedium.Put(result.BufferPtr)
					}
				}
				return
			}

			// 立即释放内存
			ioutil.ODirectPoolMedium.Put(result.BufferPtr)
		}
	}()

	// 并发处理分段
	g := errgroup.WithNErrs(numChunks).WithConcurrency(config.Workers)

	for index := 0; index < numChunks; index++ {
		index := index
		g.Go(func() error {
			offset := int64(index) * config.ChunkSize
			chunkSize := config.ChunkSize
			if offset+chunkSize > totalSize {
				chunkSize = totalSize - offset
			}

			// 获取缓冲区
			bufPtr := ioutil.ODirectPoolMedium.Get()
			buf := (*bufPtr)[:chunkSize]

			// 读取密文
			rc, err := src(offset, chunkSize)
			if err != nil {
				return fmt.Errorf("parallel decrypt chunk %d: read failed: %w", index, err)
			}

			if _, err := io.ReadFull(rc, buf); err != nil {
				rc.Close()
				ioutil.ODirectPoolMedium.Put(bufPtr)
				return fmt.Errorf("parallel decrypt chunk %d: readfull failed: %w", index, err)
			}
			rc.Close()

			// 解密
			// 使用 baseOffset + offset 作为实际偏移量
			stream, err := NewCTRStreamAt(p.key, p.iv, baseOffset+offset)
			if err != nil {
				ioutil.ODirectPoolMedium.Put(bufPtr)
				return fmt.Errorf("parallel decrypt chunk %d: create stream failed: %w", index, err)
			}

			stream.XORKeyStream(buf, buf)

			// 发送到输出 channel
			outputChan <- &chunkResult{
				Index:     index,
				Data:      buf,
				BufferPtr: bufPtr,
				Error:     nil,
			}

			return nil
		}, index)
	}

	// 等待所有解密完成
	errs := g.Wait()
	close(outputChan)
	writeWg.Wait()

	// 检查错误
	if writeErr := writeErr.Load(); writeErr != nil {
		return writeErr.(error)
	}

	for _, err := range errs {
		if err != nil {
			return err
		}
	}

	return nil
}

// decryptPipeline 流式管道解密（大文件，> 10 MB）
func (p *ParallelDecryptor) decryptPipeline(
	ctx context.Context,
	src func(offset int64, size int64) (io.ReadCloser, error),
	dst io.Writer,
	totalSize int64,
	baseOffset int64,
) error {
	config := PipelineConfig{
		IOWorkers:      2,           // I/O 预取 workers
		DecryptWorkers: p.workers,   // 解密 workers
		ChunkSize:      p.chunkSize, // 分段大小
		PrefetchBuf:    3,           // 预取缓冲
	}

	// 阶段 1: I/O Prefetch Channel
	ioChan := make(chan *ioChunk, config.PrefetchBuf)

	// 启动 I/O workers
	var ioWg sync.WaitGroup
	var ioErrOnce sync.Once
	var ioErr error

	for i := 0; i < config.IOWorkers; i++ {
		ioWg.Add(1)
		go func(workerID int) {
			defer ioWg.Done()

			for chunkIndex := workerID; ; chunkIndex += config.IOWorkers {
				offset := int64(chunkIndex) * config.ChunkSize
				if offset >= totalSize {
					break
				}

				chunkSize := config.ChunkSize
				if offset+chunkSize > totalSize {
					chunkSize = totalSize - offset
				}

				// 读取密文
				rc, err := src(offset, chunkSize)
				if err != nil {
					ioErrOnce.Do(func() { ioErr = fmt.Errorf("pipeline I/O worker %d: %w", workerID, err) })
					return
				}

				// 获取缓冲区
				bufPtr := ioutil.ODirectPoolMedium.Get()
				buf := (*bufPtr)[:chunkSize]

				if _, err := io.ReadFull(rc, buf); err != nil {
					rc.Close()
					ioutil.ODirectPoolMedium.Put(bufPtr)
					ioErrOnce.Do(func() { ioErr = fmt.Errorf("pipeline I/O worker %d: readfull failed: %w", workerID, err) })
					return
				}
				rc.Close()

				// 发送到解密队列
				// 使用 baseOffset + offset 作为实际CTR计数偏移量
				select {
				case ioChan <- &ioChunk{
					Index:     chunkIndex,
					Data:      buf,
					BufferPtr: bufPtr,
					Offset:    baseOffset + offset,
				}:
				case <-ctx.Done():
					ioutil.ODirectPoolMedium.Put(bufPtr)
					return
				}
			}
		}(i)
	}

	// 阶段 2: Decrypt Channel
	decryptChan := make(chan *decryptedChunk, config.PrefetchBuf)

	// 启动解密 workers
	var decryptWg sync.WaitGroup
	var decryptErrOnce sync.Once
	var decryptErr error

	for i := 0; i < config.DecryptWorkers; i++ {
		decryptWg.Add(1)
		go func() {
			defer decryptWg.Done()

			for ioChunk := range ioChan {
				if ioErr != nil {
					// I/O 阶段出错，不再处理
					return
				}

				// 解密
				stream, err := NewCTRStreamAt(p.key, p.iv, ioChunk.Offset)
				if err != nil {
					decryptErrOnce.Do(func() { decryptErr = fmt.Errorf("pipeline decrypt: create stream failed: %w", err) })
					return
				}

				stream.XORKeyStream(ioChunk.Data, ioChunk.Data)

				// 发送到写入队列
				select {
				case decryptChan <- &decryptedChunk{
					Index:     ioChunk.Index,
					Data:      ioChunk.Data,
					BufferPtr: ioChunk.BufferPtr,
				}:
				case <-ctx.Done():
					ioutil.ODirectPoolMedium.Put(ioChunk.BufferPtr)
					return
				}
			}
		}()
	}

	// 阶段 3: 顺序写入（带缓冲排序）
	var writeWg sync.WaitGroup
	var writeErr error
	writeWg.Add(1)

	nextIndex := int64(0)
	numChunks := (totalSize + config.ChunkSize - 1) / config.ChunkSize
	// 使用 map 缓存乱序到达的块
	pendingChunks := make(map[int]*decryptedChunk, config.PrefetchBuf*2)

	go func() {
		defer writeWg.Done()

		for nextIndex < numChunks {
			select {
			case chunk, ok := <-decryptChan:
				if !ok {
					// Channel 关闭
					return
				}

				// 检查是否是期望的块
				if chunk.Index == int(nextIndex) {
					// 按顺序到达，直接写入
					if _, err := dst.Write(chunk.Data); err != nil {
						writeErr = fmt.Errorf("pipeline write: %w", err)
						ioutil.ODirectPoolMedium.Put(chunk.BufferPtr)
						return
					}
					ioutil.ODirectPoolMedium.Put(chunk.BufferPtr)
					nextIndex++

					// 检查缓存中是否有下一个块
					for {
						if cached, exists := pendingChunks[int(nextIndex)]; exists {
							if _, err := dst.Write(cached.Data); err != nil {
								writeErr = fmt.Errorf("pipeline write cached: %w", err)
								ioutil.ODirectPoolMedium.Put(cached.BufferPtr)
								return
							}
							ioutil.ODirectPoolMedium.Put(cached.BufferPtr)
							delete(pendingChunks, int(nextIndex))
							nextIndex++
						} else {
							break
						}
					}
				} else {
					// 乱序到达，放入缓存
					pendingChunks[chunk.Index] = chunk
				}

			case <-ctx.Done():
				return
			}
		}
	}()

	// 等待完成
	ioWg.Wait()
	close(ioChan)

	decryptWg.Wait()
	close(decryptChan)

	writeWg.Wait()

	// 检查错误
	if ioErr != nil {
		return ioErr
	}
	if decryptErr != nil {
		return decryptErr
	}
	if writeErr != nil {
		return writeErr
	}

	return nil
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
