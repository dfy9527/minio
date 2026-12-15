// Copyright (c) 2024 MinIO, Inc.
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
	"archive/tar"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/minio/minio/internal/auth"
	"github.com/minio/minio/internal/crypto"
	xhttp "github.com/minio/minio/internal/http"
	xioutil "github.com/minio/minio/internal/ioutil"
	"github.com/minio/pkg/v3/policy"
)

// isEncryptedArchive 检查对象是否为加密归档
func isEncryptedArchive(objInfo ObjectInfo) bool {
	for k, v := range objInfo.UserDefined {
		if strings.EqualFold(k, "x-amz-meta-secret") {
			return v == "zip" || v == "tar"
		}
		if strings.EqualFold(k, archiveTypeMetadataKey) {
			return v == archiveTypeEnc
		}
	}
	return false
}

// isGzipTarPattern 检查模式是否为 gzip tar 模式
func isGzipTarPattern(pattern string) bool {
	return pattern == archiveExtTarGz+archiveSeparator || pattern == archiveExtTgz+archiveSeparator
}

// getObjectInTarFileHandler - GET Object in the tar archive file
func (api objectAPIHandlers) getObjectInTarFileHandler(ctx context.Context, objectAPI ObjectLayer, bucket, object string, w http.ResponseWriter, r *http.Request) {
	if crypto.S3.IsRequested(r.Header) || crypto.S3KMS.IsRequested(r.Header) {
		writeErrorResponse(ctx, w, errorCodes.ToAPIErr(ErrBadRequest), r.URL)
		return
	}

	pattern, _ := matchesArchivePattern(object)
	tarPath, innerObject, err := splitArchiveExtensionPath(object, pattern)
	if err != nil {
		writeErrorResponse(ctx, w, toAPIError(ctx, err), r.URL)
		return
	}

	opts, err := getOpts(ctx, r, bucket, tarPath)
	if err != nil {
		writeErrorResponse(ctx, w, toAPIError(ctx, err), r.URL)
		return
	}

	getObjectInfo := objectAPI.GetObjectInfo

	// Auth check
	if s3Error := checkRequestAuthType(ctx, r, policy.GetObjectAction, bucket, tarPath); s3Error != ErrNone {
		if getRequestAuthType(r) == authTypeAnonymous {
			if globalPolicySys.IsAllowed(policy.BucketPolicyArgs{
				Action:          policy.ListBucketAction,
				BucketName:      bucket,
				ConditionValues: getConditionValues(r, "", auth.AnonymousCredentials),
				IsOwner:         false,
			}) {
				_, err = getObjectInfo(ctx, bucket, tarPath, opts)
				if toAPIError(ctx, err).Code == "NoSuchKey" {
					s3Error = ErrNoSuchKey
				}
			}
		}
		writeErrorResponse(ctx, w, errorCodes.ToAPIErr(s3Error), r.URL)
		return
	}

	// No PartNumber or Range for extracted files
	if opts.PartNumber != 0 {
		writeErrorResponse(ctx, w, errorCodes.ToAPIErr(ErrInvalidPartNumber), r.URL)
		return
	}
	if r.Header.Get(xhttp.Range) != "" {
		writeErrorResponse(ctx, w, errorCodes.ToAPIErr(ErrInvalidRange), r.URL)
		return
	}

	tarObjInfo, err := getObjectInfo(ctx, bucket, tarPath, opts)
	if err != nil {
		writeErrorResponse(ctx, w, toAPIError(ctx, err), r.URL)
		return
	}

	// Reject encrypted archives - they must be accessed without x-minio-extract
	if isEncryptedArchive(tarObjInfo) {
		writeErrorResponse(ctx, w, errorCodes.ToAPIErr(ErrBadRequest), r.URL)
		return
	}

	isGzip := isGzipTarPattern(pattern)

	fileObjInfo, rc, err := getFileFromTarArchive(ctx, objectAPI, bucket, tarPath, innerObject, tarObjInfo.Size, opts, isGzip)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, errFileNotFound) {
			writeErrorResponse(ctx, w, errorCodes.ToAPIErr(ErrNoSuchKey), r.URL)
		} else {
			writeErrorResponse(ctx, w, toAPIError(ctx, err), r.URL)
		}
		return
	}

	defer rc.Close()
	if err = setObjectHeaders(ctx, w, fileObjInfo, nil, opts); err != nil {
		writeErrorResponse(ctx, w, toAPIError(ctx, err), r.URL)
		return
	}
	w.Header().Del(xhttp.AcceptRanges)
	setHeadGetRespHeaders(w, r.Form)

	httpWriter := xioutil.WriteOnClose(w)
	if _, err = xioutil.Copy(httpWriter, rc); err != nil {
		if !httpWriter.HasWritten() {
			writeErrorResponse(ctx, w, toAPIError(ctx, err), r.URL)
		}
		return
	}
	if err = httpWriter.Close(); err != nil {
		if !httpWriter.HasWritten() {
			writeErrorResponse(ctx, w, toAPIError(ctx, err), r.URL)
		}
	}
}

// headObjectInTarFileHandler - HEAD Object in the tar archive file
func (api objectAPIHandlers) headObjectInTarFileHandler(ctx context.Context, objectAPI ObjectLayer, bucket, object string, w http.ResponseWriter, r *http.Request) {
	if crypto.S3.IsRequested(r.Header) || crypto.S3KMS.IsRequested(r.Header) {
		writeErrorResponseHeadersOnly(w, errorCodes.ToAPIErr(ErrBadRequest))
		return
	}

	pattern, _ := matchesArchivePattern(object)
	tarPath, innerObject, err := splitArchiveExtensionPath(object, pattern)
	if err != nil {
		writeErrorResponseHeadersOnly(w, toAPIError(ctx, err))
		return
	}

	opts, err := getOpts(ctx, r, bucket, tarPath)
	if err != nil {
		writeErrorResponseHeadersOnly(w, toAPIError(ctx, err))
		return
	}

	getObjectInfo := objectAPI.GetObjectInfo

	if s3Error := checkRequestAuthType(ctx, r, policy.GetObjectAction, bucket, tarPath); s3Error != ErrNone {
		if getRequestAuthType(r) == authTypeAnonymous {
			if globalPolicySys.IsAllowed(policy.BucketPolicyArgs{
				Action:          policy.ListBucketAction,
				BucketName:      bucket,
				ConditionValues: getConditionValues(r, "", auth.AnonymousCredentials),
				IsOwner:         false,
			}) {
				_, err = getObjectInfo(ctx, bucket, tarPath, opts)
				if toAPIError(ctx, err).Code == "NoSuchKey" {
					s3Error = ErrNoSuchKey
				}
			}
		}
		errCode := errorCodes.ToAPIErr(s3Error)
		w.Header().Set(xMinIOErrCodeHeader, errCode.Code)
		w.Header().Set(xMinIOErrDescHeader, "\""+errCode.Description+"\"")
		writeErrorResponseHeadersOnly(w, errCode)
		return
	}

	if opts.PartNumber != 0 {
		writeErrorResponseHeadersOnly(w, errorCodes.ToAPIErr(ErrInvalidPartNumber))
		return
	}
	if r.Header.Get(xhttp.Range) != "" {
		writeErrorResponseHeadersOnly(w, errorCodes.ToAPIErr(ErrInvalidRange))
		return
	}

	tarObjInfo, err := getObjectInfo(ctx, bucket, tarPath, opts)
	if err != nil {
		writeErrorResponseHeadersOnly(w, toAPIError(ctx, err))
		return
	}

	if isEncryptedArchive(tarObjInfo) {
		writeErrorResponseHeadersOnly(w, errorCodes.ToAPIErr(ErrBadRequest))
		return
	}

	isGzip := isGzipTarPattern(pattern)

	// HEAD: just get metadata, no data streaming
	fileObjInfo, rc, err := getFileFromTarArchive(ctx, objectAPI, bucket, tarPath, innerObject, tarObjInfo.Size, opts, isGzip)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, errFileNotFound) {
			writeErrorResponseHeadersOnly(w, errorCodes.ToAPIErr(ErrNoSuchKey))
		} else {
			writeErrorResponseHeadersOnly(w, toAPIError(ctx, err))
		}
		return
	}
	if rc != nil {
		rc.Close()
	}

	if err = setObjectHeaders(ctx, w, fileObjInfo, nil, opts); err != nil {
		writeErrorResponseHeadersOnly(w, toAPIError(ctx, err))
		return
	}
	w.Header().Del(xhttp.AcceptRanges)
	setHeadGetRespHeaders(w, r.Form)
	w.WriteHeader(http.StatusOK)
}

// getFileFromTarArchive 从 tar 归档中查找并读取指定文件
// 支持原始 tar 和 gzip 压缩的 tar
func getFileFromTarArchive(ctx context.Context, objectAPI ObjectLayer, bucket, tarPath, targetFile string, tarSize int64, opts ObjectOptions, isGzipped bool) (ObjectInfo, io.ReadCloser, error) {
	if strings.Contains(targetFile, "..") {
		return ObjectInfo{}, nil, errFileNotFound
	}

	if isGzipped {
		return getFileFromGzipTar(ctx, objectAPI, bucket, tarPath, targetFile, opts)
	}
	return getFileFromRawTar(ctx, objectAPI, bucket, tarPath, targetFile, tarSize, opts)
}

// getFileFromRawTar 从原始 tar 中顺序扫描 header 查找文件
func getFileFromRawTar(ctx context.Context, objectAPI ObjectLayer, bucket, tarPath, targetFile string, tarSize int64, opts ObjectOptions) (ObjectInfo, io.ReadCloser, error) {
	var offset int64
	zeroBlocks := 0

	for {
		if offset+512 > tarSize {
			break
		}

		rs := &HTTPRangeSpec{Start: offset, End: offset + 511}
		gr, err := objectAPI.GetObjectNInfo(ctx, bucket, tarPath, rs, nil, opts)
		if err != nil {
			return ObjectInfo{}, nil, err
		}

		var headerBuf [512]byte
		if _, err := io.ReadFull(gr, headerBuf[:]); err != nil {
			gr.Close()
			return ObjectInfo{}, nil, err
		}
		gr.Close()

		// 检查全零 block（tar 结束标记）
		isZero := true
		for _, b := range headerBuf {
			if b != 0 {
				isZero = false
				break
			}
		}
		if isZero {
			zeroBlocks++
			if zeroBlocks >= 2 {
				break
			}
			offset += 512
			continue
		}
		zeroBlocks = 0

		// 解析文件名（offset=0, 100 字节）
		name := strings.TrimRight(string(headerBuf[:100]), "\x00")
		if name == "" {
			break
		}

		// 解析文件大小（offset=124, 12 字节）
		size := parseTarNumeric(headerBuf[124:136])
		if size < 0 || size > tarSize-offset-512 {
			return ObjectInfo{}, nil, tar.ErrHeader
		}

		// type flag at offset=156
		typeFlag := headerBuf[156]

		if name == targetFile && typeFlag != '5' { // '5' = directory
			modTime := parseTarTime(headerBuf[136:148])

			fileObjInfo := ObjectInfo{
				Bucket:      bucket,
				Name:        targetFile,
				Size:        size,
				ModTime:     modTime,
				ContentType: mime.TypeByExtension(filepath.Ext(targetFile)),
			}

			if size > 0 {
				rsData := &HTTPRangeSpec{Start: offset + 512, End: offset + 512 + size - 1}
				grData, err := objectAPI.GetObjectNInfo(ctx, bucket, tarPath, rsData, nil, opts)
				if err != nil {
					return ObjectInfo{}, nil, err
				}
				return fileObjInfo, grData, nil
			}

			return fileObjInfo, io.NopCloser(strings.NewReader("")), nil
		}

		// 跳过文件数据到下一个 header
		paddedSize := ((size + 511) / 512) * 512
		offset += 512 + paddedSize
	}

	return ObjectInfo{}, nil, errFileNotFound
}

type tarEntryReader struct {
	io.Reader
	gzipStream io.Closer
	object     io.Closer
}

func (r *tarEntryReader) Close() error {
	return errors.Join(r.gzipStream.Close(), r.object.Close())
}

// getFileFromGzipTar 从 gzip 压缩的 tar 中流式解压查找文件
func getFileFromGzipTar(ctx context.Context, objectAPI ObjectLayer, bucket, tarPath, targetFile string, opts ObjectOptions) (ObjectInfo, io.ReadCloser, error) {
	rs := &HTTPRangeSpec{Start: 0, End: -1}
	gr, err := objectAPI.GetObjectNInfo(ctx, bucket, tarPath, rs, nil, opts)
	if err != nil {
		return ObjectInfo{}, nil, err
	}

	gzr, err := gzip.NewReader(gr)
	if err != nil {
		gr.Close()
		return ObjectInfo{}, nil, err
	}

	tarReader := tar.NewReader(gzr)
	for {
		hdr, err := tarReader.Next()
		if err != nil {
			gzr.Close()
			gr.Close()
			if errors.Is(err, io.EOF) {
				return ObjectInfo{}, nil, errFileNotFound
			}
			return ObjectInfo{}, nil, err
		}

		if hdr.Name == targetFile && hdr.Typeflag != tar.TypeDir {
			fileObjInfo := ObjectInfo{
				Bucket:      bucket,
				Name:        targetFile,
				Size:        hdr.Size,
				ModTime:     hdr.ModTime,
				ContentType: mime.TypeByExtension(filepath.Ext(targetFile)),
			}

			return fileObjInfo, &tarEntryReader{tarReader, gzr, gr}, nil
		}
	}
}

// listObjectsV2InTar generates S3 listing result ListObjectsV2Info from tar file
func listObjectsV2InTar(ctx context.Context, objectAPI ObjectLayer, bucket, prefix, token, delimiter string, maxKeys int, startAfter string, h http.Header) (ListObjectsV2Info, error) {
	tarPath, _, err := splitArchiveExtensionPath(prefix, findArchivePattern(prefix))
	if err != nil {
		return ListObjectsV2Info{}, nil
	}

	tarObjInfo, err := objectAPI.GetObjectInfo(ctx, bucket, tarPath, ObjectOptions{})
	if err != nil {
		return ListObjectsV2Info{}, nil
	}

	if isEncryptedArchive(tarObjInfo) {
		return ListObjectsV2Info{}, nil
	}

	isGzip := isGzipTarPattern(findArchivePattern(prefix))

	files, err := listAllTarFiles(ctx, objectAPI, bucket, tarPath, tarObjInfo.Size, ObjectOptions{}, isGzip)
	if err != nil {
		return ListObjectsV2Info{}, nil
	}

	sort.Slice(files, func(i, j int) bool {
		return files[i].Name < files[j].Name
	})

	var (
		count           int
		isTruncated     bool
		nextToken       string
		listObjectsInfo ListObjectsV2Info
	)

	listObjectsInfo.ContinuationToken = token

	for _, file := range files {
		objName := tarObjInfo.Name + archiveSeparator + file.Name
		if objName <= startAfter || objName <= token {
			continue
		}
		if strings.HasPrefix(objName, prefix) {
			if count == maxKeys {
				isTruncated = true
				break
			}
			if delimiter != "" {
				i := strings.Index(objName[len(prefix):], delimiter)
				if i >= 0 {
					commonPrefix := objName[:len(prefix)+i+1]
					if len(listObjectsInfo.Prefixes) == 0 || commonPrefix != listObjectsInfo.Prefixes[len(listObjectsInfo.Prefixes)-1] {
						listObjectsInfo.Prefixes = append(listObjectsInfo.Prefixes, commonPrefix)
						count++
					}
					goto next
				}
			}
			listObjectsInfo.Objects = append(listObjectsInfo.Objects, ObjectInfo{
				Bucket:  bucket,
				Name:    objName,
				Size:    file.Size,
				ModTime: file.ModTime,
			})
			count++
		}
	next:
		nextToken = objName
	}

	if isTruncated {
		listObjectsInfo.IsTruncated = true
		listObjectsInfo.NextContinuationToken = nextToken
	}

	return listObjectsInfo, nil
}

// tarFileInfo 存储 tar 中文件的元信息
type tarFileInfo struct {
	Name    string
	Size    int64
	ModTime time.Time
}

// listAllTarFiles 列出 tar 归档中的所有文件
func listAllTarFiles(ctx context.Context, objectAPI ObjectLayer, bucket, tarPath string, tarSize int64, opts ObjectOptions, isGzip bool) ([]tarFileInfo, error) {
	if isGzip {
		return listAllGzipTarFiles(ctx, objectAPI, bucket, tarPath, opts)
	}
	return listAllRawTarFiles(ctx, objectAPI, bucket, tarPath, tarSize, opts)
}

// listAllRawTarFiles 列出原始 tar 中的所有文件
func listAllRawTarFiles(ctx context.Context, objectAPI ObjectLayer, bucket, tarPath string, tarSize int64, opts ObjectOptions) ([]tarFileInfo, error) {
	var files []tarFileInfo
	var offset int64
	zeroBlocks := 0

	for {
		if offset+512 > tarSize {
			break
		}

		rs := &HTTPRangeSpec{Start: offset, End: offset + 511}
		gr, err := objectAPI.GetObjectNInfo(ctx, bucket, tarPath, rs, nil, opts)
		if err != nil {
			return nil, err
		}

		var headerBuf [512]byte
		if _, err := io.ReadFull(gr, headerBuf[:]); err != nil {
			gr.Close()
			return nil, err
		}
		gr.Close()

		isZero := true
		for _, b := range headerBuf {
			if b != 0 {
				isZero = false
				break
			}
		}
		if isZero {
			zeroBlocks++
			if zeroBlocks >= 2 {
				break
			}
			offset += 512
			continue
		}
		zeroBlocks = 0

		name := strings.TrimRight(string(headerBuf[:100]), "\x00")
		if name == "" {
			break
		}

		size := parseTarNumeric(headerBuf[124:136])
		if size < 0 || size > tarSize-offset-512 {
			return nil, tar.ErrHeader
		}
		typeFlag := headerBuf[156]

		if typeFlag != '5' { // skip directories
			modTime := parseTarTime(headerBuf[136:148])
			files = append(files, tarFileInfo{
				Name:    name,
				Size:    size,
				ModTime: modTime,
			})
		}

		paddedSize := ((size + 511) / 512) * 512
		offset += 512 + paddedSize
	}

	return files, nil
}

// listAllGzipTarFiles 列出 gzip tar 中的所有文件
func listAllGzipTarFiles(ctx context.Context, objectAPI ObjectLayer, bucket, tarPath string, opts ObjectOptions) ([]tarFileInfo, error) {
	rs := &HTTPRangeSpec{Start: 0, End: -1}
	gr, err := objectAPI.GetObjectNInfo(ctx, bucket, tarPath, rs, nil, opts)
	if err != nil {
		return nil, err
	}
	defer gr.Close()

	gzr, err := gzip.NewReader(gr)
	if err != nil {
		return nil, err
	}
	defer gzr.Close()

	var files []tarFileInfo
	tarReader := tar.NewReader(gzr)
	for {
		hdr, err := tarReader.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}

		if hdr.Typeflag != tar.TypeDir {
			files = append(files, tarFileInfo{
				Name:    hdr.Name,
				Size:    hdr.Size,
				ModTime: hdr.ModTime,
			})
		}
	}

	return files, nil
}

// findArchivePattern 根据路径查找匹配的归档模式
func findArchivePattern(input string) string {
	for _, p := range archivePatternsList {
		if strings.Contains(input, p) {
			return p
		}
	}
	return ""
}
