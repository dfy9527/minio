package cmd

import (
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/minio/minio/internal/crypto"
	xhttp "github.com/minio/minio/internal/http"
	"github.com/minio/minio/internal/logger"
	"github.com/minio/pkg/v3/policy"
)

// BatchGetHandler streams complete objects indexed by their input position.
func (api objectAPIHandlers) BatchGetHandler(w http.ResponseWriter, r *http.Request) {
	ctx := newContext(r, w, "BatchGet")
	defer logger.AuditLog(ctx, w, r, mustGetClaimsFromToken(r))
	obj := api.ObjectAPI()
	globalAPIConfig.mu.RLock()
	limits := globalAPIConfig.batchGet
	globalAPIConfig.mu.RUnlock()
	if obj == nil || limits == nil {
		writeErrorResponse(ctx, w, errorCodes.ToAPIErr(ErrServerNotInitialized), r.URL)
		return
	}
	keys, code := parseBatchGet(ctx, r, limits.MaxObjects)
	if code != ErrNone {
		writeErrorResponse(ctx, w, errorCodes.ToAPIErr(code), r.URL)
		return
	}
	q := &batchGetRequest{batchGetLimits: limits}
	// Once the stream starts, an error is signalled by the missing end frame.
	_ = q.stream(ctx, w, len(keys), func(ctx context.Context, i int) []byte {
		return q.readObject(ctx, obj, r, keys[i])
	})
}

func parseBatchGet(ctx context.Context, r *http.Request, maxObjects int) ([]string, APIErrorCode) {
	bucket := logger.GetReqInfo(ctx).BucketName
	if !IsValidBucketName(bucket) || isMinioMetaBucketName(bucket) {
		return nil, ErrInvalidBucketName
	}
	switch getRequestAuthType(r) {
	case authTypeAnonymous:
	case authTypeSigned, authTypePresigned:
		// isReqAuthenticated verifies presigned payloads from the query only.
		if skipContentSha256Cksum(r) || len(getContentSha256Cksum(r, serviceS3)) != 64 ||
			(isRequestPresignedSignatureV4(r) && r.Form.Get(xhttp.AmzContentSha256) == "") {
			return nil, ErrAccessDenied
		}
	default:
		return nil, ErrSignatureVersionNotSupported
	}
	if code := authenticateRequest(ctx, r, policy.GetObjectAction); code != ErrNone {
		return nil, code
	}
	typ, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || typ != "application/json" || r.Form.Get("batch-get") != "" ||
		r.Form.Has(xhttp.VersionID) || r.Form.Has(xhttp.PartNumber) || r.Header.Get(xhttp.Range) != "" ||
		crypto.S3.IsRequested(r.Header) || crypto.S3KMS.IsRequested(r.Header) ||
		r.Header.Get(xhttp.AmzCopySource) != "" || crypto.SSECopy.IsRequested(r.Header) || r.Header.Get(xhttp.MinIOSourceReplicationRequest) != "" {
		return nil, ErrInvalidRequest
	}
	// Allow a fully JSON-escaped 1024-byte key per entry.
	limit := int64(maxObjects)*6148 + 2
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return nil, toAPIErrorCode(ctx, err)
	}
	if int64(len(body)) > limit {
		return nil, ErrEntityTooLarge
	}
	var keys []string
	if !utf8.Valid(body) || json.Unmarshal(body, &keys) != nil || len(keys) == 0 || len(keys) > maxObjects {
		return nil, ErrMalformedJSON
	}
	for _, key := range keys {
		if key == "" || !IsValidObjectPrefix(key) || checkObjectNameForLengthAndSlash(bucket, key) != nil {
			return nil, ErrInvalidArgument
		}
	}
	return keys, ErrNone
}

func (q *batchGetRequest) readObject(ctx context.Context, obj ObjectLayer, r *http.Request, key string) []byte {
	parent := logger.GetReqInfo(ctx)
	bucket := parent.BucketName
	ctx = logger.SetReqInfo(ctx, &logger.ReqInfo{
		API: parent.API, RequestID: parent.RequestID, DeploymentID: parent.DeploymentID,
		BucketName: bucket, ObjectName: key,
		Cred: parent.Cred, Owner: parent.Owner, Region: parent.Region,
		RemoteHost: parent.RemoteHost, Host: parent.Host, UserAgent: parent.UserAgent,
	})
	req := r.Clone(ctx)
	req.Method = http.MethodGet
	for k := range req.Form {
		if strings.HasPrefix(strings.ToLower(k), "existingobjecttag") || strings.HasPrefix(strings.ToLower(k), "requestobjecttag") {
			delete(req.Form, k)
		}
	}
	opts, err := getOpts(ctx, req, bucket, key)
	if err != nil {
		return nil
	}
	opts.FastGetObjInfo = true
	authorized := false
	opts.CheckPrecondFn = func(oi ObjectInfo) bool {
		req.Header.Del(xhttp.AmzObjectTagging)
		if oi.UserTags != "" {
			req.Header.Set(xhttp.AmzObjectTagging, oi.UserTags)
		}
		_, err := DecryptObjectInfo(&oi, req)
		authorized = err == nil && authorizeRequest(ctx, req, policy.GetObjectAction) == ErrNone
		return !authorized
	}

	var reserved int64
	for q.acquire(ctx, reserved, true) {
		authorized = false
		gr, err := obj.GetObjectNInfo(ctx, bucket, key, nil, req.Header, opts)
		if err != nil || !authorized {
			if gr != nil {
				gr.Close()
			}
			q.release(reserved, true)
			return nil
		}
		size, err := gr.ObjInfo.GetActualSize()
		needed := q.capacity(size)
		if err != nil || needed < 0 || checkGetObjectLifecycle(ctx, bucket, gr.ObjInfo).Code != "" {
			gr.Close()
			q.release(reserved, true)
			return nil
		}
		if needed > reserved && !q.acquire(ctx, needed-reserved, false) {
			gr.Close()
			q.release(reserved, true)
			reserved = needed
			continue
		}
		if reserved > needed {
			q.release(reserved-needed, false)
		}
		b := batchGetBuffer(size, needed)
		err = readBatchGetData(gr, b)
		gr.Close()
		q.release(0, true)
		if err != nil {
			q.recycle(b)
			return nil
		}
		return b
	}
	return nil
}

// A final read catches late checksum errors and stale size metadata.
func readBatchGetData(r io.Reader, b []byte) error {
	for len(b) > 0 {
		n, err := r.Read(b)
		b = b[n:]
		if err != nil {
			if err == io.EOF && len(b) == 0 {
				return nil
			}
			return err
		}
		if n == 0 {
			return io.ErrNoProgress
		}
	}
	var extra [1]byte
	// Erasure decoding can emit a zero-length write before closing the pipe.
	n, err := io.ReadFull(r, extra[:])
	if n == 0 && err == io.EOF {
		return nil
	}
	if err != nil {
		return err
	}
	return errInvalidArgument
}
