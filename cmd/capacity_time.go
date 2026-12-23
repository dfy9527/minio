package cmd

import (
	"context"
	"strconv"
	"strings"
	"time"
)

const capacityCommitKey = ReservedMetadataPrefix + "Capacity-Commit-Ns"

type usageWriteKey struct{}

func stampCapacityTime(ctx context.Context, meta map[string]string, opts ObjectOptions) {
	if ctx.Value(usageWriteKey{}) != true || opts.DataMovement || opts.Versioned || opts.VersionSuspended || opts.VersionID != "" || opts.ReplicationRequest {
		return
	}
	clearCapacityTime(meta)
	meta[capacityCommitKey] = strconv.FormatInt(time.Now().UnixNano(), 10)
}

func clearCapacityTime(meta map[string]string) {
	for k := range meta {
		if strings.EqualFold(k, capacityCommitKey) {
			delete(meta, k)
		}
	}
}

func (o ObjectInfo) objectTime() int64 {
	if o.capacityCommit == "" {
		return o.ModTime.UnixNano()
	}
	n, err := strconv.ParseInt(o.capacityCommit, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func beforeBoundary(stamp, cutoff int64) bool { return stamp > 0 && stamp < cutoff }

func (o ObjectInfo) beforeCleanup(cutoff int64) bool {
	return beforeBoundary(o.objectTime(), cutoff)
}
