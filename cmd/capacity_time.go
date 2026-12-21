package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"
)

// Each committed write records the latest shared deletion time observed
// under the bucket gate. All writes between two deletions share this value.
// Comparing these times avoids trusting a writer's wall clock or opts.MTime.
const capacityTimeKey = ReservedMetadataPrefix + "Capacity-Cutoff-Ns"

type cutoffKey struct{}

func cutoffPath(bucket string) string {
	return bucketMetaPrefix + "/" + bucket + "/.dir-usage-v1/cutoff"
}

func (s *usageSystem) readCutoff(ctx context.Context, bucket string) (int64, error) {
	raw, _, e := readConfigWithMetadata(ctx, s.api, cutoffPath(bucket), ObjectOptions{capacityReadOnly: true})
	if errors.Is(e, errConfigNotFound) {
		// Missing or empty is only safe before the first deletion. Recover
		// the committed floor from the manifest, including pre-upgrade tasks.
		raw, _, err := readConfigWithMetadata(ctx, s.api, bucketMetaPrefix+"/"+bucket+"/.dir-usage-v1/manifest", ObjectOptions{capacityReadOnly: true})
		if errors.Is(err, errConfigNotFound) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		var m usageManifest
		if json.Unmarshal(raw, &m) != nil || m.Generation == "" || m.HighWater < 0 {
			return 0, errCapacityCorrupt
		}
		for _, j := range m.DeleteTasks {
			if j.Cutoff <= 0 && j.State != "done" {
				return 0, errCapacityCorrupt
			}
			m.HighWater = max(m.HighWater, j.Cutoff)
		}
		return m.HighWater, nil
	}
	if e != nil {
		return 0, e
	}
	n, e := strconv.ParseInt(string(raw), 10, 64)
	if e != nil || n <= 0 {
		return 0, errCapacityCorrupt
	}
	return n, nil
}

// Caller holds the exclusive bucket gate, including final task publication.
func (s *usageSystem) advanceCutoff(ctx context.Context, bucket string) (int64, error) {
	last, e := s.readCutoff(ctx, bucket)
	if e != nil {
		return 0, e
	}
	next := max(time.Now().UnixNano(), last+1)
	if next <= last {
		return 0, errCapacityCorrupt
	}
	return next, saveConfig(ctx, s.api, cutoffPath(bucket), []byte(strconv.FormatInt(next, 10)))
}

func stampCapacityTime(ctx context.Context, meta map[string]string, opts ObjectOptions) {
	n, ok := ctx.Value(cutoffKey{}).(int64)
	if !ok || opts.DataMovement || opts.Versioned || opts.VersionSuspended || opts.VersionID != "" || opts.ReplicationRequest {
		return
	}
	meta[capacityTimeKey] = strconv.FormatInt(n, 10)
}

func (o ObjectInfo) beforeCleanup(cutoff int64) bool {
	if cutoff <= 0 {
		return false
	}
	if o.capacityTime == "" {
		return !o.ModTime.IsZero() && o.ModTime.Before(time.Unix(0, cutoff))
	}
	n, e := strconv.ParseInt(o.capacityTime, 10, 64)
	return e == nil && n >= 0 && n < cutoff
}
