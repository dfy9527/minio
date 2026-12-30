package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/cockroachdb/pebble"
)

// A planned handoff exports one consistent logical Pebble snapshot per bucket.
// Fixed slots are reused. Only a completed, matching descriptor is trusted;
// interruption, corruption or a newer mutation falls back to listing objects.
type capacityTransfer struct {
	Term   string
	Head   string
	Hashes []string
}

func (t *usageTxn) transferPath(i int) string {
	return fmt.Sprintf("%stransfer/%08d", t.base, i)
}

func (s *usageSystem) checkpoint(ctx context.Context, bucket string) error {
	c, unlock, e := s.lock(ctx, "publish/"+bucket, false)
	if e != nil {
		return e
	}
	defer unlock()
	t, e := s.open(c, bucket)
	if e != nil || t.manifest.Generation == "" {
		return e
	}
	if e = t.ensure(); e != nil {
		return e
	}
	b := t.local
	transfer := capacityTransfer{Head: b.head}
	if s.pending != nil {
		term, ok := ctx.Value(capacityTermKey{}).(capacityOwner)
		if !ok || s.pending.accepting.Load() != nil || b.head == "" {
			return errServerNotInitialized
		}
		transfer.Term = term.Term
	}
	snap := b.db.NewSnapshot()
	defer snap.Close()
	it, e := snap.NewIter(&pebble.IterOptions{LowerBound: []byte(b.prefix + "d"), UpperBound: []byte(bucket + "\x01")})
	if e != nil {
		return e
	}
	defer it.Close()
	rows := usagePart{}
	flush := func() error {
		if len(rows) == 0 {
			return nil
		}
		raw, err := json.Marshal(rows)
		if err != nil {
			return err
		}
		if err = s.fence(c, func(ctx context.Context) error {
			return saveConfig(ctx, s.api, t.transferPath(len(transfer.Hashes)), raw)
		}); err != nil {
			return err
		}
		transfer.Hashes = append(transfer.Hashes, blockHash(raw))
		clear(rows)
		return nil
	}
	for ok := it.First(); ok; ok = it.Next() {
		if e = c.Err(); e != nil {
			return e
		}
		var v usageValue
		if e = json.Unmarshal(it.Value(), &v); e != nil {
			return e
		}
		rows[strings.TrimPrefix(string(it.Key()), b.prefix)] = v
		if len(rows) >= 4096 {
			if e = flush(); e != nil {
				return e
			}
		}
	}
	if e = it.Error(); e != nil {
		return e
	}
	if e = flush(); e != nil {
		return e
	}
	raw, e := json.Marshal(transfer)
	if e != nil {
		return e
	}
	return s.fence(c, func(ctx context.Context) error { return saveConfig(ctx, s.api, t.base+"transfer/head", raw) })
}

func (t *usageTxn) importTransfer(b *bucketIndex, head string) error {
	raw, e := readConfig(t.ctx, t.sys.api, t.base+"transfer/head")
	if e != nil {
		return e
	}
	var desc capacityTransfer
	if json.Unmarshal(raw, &desc) != nil || desc.Head != head {
		return errCapacityCorrupt
	}
	if t.sys.pending != nil && (head == "" || t.transferTerm == "" || desc.Term != t.transferTerm) {
		return errCapacityCorrupt
	}
	for i, hash := range desc.Hashes {
		data, e := readConfig(t.ctx, t.sys.api, t.transferPath(i))
		if e != nil {
			return e
		}
		var rows usagePart
		if hash != blockHash(data) || json.Unmarshal(data, &rows) != nil || len(rows) == 0 {
			return errCapacityCorrupt
		}
		if e = b.write(rows, ""); e != nil {
			return e
		}
	}
	return b.write(nil, head)
}

func (t *usageTxn) recoverLocal(b *bucketIndex, head string) error {
	reset := func() error {
		b.head = ""
		b.fallback = false
		return b.db.DeleteRange([]byte(b.prefix), []byte(t.bucket+"\x01"), pebble.NoSync)
	}
	if e := reset(); e != nil {
		return e
	}
	if e := t.importTransfer(b, head); e == nil {
		return nil
	}
	if e := t.ctx.Err(); e != nil {
		return e
	}
	if e := reset(); e != nil {
		return e
	}
	// Keep the caller's changes separate. WAL replay reconciles changes made
	// while listing. Never expose an incomplete scan via the local marker.
	r := *t
	r.local = b
	r.changes = usagePart{}
	r.totals = nil
	e := r.sys.walk(r.ctx, r.bucket, "", func(o ObjectInfo) error {
		v, err := visibleUsage(o)
		if err != nil {
			return err
		}
		j, applied, err := r.boundary(o.Name)
		if err != nil {
			return err
		}
		if j.Cutoff > 0 {
			if !beforeBoundary(v.ObjectTime, j.Cutoff) {
				v.BoundaryToken = j.Token
			} else if applied {
				// Still on disk but already logically released. Preserve the candidate
				// for cleanup without adding it back to any ancestor totals.
				v.Pending = true
				r.changes["f"+o.Name] = v
			}
		}
		if !v.Pending {
			if err = r.set(o.Name, v); err != nil {
				return err
			}
		}
		if len(r.changes)+len(r.totals) >= 4096 {
			return r.stageRows(true)
		}
		return nil
	})
	if e != nil {
		return e
	}
	r.mergeTotals()
	// A listing may include writes newer than the published generation.
	// Never label it with the old generation, even if replay becomes a no-op.
	t.rebuilt = true
	return b.write(r.changes, "")
}
