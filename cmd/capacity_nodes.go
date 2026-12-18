package cmd

import (
	"encoding/binary"
	"errors"
	"github.com/cockroachdb/pebble"
	"github.com/google/uuid"
	"strings"
)

// All node keys share a fixed-width parent and kind. Names retain literal S3 bytes.
type capacityNode struct {
	id          uint64
	size, count int64
	write       uuid.UUID
}

var errCapacityCorrupt = errors.New("invalid capacity index or missing write identity")

func capNumber(n uint64) string                      { return string(binary.BigEndian.AppendUint64(nil, n)) }
func capKey(parent uint64, kind, name string) string { return "N" + capNumber(parent) + kind + name }
func capRead(r pebble.Reader, k string) ([]byte, error) {
	v, c, e := r.Get([]byte(k))
	if errors.Is(e, pebble.ErrNotFound) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	b := append([]byte(nil), v...)
	return b, c.Close()
}
func capNode(r pebble.Reader, k string) (capacityNode, error) {
	b, e := capRead(r, k)
	if e != nil || b == nil {
		return capacityNode{}, e
	}
	return decodeCapacityNode(k, b)
}
func decodeCapacityNode(k string, b []byte) (capacityNode, error) {
	if len(b) != 24 {
		return capacityNode{}, errCapacityCorrupt
	}
	n := capacityNode{size: int64(binary.BigEndian.Uint64(b))}
	if len(k) >= 10 && k[0] == 'N' && k[9] == 'F' {
		copy(n.write[:], b[8:])
		n.count = 1
		if n.write == uuid.Nil {
			return n, errCapacityCorrupt
		}
	} else {
		n.id = binary.BigEndian.Uint64(b[8:])
		n.count = int64(binary.BigEndian.Uint64(b[16:]))
		if n.id == 0 || n.count < 0 {
			return n, errCapacityCorrupt
		}
	}
	if n.size < 0 {
		return n, errCapacityCorrupt
	}
	return n, nil
}
func capSave(b *pebble.Batch, k string, n capacityNode) error {
	if n.size < 0 || n.count < 0 || n.count == 0 && n.size != 0 {
		return errCapacityCorrupt
	}
	data := binary.BigEndian.AppendUint64(nil, uint64(n.size))
	if n.id != 0 {
		data = binary.BigEndian.AppendUint64(data, n.id)
		data = binary.BigEndian.AppendUint64(data, uint64(n.count))
	} else {
		if n.write == uuid.Nil {
			return errCapacityCorrupt
		}
		data = append(data, n.write[:]...)
	}
	return b.Set([]byte(k), data, nil)
}
func capDir(r pebble.Reader, p string) (capacityNode, error) {
	n, e := capNode(r, "Mroot")
	for p != "" && e == nil && n.id != 0 {
		var part string
		part, p, _ = strings.Cut(p, "/")
		n, e = capNode(r, capKey(n.id, "D", part))
	}
	return n, e
}

// Coalesce shared ancestor updates within an indexed batch.
type capTxn struct {
	b    *pebble.Batch
	dirs map[string]capacityNode
	next uint64
	scan *pebble.Iterator
}

func capBegin(db *pebble.DB) (*capTxn, error) {
	raw, e := capRead(db, "Mnext")
	if e != nil {
		return nil, e
	}
	if len(raw) != 8 {
		return nil, errCapacityCorrupt
	}
	return &capTxn{b: db.NewIndexedBatch(), dirs: map[string]capacityNode{}, next: binary.BigEndian.Uint64(raw)}, nil
}
func (t *capTxn) commit() error {
	for k, n := range t.dirs {
		if e := capSave(t.b, k, n); e != nil {
			return e
		}
	}
	if e := t.b.Set([]byte("Mnext"), []byte(capNumber(t.next)), nil); e != nil {
		return e
	}
	return t.b.Commit(pebble.Sync)
}

// A nil value detaches a subtree or file. The returned identity is owned by cleanup.
func (t *capTxn) change(path string, dir bool, value *capacityNode) (capacityNode, error) {
	var zero capacityNode
	kind := "F"
	if dir {
		kind = "D"
		path = strings.TrimSuffix(path, "/")
	}
	parts := strings.Split(path, "/")
	ancestors := make([]string, 0, len(parts))
	key := "Mroot"
	for i, name := range parts {
		n, ok := t.dirs[key]
		if !ok {
			var e error
			n, e = capNode(t.b, key)
			if e != nil {
				return zero, e
			}
			if n.id == 0 {
				if value == nil {
					return zero, nil
				}
				if key == "Mroot" {
					return zero, errCapacityCorrupt
				}
				t.next++
				n.id = t.next
			}
			t.dirs[key] = n
		}
		ancestors = append(ancestors, key)
		if i == len(parts)-1 {
			key = capKey(n.id, kind, name)
		} else {
			key = capKey(n.id, "D", name)
		}
	}
	old, ok := t.dirs[key]
	if !ok {
		var e error
		if t.scan != nil {
			// SDK paths sort by full name. Type changes and nested groups can move backwards.
			it := t.scan
			if !it.Valid() || string(it.Key()) > key || !strings.HasPrefix(string(it.Key()), key[:10]) {
				it.SeekGE([]byte(key))
			} else {
				for steps := 0; it.Valid() && string(it.Key()) < key; steps++ {
					if steps == 8 {
						it.SeekGE([]byte(key))
						break
					}
					it.Next()
				}
			}
			if e = it.Error(); e == nil && it.Valid() && string(it.Key()) == key {
				old, e = decodeCapacityNode(key, it.Value())
			}
		} else {
			old, e = capNode(t.b, key)
		}
		if e != nil {
			return zero, e
		}
	}
	var next capacityNode
	if value == nil {
		if old == zero {
			return zero, nil
		}
		delete(t.dirs, key)
		if e := t.b.Delete([]byte(key), nil); e != nil {
			return zero, e
		}
	} else {
		next = *value
		if e := capSave(t.b, key, next); e != nil {
			return zero, e
		}
	}
	for _, k := range ancestors {
		n := t.dirs[k]
		n.size += next.size - old.size
		n.count += next.count - old.count
		t.dirs[k] = n
	}
	return old, nil
}
