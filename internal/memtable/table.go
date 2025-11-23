package memtable

import (
	"bytes"
	"sort"
	"sync"
)

// Table is a simple ordered memtable backed by a map + sorted keys snapshot for
// iterator creation.
type Table struct {
	mu        sync.RWMutex
	entries   map[string]entry
	sizeBytes int64
}

type entry struct {
	value     []byte
	tombstone bool
}

// New returns an empty memtable.
func New() *Table {
	return &Table{
		entries: make(map[string]entry),
	}
}

// Set adds or updates a key.
func (t *Table) Set(key, value []byte, tombstone bool) error {
	k := string(key)
	t.mu.Lock()
	defer t.mu.Unlock()
	valCopy := append([]byte(nil), value...)
	prev, ok := t.entries[k]
	if ok {
		t.sizeBytes -= int64(len(prev.value))
	}
	if tombstone {
		t.entries[k] = entry{tombstone: true}
	} else {
		t.entries[k] = entry{value: valCopy}
		t.sizeBytes += int64(len(valCopy))
	}
	return nil
}

// Get returns the latest value for key if present and not tombstoned.
func (t *Table) Get(key []byte) ([]byte, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	e, ok := t.entries[string(key)]
	if !ok || e.tombstone {
		return nil, false
	}
	return append([]byte(nil), e.value...), true
}

// Iterator returns a sorted iterator over non-tombstoned entries.
func (t *Table) Iterator() *Iterator {
	t.mu.RLock()
	defer t.mu.RUnlock()
	keys := make([][]byte, 0, len(t.entries))
	for k, e := range t.entries {
		if e.tombstone {
			continue
		}
		keys = append(keys, []byte(k))
	}
	sort.Slice(keys, func(i, j int) bool {
		return bytes.Compare(keys[i], keys[j]) < 0
	})
	iterEntries := make([]kv, 0, len(keys))
	for _, k := range keys {
		val := append([]byte(nil), t.entries[string(k)].value...)
		iterEntries = append(iterEntries, kv{key: k, value: val})
	}
	return &Iterator{
		entries: iterEntries,
		index:   -1,
	}
}

// ApproxSize returns the size of resident values (for flush triggers).
func (t *Table) ApproxSize() int64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.sizeBytes
}

type kv struct {
	key   []byte
	value []byte
}

// Iterator is a memtable-backed implementation of rocksdb.Iterator.
type Iterator struct {
	entries []kv
	index   int
	err     error
	closed  bool
}

func (it *Iterator) Next() bool {
	if it.closed {
		return false
	}
	it.index++
	return it.index < len(it.entries)
}

func (it *Iterator) Key() []byte {
	if it.index < 0 || it.index >= len(it.entries) {
		return nil
	}
	return append([]byte(nil), it.entries[it.index].key...)
}

func (it *Iterator) Value() []byte {
	if it.index < 0 || it.index >= len(it.entries) {
		return nil
	}
	return append([]byte(nil), it.entries[it.index].value...)
}

func (it *Iterator) Err() error {
	return it.err
}

func (it *Iterator) Close() error {
	it.closed = true
	return nil
}
