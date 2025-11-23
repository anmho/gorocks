package rocksdb

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"sync"

	"github.com/andrewho/gorocks/internal/compaction"
	"github.com/andrewho/gorocks/internal/memtable"
	"github.com/andrewho/gorocks/internal/sstable"
	"github.com/andrewho/gorocks/internal/wal"
)

// DB is the primary handle for manipulating a RocksDB-style datastore.
// It orchestrates WAL persistence, memtables, and background flush/compaction.
type DB struct {
	mu      sync.RWMutex
	opts    Options
	closed  bool
	wal     *wal.Log
	mem     *memtable.Table
	immut   []*memtable.Table
	manager *compaction.Manager
	tables  []*sstable.Table

	nextTableID   uint64
	backgroundErr error
}

// WriteOptions mirrors RocksDB's WriteOptions, allowing callers to choose
// synchronous WAL fsync semantics.
type WriteOptions struct {
	Sync bool
}

// ReadOptions controls iterator- and Get-specific behaviors (e.g., snapshot).
type ReadOptions struct {
	Snapshot *Snapshot
}

// Snapshot represents a consistent view captured at a specific sequence number.
type Snapshot struct {
	sequence uint64
}

// Open instantiates a DB with the supplied options.
func Open(opts Options) (*DB, error) {
	if opts.Dir == "" {
		return nil, errors.New("rocksdb: Options.Dir must be set")
	}
	opts = applyDefaults(opts)
	log, err := wal.Open(filepath.Join(opts.Dir, "wal"))
	if err != nil {
		return nil, fmt.Errorf("rocksdb: open wal: %w", err)
	}
	mem := memtable.New()
	db := &DB{
		opts:    opts,
		wal:     log,
		mem:     mem,
		manager: compaction.New(),
	}
	if err := db.replayWAL(); err != nil {
		_ = log.Close()
		return nil, err
	}
	return db, nil
}

// Close flushes outstanding data, stops background jobs, and releases resources.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	var errs []error
	if db.wal != nil {
		if err := db.wal.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if db.manager != nil {
		if err := db.manager.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

// Put writes a single key/value pair. Future versions will fan out into the
// WAL, mutable memtable, and compaction triggers.
func (db *DB) Put(ctx context.Context, wo WriteOptions, key, value []byte) error {
	return db.write(ctx, wo, key, value, false)
}

// Get retrieves the newest value for key or returns ErrNotFound.
func (db *DB) Get(ctx context.Context, ro ReadOptions, key []byte) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, errors.New("rocksdb: database is closed")
	}
	if db.mem != nil {
		if val, ok := db.mem.Get(key); ok {
			return val, nil
		}
	}
	for i := len(db.immut) - 1; i >= 0; i-- {
		if val, ok := db.immut[i].Get(key); ok {
			return val, nil
		}
	}
	for _, tbl := range db.tables {
		val, ok, err := tbl.Get(key)
		if err != nil {
			return nil, fmt.Errorf("rocksdb: table get: %w", err)
		}
		if ok {
			return val, nil
		}
	}
	return nil, ErrNotFound
}

// Delete logically removes a key by writing a tombstone.
func (db *DB) Delete(ctx context.Context, wo WriteOptions, key []byte) error {
	return db.write(ctx, wo, key, nil, true)
}

// Write applies all operations in the batch atomically.
func (db *DB) Write(ctx context.Context, wo WriteOptions, batch *WriteBatch) error {
	if batch == nil || len(batch.ops) == 0 {
		return nil
	}
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return errors.New("rocksdb: database is closed")
	}
	if db.backgroundErr != nil {
		err := db.backgroundErr
		db.mu.Unlock()
		return fmt.Errorf("rocksdb: background error: %w", err)
	}
	// Append all batch operations to WAL
	for _, op := range batch.ops {
		rec := wal.Record{
			Key:       append([]byte(nil), op.key...),
			Value:     append([]byte(nil), op.value...),
			Tombstone: op.del,
		}
		if err := db.wal.Append(rec); err != nil {
			db.mu.Unlock()
			return fmt.Errorf("rocksdb: wal append: %w", err)
		}
	}
	if wo.Sync {
		if err := db.wal.Sync(); err != nil {
			db.mu.Unlock()
			return fmt.Errorf("rocksdb: wal sync: %w", err)
		}
	}
	// Apply all operations to memtable
	for _, op := range batch.ops {
		if err := db.mem.Set(op.key, op.value, op.del); err != nil {
			db.mu.Unlock()
			return fmt.Errorf("rocksdb: memtable set: %w", err)
		}
	}
	flushTargets := db.maybeRotateLocked()
	db.mu.Unlock()
	db.scheduleFlushes(flushTargets)
	return nil
}

// NewIterator exposes a merged view of memtables and SSTables.
func (db *DB) NewIterator(ro ReadOptions) (Iterator, error) {
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return nil, errors.New("rocksdb: database is closed")
	}
	mem := db.mem
	immut := append([]*memtable.Table(nil), db.immut...)
	tables := append([]*sstable.Table(nil), db.tables...)
	db.mu.RUnlock()

	entries, err := buildIteratorEntries(mem, immut, tables)
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return emptyIterator{}, nil
	}
	return &sliceIterator{entries: entries, index: -1}, nil
}

// ErrNotFound mirrors RocksDB's status code when a key is absent.
var ErrNotFound = errors.New("rocksdb: not found")

func (db *DB) write(ctx context.Context, wo WriteOptions, key, value []byte, tombstone bool) error {
	if len(key) == 0 {
		return errors.New("rocksdb: key must be non-empty")
	}
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return errors.New("rocksdb: database is closed")
	}
	if db.backgroundErr != nil {
		err := db.backgroundErr
		db.mu.Unlock()
		return fmt.Errorf("rocksdb: background error: %w", err)
	}
	rec := wal.Record{
		Key:       append([]byte(nil), key...),
		Value:     append([]byte(nil), value...),
		Tombstone: tombstone,
	}
	if err := db.wal.Append(rec); err != nil {
		db.mu.Unlock()
		return fmt.Errorf("rocksdb: wal append: %w", err)
	}
	if wo.Sync {
		if err := db.wal.Sync(); err != nil {
			db.mu.Unlock()
			return fmt.Errorf("rocksdb: wal sync: %w", err)
		}
	}
	if err := db.mem.Set(key, value, tombstone); err != nil {
		db.mu.Unlock()
		return fmt.Errorf("rocksdb: memtable set: %w", err)
	}
	flushTargets := db.maybeRotateLocked()
	db.mu.Unlock()
	db.scheduleFlushes(flushTargets)
	return nil
}

func (db *DB) replayWAL() error {
	return db.wal.Replay(func(rec wal.Record) error {
		return db.mem.Set(rec.Key, rec.Value, rec.Tombstone)
	})
}

func applyDefaults(opts Options) Options {
	if opts.MemTableSizeBytes == 0 {
		opts.MemTableSizeBytes = DefaultOptions().MemTableSizeBytes
	}
	if opts.MaxLevel0Files == 0 {
		opts.MaxLevel0Files = DefaultOptions().MaxLevel0Files
	}
	return opts
}

func (db *DB) maybeRotateLocked() []*memtable.Table {
	if db.mem == nil {
		return nil
	}
	if db.mem.ApproxSize() < db.opts.MemTableSizeBytes {
		return nil
	}
	old := db.mem
	db.immut = append(db.immut, old)
	db.mem = memtable.New()
	return []*memtable.Table{old}
}

func (db *DB) scheduleFlushes(targets []*memtable.Table) {
	if len(targets) == 0 || db.manager == nil {
		return
	}
	for _, mt := range targets {
		mt := mt
		db.manager.Schedule(func() {
			if err := db.flushMemtable(mt); err != nil {
				db.recordBackgroundError(err)
			}
		})
	}
}

func (db *DB) flushMemtable(mt *memtable.Table) error {
	tableID := db.reserveTableID()
	table, err := sstable.Build(filepath.Join(db.opts.Dir, "sst"), tableID, mt)
	if err != nil {
		return err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	db.removeImmutableLocked(mt)
	db.tables = append([]*sstable.Table{table}, db.tables...)
	return nil
}

func (db *DB) reserveTableID() uint64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	id := db.nextTableID
	db.nextTableID++
	return id
}

func (db *DB) removeImmutableLocked(target *memtable.Table) {
	pos := -1
	for i, mt := range db.immut {
		if mt == target {
			pos = i
			break
		}
	}
	if pos == -1 {
		return
	}
	db.immut = append(db.immut[:pos], db.immut[pos+1:]...)
}

func (db *DB) recordBackgroundError(err error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.backgroundErr == nil {
		db.backgroundErr = err
	}
}

func buildIteratorEntries(mem *memtable.Table, immut []*memtable.Table, tables []*sstable.Table) ([]kvPair, error) {
	values := make(map[string][]byte)

	for i := len(tables) - 1; i >= 0; i-- {
		if err := collectFromSSTable(values, tables[i]); err != nil {
			return nil, err
		}
	}
	for _, mt := range immut {
		collectFromMemtable(values, mt)
	}
	if mem != nil {
		collectFromMemtable(values, mem)
	}

	if len(values) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	entries := make([]kvPair, 0, len(keys))
	for _, k := range keys {
		entries = append(entries, kvPair{
			key:   []byte(k),
			value: append([]byte(nil), values[k]...),
		})
	}
	return entries, nil
}

func collectFromMemtable(dst map[string][]byte, mt *memtable.Table) {
	iter := mt.Iterator()
	defer iter.Close()
	for iter.Next() {
		key := iter.Key()
		value := iter.Value()
		dst[string(key)] = append([]byte(nil), value...)
	}
}

func collectFromSSTable(dst map[string][]byte, tbl *sstable.Table) error {
	iter, err := tbl.Iterator()
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.Next() {
		key := iter.Key()
		value := iter.Value()
		dst[string(key)] = append([]byte(nil), value...)
	}
	return iter.Err()
}

type kvPair struct {
	key   []byte
	value []byte
}

type sliceIterator struct {
	entries []kvPair
	index   int
	err     error
	closed  bool
}

func (it *sliceIterator) Next() bool {
	if it.closed {
		return false
	}
	it.index++
	return it.index < len(it.entries)
}

func (it *sliceIterator) Key() []byte {
	if it.index < 0 || it.index >= len(it.entries) {
		return nil
	}
	return append([]byte(nil), it.entries[it.index].key...)
}

func (it *sliceIterator) Value() []byte {
	if it.index < 0 || it.index >= len(it.entries) {
		return nil
	}
	return append([]byte(nil), it.entries[it.index].value...)
}

func (it *sliceIterator) Err() error {
	return it.err
}

func (it *sliceIterator) Close() error {
	it.closed = true
	return nil
}
