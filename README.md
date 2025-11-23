# gorocks

A Go implementation of RocksDB, a high-performance embedded key-value store optimized for fast storage (SSD/NVMe).

## Overview

This library provides a RocksDB-compatible API for Go applications, implementing the core LSM-tree architecture with:

- **Write-Ahead Logging (WAL)** for durability and crash recovery
- **Memtables** for in-memory buffering of writes
- **SSTables** for on-disk sorted storage
- **Compaction** for background maintenance and space efficiency

## Installation

```bash
go get github.com/andrewho/gorocks
```

## Quick Start

```go
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/andrewho/gorocks/pkg/rocksdb"
)

func main() {
    // Open database
    opts := rocksdb.Options{
        Dir:              "/tmp/rocksdb-example",
        MemTableSizeBytes: 4 << 20, // 4 MiB
        MaxLevel0Files:    8,
    }
    db, err := rocksdb.Open(opts)
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    ctx := context.Background()
    wo := rocksdb.WriteOptions{}
    ro := rocksdb.ReadOptions{}

    // Write data
    if err := db.Put(ctx, wo, []byte("key1"), []byte("value1")); err != nil {
        log.Fatal(err)
    }

    // Read data
    value, err := db.Get(ctx, ro, []byte("key1"))
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("key1 = %s\n", value)

    // Delete data
    if err := db.Delete(ctx, wo, []byte("key1")); err != nil {
        log.Fatal(err)
    }

    // Use WriteBatch for atomic operations
    batch := &rocksdb.WriteBatch{}
    batch.Put([]byte("a"), []byte("1"))
    batch.Put([]byte("b"), []byte("2"))
    batch.Delete([]byte("c"))
    if err := db.Write(ctx, wo, batch); err != nil {
        log.Fatal(err)
    }

    // Iterate over all keys
    iter, err := db.NewIterator(ro)
    if err != nil {
        log.Fatal(err)
    }
    defer iter.Close()

    for iter.Next() {
        fmt.Printf("key=%s, value=%s\n", iter.Key(), iter.Value())
    }
    if err := iter.Err(); err != nil {
        log.Fatal(err)
    }
}
```

## Architecture

### Write Path

1. **WAL Append**: Every write is first appended to the Write-Ahead Log for durability
2. **Memtable Insert**: Write is inserted into the mutable memtable (in-memory sorted structure)
3. **Flush Trigger**: When memtable size exceeds threshold, it becomes immutable and flushes to disk as an SSTable
4. **Background Compaction**: SSTables are merged in the background to maintain sorted order and remove deleted keys

### Read Path

1. **Memtable Check**: Search mutable memtable first (newest data)
2. **Immutable Memtables**: Check immutable memtables in reverse order
3. **SSTable Scan**: Search SSTables from newest to oldest
4. **Return First Match**: Return the first value found (newest version wins)

### Crash Recovery

On database open, the WAL is replayed to rebuild the memtable state, ensuring no acknowledged writes are lost.

## API Reference

### DB Operations

- `Open(opts Options) (*DB, error)` - Open or create a database
- `Close() error` - Close the database and flush pending writes
- `Put(ctx, wo WriteOptions, key, value []byte) error` - Write a key-value pair
- `Get(ctx, ro ReadOptions, key []byte) ([]byte, error)` - Read a value by key
- `Delete(ctx, wo WriteOptions, key []byte) error` - Delete a key
- `Write(ctx, wo WriteOptions, batch *WriteBatch) error` - Apply a batch of operations atomically
- `NewIterator(ro ReadOptions) (Iterator, error)` - Create an iterator over all keys

### WriteBatch

- `Put(key, value []byte)` - Queue a put operation
- `Delete(key []byte)` - Queue a delete operation
- `Reset()` - Clear all queued operations
- `Len() int` - Get number of queued operations

### Iterator

- `Next() bool` - Advance to next key-value pair
- `Key() []byte` - Get current key
- `Value() []byte` - Get current value
- `Err() error` - Get iteration error
- `Close() error` - Close the iterator

## Configuration

### Options

```go
type Options struct {
    Dir              string  // Database directory path
    MemTableSizeBytes int64  // Memtable size threshold for flushing (default: 4 MiB)
    MaxLevel0Files    int    // Maximum Level 0 files before compaction (default: 8)
}
```

### WriteOptions

```go
type WriteOptions struct {
    Sync bool  // If true, fsync WAL before returning (default: false)
}
```

### ReadOptions

```go
type ReadOptions struct {
    Snapshot *Snapshot  // Optional snapshot for consistent reads (future)
}
```

## Testing

The library includes comprehensive table-driven tests:

```bash
go test ./...
```

Tests cover:
- WAL append and replay scenarios
- Memtable operations and iteration
- SSTable building and reading
- Database Put/Get/Delete operations
- WriteBatch atomicity
- Iterator functionality
- Crash recovery via WAL replay

## Theory and Design

For a detailed explanation of RocksDB's architecture, LSM trees, compaction strategies, and design decisions, see [docs/rocksdb_theory.md](docs/rocksdb_theory.md).

## Status

This is an initial implementation focusing on core functionality:

- ✅ WAL with append and replay
- ✅ Memtable with sorted iteration
- ✅ SSTable building and reading
- ✅ Basic compaction scheduling
- ✅ WriteBatch for atomic operations
- ✅ Iterator over all keys
- ⏳ Advanced compaction strategies (levelled, universal, FIFO)
- ⏳ Column families
- ⏳ Snapshots
- ⏳ Bloom filters
- ⏳ Block cache
- ⏳ Compression

## License

[Add your license here]

## Contributing

[Add contribution guidelines here]

