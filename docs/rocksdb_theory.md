# RocksDB Theory Summary

## Mission

RocksDB is a high-performance embedded key-value store optimized for fast storage (SSD/NVMe). Originally forked from LevelDB by Facebook, it serves as the storage engine for many distributed systems (e.g., Apache Kafka, CockroachDB, TiDB). Its design focuses on:

- **Write-optimized pipelines** using log-structured merge (LSM) trees that batch writes and minimize random I/O.
- **Durability** through write-ahead logging (WAL) and crash recovery, ensuring ACID properties.
- **Space and read efficiency** via sorted string tables (SSTables), compaction, and bloom filters to reduce storage and I/O costs.

## Why LSM Trees?

Traditional B-trees require in-place updates, causing random writes that are expensive on SSDs. LSM trees convert random writes into sequential writes by:

1. Buffering writes in memory (memtable)
2. Flushing sorted batches to disk (SSTables)
3. Merging files in the background (compaction)

This design trades read amplification (checking multiple files) for write performance, which is ideal for write-heavy workloads.

## Core Architecture

1. **Write Path**
   - Writes append to a WAL for durability, then to an in-memory memtable (skiplist or hash-backed).
   - When the memtable exceeds a threshold, it becomes immutable and flushes to disk as an SSTable.
   - Batches and two-phase commits ensure atomicity across column families.

2. **LSM Tree**
   - SSTables are organized into levels. Level 0 accepts new flushes; deeper levels are larger and more strictly sorted.
   - Compaction merges SSTables, discarding deleted keys (tombstones) and old versions, keeping the number of files bounded.

3. **Read Path**
   - Reads check memtables first, then SSTables from newest to oldest. Bloom filters and block caches reduce I/O.
   - Iterators unify traversal across memory and disk, supporting prefix and range scans.

4. **Background Jobs**
   - Flushes, compactions, and garbage collection run asynchronously to keep write latency low.
   - Rate limiters prevent compaction from starving foreground work.

## Key Concepts with Examples

### WAL Durability

The Write-Ahead Log (WAL) ensures durability by persisting every mutation before it's applied to the memtable:

```
Put(K1, V1)
├─ Append record to WAL file (atomic fsync if Sync=true)
└─ Insert (K1, V1) into mutable memtable
```

**Example Flow:**
1. Client calls `db.Put([]byte("user:123"), []byte("Alice"), WriteOptions{Sync: true})`
2. WAL appends: `[key_len=8][val_len=5][key="user:123"][value="Alice"]`
3. WAL calls `fsync()` to ensure data reaches durable storage
4. Memtable inserts the key-value pair
5. Function returns (write is durable)

**Recovery Scenario:**
On restart after a crash, RocksDB:
1. Opens the WAL file
2. Replays all records sequentially: `Replay(func(rec Record) error { memtable.Set(rec.Key, rec.Value) })`
3. Rebuilds the memtable state exactly as it was before the crash
4. Begins serving queries

This guarantees **no acknowledged write is lost**, even if the process crashes immediately after `Put` returns.

### Memtable Lifecycle

The memtable is an in-memory sorted data structure (typically a skiplist or hash table) that buffers writes:

```
Mutable memtable (size < MemTableSizeBytes)
        ↓ ApproxSize() >= threshold
Immutable memtable (read-only snapshot)
        ↓ background goroutine
Flush job → SSTable file (Level 0)
        ↓ compaction
Level 1, 2, 3... (deeper levels)
```

**Example:**
```go
// Memtable size limit: 4 MiB
opts := Options{
    MemTableSizeBytes: 4 << 20, // 4 MiB
}

// After ~4 MiB of writes:
db.Put(ctx, wo, []byte("key"), largeValue) // Triggers rotation
// 1. Current memtable becomes immutable
// 2. New empty memtable created
// 3. Background job schedules flush of immutable memtable
// 4. Writes continue non-blocking on new memtable
```

**Key Properties:**
- **Non-blocking writes**: Rotation happens in O(1) time; flush runs asynchronously
- **Multiple immutables**: Can queue several immutable memtables if flushes lag
- **Consistent reads**: Immutable memtables remain readable during flush

### SSTable Structure

SSTables (Sorted String Tables) are immutable, on-disk files containing sorted key-value pairs:

```
┌─────────────────────────────────┐
│ Data Block 1 (sorted KVs)      │
│ Data Block 2 (sorted KVs)      │
│ ...                             │
│ Data Block N                    │
├─────────────────────────────────┤
│ Block Index (key → block offset)│
├─────────────────────────────────┤
│ Bloom Filter (optional)          │
├─────────────────────────────────┤
│ Footer (magic, index offset)    │
└─────────────────────────────────┘
```

**Example SSTable File Format:**
```
[Header: key_len=4, val_len=5][key="a"][value="apple"]
[Header: key_len=4, val_len=5][key="b"][value="banana"]
[Header: key_len=4, val_len=5][key="c"][value="cherry"]
...
[Block Index: "a"→0, "m"→1024, "z"→2048]
[Bloom Filter: bit array]
[Footer: magic=0x12345678, index_offset=4096]
```

**Benefits:**
- **Sorted order**: Enables binary search and range scans
- **Block index**: Quickly locate the block containing a key without scanning
- **Bloom filter**: Probabilistic data structure that eliminates 99% of negative lookups with <1% false positives
- **Immutable**: Once written, SSTables never change (compaction creates new files)

### Compaction Strategies

Compaction merges multiple SSTables into fewer, larger files to:
- Remove deleted keys (tombstones)
- Consolidate overlapping key ranges
- Reduce read amplification (fewer files to check)

**Levelled Compaction (Default):**
```
Level 0: [file1.sst] [file2.sst] [file3.sst]  (new flushes, may overlap)
         ↓ compaction when >4 files
Level 1: [merged_0-3.sst] (sorted, no overlaps, ~10MB)
         ↓ compaction when >10MB
Level 2: [merged_L1.sst] (sorted, ~100MB)
         ↓ ...
Level 3: [merged_L2.sst] (sorted, ~1GB)
```

**Example Compaction:**
```
Level 0 has 5 files with overlapping keys:
  file1: [a, d]
  file2: [b, e]
  file3: [c, f]
  file4: [a, g]
  file5: [d, h]

Compaction merges all 5 files:
  - Sorts all keys: a, a, b, c, d, d, e, f, g, h
  - Keeps newest value per key (file4's 'a' wins over file1's 'a')
  - Writes single sorted file to Level 1
  - Deletes old Level 0 files
```

**Universal Compaction:**
- Merges all files in a level when size threshold reached
- Better for update-heavy workloads
- Simpler but can cause larger write amplification

**FIFO Compaction:**
- Drops oldest files when total size exceeds limit
- Used for time-series or log-like data with TTL

### Write Amplification Theory

Write amplification (WA) measures how many bytes are written to storage per byte of user data:

```
WA = Total bytes written to disk / User bytes written
```

**Example Calculation:**
- User writes 1 GB of data
- Memtable flushes: 1 GB
- Level 0 → Level 1 compaction: rewrites 1 GB
- Level 1 → Level 2 compaction: rewrites 10 GB (10x fanout)
- **Total: 12 GB written for 1 GB user data → WA = 12x**

**Factors Affecting WA:**
1. **Memtable size**: Larger memtables = fewer flushes = lower WA
2. **Level fanout**: 10x fanout means each level is 10x larger
3. **Compression**: Reduces physical writes but adds CPU cost
4. **Update frequency**: Frequent updates to same keys increase WA

**Trade-offs:**
- Lower WA: Better SSD endurance, but requires larger memtables (more RAM)
- Higher WA: More SSD wear, but better read performance (fewer files)

**RocksDB Defaults:**
- Memtable: 64-256 MB (configurable)
- Level fanout: 10x
- Typical WA: 5-15x for mixed workloads

## Read Path Deep Dive

When `Get(key)` is called, RocksDB searches in this order:

1. **Mutable memtable**: O(log n) lookup in skiplist
2. **Immutable memtables** (newest first): O(log n) each
3. **Level 0 SSTables** (newest first): May need to check multiple files (overlaps allowed)
4. **Level 1+ SSTables**: Binary search on block index, then scan block

**Example:**
```go
db.Get(ctx, ro, []byte("user:123"))
// 1. Check mutable memtable → not found
// 2. Check immutable memtable #2 → not found
// 3. Check immutable memtable #1 → not found
// 4. Check Level 0 file3.sst → bloom filter says "maybe" → scan → not found
// 5. Check Level 0 file2.sst → bloom filter says "no" → skip
// 6. Check Level 1 merged.sst → index says key in block 5 → read block → found!
```

**Bloom Filter Optimization:**
- Bloom filter is a probabilistic data structure: "definitely not present" or "maybe present"
- 99% of negative lookups eliminated without reading file
- False positive rate: ~1% (configurable)
- Memory cost: ~10 bits per key

## Advanced Features Overview

**Column Families:**
- Logical key namespaces within a single DB instance
- Each CF has its own memtable, WAL, and compaction schedule
- Example: `default`, `metadata`, `indexes` can coexist with different options
- Shared storage but isolated write/read paths

**Snapshots:**
- Sequence-number-based point-in-time view
- Captures all data visible at a specific sequence number
- Writers continue; snapshot readers see consistent old state
- Implemented by tracking sequence numbers per key

**Write Batches:**
- Groups multiple Put/Delete operations into atomic unit
- All-or-nothing: either all operations succeed or none
- Reduces WAL overhead (single append vs. N appends)
- Example: Transfer $100 atomically requires updating 2 keys

**Block Cache:**
- LRU cache for frequently accessed SSTable blocks
- Reduces disk I/O for hot data
- Configurable size (typically 1-8 GB)
- Secondary cache support for tiered storage (RAM + SSD)

## Implications for Go Implementation

### API Design

The Go library should expose a `DB` API mirroring RocksDB semantics:

```go
type DB interface {
    Open(opts Options) (*DB, error)
    Put(ctx context.Context, wo WriteOptions, key, value []byte) error
    Get(ctx context.Context, ro ReadOptions, key []byte) ([]byte, error)
    Delete(ctx context.Context, wo WriteOptions, key []byte) error
    Write(ctx context.Context, wo WriteOptions, batch *WriteBatch) error
    NewIterator(ro ReadOptions) (Iterator, error)
    Close() error
}
```

### Module Structure

```
pkg/rocksdb/          # Public API (DB, Options, Iterator)
internal/
  wal/                # Write-ahead log (append-only, replay)
  memtable/           # In-memory sorted table (skiplist or map-based)
  sstable/            # On-disk sorted files (blocks, index, bloom)
  compaction/         # Background merge jobs (levelled strategy)
```

### Testing Strategy

Table-driven tests should cover:

1. **WAL Replay**: Verify crash recovery rebuilds memtable correctly
2. **Memtable Rotation**: Ensure flush triggers at size threshold
3. **SSTable Building**: Validate sorted order and file format
4. **Read Path**: Test Get() searches memtables → SSTables in order
5. **Iterator Merging**: Combine memtable + SSTable iterators correctly
6. **Write Batches**: Atomicity across multiple operations
7. **Concurrency**: Concurrent reads/writes don't corrupt state

### Example Test Pattern

```go
func TestDBPutGet(t *testing.T) {
    tests := []struct {
        name  string
        puts  []kv
        gets  []struct{ key string; want string; wantErr error }
    }{
        {
            name: "basic put/get",
            puts: []kv{{"a", "1"}, {"b", "2"}},
            gets: []struct{ key string; want string; wantErr error }{
                {"a", "1", nil},
                {"b", "2", nil},
                {"c", "", ErrNotFound},
            },
        },
        // ... more cases
    }
    for _, tc := range tests {
        // ... test implementation
    }
}
```

### Future Enhancements

The initial implementation provides hooks for:
- Column families (DB structure supports multiple memtables)
- Snapshots (sequence numbers tracked per operation)
- Advanced compaction (Manager interface allows pluggable strategies)
- Block cache (SSTable reads can be wrapped with caching layer)

This summary should guide the scaffolded Go library to remain faithful to RocksDB's architecture while allowing incremental feature delivery.

