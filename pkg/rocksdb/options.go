package rocksdb

// Options captures global database tuning knobs. Fields mirror RocksDB's
// layout but start small for the initial Go implementation.
type Options struct {
	// Dir is the path where RocksDB persists WALs, SSTables, and metadata.
	Dir string

	// MemTableSizeBytes controls when the mutable memtable is sealed and flushed.
	MemTableSizeBytes int64

	// MaxLevel0Files defines how many L0 SSTables may exist before compaction
	// throttling kicks in. Future versions will expose richer compaction options.
	MaxLevel0Files int
}

// DefaultOptions returns a conservative configuration suitable for local tests.
func DefaultOptions() Options {
	return Options{
		MemTableSizeBytes: 4 << 20, // 4 MiB
		MaxLevel0Files:    8,
	}
}
