package rocksdb

// WriteBatch groups multiple operations for atomic WAL append and memtable
// application. It mirrors RocksDB's WriteBatch but starts simple.
type WriteBatch struct {
	ops []batchOp
}

type batchOp struct {
	key   []byte
	value []byte
	del   bool
}

// Put queues an upsert in the batch.
func (wb *WriteBatch) Put(key, value []byte) {
	wb.ops = append(wb.ops, batchOp{key: append([]byte(nil), key...), value: append([]byte(nil), value...)})
}

// Delete queues a tombstone.
func (wb *WriteBatch) Delete(key []byte) {
	wb.ops = append(wb.ops, batchOp{key: append([]byte(nil), key...), del: true})
}

// Reset clears buffered operations to allow WriteBatch reuse.
func (wb *WriteBatch) Reset() {
	wb.ops = wb.ops[:0]
}

// Len reports the number of queued operations.
func (wb *WriteBatch) Len() int { return len(wb.ops) }
