package rocksdb_test

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/andrewho/gorocks/pkg/rocksdb"
)

func ExampleDB_basic() {
	// Create a temporary directory for the database
	dir := filepath.Join(os.TempDir(), "rocksdb-example")
	defer os.RemoveAll(dir)

	// Open database with default options
	opts := rocksdb.Options{
		Dir: dir,
	}
	db, err := rocksdb.Open(opts)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	wo := rocksdb.WriteOptions{}
	ro := rocksdb.ReadOptions{}

	// Write some key-value pairs
	if err := db.Put(ctx, wo, []byte("user:1"), []byte("Alice")); err != nil {
		log.Fatal(err)
	}
	if err := db.Put(ctx, wo, []byte("user:2"), []byte("Bob")); err != nil {
		log.Fatal(err)
	}
	if err := db.Put(ctx, wo, []byte("user:3"), []byte("Charlie")); err != nil {
		log.Fatal(err)
	}

	// Read values
	val, err := db.Get(ctx, ro, []byte("user:1"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("user:1 = %s\n", val)

	// Update a value
	if err := db.Put(ctx, wo, []byte("user:1"), []byte("Alice Updated")); err != nil {
		log.Fatal(err)
	}

	// Read updated value
	val, err = db.Get(ctx, ro, []byte("user:1"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("user:1 = %s\n", val)

	// Delete a key
	if err := db.Delete(ctx, wo, []byte("user:2")); err != nil {
		log.Fatal(err)
	}

	// Try to read deleted key
	_, err = db.Get(ctx, ro, []byte("user:2"))
	if err == rocksdb.ErrNotFound {
		fmt.Println("user:2 not found (deleted)")
	}

	// Output:
	// user:1 = Alice
	// user:1 = Alice Updated
	// user:2 not found (deleted)
}

func ExampleDB_writeBatch() {
	dir := filepath.Join(os.TempDir(), "rocksdb-batch-example")
	defer os.RemoveAll(dir)

	opts := rocksdb.Options{
		Dir: dir,
	}
	db, err := rocksdb.Open(opts)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	wo := rocksdb.WriteOptions{}

	// Create a batch with multiple operations
	batch := &rocksdb.WriteBatch{}
	batch.Put([]byte("account:1"), []byte("100"))
	batch.Put([]byte("account:2"), []byte("200"))
	batch.Put([]byte("account:3"), []byte("300"))

	// Apply batch atomically
	if err := db.Write(ctx, wo, batch); err != nil {
		log.Fatal(err)
	}

	// All operations are now visible
	ro := rocksdb.ReadOptions{}
	val, err := db.Get(ctx, ro, []byte("account:1"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("account:1 = %s\n", val)

	// Reuse batch for another operation
	batch.Reset()
	batch.Put([]byte("account:1"), []byte("150"))
	batch.Delete([]byte("account:3"))
	if err := db.Write(ctx, wo, batch); err != nil {
		log.Fatal(err)
	}

	// Verify updates
	val, _ = db.Get(ctx, ro, []byte("account:1"))
	fmt.Printf("account:1 = %s\n", val)
	_, err = db.Get(ctx, ro, []byte("account:3"))
	if err == rocksdb.ErrNotFound {
		fmt.Println("account:3 deleted")
	}

	// Output:
	// account:1 = 100
	// account:1 = 150
	// account:3 deleted
}

func ExampleDB_iterator() {
	dir := filepath.Join(os.TempDir(), "rocksdb-iterator-example")
	defer os.RemoveAll(dir)

	opts := rocksdb.Options{
		Dir: dir,
	}
	db, err := rocksdb.Open(opts)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	wo := rocksdb.WriteOptions{}

	// Write multiple keys
	keys := []string{"apple", "banana", "cherry", "date", "elderberry"}
	for _, key := range keys {
		if err := db.Put(ctx, wo, []byte(key), []byte("value-"+key)); err != nil {
			log.Fatal(err)
		}
	}

	// Iterate over all keys (sorted order)
	ro := rocksdb.ReadOptions{}
	iter, err := db.NewIterator(ro)
	if err != nil {
		log.Fatal(err)
	}
	defer iter.Close()

	fmt.Println("All keys in sorted order:")
	for iter.Next() {
		fmt.Printf("  %s = %s\n", iter.Key(), iter.Value())
	}
	if err := iter.Err(); err != nil {
		log.Fatal(err)
	}

	// Output:
	// All keys in sorted order:
	//   apple = value-apple
	//   banana = value-banana
	//   cherry = value-cherry
	//   date = value-date
	//   elderberry = value-elderberry
}

func ExampleDB_crashRecovery() {
	dir := filepath.Join(os.TempDir(), "rocksdb-recovery-example")
	defer os.RemoveAll(dir)

	// First session: write data
	opts := rocksdb.Options{
		Dir: dir,
	}
	db, err := rocksdb.Open(opts)
	if err != nil {
		log.Fatal(err)
	}

	ctx := context.Background()
	wo := rocksdb.WriteOptions{Sync: true} // Sync for durability

	if err := db.Put(ctx, wo, []byte("persistent:1"), []byte("data1")); err != nil {
		log.Fatal(err)
	}
	if err := db.Put(ctx, wo, []byte("persistent:2"), []byte("data2")); err != nil {
		log.Fatal(err)
	}

	// Simulate crash by closing without explicit flush
	// (WAL ensures data is persisted)
	db.Close()

	// Second session: reopen and verify data is recovered
	db2, err := rocksdb.Open(opts)
	if err != nil {
		log.Fatal(err)
	}
	defer db2.Close()

	ro := rocksdb.ReadOptions{}
	val, err := db2.Get(ctx, ro, []byte("persistent:1"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Recovered: persistent:1 = %s\n", val)

	val, err = db2.Get(ctx, ro, []byte("persistent:2"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Recovered: persistent:2 = %s\n", val)

	// Output:
	// Recovered: persistent:1 = data1
	// Recovered: persistent:2 = data2
}

func ExampleWriteBatch() {
	batch := &rocksdb.WriteBatch{}

	// Queue multiple operations
	batch.Put([]byte("key1"), []byte("value1"))
	batch.Put([]byte("key2"), []byte("value2"))
	batch.Delete([]byte("key3"))

	fmt.Printf("Batch has %d operations\n", batch.Len())

	// Reset and reuse
	batch.Reset()
	batch.Put([]byte("key4"), []byte("value4"))
	fmt.Printf("After reset: %d operations\n", batch.Len())

	// Output:
	// Batch has 3 operations
	// After reset: 1 operations
}

