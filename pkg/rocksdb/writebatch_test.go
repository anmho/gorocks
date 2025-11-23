package rocksdb

import (
	"context"
	"testing"
)

func TestWriteBatchPutDelete(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		ops     []batchOpTest
		wantLen int
	}{
		{
			name:    "empty batch",
			ops:     []batchOpTest{},
			wantLen: 0,
		},
		{
			name: "single put",
			ops: []batchOpTest{
				{op: "put", key: "a", value: "1"},
			},
			wantLen: 1,
		},
		{
			name: "multiple puts",
			ops: []batchOpTest{
				{op: "put", key: "a", value: "1"},
				{op: "put", key: "b", value: "2"},
				{op: "put", key: "c", value: "3"},
			},
			wantLen: 3,
		},
		{
			name: "puts and deletes",
			ops: []batchOpTest{
				{op: "put", key: "a", value: "1"},
				{op: "delete", key: "b"},
				{op: "put", key: "c", value: "3"},
			},
			wantLen: 3,
		},
		{
			name: "overwrite in batch",
			ops: []batchOpTest{
				{op: "put", key: "key", value: "old"},
				{op: "put", key: "key", value: "new"},
			},
			wantLen: 2,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			batch := &WriteBatch{}

			for _, op := range tc.ops {
				if op.op == "put" {
					batch.Put([]byte(op.key), []byte(op.value))
				} else if op.op == "delete" {
					batch.Delete([]byte(op.key))
				}
			}

			if batch.Len() != tc.wantLen {
				t.Errorf("WriteBatch.Len() = %d, want %d", batch.Len(), tc.wantLen)
			}
		})
	}
}

func TestWriteBatchReset(t *testing.T) {
	t.Parallel()

	batch := &WriteBatch{}
	batch.Put([]byte("a"), []byte("1"))
	batch.Put([]byte("b"), []byte("2"))

	if batch.Len() != 2 {
		t.Errorf("WriteBatch.Len() before Reset = %d, want 2", batch.Len())
	}

	batch.Reset()

	if batch.Len() != 0 {
		t.Errorf("WriteBatch.Len() after Reset = %d, want 0", batch.Len())
	}

	// Should be able to reuse
	batch.Put([]byte("c"), []byte("3"))
	if batch.Len() != 1 {
		t.Errorf("WriteBatch.Len() after reuse = %d, want 1", batch.Len())
	}
}

func TestWriteBatchWrite(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		batch   func() *WriteBatch
		gets    []struct {
			key     string
			wantVal string
			wantErr error
		}
	}{
		{
			name: "single put",
			batch: func() *WriteBatch {
				b := &WriteBatch{}
				b.Put([]byte("a"), []byte("1"))
				return b
			},
			gets: []struct {
				key     string
				wantVal string
				wantErr error
			}{
				{"a", "1", nil},
				{"b", "", ErrNotFound},
			},
		},
		{
			name: "multiple operations",
			batch: func() *WriteBatch {
				b := &WriteBatch{}
				b.Put([]byte("a"), []byte("1"))
				b.Put([]byte("b"), []byte("2"))
				b.Put([]byte("c"), []byte("3"))
				return b
			},
			gets: []struct {
				key     string
				wantVal string
				wantErr error
			}{
				{"a", "1", nil},
				{"b", "2", nil},
				{"c", "3", nil},
			},
		},
		{
			name: "put and delete",
			batch: func() *WriteBatch {
				b := &WriteBatch{}
				b.Put([]byte("a"), []byte("1"))
				b.Put([]byte("b"), []byte("2"))
				b.Delete([]byte("b"))
				return b
			},
			gets: []struct {
				key     string
				wantVal string
				wantErr error
			}{
				{"a", "1", nil},
				{"b", "", ErrNotFound},
			},
		},
		{
			name: "overwrite in batch",
			batch: func() *WriteBatch {
				b := &WriteBatch{}
				b.Put([]byte("key"), []byte("old"))
				b.Put([]byte("key"), []byte("new"))
				return b
			},
			gets: []struct {
				key     string
				wantVal string
				wantErr error
			}{
				{"key", "new", nil},
			},
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			db, err := Open(Options{Dir: dir})
			if err != nil {
				t.Fatalf("Open() err = %v, want nil", err)
			}
			defer db.Close()

			ctx := context.Background()
			wo := WriteOptions{}

			batch := tc.batch()
			if err := db.Write(ctx, wo, batch); err != nil {
				t.Fatalf("Write() err = %v, want nil", err)
			}

			ro := ReadOptions{}
			for _, g := range tc.gets {
				val, err := db.Get(ctx, ro, []byte(g.key))
				if g.wantErr != nil {
					if err != g.wantErr {
						t.Errorf("Get(%q) err = %v, want %v", g.key, err, g.wantErr)
					}
					continue
				}
				if err != nil {
					t.Errorf("Get(%q) err = %v, want nil", g.key, err)
					continue
				}
				if string(val) != g.wantVal {
					t.Errorf("Get(%q) = %q, want %q", g.key, val, g.wantVal)
				}
			}
		})
	}
}

func TestWriteBatchEmpty(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	db, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open() err = %v, want nil", err)
	}
	defer db.Close()

	ctx := context.Background()
	wo := WriteOptions{}

	// Writing empty batch should be no-op
	batch := &WriteBatch{}
	if err := db.Write(ctx, wo, batch); err != nil {
		t.Fatalf("Write(empty batch) err = %v, want nil", err)
	}

	// Writing nil batch should be no-op
	if err := db.Write(ctx, wo, nil); err != nil {
		t.Fatalf("Write(nil batch) err = %v, want nil", err)
	}
}

func TestWriteBatchAtomicity(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	db, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open() err = %v, want nil", err)
	}
	defer db.Close()

	ctx := context.Background()
	wo := WriteOptions{}

	// Write batch with multiple operations
	batch := &WriteBatch{}
	batch.Put([]byte("a"), []byte("1"))
	batch.Put([]byte("b"), []byte("2"))
	batch.Put([]byte("c"), []byte("3"))

	if err := db.Write(ctx, wo, batch); err != nil {
		t.Fatalf("Write() err = %v, want nil", err)
	}

	// All keys should be visible
	ro := ReadOptions{}
	keys := []string{"a", "b", "c"}
	for _, key := range keys {
		val, err := db.Get(ctx, ro, []byte(key))
		if err != nil {
			t.Errorf("Get(%q) err = %v, want nil", key, err)
			continue
		}
		if string(val) != "1" && string(val) != "2" && string(val) != "3" {
			t.Errorf("Get(%q) = %q, want one of [1, 2, 3]", key, val)
		}
	}
}

type batchOpTest struct {
	op    string // "put" or "delete"
	key   string
	value string
}

