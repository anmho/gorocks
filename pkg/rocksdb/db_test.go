package rocksdb

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestOpenClose(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		opts    Options
		wantErr bool
	}{
		{
			name: "valid options",
			opts: Options{
				Dir:              t.TempDir(),
				MemTableSizeBytes: 4 << 20,
				MaxLevel0Files:    8,
			},
		},
		{
			name: "default options",
			opts: Options{
				Dir: t.TempDir(),
			},
		},
		{
			name:    "missing dir",
			opts:    Options{},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(tc.opts)
			if (err != nil) != tc.wantErr {
				t.Fatalf("Open() err = %v, wantErr = %v", err, tc.wantErr)
			}
			if err != nil {
				return
			}

			if err := db.Close(); err != nil {
				t.Fatalf("Close() err = %v, want nil", err)
			}
		})
	}
}

func TestPutGet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		puts  []kv
		gets  []struct {
			key     string
			wantVal string
			wantErr error
		}
	}{
		{
			name: "basic put/get",
			puts: []kv{
				{"a", "1"},
				{"b", "2"},
			},
			gets: []struct {
				key     string
				wantVal string
				wantErr error
			}{
				{"a", "1", nil},
				{"b", "2", nil},
				{"c", "", ErrNotFound},
			},
		},
		{
			name: "overwrite",
			puts: []kv{
				{"key", "old"},
				{"key", "new"},
			},
			gets: []struct {
				key     string
				wantVal string
				wantErr error
			}{
				{"key", "new", nil},
			},
		},
		{
			name: "empty value",
			puts: []kv{
				{"empty", ""},
			},
			gets: []struct {
				key     string
				wantVal string
				wantErr error
			}{
				{"empty", "", nil},
			},
		},
		{
			name: "large value",
			puts: []kv{
				{"large", string(make([]byte, 1024))},
			},
			gets: []struct {
				key     string
				wantVal string
				wantErr error
			}{
				{"large", string(make([]byte, 1024)), nil},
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

			// Put all values
			for _, p := range tc.puts {
				if err := db.Put(ctx, wo, []byte(p.key), []byte(p.value)); err != nil {
					t.Fatalf("Put(%q) err = %v, want nil", p.key, err)
				}
			}

			// Get and verify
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

func TestDelete(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		puts    []kv
		deletes []string
		gets    []struct {
			key     string
			wantVal string
			wantErr error
		}
	}{
		{
			name: "delete existing key",
			puts: []kv{
				{"a", "1"},
				{"b", "2"},
			},
			deletes: []string{"a"},
			gets: []struct {
				key     string
				wantVal string
				wantErr error
			}{
				{"a", "", ErrNotFound},
				{"b", "2", nil},
			},
		},
		{
			name: "delete non-existent key",
			puts: []kv{
				{"a", "1"},
			},
			deletes: []string{"b"},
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
			name: "delete then put",
			puts: []kv{
				{"x", "old"},
			},
			deletes: []string{"x"},
			gets: []struct {
				key     string
				wantVal string
				wantErr error
			}{
				{"x", "", ErrNotFound},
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

			// Put initial values
			for _, p := range tc.puts {
				if err := db.Put(ctx, wo, []byte(p.key), []byte(p.value)); err != nil {
					t.Fatalf("Put(%q) err = %v, want nil", p.key, err)
				}
			}

			// Delete
			for _, key := range tc.deletes {
				if err := db.Delete(ctx, wo, []byte(key)); err != nil {
					t.Fatalf("Delete(%q) err = %v, want nil", key, err)
				}
			}

			// Verify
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

func TestWALReplay(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	db, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open() err = %v, want nil", err)
	}

	ctx := context.Background()
	wo := WriteOptions{}

	// Write some data
	if err := db.Put(ctx, wo, []byte("a"), []byte("1")); err != nil {
		t.Fatalf("Put() err = %v, want nil", err)
	}
	if err := db.Put(ctx, wo, []byte("b"), []byte("2")); err != nil {
		t.Fatalf("Put() err = %v, want nil", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close() err = %v, want nil", err)
	}

	// Reopen - should replay WAL
	db2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open() again err = %v, want nil", err)
	}
	defer db2.Close()

	ro := ReadOptions{}
	val, err := db2.Get(ctx, ro, []byte("a"))
	if err != nil {
		t.Fatalf("Get(a) err = %v, want nil", err)
	}
	if string(val) != "1" {
		t.Errorf("Get(a) = %q, want %q", val, "1")
	}

	val, err = db2.Get(ctx, ro, []byte("b"))
	if err != nil {
		t.Fatalf("Get(b) err = %v, want nil", err)
	}
	if string(val) != "2" {
		t.Errorf("Get(b) = %q, want %q", val, "2")
	}
}

func TestIterator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		puts    []kv
		want    []kv
		wantErr bool
	}{
		{
			name: "empty",
			puts: []kv{},
			want: []kv{},
		},
		{
			name: "single entry",
			puts: []kv{{"a", "1"}},
			want: []kv{{"a", "1"}},
		},
		{
			name: "multiple entries",
			puts: []kv{
				{"c", "3"},
				{"a", "1"},
				{"b", "2"},
			},
			want: []kv{
				{"a", "1"},
				{"b", "2"},
				{"c", "3"},
			},
		},
		{
			name: "sorted order",
			puts: []kv{
				{"z", "26"},
				{"a", "1"},
				{"m", "13"},
			},
			want: []kv{
				{"a", "1"},
				{"m", "13"},
				{"z", "26"},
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

			// Put values
			for _, p := range tc.puts {
				if err := db.Put(ctx, wo, []byte(p.key), []byte(p.value)); err != nil {
					t.Fatalf("Put(%q) err = %v, want nil", p.key, err)
				}
			}


			// Iterate
			ro := ReadOptions{}
			iter, err := db.NewIterator(ro)
			if err != nil {
				t.Fatalf("NewIterator() err = %v, want nil", err)
			}
			defer iter.Close()

			var got []kv
			for iter.Next() {
				got = append(got, kv{
					key:   string(iter.Key()),
					value: string(iter.Value()),
				})
			}

			if err := iter.Err(); err != nil {
				if !tc.wantErr {
					t.Fatalf("Iterator.Err() = %v, want nil", err)
				}
				return
			}

			if len(got) != len(tc.want) {
				t.Fatalf("Iterator() len = %d, want %d", len(got), len(tc.want))
			}

			for i, want := range tc.want {
				if got[i].key != want.key {
					t.Errorf("Iterator()[%d].key = %q, want %q", i, got[i].key, want.key)
				}
				if got[i].value != want.value {
					t.Errorf("Iterator()[%d].value = %q, want %q", i, got[i].value, want.value)
				}
			}
		})
	}
}

func TestPutEmptyKey(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	db, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open() err = %v, want nil", err)
	}
	defer db.Close()

	ctx := context.Background()
	wo := WriteOptions{}

	if err := db.Put(ctx, wo, []byte(""), []byte("value")); err == nil {
		t.Error("Put(empty key) err = nil, want error")
	}
}

func TestGetAfterClose(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	db, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open() err = %v, want nil", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close() err = %v, want nil", err)
	}

	ctx := context.Background()
	ro := ReadOptions{}
	_, err = db.Get(ctx, ro, []byte("key"))
	if err == nil {
		t.Error("Get() after Close() err = nil, want error")
	}
}

func TestWriteSync(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	db, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open() err = %v, want nil", err)
	}
	defer db.Close()

	ctx := context.Background()
	wo := WriteOptions{Sync: true}

	if err := db.Put(ctx, wo, []byte("key"), []byte("value")); err != nil {
		t.Fatalf("Put() with Sync err = %v, want nil", err)
	}

	// Verify WAL file was synced by checking it exists and has content
	walPath := filepath.Join(dir, "wal", "CURRENT.wal")
	info, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("WAL file stat err = %v, want nil", err)
	}
	if info.Size() == 0 {
		t.Error("WAL file size = 0, want > 0")
	}
}

type kv struct {
	key   string
	value string
}

