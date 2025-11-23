package sstable

import (
	"bytes"
	"testing"

	"github.com/andrewho/gorocks/internal/memtable"
)

func TestBuildAndGet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		entries []kvEntry
		lookups []struct {
			key      string
			wantVal  string
			wantOk   bool
			wantErr  bool
		}
	}{
		{
			name:    "empty memtable",
			entries: []kvEntry{},
			lookups: []struct {
				key     string
				wantVal string
				wantOk  bool
				wantErr bool
			}{
				{"any", "", false, false},
			},
		},
		{
			name: "single entry",
			entries: []kvEntry{
				{"a", "1"},
			},
			lookups: []struct {
				key     string
				wantVal string
				wantOk  bool
				wantErr bool
			}{
				{"a", "1", true, false},
				{"b", "", false, false},
			},
		},
		{
			name: "multiple entries",
			entries: []kvEntry{
				{"a", "1"},
				{"b", "2"},
				{"c", "3"},
			},
			lookups: []struct {
				key     string
				wantVal string
				wantOk  bool
				wantErr bool
			}{
				{"a", "1", true, false},
				{"b", "2", true, false},
				{"c", "3", true, false},
				{"d", "", false, false},
			},
		},
		{
			name: "sorted order preserved",
			entries: []kvEntry{
				{"z", "26"},
				{"a", "1"},
				{"m", "13"},
			},
			lookups: []struct {
				key     string
				wantVal string
				wantOk  bool
				wantErr bool
			}{
				{"a", "1", true, false},
				{"m", "13", true, false},
				{"z", "26", true, false},
			},
		},
		{
			name: "empty values",
			entries: []kvEntry{
				{"key1", ""},
				{"key2", "value"},
				{"key3", ""},
			},
			lookups: []struct {
				key     string
				wantVal string
				wantOk  bool
				wantErr bool
			}{
				{"key1", "", true, false},
				{"key2", "value", true, false},
				{"key3", "", true, false},
			},
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			mt := memtable.New()

			// Build memtable
			for _, e := range tc.entries {
				if err := mt.Set([]byte(e.key), []byte(e.value), false); err != nil {
					t.Fatalf("memtable.Set(%q) err = %v, want nil", e.key, err)
				}
			}

			// Build SSTable
			table, err := Build(dir, 1, mt)
			if err != nil {
				t.Fatalf("Build() err = %v, want nil", err)
			}

			// Test Get operations
			for _, lookup := range tc.lookups {
				val, ok, err := table.Get([]byte(lookup.key))
				if (err != nil) != lookup.wantErr {
					t.Errorf("Get(%q) err = %v, wantErr = %v", lookup.key, err, lookup.wantErr)
					continue
				}
				if err != nil {
					continue
				}
				if ok != lookup.wantOk {
					t.Errorf("Get(%q) ok = %v, want %v", lookup.key, ok, lookup.wantOk)
					continue
				}
				if ok && string(val) != lookup.wantVal {
					t.Errorf("Get(%q) val = %q, want %q", lookup.key, val, lookup.wantVal)
				}
			}
		})
	}
}

func TestIterator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		entries []kvEntry
		want    []kvEntry
	}{
		{
			name:    "empty",
			entries: []kvEntry{},
			want:    []kvEntry{},
		},
		{
			name: "single entry",
			entries: []kvEntry{
				{"a", "1"},
			},
			want: []kvEntry{
				{"a", "1"},
			},
		},
		{
			name: "multiple entries",
			entries: []kvEntry{
				{"c", "3"},
				{"a", "1"},
				{"b", "2"},
			},
			want: []kvEntry{
				{"a", "1"},
				{"b", "2"},
				{"c", "3"},
			},
		},
		{
			name: "preserves order",
			entries: []kvEntry{
				{"z", "26"},
				{"a", "1"},
				{"m", "13"},
			},
			want: []kvEntry{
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
			mt := memtable.New()

			for _, e := range tc.entries {
				if err := mt.Set([]byte(e.key), []byte(e.value), false); err != nil {
					t.Fatalf("memtable.Set(%q) err = %v, want nil", e.key, err)
				}
			}

			table, err := Build(dir, 1, mt)
			if err != nil {
				t.Fatalf("Build() err = %v, want nil", err)
			}

			iter, err := table.Iterator()
			if err != nil {
				t.Fatalf("Iterator() err = %v, want nil", err)
			}
			defer iter.Close()

			var got []kvEntry
			for iter.Next() {
				got = append(got, kvEntry{
					key:   string(iter.Key()),
					value: string(iter.Value()),
				})
			}

			if err := iter.Err(); err != nil {
				t.Fatalf("Iterator.Err() = %v, want nil", err)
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

func TestIteratorSortedOrder(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	mt := memtable.New()

	// Insert in random order
	entries := []kvEntry{
		{"zebra", "z"},
		{"apple", "a"},
		{"banana", "b"},
		{"dog", "d"},
		{"cat", "c"},
	}

	for _, e := range entries {
		if err := mt.Set([]byte(e.key), []byte(e.value), false); err != nil {
			t.Fatalf("memtable.Set(%q) err = %v, want nil", e.key, err)
		}
	}

	table, err := Build(dir, 1, mt)
	if err != nil {
		t.Fatalf("Build() err = %v, want nil", err)
	}

	iter, err := table.Iterator()
	if err != nil {
		t.Fatalf("Iterator() err = %v, want nil", err)
	}
	defer iter.Close()

	var prevKey []byte
	for iter.Next() {
		key := iter.Key()
		if prevKey != nil && bytes.Compare(prevKey, key) >= 0 {
			t.Errorf("Iterator not sorted: %q >= %q", prevKey, key)
		}
		prevKey = append([]byte(nil), key...)
	}

	if err := iter.Err(); err != nil {
		t.Fatalf("Iterator.Err() = %v, want nil", err)
	}
}

func TestIteratorClose(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	mt := memtable.New()

	if err := mt.Set([]byte("key"), []byte("value"), false); err != nil {
		t.Fatalf("memtable.Set() err = %v, want nil", err)
	}

	table, err := Build(dir, 1, mt)
	if err != nil {
		t.Fatalf("Build() err = %v, want nil", err)
	}

	iter, err := table.Iterator()
	if err != nil {
		t.Fatalf("Iterator() err = %v, want nil", err)
	}

	if err := iter.Close(); err != nil {
		t.Fatalf("Close() err = %v, want nil", err)
	}

	// Next() should return false after close
	if iter.Next() {
		t.Error("Next() after Close() = true, want false")
	}
}

type kvEntry struct {
	key   string
	value string
}

