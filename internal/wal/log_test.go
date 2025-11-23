package wal

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLogAppendAndReplay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		records []Record
		wantErr bool
	}{
		{
			name: "empty records",
			records: []Record{},
		},
		{
			name: "single put",
			records: []Record{
				{Key: []byte("key1"), Value: []byte("value1"), Tombstone: false},
			},
		},
		{
			name: "multiple puts",
			records: []Record{
				{Key: []byte("a"), Value: []byte("1"), Tombstone: false},
				{Key: []byte("b"), Value: []byte("2"), Tombstone: false},
				{Key: []byte("c"), Value: []byte("3"), Tombstone: false},
			},
		},
		{
			name: "puts and deletes",
			records: []Record{
				{Key: []byte("x"), Value: []byte("1"), Tombstone: false},
				{Key: []byte("y"), Value: []byte("2"), Tombstone: false},
				{Key: []byte("x"), Value: nil, Tombstone: true},
			},
		},
		{
			name: "empty key",
			records: []Record{
				{Key: []byte(""), Value: []byte("value"), Tombstone: false},
			},
		},
		{
			name: "empty value",
			records: []Record{
				{Key: []byte("key"), Value: []byte(""), Tombstone: false},
			},
		},
		{
			name: "large value",
			records: []Record{
				{Key: []byte("large"), Value: make([]byte, 1024*1024), Tombstone: false},
			},
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			log, err := Open(dir)
			if err != nil {
				t.Fatalf("Open() err = %v, want nil", err)
			}

			// Append all records
			for i, rec := range tc.records {
				if err := log.Append(rec); err != nil {
					if !tc.wantErr {
						t.Fatalf("Append(record[%d]) err = %v, want nil", i, err)
					}
					return
				}
			}

			// Replay and verify
			replayed := make([]Record, 0)
			if err := log.Replay(func(rec Record) error {
				replayed = append(replayed, rec)
				return nil
			}); err != nil {
				t.Fatalf("Replay() err = %v, want nil", err)
			}

			if len(replayed) != len(tc.records) {
				t.Fatalf("Replay() len = %d, want %d", len(replayed), len(tc.records))
			}

			for i, want := range tc.records {
				got := replayed[i]
				if string(got.Key) != string(want.Key) {
					t.Errorf("Replay()[%d].Key = %q, want %q", i, got.Key, want.Key)
				}
				if string(got.Value) != string(want.Value) {
					t.Errorf("Replay()[%d].Value = %q, want %q", i, got.Value, want.Value)
				}
				if got.Tombstone != want.Tombstone {
					t.Errorf("Replay()[%d].Tombstone = %v, want %v", i, got.Tombstone, want.Tombstone)
				}
			}

			if err := log.Close(); err != nil {
				t.Fatalf("Close() err = %v, want nil", err)
			}
		})
	}
}

func TestLogSync(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	log, err := Open(dir)
	if err != nil {
		t.Fatalf("Open() err = %v, want nil", err)
	}
	defer log.Close()

	rec := Record{Key: []byte("test"), Value: []byte("value"), Tombstone: false}
	if err := log.Append(rec); err != nil {
		t.Fatalf("Append() err = %v, want nil", err)
	}

	if err := log.Sync(); err != nil {
		t.Fatalf("Sync() err = %v, want nil", err)
	}

	// Verify data is persisted by replaying
	var replayed []Record
	if err := log.Replay(func(rec Record) error {
		replayed = append(replayed, rec)
		return nil
	}); err != nil {
		t.Fatalf("Replay() err = %v, want nil", err)
	}

	if len(replayed) != 1 {
		t.Fatalf("Replay() len = %d, want 1", len(replayed))
	}
}

func TestLogReplayAfterClose(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	log, err := Open(dir)
	if err != nil {
		t.Fatalf("Open() err = %v, want nil", err)
	}

	rec := Record{Key: []byte("key"), Value: []byte("value"), Tombstone: false}
	if err := log.Append(rec); err != nil {
		t.Fatalf("Append() err = %v, want nil", err)
	}

	if err := log.Close(); err != nil {
		t.Fatalf("Close() err = %v, want nil", err)
	}

	// Reopen and replay
	log2, err := Open(dir)
	if err != nil {
		t.Fatalf("Open() again err = %v, want nil", err)
	}
	defer log2.Close()

	var replayed []Record
	if err := log2.Replay(func(rec Record) error {
		replayed = append(replayed, rec)
		return nil
	}); err != nil {
		t.Fatalf("Replay() err = %v, want nil", err)
	}

	if len(replayed) != 1 {
		t.Fatalf("Replay() len = %d, want 1", len(replayed))
	}
}

func TestLogAppendAfterClose(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	log, err := Open(dir)
	if err != nil {
		t.Fatalf("Open() err = %v, want nil", err)
	}

	if err := log.Close(); err != nil {
		t.Fatalf("Close() err = %v, want nil", err)
	}

	rec := Record{Key: []byte("key"), Value: []byte("value"), Tombstone: false}
	if err := log.Append(rec); err == nil {
		t.Error("Append() after Close() err = nil, want error")
	}
}

func TestLogConcurrentAppends(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	log, err := Open(dir)
	if err != nil {
		t.Fatalf("Open() err = %v, want nil", err)
	}
	defer log.Close()

	// Concurrent appends should be safe due to mutex
	done := make(chan bool, 10)
	for i := 0; i < 10; i++ {
		i := i
		go func() {
			rec := Record{
				Key:       []byte("key"),
				Value:     []byte{byte(i)},
				Tombstone: false,
			}
			_ = log.Append(rec)
			done <- true
		}()
	}

	for i := 0; i < 10; i++ {
		<-done
	}

	// All records should be replayed
	var count int
	if err := log.Replay(func(rec Record) error {
		count++
		return nil
	}); err != nil {
		t.Fatalf("Replay() err = %v, want nil", err)
	}

	if count != 10 {
		t.Errorf("Replay() count = %d, want 10", count)
	}
}

func TestLogFilePersistence(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	log, err := Open(dir)
	if err != nil {
		t.Fatalf("Open() err = %v, want nil", err)
	}

	recs := []Record{
		{Key: []byte("a"), Value: []byte("1"), Tombstone: false},
		{Key: []byte("b"), Value: []byte("2"), Tombstone: false},
		{Key: []byte("c"), Value: []byte("3"), Tombstone: false},
	}

	for _, rec := range recs {
		if err := log.Append(rec); err != nil {
			t.Fatalf("Append() err = %v, want nil", err)
		}
	}

	if err := log.Close(); err != nil {
		t.Fatalf("Close() err = %v, want nil", err)
	}

	// Verify file exists
	walPath := filepath.Join(dir, currentWAL)
	if _, err := os.Stat(walPath); err != nil {
		t.Fatalf("WAL file stat err = %v, want nil", err)
	}

	// Reopen and verify data
	log2, err := Open(dir)
	if err != nil {
		t.Fatalf("Open() again err = %v, want nil", err)
	}
	defer log2.Close()

	var replayed []Record
	if err := log2.Replay(func(rec Record) error {
		replayed = append(replayed, rec)
		return nil
	}); err != nil {
		t.Fatalf("Replay() err = %v, want nil", err)
	}

	if len(replayed) != len(recs) {
		t.Fatalf("Replay() len = %d, want %d", len(replayed), len(recs))
	}
}

