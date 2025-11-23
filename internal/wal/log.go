package wal

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const currentWAL = "CURRENT.wal"

// Record represents a single WAL mutation.
type Record struct {
	Key       []byte
	Value     []byte
	Tombstone bool
}

// Log is a simple, single-file WAL suitable for bootstrapping the RocksDB write
// path. Records are length-prefixed and append-only.
type Log struct {
	mu   sync.Mutex
	f    *os.File
	w    *bufio.Writer
	path string
}

// Open creates or reuses the WAL file in dir.
func Open(dir string) (*Log, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("wal: create dir: %w", err)
	}
	path := filepath.Join(dir, currentWAL)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("wal: open file: %w", err)
	}
	return &Log{
		f:    f,
		w:    bufio.NewWriter(f),
		path: path,
	}, nil
}

// Append writes a record to the WAL.
func (l *Log) Append(rec Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.w == nil {
		return fmt.Errorf("wal: closed")
	}
	if err := writeRecord(l.w, rec); err != nil {
		return err
	}
	return nil
}

// Sync forces the data to durable storage.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.w == nil {
		return fmt.Errorf("wal: closed")
	}
	if err := l.w.Flush(); err != nil {
		return err
	}
	return l.f.Sync()
}

// Close flushes and closes the underlying file.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.w == nil {
		return nil
	}
	if err := l.w.Flush(); err != nil {
		return err
	}
	err := l.f.Close()
	l.w = nil
	l.f = nil
	return err
}

// Replay reads the WAL from the beginning, invoking fn per record.
func (l *Log) Replay(fn func(Record) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.w.Flush(); err != nil {
		return err
	}
	if _, err := l.f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	r := bufio.NewReader(l.f)
	for {
		rec, err := readRecord(r)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if err := fn(rec); err != nil {
			return err
		}
	}
	_, err := l.f.Seek(0, io.SeekEnd)
	return err
}

func writeRecord(w io.Writer, rec Record) error {
	var header [9]byte
	binary.LittleEndian.PutUint32(header[0:4], uint32(len(rec.Key)))
	if rec.Tombstone {
		binary.LittleEndian.PutUint32(header[4:8], uint32(len(rec.Value)))
		header[8] = 1
	} else {
		binary.LittleEndian.PutUint32(header[4:8], uint32(len(rec.Value)))
		header[8] = 0
	}
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if _, err := w.Write(rec.Key); err != nil {
		return err
	}
	if !rec.Tombstone {
		if _, err := w.Write(rec.Value); err != nil {
			return err
		}
	}
	return nil
}

func readRecord(r *bufio.Reader) (Record, error) {
	var header [9]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return Record{}, err
	}
	keyLen := binary.LittleEndian.Uint32(header[0:4])
	valLen := binary.LittleEndian.Uint32(header[4:8])
	tombstone := header[8] == 1

	key := make([]byte, keyLen)
	if _, err := io.ReadFull(r, key); err != nil {
		return Record{}, err
	}
	var value []byte
	if !tombstone {
		value = make([]byte, valLen)
		if _, err := io.ReadFull(r, value); err != nil {
			return Record{}, err
		}
	}
	return Record{Key: key, Value: value, Tombstone: tombstone}, nil
}
