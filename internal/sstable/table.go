package sstable

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/andrewho/gorocks/internal/memtable"
)

// Table represents an on-disk sorted string table.
type Table struct {
	path string
}

// Build writes the provided memtable into an SSTable file under dir.
func Build(dir string, fileID uint64, mt *memtable.Table) (*Table, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("sstable: mkdir: %w", err)
	}
	path := filepath.Join(dir, fmt.Sprintf("%06d.sst", fileID))
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("sstable: create: %w", err)
	}
	defer f.Close()

	iter := mt.Iterator()
	defer iter.Close()
	w := bufio.NewWriter(f)
	for iter.Next() {
		if err := writeRecord(w, iter.Key(), iter.Value()); err != nil {
			return nil, err
		}
	}
	if err := iter.Err(); err != nil {
		return nil, err
	}
	if err := w.Flush(); err != nil {
		return nil, err
	}
	return &Table{path: path}, nil
}

// Get scans the table for key. A more advanced implementation would use indexes.
func (t *Table) Get(key []byte) ([]byte, bool, error) {
	f, err := os.Open(t.path)
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	for {
		k, v, err := readRecord(r)
		if err == io.EOF {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		if string(k) == string(key) {
			return v, true, nil
		}
	}
}

// Iterator returns a streaming iterator across the SSTable.
func (t *Table) Iterator() (*Iterator, error) {
	f, err := os.Open(t.path)
	if err != nil {
		return nil, err
	}
	return &Iterator{
		f: f,
		r: bufio.NewReader(f),
	}, nil
}

type Iterator struct {
	f     *os.File
	r     *bufio.Reader
	key   []byte
	value []byte
	err   error
	done  bool
}

func (it *Iterator) Next() bool {
	if it.done || it.err != nil {
		return false
	}
	k, v, err := readRecord(it.r)
	if err == io.EOF {
		it.done = true
		return false
	}
	if err != nil {
		it.err = err
		return false
	}
	it.key = k
	it.value = v
	return true
}

func (it *Iterator) Key() []byte {
	return append([]byte(nil), it.key...)
}

func (it *Iterator) Value() []byte {
	return append([]byte(nil), it.value...)
}

func (it *Iterator) Err() error {
	return it.err
}

func (it *Iterator) Close() error {
	it.done = true
	if it.f != nil {
		return it.f.Close()
	}
	return nil
}

func writeRecord(w io.Writer, key, value []byte) error {
	var header [8]byte
	binary.LittleEndian.PutUint32(header[0:4], uint32(len(key)))
	binary.LittleEndian.PutUint32(header[4:8], uint32(len(value)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if _, err := w.Write(key); err != nil {
		return err
	}
	if _, err := w.Write(value); err != nil {
		return err
	}
	return nil
}

func readRecord(r *bufio.Reader) ([]byte, []byte, error) {
	var header [8]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, nil, err
	}
	keyLen := binary.LittleEndian.Uint32(header[0:4])
	valLen := binary.LittleEndian.Uint32(header[4:8])
	key := make([]byte, keyLen)
	if _, err := io.ReadFull(r, key); err != nil {
		return nil, nil, err
	}
	value := make([]byte, valLen)
	if _, err := io.ReadFull(r, value); err != nil {
		return nil, nil, err
	}
	return key, value, nil
}
