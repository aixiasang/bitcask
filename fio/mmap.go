package fio

import (
	"os"

	"golang.org/x/exp/mmap"
)

// MMap memory mapped IO
// Only used for read-only scenarios, such as loading data files at startup
type MMap struct {
	readerAt *mmap.ReaderAt
}

// NewMMapIOManager creates memory mapped IO
func NewMMapIOManager(fileName string) (*MMap, error) {
	// Check if file exists
	_, err := os.Stat(fileName)
	if os.IsNotExist(err) {
		// File does not exist, return empty MMap
		return &MMap{}, nil
	}

	readerAt, err := mmap.Open(fileName)
	if err != nil {
		return nil, err
	}
	return &MMap{readerAt: readerAt}, nil
}

// Read reads data from given position
func (m *MMap) Read(b []byte, offset int64) (int, error) {
	if m.readerAt == nil {
		return 0, nil
	}
	return m.readerAt.ReadAt(b, offset)
}

// Write writes byte array to file
// MMap does not support write, panic here
func (m *MMap) Write(b []byte) (int, error) {
	panic("mmap io does not support write operation")
}

// Sync persists data
// MMap does not need sync
func (m *MMap) Sync() error {
	panic("mmap io does not support sync operation")
}

// Close closes file
func (m *MMap) Close() error {
	if m.readerAt != nil {
		return m.readerAt.Close()
	}
	return nil
}

// Size gets file size
func (m *MMap) Size() (int64, error) {
	if m.readerAt == nil {
		return 0, nil
	}
	return int64(m.readerAt.Len()), nil
}
