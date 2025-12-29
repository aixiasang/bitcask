package fio

import "os"

// FileIO standard file IO
type FileIO struct {
	fd *os.File // File descriptor
}

// NewFileIOManager creates standard file IO
func NewFileIOManager(fileName string) (*FileIO, error) {
	fd, err := os.OpenFile(
		fileName,
		os.O_CREATE|os.O_RDWR|os.O_APPEND,
		DataFilePerm,
	)
	if err != nil {
		return nil, err
	}
	return &FileIO{fd: fd}, nil
}

// Read reads data from given position
func (fio *FileIO) Read(b []byte, offset int64) (int, error) {
	return fio.fd.ReadAt(b, offset)
}

// Write writes byte array to file
func (fio *FileIO) Write(b []byte) (int, error) {
	return fio.fd.Write(b)
}

// Sync persists data
func (fio *FileIO) Sync() error {
	return fio.fd.Sync()
}

// Close closes file
func (fio *FileIO) Close() error {
	return fio.fd.Close()
}

// Size gets file size
func (fio *FileIO) Size() (int64, error) {
	stat, err := fio.fd.Stat()
	if err != nil {
		return 0, err
	}
	return stat.Size(), nil
}
