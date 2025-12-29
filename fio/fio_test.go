package fio

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
)

func destroyFile(name string) {
	_ = os.RemoveAll(name)
}

func TestNewFileIOManager(t *testing.T) {
	path := filepath.Join(os.TempDir(), "test_file_io.data")
	fio, err := NewFileIOManager(path)
	defer destroyFile(path)

	assert.Nil(t, err)
	assert.NotNil(t, fio)
}

func TestFileIO_Write(t *testing.T) {
	path := filepath.Join(os.TempDir(), "test_file_io_write.data")
	fio, err := NewFileIOManager(path)
	defer destroyFile(path)

	assert.Nil(t, err)
	assert.NotNil(t, fio)

	n, err := fio.Write([]byte(""))
	assert.Nil(t, err)
	assert.Equal(t, 0, n)

	n, err = fio.Write([]byte("bitcask kv"))
	assert.Nil(t, err)
	assert.Equal(t, 10, n)

	n, err = fio.Write([]byte("storage"))
	assert.Nil(t, err)
	assert.Equal(t, 7, n)
}

func TestFileIO_Read(t *testing.T) {
	path := filepath.Join(os.TempDir(), "test_file_io_read.data")
	fio, err := NewFileIOManager(path)
	defer destroyFile(path)

	assert.Nil(t, err)
	assert.NotNil(t, fio)

	_, err = fio.Write([]byte("key-a"))
	assert.Nil(t, err)

	_, err = fio.Write([]byte("key-b"))
	assert.Nil(t, err)

	b := make([]byte, 5)
	n, err := fio.Read(b, 0)
	assert.Nil(t, err)
	assert.Equal(t, 5, n)
	assert.Equal(t, []byte("key-a"), b)

	b2 := make([]byte, 5)
	n, err = fio.Read(b2, 5)
	assert.Nil(t, err)
	assert.Equal(t, 5, n)
	assert.Equal(t, []byte("key-b"), b2)
}

func TestFileIO_Sync(t *testing.T) {
	path := filepath.Join(os.TempDir(), "test_file_io_sync.data")
	fio, err := NewFileIOManager(path)
	defer destroyFile(path)

	assert.Nil(t, err)
	assert.NotNil(t, fio)

	err = fio.Sync()
	assert.Nil(t, err)
}

func TestFileIO_Close(t *testing.T) {
	path := filepath.Join(os.TempDir(), "test_file_io_close.data")
	fio, err := NewFileIOManager(path)
	defer destroyFile(path)

	assert.Nil(t, err)
	assert.NotNil(t, fio)

	err = fio.Close()
	assert.Nil(t, err)
}

func TestFileIO_Size(t *testing.T) {
	path := filepath.Join(os.TempDir(), "test_file_io_size.data")
	destroyFile(path) // Clean old file first
	fio, err := NewFileIOManager(path)
	defer destroyFile(path)

	assert.Nil(t, err)
	assert.NotNil(t, fio)

	size, err := fio.Size()
	assert.Nil(t, err)
	assert.Equal(t, int64(0), size)

	_, err = fio.Write([]byte("hello bitcask"))
	assert.Nil(t, err)

	size, err = fio.Size()
	assert.Nil(t, err)
	assert.Equal(t, int64(13), size)
}

func TestMMap_Read(t *testing.T) {
	path := filepath.Join(os.TempDir(), "test_mmap_read.data")
	defer destroyFile(path)

	// First write data using FileIO
	fio, err := NewFileIOManager(path)
	assert.Nil(t, err)

	_, err = fio.Write([]byte("hello mmap bitcask"))
	assert.Nil(t, err)
	_ = fio.Close()

	// Read using MMap
	mmap, err := NewMMapIOManager(path)
	assert.Nil(t, err)

	size, err := mmap.Size()
	assert.Nil(t, err)
	assert.Equal(t, int64(18), size)

	b := make([]byte, 5)
	n, err := mmap.Read(b, 0)
	assert.Nil(t, err)
	assert.Equal(t, 5, n)
	assert.Equal(t, []byte("hello"), b)

	_ = mmap.Close()
}
