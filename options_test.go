package bitcask

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestValidateOptions(t *testing.T) {
	// Valid configuration
	validOpts := DefaultOptions
	validOpts.DirPath = os.TempDir()
	assert.Nil(t, ValidateOptions(&validOpts))

	// Empty path
	invalidOpts := DefaultOptions
	invalidOpts.DirPath = ""
	assert.Equal(t, ErrInvalidOption, ValidateOptions(&invalidOpts))

	// Data file too small
	invalidOpts = DefaultOptions
	invalidOpts.DirPath = os.TempDir()
	invalidOpts.DataFileSize = 100
	assert.Equal(t, ErrInvalidOption, ValidateOptions(&invalidOpts))

	// Data file too large
	invalidOpts = DefaultOptions
	invalidOpts.DirPath = os.TempDir()
	invalidOpts.DataFileSize = 10 * 1024 * 1024 * 1024 // 10GB
	assert.Equal(t, ErrInvalidOption, ValidateOptions(&invalidOpts))

	// Invalid index type
	invalidOpts = DefaultOptions
	invalidOpts.DirPath = os.TempDir()
	invalidOpts.IndexType = 99
	assert.Equal(t, ErrInvalidOption, ValidateOptions(&invalidOpts))

	// Cache capacity too small
	invalidOpts = DefaultOptions
	invalidOpts.DirPath = os.TempDir()
	invalidOpts.EnableCache = true
	invalidOpts.CacheCapacity = 10
	assert.Equal(t, ErrInvalidOption, ValidateOptions(&invalidOpts))

	// Bloom filter configuration invalid
	invalidOpts = DefaultOptions
	invalidOpts.DirPath = os.TempDir()
	invalidOpts.EnableBloomFilter = true
	invalidOpts.BloomExpectedItems = 0
	assert.Equal(t, ErrInvalidOption, ValidateOptions(&invalidOpts))

	// False positive rate invalid
	invalidOpts = DefaultOptions
	invalidOpts.DirPath = os.TempDir()
	invalidOpts.EnableBloomFilter = true
	invalidOpts.BloomExpectedItems = 1000
	invalidOpts.BloomFalsePositiveRate = 1.5
	assert.Equal(t, ErrInvalidOption, ValidateOptions(&invalidOpts))
}

func TestValidateMergeOptions(t *testing.T) {
	// Valid configuration
	validOpts := DefaultMergeOptions
	assert.Nil(t, ValidateMergeOptions(&validOpts))

	// Merge ratio invalid
	invalidOpts := MergeOptions{MergeRatio: 0, MinMergeFileNum: 2}
	assert.Equal(t, ErrInvalidOption, ValidateMergeOptions(&invalidOpts))

	invalidOpts = MergeOptions{MergeRatio: 1.5, MinMergeFileNum: 2}
	assert.Equal(t, ErrInvalidOption, ValidateMergeOptions(&invalidOpts))

	// Minimum file count invalid
	invalidOpts = MergeOptions{MergeRatio: 0.5, MinMergeFileNum: 0}
	assert.Equal(t, ErrInvalidOption, ValidateMergeOptions(&invalidOpts))
}

func TestOptionsBuilder(t *testing.T) {
	opts := DefaultOptions.
		WithDirPath("/tmp/test").
		WithDataFileSize(128 * 1024 * 1024).
		WithSyncWrites(true).
		WithIndexType(SkipList).
		WithCache(5000, 32*1024*1024).
		WithBloomFilter(50000, 0.01).
		WithMetrics()

	assert.Equal(t, "/tmp/test", opts.DirPath)
	assert.Equal(t, int64(128*1024*1024), opts.DataFileSize)
	assert.True(t, opts.SyncWrites)
	assert.Equal(t, SkipList, opts.IndexType)
	assert.True(t, opts.EnableCache)
	assert.Equal(t, 5000, opts.CacheCapacity)
	assert.Equal(t, int64(32*1024*1024), opts.CacheMaxSize)
	assert.True(t, opts.EnableBloomFilter)
	assert.Equal(t, uint64(50000), opts.BloomExpectedItems)
	assert.Equal(t, 0.01, opts.BloomFalsePositiveRate)
	assert.True(t, opts.EnableMetrics)
}

func TestErrorTypes(t *testing.T) {
	// Test IsNotFound
	assert.True(t, IsNotFound(ErrKeyNotFound))
	assert.False(t, IsNotFound(ErrKeyIsEmpty))

	// Test IsCorrupted
	assert.True(t, IsCorrupted(ErrInvalidCRC))
	assert.True(t, IsCorrupted(ErrEntryCorrupted))
	assert.True(t, IsCorrupted(ErrFileCorrupted))
	assert.False(t, IsCorrupted(ErrKeyNotFound))

	// Test IsClosed
	assert.True(t, IsClosed(ErrDatabaseClosed))
	assert.True(t, IsClosed(ErrIteratorClosed))
	assert.True(t, IsClosed(ErrBatchClosed))
	assert.False(t, IsClosed(ErrKeyNotFound))

	// Test error wrapping
	wrapped := WrapError("test", ErrKeyNotFound)
	assert.NotNil(t, wrapped)
	assert.Contains(t, wrapped.Error(), "test")
	assert.True(t, IsNotFound(wrapped))

	keyWrapped := WrapKeyError("get", []byte("mykey"), ErrKeyNotFound)
	assert.NotNil(t, keyWrapped)
	assert.Contains(t, keyWrapped.Error(), "mykey")

	fileWrapped := WrapFileError("read", 1, 100, ErrInvalidCRC)
	assert.NotNil(t, fileWrapped)
	assert.Contains(t, fileWrapped.Error(), "file=1")
}
