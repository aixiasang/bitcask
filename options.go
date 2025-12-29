package bitcask

import "os"

// IndexType represents index type
type IndexType = int8

const (
	// BTree B-tree index
	BTree IndexType = iota + 1
	// SkipList Skip list index
	SkipList
)

// IOType represents IO type
type IOType = int8

const (
	// StandardFIO Standard file IO
	StandardFIO IOType = iota
	// MemoryMap Memory mapped IO
	MemoryMap
)

// Options represents database configuration options
type Options struct {
	// DirPath Database directory path
	DirPath string

	// DataFileSize Data file size threshold (bytes)
	DataFileSize int64

	// SyncWrites Whether to persist on each write
	SyncWrites bool

	// BytesPerSync Persist after writing this many bytes
	BytesPerSync uint

	// IndexType Index type
	IndexType IndexType

	// IOType IO type, whether to use MMap acceleration at startup
	IOType IOType

	// MMapAtStartup Whether to use MMap at startup
	MMapAtStartup bool

	// EnableCache Whether to enable read cache
	EnableCache bool

	// CacheCapacity Cache entry count
	CacheCapacity int

	// CacheMaxSize Maximum cache bytes (0 means unlimited)
	CacheMaxSize int64

	// EnableBloomFilter Whether to enable bloom filter
	EnableBloomFilter bool

	// BloomExpectedItems Expected number of bloom filter elements
	BloomExpectedItems uint64

	// BloomFalsePositiveRate Bloom filter false positive rate
	BloomFalsePositiveRate float64

	// EnableMetrics Whether to enable metrics collection
	EnableMetrics bool
}

// IteratorOptions represents iterator configuration options
type IteratorOptions struct {
	// Prefix Prefix filter, only return keys with specified prefix
	Prefix []byte

	// Reverse Whether to iterate in reverse order
	Reverse bool
}

// WriteBatchOptions represents batch write configuration options
type WriteBatchOptions struct {
	// MaxBatchNum Maximum batch size
	MaxBatchNum uint

	// SyncWrites Whether to persist on commit
	SyncWrites bool
}

// MergeOptions represents merge configuration options
type MergeOptions struct {
	// MergeRatio Trigger merge when invalid data ratio reaches this threshold
	MergeRatio float32

	// MinMergeFileNum Minimum number of data files to perform merge
	MinMergeFileNum uint32
}

// DefaultOptions Default configuration
var DefaultOptions = Options{
	DirPath:                os.TempDir(),
	DataFileSize:           256 * 1024 * 1024, // 256MB
	SyncWrites:             false,
	BytesPerSync:           0,
	IndexType:              BTree,
	IOType:                 StandardFIO,
	MMapAtStartup:          true,
	EnableCache:            false,
	CacheCapacity:          10000,
	CacheMaxSize:           64 * 1024 * 1024, // 64MB
	EnableBloomFilter:      false,
	BloomExpectedItems:     100000,
	BloomFalsePositiveRate: 0.01,
	EnableMetrics:          false,
}

// DefaultIteratorOptions Default iterator configuration
var DefaultIteratorOptions = IteratorOptions{
	Prefix:  nil,
	Reverse: false,
}

// DefaultWriteBatchOptions Default batch write configuration
var DefaultWriteBatchOptions = WriteBatchOptions{
	MaxBatchNum: 10000,
	SyncWrites:  true,
}

// DefaultMergeOptions Default merge configuration
var DefaultMergeOptions = MergeOptions{
	MergeRatio:      0.5,
	MinMergeFileNum: 2,
}

// Configuration limit constants
const (
	MinDataFileSize = 64 * 1024        // 64KB
	MaxDataFileSize = 4 * 1024 * 1024 * 1024 // 4GB
	MinCacheCapacity = 100
	MaxCacheCapacity = 10000000
)

// ValidateOptions validates configuration options
func ValidateOptions(options *Options) error {
	if options.DirPath == "" {
		return ErrInvalidOption
	}
	if options.DataFileSize < MinDataFileSize || options.DataFileSize > MaxDataFileSize {
		return ErrInvalidOption
	}
	if options.IndexType != BTree && options.IndexType != SkipList {
		return ErrInvalidOption
	}
	if options.EnableCache {
		if options.CacheCapacity < MinCacheCapacity || options.CacheCapacity > MaxCacheCapacity {
			return ErrInvalidOption
		}
	}
	if options.EnableBloomFilter {
		if options.BloomExpectedItems == 0 {
			return ErrInvalidOption
		}
		if options.BloomFalsePositiveRate <= 0 || options.BloomFalsePositiveRate >= 1 {
			return ErrInvalidOption
		}
	}
	return nil
}

// ValidateMergeOptions validates merge configuration
func ValidateMergeOptions(options *MergeOptions) error {
	if options.MergeRatio <= 0 || options.MergeRatio > 1 {
		return ErrInvalidOption
	}
	if options.MinMergeFileNum < 1 {
		return ErrInvalidOption
	}
	return nil
}

// WithDirPath sets data directory
func (o Options) WithDirPath(path string) Options {
	o.DirPath = path
	return o
}

// WithDataFileSize sets data file size
func (o Options) WithDataFileSize(size int64) Options {
	o.DataFileSize = size
	return o
}

// WithSyncWrites sets sync writes
func (o Options) WithSyncWrites(sync bool) Options {
	o.SyncWrites = sync
	return o
}

// WithIndexType sets index type
func (o Options) WithIndexType(indexType IndexType) Options {
	o.IndexType = indexType
	return o
}

// WithCache enables cache
func (o Options) WithCache(capacity int, maxSize int64) Options {
	o.EnableCache = true
	o.CacheCapacity = capacity
	o.CacheMaxSize = maxSize
	return o
}

// WithBloomFilter enables bloom filter
func (o Options) WithBloomFilter(expectedItems uint64, fpr float64) Options {
	o.EnableBloomFilter = true
	o.BloomExpectedItems = expectedItems
	o.BloomFalsePositiveRate = fpr
	return o
}

// WithMetrics enables metrics collection
func (o Options) WithMetrics() Options {
	o.EnableMetrics = true
	return o
}
