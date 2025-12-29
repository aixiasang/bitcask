package index

import (
	"bytes"

	"github.com/aixiasang/bitcask/data"
)

// Indexer index interface
// Abstracts index operations, supports different index implementations
type Indexer interface {
	// Put stores data position info for key in index
	// Returns old position info (if exists)
	Put(key []byte, pos *data.EntryPos) *data.EntryPos

	// Get retrieves data position info for key
	Get(key []byte) *data.EntryPos

	// Delete removes data position info for key
	// Returns old position info (if exists) and whether deletion succeeded
	Delete(key []byte) (*data.EntryPos, bool)

	// Size returns number of entries in index
	Size() int

	// Iterator returns index iterator
	Iterator(reverse bool) Iterator

	// Close closes index
	Close() error

	// Range performs range query, returns all key-value pairs in [start, end)
	// start nil means from beginning, end nil means to end
	Range(start, end []byte) []*RangeItem

	// PrefixScan performs prefix scan
	PrefixScan(prefix []byte, limit int) []*RangeItem
}

// IndexType index type
type IndexType = int8

const (
	// BTree B-tree index
	BTree IndexType = iota + 1
	// SkipList skip list index
	SkipList
)

// NewIndexer creates index based on type
func NewIndexer(typ IndexType) Indexer {
	switch typ {
	case BTree:
		return NewBTree()
	case SkipList:
		return NewSkipList()
	default:
		panic("unsupported index type")
	}
}

// Iterator index iterator interface
type Iterator interface {
	// Rewind resets to beginning of iterator
	Rewind()

	// Seek finds first key >= (or <=) target key and starts iteration from there
	Seek(key []byte)

	// Next moves to next key
	Next()

	// Valid returns whether iterator is valid (not exhausted)
	Valid() bool

	// Key returns key at current position
	Key() []byte

	// Value returns value at current position
	Value() *data.EntryPos

	// Close closes iterator and releases resources
	Close()
}

// Item index item, used for B-tree and skip list
type Item struct {
	key []byte
	pos *data.EntryPos
}

// Less comparison function for B-tree
func (ai *Item) Less(bi *Item) bool {
	return bytes.Compare(ai.key, bi.key) == -1
}

// RangeItem range query result item
type RangeItem struct {
	Key []byte
	Pos *data.EntryPos
}
