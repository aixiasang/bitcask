package bitcask

import (
	"bytes"

	"github.com/aixiasang/bitcask/index"
)

// Iterator database iterator
type Iterator struct {
	indexIter index.Iterator // Index iterator
	db        *DB
	options   IteratorOptions
}

// NewIterator creates an iterator
func (db *DB) NewIterator(opts IteratorOptions) *Iterator {
	indexIter := db.index.Iterator(opts.Reverse)
	return &Iterator{
		db:        db,
		indexIter: indexIter,
		options:   opts,
	}
}

// Rewind resets to the beginning of the iterator
func (it *Iterator) Rewind() {
	it.indexIter.Rewind()
	it.skipToNext()
}

// Seek finds the first key >= (or <=) the given key and starts iteration from there
func (it *Iterator) Seek(key []byte) {
	it.indexIter.Seek(key)
	it.skipToNext()
}

// Next moves to the next key
func (it *Iterator) Next() {
	it.indexIter.Next()
	it.skipToNext()
}

// Valid returns whether the iterator is valid (not exhausted)
func (it *Iterator) Valid() bool {
	return it.indexIter.Valid()
}

// Key returns the key at current position
func (it *Iterator) Key() []byte {
	return it.indexIter.Key()
}

// Value returns the value at current position
func (it *Iterator) Value() ([]byte, error) {
	logRecordPos := it.indexIter.Value()
	it.db.mu.RLock()
	defer it.db.mu.RUnlock()
	return it.db.getValueByPosition(logRecordPos)
}

// Close closes the iterator and releases resources
func (it *Iterator) Close() {
	it.indexIter.Close()
}

// skipToNext skips keys that don't match the prefix condition
func (it *Iterator) skipToNext() {
	prefixLen := len(it.options.Prefix)
	if prefixLen == 0 {
		return
	}

	for ; it.indexIter.Valid(); it.indexIter.Next() {
		key := it.indexIter.Key()
		if prefixLen <= len(key) && bytes.HasPrefix(key, it.options.Prefix) {
			break
		}
	}
}
