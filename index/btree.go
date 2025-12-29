package index

import (
	"bytes"
	"sort"
	"sync"

	"github.com/aixiasang/bitcask/data"
	"github.com/google/btree"
)

// BTreeIndex B-tree index
// Mainly wraps Google's btree library
// Uses read-write lock to ensure concurrency safety
type BTreeIndex struct {
	tree *btree.BTreeG[*Item]
	lock *sync.RWMutex
}

// NewBTree creates B-tree index
func NewBTree() *BTreeIndex {
	return &BTreeIndex{
		tree: btree.NewG[*Item](32, func(a, b *Item) bool {
			return a.Less(b)
		}),
		lock: new(sync.RWMutex),
	}
}

// Put stores data position info for key in index
func (bt *BTreeIndex) Put(key []byte, pos *data.EntryPos) *data.EntryPos {
	item := &Item{key: key, pos: pos}
	bt.lock.Lock()
	oldItem, _ := bt.tree.ReplaceOrInsert(item)
	bt.lock.Unlock()
	if oldItem == nil {
		return nil
	}
	return oldItem.pos
}

// Get retrieves data position info for key
func (bt *BTreeIndex) Get(key []byte) *data.EntryPos {
	item := &Item{key: key}
	bt.lock.RLock()
	btreeItem, found := bt.tree.Get(item)
	bt.lock.RUnlock()
	if !found {
		return nil
	}
	return btreeItem.pos
}

// Delete removes data position info for key
func (bt *BTreeIndex) Delete(key []byte) (*data.EntryPos, bool) {
	item := &Item{key: key}
	bt.lock.Lock()
	oldItem, found := bt.tree.Delete(item)
	bt.lock.Unlock()
	if !found {
		return nil, false
	}
	return oldItem.pos, true
}

// Size returns number of entries in index
func (bt *BTreeIndex) Size() int {
	bt.lock.RLock()
	defer bt.lock.RUnlock()
	return bt.tree.Len()
}

// Iterator returns index iterator
func (bt *BTreeIndex) Iterator(reverse bool) Iterator {
	if bt.tree == nil {
		return nil
	}
	bt.lock.RLock()
	defer bt.lock.RUnlock()
	return newBTreeIterator(bt.tree, reverse)
}

// Close closes index
func (bt *BTreeIndex) Close() error {
	return nil
}

// Range performs range query
func (bt *BTreeIndex) Range(start, end []byte) []*RangeItem {
	bt.lock.RLock()
	defer bt.lock.RUnlock()

	var results []*RangeItem

	bt.tree.Ascend(func(item *Item) bool {
		// If start boundary exists, skip keys less than start
		if start != nil && bytes.Compare(item.key, start) < 0 {
			return true
		}
		// If end boundary exists, stop at keys >= end
		if end != nil && bytes.Compare(item.key, end) >= 0 {
			return false
		}
		results = append(results, &RangeItem{
			Key: item.key,
			Pos: item.pos,
		})
		return true
	})

	return results
}

// PrefixScan performs prefix scan
func (bt *BTreeIndex) PrefixScan(prefix []byte, limit int) []*RangeItem {
	bt.lock.RLock()
	defer bt.lock.RUnlock()

	var results []*RangeItem
	count := 0

	// Start iteration from position of prefix
	bt.tree.AscendGreaterOrEqual(&Item{key: prefix}, func(item *Item) bool {
		// Check if still matches prefix
		if !bytes.HasPrefix(item.key, prefix) {
			return false
		}
		results = append(results, &RangeItem{
			Key: item.key,
			Pos: item.pos,
		})
		count++
		if limit > 0 && count >= limit {
			return false
		}
		return true
	})

	return results
}

// btreeIterator B-tree iterator
type btreeIterator struct {
	currIndex int     // Current index
	reverse   bool    // Whether reverse iteration
	values    []*Item // Stores all key+position index info
}

// newBTreeIterator creates B-tree iterator
func newBTreeIterator(tree *btree.BTreeG[*Item], reverse bool) *btreeIterator {
	var idx int
	values := make([]*Item, tree.Len())

	// Put all data into array
	saveValues := func(item *Item) bool {
		values[idx] = item
		idx++
		return true
	}

	if reverse {
		tree.Descend(saveValues)
	} else {
		tree.Ascend(saveValues)
	}

	return &btreeIterator{
		currIndex: 0,
		reverse:   reverse,
		values:    values,
	}
}

// Rewind resets to beginning of iterator
func (bi *btreeIterator) Rewind() {
	bi.currIndex = 0
}

// Seek finds first key >= (or <=) target key
func (bi *btreeIterator) Seek(key []byte) {
	if bi.reverse {
		bi.currIndex = sort.Search(len(bi.values), func(i int) bool {
			return bytes.Compare(bi.values[i].key, key) <= 0
		})
	} else {
		bi.currIndex = sort.Search(len(bi.values), func(i int) bool {
			return bytes.Compare(bi.values[i].key, key) >= 0
		})
	}
}

// Next moves to next key
func (bi *btreeIterator) Next() {
	bi.currIndex++
}

// Valid returns whether valid
func (bi *btreeIterator) Valid() bool {
	return bi.currIndex < len(bi.values)
}

// Key returns key at current position
func (bi *btreeIterator) Key() []byte {
	return bi.values[bi.currIndex].key
}

// Value returns value at current position
func (bi *btreeIterator) Value() *data.EntryPos {
	return bi.values[bi.currIndex].pos
}

// Close closes iterator
func (bi *btreeIterator) Close() {
	bi.values = nil
}
