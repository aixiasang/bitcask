package index

import (
	"bytes"
	"sync"

	"github.com/aixiasang/bitcask/data"
	"github.com/huandu/skiplist"
)

// SkipListIndex skip list index
// Uses huandu/skiplist library for better performance
type SkipListIndex struct {
	skl  *skiplist.SkipList
	lock *sync.RWMutex
}

// NewSkipList creates skip list index
func NewSkipList() *SkipListIndex {
	return &SkipListIndex{
		skl:  skiplist.New(skiplist.Bytes),
		lock: new(sync.RWMutex),
	}
}

// Put stores data position info for key in index
func (sl *SkipListIndex) Put(key []byte, pos *data.EntryPos) *data.EntryPos {
	sl.lock.Lock()
	defer sl.lock.Unlock()

	oldValue, ok := sl.skl.GetValue(key)
	sl.skl.Set(key, pos)
	if ok {
		return oldValue.(*data.EntryPos)
	}
	return nil
}

// Get retrieves data position info for key
func (sl *SkipListIndex) Get(key []byte) *data.EntryPos {
	sl.lock.RLock()
	defer sl.lock.RUnlock()

	value, ok := sl.skl.GetValue(key)
	if !ok {
		return nil
	}
	return value.(*data.EntryPos)
}

// Delete removes data position info for key
func (sl *SkipListIndex) Delete(key []byte) (*data.EntryPos, bool) {
	sl.lock.Lock()
	defer sl.lock.Unlock()

	oldValue, ok := sl.skl.GetValue(key)
	if !ok {
		return nil, false
	}
	sl.skl.Remove(key)
	return oldValue.(*data.EntryPos), true
}

// Size returns number of entries in index
func (sl *SkipListIndex) Size() int {
	sl.lock.RLock()
	defer sl.lock.RUnlock()
	return sl.skl.Len()
}

// Iterator returns index iterator
func (sl *SkipListIndex) Iterator(reverse bool) Iterator {
	sl.lock.RLock()
	defer sl.lock.RUnlock()
	return newSkipListIterator(sl, reverse)
}

// Close closes index
func (sl *SkipListIndex) Close() error {
	return nil
}

// Range performs range query
func (sl *SkipListIndex) Range(start, end []byte) []*RangeItem {
	sl.lock.RLock()
	defer sl.lock.RUnlock()

	var results []*RangeItem

	var elem *skiplist.Element
	if start != nil {
		elem = sl.skl.Find(start)
		if elem == nil {
			// Find first key greater than start
			for e := sl.skl.Front(); e != nil; e = e.Next() {
				if bytes.Compare(e.Key().([]byte), start) >= 0 {
					elem = e
					break
				}
			}
		}
	} else {
		elem = sl.skl.Front()
	}

	for elem != nil {
		key := elem.Key().([]byte)
		// If end boundary exists, stop at keys >= end
		if end != nil && bytes.Compare(key, end) >= 0 {
			break
		}
		results = append(results, &RangeItem{
			Key: key,
			Pos: elem.Value.(*data.EntryPos),
		})
		elem = elem.Next()
	}

	return results
}

// PrefixScan performs prefix scan
func (sl *SkipListIndex) PrefixScan(prefix []byte, limit int) []*RangeItem {
	sl.lock.RLock()
	defer sl.lock.RUnlock()

	var results []*RangeItem
	count := 0

	// Find first key >= prefix
	for elem := sl.skl.Front(); elem != nil; elem = elem.Next() {
		key := elem.Key().([]byte)
		if bytes.Compare(key, prefix) < 0 {
			continue
		}
		if !bytes.HasPrefix(key, prefix) {
			break
		}
		results = append(results, &RangeItem{
			Key: key,
			Pos: elem.Value.(*data.EntryPos),
		})
		count++
		if limit > 0 && count >= limit {
			break
		}
	}

	return results
}

// skipListIterator skip list iterator
type skipListIterator struct {
	currIndex int
	reverse   bool
	values    []*Item
}

// newSkipListIterator creates skip list iterator
func newSkipListIterator(sl *SkipListIndex, reverse bool) *skipListIterator {
	values := make([]*Item, sl.skl.Len())

	var idx int
	for elem := sl.skl.Front(); elem != nil; elem = elem.Next() {
		values[idx] = &Item{
			key: elem.Key().([]byte),
			pos: elem.Value.(*data.EntryPos),
		}
		idx++
	}

	if reverse {
		// Reverse array
		for i, j := 0, len(values)-1; i < j; i, j = i+1, j-1 {
			values[i], values[j] = values[j], values[i]
		}
	}

	return &skipListIterator{
		currIndex: 0,
		reverse:   reverse,
		values:    values,
	}
}

// Rewind resets to beginning of iterator
func (si *skipListIterator) Rewind() {
	si.currIndex = 0
}

// Seek finds first key >= (or <=) target key
func (si *skipListIterator) Seek(key []byte) {
	if si.reverse {
		si.currIndex = len(si.values)
		for i := 0; i < len(si.values); i++ {
			if bytes.Compare(si.values[i].key, key) <= 0 {
				si.currIndex = i
				break
			}
		}
	} else {
		si.currIndex = len(si.values)
		for i := 0; i < len(si.values); i++ {
			if bytes.Compare(si.values[i].key, key) >= 0 {
				si.currIndex = i
				break
			}
		}
	}
}

// Next moves to next key
func (si *skipListIterator) Next() {
	si.currIndex++
}

// Valid returns whether valid
func (si *skipListIterator) Valid() bool {
	return si.currIndex < len(si.values)
}

// Key returns key at current position
func (si *skipListIterator) Key() []byte {
	return si.values[si.currIndex].key
}

// Value returns value at current position
func (si *skipListIterator) Value() *data.EntryPos {
	return si.values[si.currIndex].pos
}

// Close closes iterator
func (si *skipListIterator) Close() {
	si.values = nil
}
