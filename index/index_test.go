package index

import (
	"testing"

	"github.com/aixiasang/bitcask/data"
	"github.com/stretchr/testify/assert"
)

func TestBTree_Put(t *testing.T) {
	bt := NewBTree()

	res1 := bt.Put(nil, &data.EntryPos{Fid: 1, Offset: 100})
	assert.Nil(t, res1)

	res2 := bt.Put([]byte("a"), &data.EntryPos{Fid: 1, Offset: 200})
	assert.Nil(t, res2)

	res3 := bt.Put([]byte("a"), &data.EntryPos{Fid: 1, Offset: 300})
	assert.NotNil(t, res3)
	assert.Equal(t, int64(200), res3.Offset)
}

func TestBTree_Get(t *testing.T) {
	bt := NewBTree()

	res1 := bt.Put(nil, &data.EntryPos{Fid: 1, Offset: 100})
	assert.Nil(t, res1)

	pos1 := bt.Get(nil)
	assert.Equal(t, uint32(1), pos1.Fid)
	assert.Equal(t, int64(100), pos1.Offset)

	res2 := bt.Put([]byte("a"), &data.EntryPos{Fid: 1, Offset: 200})
	assert.Nil(t, res2)
	res3 := bt.Put([]byte("a"), &data.EntryPos{Fid: 1, Offset: 300})
	assert.NotNil(t, res3)

	pos2 := bt.Get([]byte("a"))
	assert.Equal(t, uint32(1), pos2.Fid)
	assert.Equal(t, int64(300), pos2.Offset)
}

func TestBTree_Delete(t *testing.T) {
	bt := NewBTree()

	res1 := bt.Put(nil, &data.EntryPos{Fid: 1, Offset: 100})
	assert.Nil(t, res1)

	res2, ok1 := bt.Delete(nil)
	assert.True(t, ok1)
	assert.Equal(t, int64(100), res2.Offset)

	res3 := bt.Put([]byte("aaa"), &data.EntryPos{Fid: 22, Offset: 33})
	assert.Nil(t, res3)

	res4, ok2 := bt.Delete([]byte("aaa"))
	assert.True(t, ok2)
	assert.Equal(t, int64(33), res4.Offset)
}

func TestBTree_Iterator(t *testing.T) {
	bt := NewBTree()

	// Empty index
	iter1 := bt.Iterator(false)
	assert.Equal(t, false, iter1.Valid())

	// Add data
	bt.Put([]byte("code"), &data.EntryPos{Fid: 1, Offset: 10})
	iter2 := bt.Iterator(false)
	assert.True(t, iter2.Valid())
	assert.Equal(t, []byte("code"), iter2.Key())
	iter2.Next()
	assert.False(t, iter2.Valid())

	// Multiple data
	bt.Put([]byte("aaa"), &data.EntryPos{Fid: 1, Offset: 20})
	bt.Put([]byte("bbb"), &data.EntryPos{Fid: 1, Offset: 30})
	bt.Put([]byte("ccc"), &data.EntryPos{Fid: 1, Offset: 40})

	iter3 := bt.Iterator(false)
	for iter3.Valid() {
		assert.NotNil(t, iter3.Key())
		iter3.Next()
	}

	// Reverse
	iter4 := bt.Iterator(true)
	for iter4.Valid() {
		assert.NotNil(t, iter4.Key())
		iter4.Next()
	}

	// Seek
	iter5 := bt.Iterator(false)
	iter5.Seek([]byte("bbb"))
	assert.Equal(t, []byte("bbb"), iter5.Key())
}

func TestSkipList_Put(t *testing.T) {
	sl := NewSkipList()

	res1 := sl.Put([]byte("key1"), &data.EntryPos{Fid: 1, Offset: 100})
	assert.Nil(t, res1)

	res2 := sl.Put([]byte("key2"), &data.EntryPos{Fid: 1, Offset: 200})
	assert.Nil(t, res2)

	res3 := sl.Put([]byte("key1"), &data.EntryPos{Fid: 1, Offset: 300})
	assert.NotNil(t, res3)
	assert.Equal(t, int64(100), res3.Offset)

	assert.Equal(t, 2, sl.Size())
}

func TestSkipList_Get(t *testing.T) {
	sl := NewSkipList()

	sl.Put([]byte("key1"), &data.EntryPos{Fid: 1, Offset: 100})
	sl.Put([]byte("key2"), &data.EntryPos{Fid: 1, Offset: 200})

	pos1 := sl.Get([]byte("key1"))
	assert.NotNil(t, pos1)
	assert.Equal(t, int64(100), pos1.Offset)

	pos2 := sl.Get([]byte("key2"))
	assert.NotNil(t, pos2)
	assert.Equal(t, int64(200), pos2.Offset)

	pos3 := sl.Get([]byte("not-exist"))
	assert.Nil(t, pos3)
}

func TestSkipList_Delete(t *testing.T) {
	sl := NewSkipList()

	sl.Put([]byte("key1"), &data.EntryPos{Fid: 1, Offset: 100})

	res1, ok1 := sl.Delete([]byte("key1"))
	assert.True(t, ok1)
	assert.Equal(t, int64(100), res1.Offset)

	res2, ok2 := sl.Delete([]byte("not-exist"))
	assert.False(t, ok2)
	assert.Nil(t, res2)

	assert.Equal(t, 0, sl.Size())
}

func TestSkipList_Iterator(t *testing.T) {
	sl := NewSkipList()

	// Empty index
	iter1 := sl.Iterator(false)
	assert.False(t, iter1.Valid())

	// Add data
	sl.Put([]byte("code"), &data.EntryPos{Fid: 1, Offset: 10})
	sl.Put([]byte("aaa"), &data.EntryPos{Fid: 1, Offset: 20})
	sl.Put([]byte("bbb"), &data.EntryPos{Fid: 1, Offset: 30})
	sl.Put([]byte("ccc"), &data.EntryPos{Fid: 1, Offset: 40})

	// Forward iteration
	iter2 := sl.Iterator(false)
	keys := make([]string, 0)
	for iter2.Valid() {
		keys = append(keys, string(iter2.Key()))
		iter2.Next()
	}
	assert.Equal(t, 4, len(keys))
	// Should be sorted
	assert.Equal(t, "aaa", keys[0])
	assert.Equal(t, "bbb", keys[1])
	assert.Equal(t, "ccc", keys[2])
	assert.Equal(t, "code", keys[3])

	// Reverse iteration
	iter3 := sl.Iterator(true)
	keysReverse := make([]string, 0)
	for iter3.Valid() {
		keysReverse = append(keysReverse, string(iter3.Key()))
		iter3.Next()
	}
	assert.Equal(t, 4, len(keysReverse))
	assert.Equal(t, "code", keysReverse[0])
	assert.Equal(t, "ccc", keysReverse[1])
	assert.Equal(t, "bbb", keysReverse[2])
	assert.Equal(t, "aaa", keysReverse[3])

	// Seek test
	iter4 := sl.Iterator(false)
	iter4.Seek([]byte("bbb"))
	assert.True(t, iter4.Valid())
	assert.Equal(t, []byte("bbb"), iter4.Key())
}

func TestNewIndexer(t *testing.T) {
	btree := NewIndexer(BTree)
	assert.NotNil(t, btree)

	skiplist := NewIndexer(SkipList)
	assert.NotNil(t, skiplist)
}
