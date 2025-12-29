package bitcask

import (
	"os"
	"testing"

	"github.com/aixiasang/bitcask/utils"
	"github.com/stretchr/testify/assert"
)

func TestIterator(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-iter")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	iter := db.NewIterator(DefaultIteratorOptions)
	assert.NotNil(t, iter)
	assert.Equal(t, false, iter.Valid())
}

func TestIterator_Values(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-iter-values")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	// Has one data
	err = db.Put(utils.GetTestKey(10), utils.GetTestKey(10))
	assert.Nil(t, err)

	iter := db.NewIterator(DefaultIteratorOptions)
	assert.NotNil(t, iter)
	assert.Equal(t, true, iter.Valid())
	assert.Equal(t, utils.GetTestKey(10), iter.Key())
	val, err := iter.Value()
	assert.Nil(t, err)
	assert.Equal(t, utils.GetTestKey(10), val)

	// Has multiple data
	err = db.Put(utils.GetTestKey(22), utils.GetTestKey(22))
	assert.Nil(t, err)
	err = db.Put(utils.GetTestKey(33), utils.GetTestKey(33))
	assert.Nil(t, err)
	err = db.Put(utils.GetTestKey(44), utils.GetTestKey(44))
	assert.Nil(t, err)

	iter2 := db.NewIterator(DefaultIteratorOptions)
	count := 0
	for iter2.Rewind(); iter2.Valid(); iter2.Next() {
		count++
		assert.NotNil(t, iter2.Key())
	}
	assert.Equal(t, 4, count)
	iter2.Close()

	// Reverse iteration
	iterOpts := DefaultIteratorOptions
	iterOpts.Reverse = true
	iter3 := db.NewIterator(iterOpts)
	count2 := 0
	for iter3.Rewind(); iter3.Valid(); iter3.Next() {
		count2++
		assert.NotNil(t, iter3.Key())
	}
	assert.Equal(t, 4, count2)
	iter3.Close()
}

func TestIterator_Seek(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-iter-seek")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	err = db.Put([]byte("aaaa"), utils.RandomValue(10))
	assert.Nil(t, err)
	err = db.Put([]byte("eeee"), utils.RandomValue(10))
	assert.Nil(t, err)
	err = db.Put([]byte("bbbb"), utils.RandomValue(10))
	assert.Nil(t, err)
	err = db.Put([]byte("cccc"), utils.RandomValue(10))
	assert.Nil(t, err)

	iter := db.NewIterator(DefaultIteratorOptions)
	defer iter.Close()

	// Start from a non-existent key
	iter.Seek([]byte("bb"))
	assert.Equal(t, []byte("bbbb"), iter.Key())

	// Start from an existing key
	iter.Seek([]byte("cccc"))
	assert.Equal(t, []byte("cccc"), iter.Key())

	// Reverse
	iterOpts := DefaultIteratorOptions
	iterOpts.Reverse = true
	iter2 := db.NewIterator(iterOpts)
	defer iter2.Close()

	iter2.Seek([]byte("dd"))
	assert.Equal(t, []byte("cccc"), iter2.Key())
}

func TestIterator_Prefix(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-iter-prefix")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	err = db.Put([]byte("aaaa"), utils.RandomValue(10))
	assert.Nil(t, err)
	err = db.Put([]byte("eeee"), utils.RandomValue(10))
	assert.Nil(t, err)
	err = db.Put([]byte("abbb"), utils.RandomValue(10))
	assert.Nil(t, err)
	err = db.Put([]byte("accc"), utils.RandomValue(10))
	assert.Nil(t, err)

	iterOpts := DefaultIteratorOptions
	iterOpts.Prefix = []byte("a")
	iter := db.NewIterator(iterOpts)
	defer iter.Close()

	count := 0
	for iter.Rewind(); iter.Valid(); iter.Next() {
		count++
		assert.NotNil(t, iter.Key())
	}
	assert.Equal(t, 3, count)
}
