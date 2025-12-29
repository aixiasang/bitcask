package bitcask

import (
	"os"
	"testing"

	"github.com/aixiasang/bitcask/utils"
	"github.com/stretchr/testify/assert"
)

// Destroy DB test directory
func destroyDB(db *DB) {
	if db != nil {
		_ = db.Close()
		_ = os.RemoveAll(db.options.DirPath)
	}
}

func TestOpen(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)
}

func TestDB_Put(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-put")
	opts.DirPath = dir
	opts.DataFileSize = 64 * 1024 * 1024
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	// 1. Normal Put one data
	err = db.Put(utils.GetTestKey(1), utils.RandomValue(24))
	assert.Nil(t, err)
	val1, err := db.Get(utils.GetTestKey(1))
	assert.Nil(t, err)
	assert.NotNil(t, val1)

	// 2. Duplicate Put data with same key
	err = db.Put(utils.GetTestKey(1), utils.RandomValue(24))
	assert.Nil(t, err)
	val2, err := db.Get(utils.GetTestKey(1))
	assert.Nil(t, err)
	assert.NotNil(t, val2)

	// 3. Empty key
	err = db.Put(nil, utils.RandomValue(24))
	assert.Equal(t, ErrKeyIsEmpty, err)

	// 4. Empty value
	err = db.Put(utils.GetTestKey(22), nil)
	assert.Nil(t, err)
	val3, err := db.Get(utils.GetTestKey(22))
	assert.Nil(t, err)
	assert.Equal(t, 0, len(val3))

	// 5. Data file rotation occurred
	for i := 0; i < 1000000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.Nil(t, err)
	}
	assert.True(t, len(db.olderFiles) > 0)

	// 6. Put data after restart
	err = db.Close()
	assert.Nil(t, err)

	// Restart database
	db2, err := Open(opts)
	assert.Nil(t, err)
	assert.NotNil(t, db2)
	val4 := utils.RandomValue(128)
	err = db2.Put(utils.GetTestKey(55), val4)
	assert.Nil(t, err)
	val5, err := db2.Get(utils.GetTestKey(55))
	assert.Nil(t, err)
	assert.Equal(t, val4, val5)
}

func TestDB_Get(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-get")
	opts.DirPath = dir
	opts.DataFileSize = 64 * 1024 * 1024
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	// 1. Normal read one data
	err = db.Put(utils.GetTestKey(11), utils.RandomValue(24))
	assert.Nil(t, err)
	val1, err := db.Get(utils.GetTestKey(11))
	assert.Nil(t, err)
	assert.NotNil(t, val1)

	// 2. Read a non-existent key
	val2, err := db.Get([]byte("some key unknown"))
	assert.Nil(t, val2)
	assert.Equal(t, ErrKeyNotFound, err)

	// 3. Read after duplicate Put
	err = db.Put(utils.GetTestKey(22), utils.RandomValue(24))
	assert.Nil(t, err)
	err = db.Put(utils.GetTestKey(22), utils.RandomValue(24))
	val3, err := db.Get(utils.GetTestKey(22))
	assert.Nil(t, err)
	assert.NotNil(t, val3)

	// 4. Get after value deleted
	err = db.Put(utils.GetTestKey(33), utils.RandomValue(24))
	assert.Nil(t, err)
	err = db.Delete(utils.GetTestKey(33))
	assert.Nil(t, err)
	val4, err := db.Get(utils.GetTestKey(33))
	assert.Equal(t, 0, len(val4))
	assert.Equal(t, ErrKeyNotFound, err)

	// 5. File rotation occurred, get value from old data file
	for i := 100; i < 1000000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.Nil(t, err)
	}
	assert.True(t, len(db.olderFiles) > 0)
	val5, err := db.Get(utils.GetTestKey(101))
	assert.Nil(t, err)
	assert.NotNil(t, val5)

	// 6. After restart, all previously written data can be retrieved
	err = db.Close()
	assert.Nil(t, err)

	// Restart database
	db2, err := Open(opts)
	assert.Nil(t, err)
	val6, err := db2.Get(utils.GetTestKey(11))
	assert.Nil(t, err)
	assert.NotNil(t, val6)

	val7, err := db2.Get(utils.GetTestKey(22))
	assert.Nil(t, err)
	assert.NotNil(t, val7)

	val8, err := db2.Get(utils.GetTestKey(33))
	assert.Equal(t, 0, len(val8))
	assert.Equal(t, ErrKeyNotFound, err)
}

func TestDB_Delete(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-delete")
	opts.DirPath = dir
	opts.DataFileSize = 64 * 1024 * 1024
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	// 1. Normal delete an existing key
	err = db.Put(utils.GetTestKey(11), utils.RandomValue(128))
	assert.Nil(t, err)
	err = db.Delete(utils.GetTestKey(11))
	assert.Nil(t, err)
	_, err = db.Get(utils.GetTestKey(11))
	assert.Equal(t, ErrKeyNotFound, err)

	// 2. Delete a non-existent key
	err = db.Delete([]byte("unknown key"))
	assert.Nil(t, err)

	// 3. Delete an empty key
	err = db.Delete(nil)
	assert.Equal(t, ErrKeyIsEmpty, err)

	// 4. Put again after value deleted
	err = db.Put(utils.GetTestKey(22), utils.RandomValue(128))
	assert.Nil(t, err)
	err = db.Delete(utils.GetTestKey(22))
	assert.Nil(t, err)

	err = db.Put(utils.GetTestKey(22), utils.RandomValue(128))
	assert.Nil(t, err)
	val1, err := db.Get(utils.GetTestKey(22))
	assert.NotNil(t, val1)
	assert.Nil(t, err)

	// 5. Verify after restart
	err = db.Close()
	assert.Nil(t, err)

	// Restart database
	db2, err := Open(opts)
	assert.Nil(t, err)
	_, err = db2.Get(utils.GetTestKey(11))
	assert.Equal(t, ErrKeyNotFound, err)

	val2, err := db2.Get(utils.GetTestKey(22))
	assert.Nil(t, err)
	assert.NotNil(t, val2)
}

func TestDB_ListKeys(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-listkeys")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	// Empty database
	keys1 := db.ListKeys()
	assert.Equal(t, 0, len(keys1))

	// Only one data
	err = db.Put(utils.GetTestKey(11), utils.RandomValue(20))
	assert.Nil(t, err)
	keys2 := db.ListKeys()
	assert.Equal(t, 1, len(keys2))

	// Multiple data
	err = db.Put(utils.GetTestKey(22), utils.RandomValue(20))
	assert.Nil(t, err)
	err = db.Put(utils.GetTestKey(33), utils.RandomValue(20))
	assert.Nil(t, err)
	err = db.Put(utils.GetTestKey(44), utils.RandomValue(20))
	assert.Nil(t, err)

	keys3 := db.ListKeys()
	assert.Equal(t, 4, len(keys3))
}

func TestDB_Fold(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-fold")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	err = db.Put(utils.GetTestKey(11), utils.RandomValue(20))
	assert.Nil(t, err)
	err = db.Put(utils.GetTestKey(22), utils.RandomValue(20))
	assert.Nil(t, err)
	err = db.Put(utils.GetTestKey(33), utils.RandomValue(20))
	assert.Nil(t, err)
	err = db.Put(utils.GetTestKey(44), utils.RandomValue(20))
	assert.Nil(t, err)

	err = db.Fold(func(key []byte, value []byte) bool {
		assert.NotNil(t, key)
		assert.NotNil(t, value)
		return true
	})
	assert.Nil(t, err)
}

func TestDB_Close(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-close")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	err = db.Put(utils.GetTestKey(11), utils.RandomValue(20))
	assert.Nil(t, err)
}

func TestDB_Sync(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-sync")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	err = db.Put(utils.GetTestKey(11), utils.RandomValue(20))
	assert.Nil(t, err)

	err = db.Sync()
	assert.Nil(t, err)
}

func TestDB_Stat(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-stat")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	for i := 100; i < 10000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.Nil(t, err)
	}
	for i := 100; i < 1000; i++ {
		err := db.Delete(utils.GetTestKey(i))
		assert.Nil(t, err)
	}
	for i := 2000; i < 5000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.Nil(t, err)
	}

	stat := db.Stat()
	assert.NotNil(t, stat)
	assert.True(t, stat.KeyNum > 0)
	assert.True(t, stat.DataFileNum > 0)
	assert.True(t, stat.ReclaimableSize > 0)
}

// TestDB_FileRotation tests file rotation with small DataFileSize
func TestDB_FileRotation(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-rotation")
	opts.DirPath = dir
	// Use minimum file size 64KB to trigger file rotation
	opts.DataFileSize = 64 * 1024 // 64KB = MinDataFileSize
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	// Initial state: only one active file
	assert.Equal(t, 0, len(db.olderFiles))

	// Write data until file rotation is triggered
	// Each record is about 150 bytes (key:20 + value:128 + header)
	// 64KB / 150 = about 430 records can trigger one rotation
	for i := 0; i < 1000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.Nil(t, err)
	}

	// Verify file rotation occurred
	t.Logf("After file rotation, olderFiles count: %d", len(db.olderFiles))
	assert.True(t, len(db.olderFiles) >= 1, "Should have at least 1 old file")

	// Verify all data can be read correctly
	// Note: RandomValue(n) returns "bitcask-go-value-" + n bytes random data, total length 17+n
	for i := 0; i < 1000; i++ {
		val, err := db.Get(utils.GetTestKey(i))
		assert.Nil(t, err)
		assert.NotNil(t, val)
		assert.Equal(t, 17+128, len(val))
	}

	// Verify statistics
	stat := db.Stat()
	t.Logf("DataFileNum: %d, KeyNum: %d", stat.DataFileNum, stat.KeyNum)
	assert.True(t, stat.DataFileNum >= 2, "Should have at least 2 data files")
	assert.Equal(t, uint(1000), stat.KeyNum)

	// Close and reopen database
	err = db.Close()
	assert.Nil(t, err)

	// Reopen database
	db2, err := Open(opts)
	assert.Nil(t, err)
	assert.NotNil(t, db2)
	defer func() {
		_ = db2.Close()
	}()

	// Verify old files loaded correctly after restart
	t.Logf("After restart, olderFiles count: %d", len(db2.olderFiles))
	assert.True(t, len(db2.olderFiles) >= 1)

	// Verify all data can still be read correctly
	for i := 0; i < 1000; i++ {
		val, err := db2.Get(utils.GetTestKey(i))
		assert.Nil(t, err)
		assert.NotNil(t, val)
		assert.Equal(t, 17+128, len(val))
	}

	// Continue writing in new session, verify rotation continues to work
	for i := 1000; i < 1500; i++ {
		err := db2.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.Nil(t, err)
	}

	stat2 := db2.Stat()
	t.Logf("After continued writing, DataFileNum: %d, KeyNum: %d", stat2.DataFileNum, stat2.KeyNum)
	assert.Equal(t, uint(1500), stat2.KeyNum)
}

// TestDB_FileRotation_SmallValues tests file rotation with small values
func TestDB_FileRotation_SmallValues(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-rotation-small")
	opts.DirPath = dir
	opts.DataFileSize = 64 * 1024 // 64KB
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	// Write more records with small values
	for i := 0; i < 5000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(8))
		assert.Nil(t, err)
	}

	stat := db.Stat()
	t.Logf("Small value test, DataFileNum: %d, KeyNum: %d", stat.DataFileNum, stat.KeyNum)
	assert.True(t, stat.DataFileNum >= 2)
	assert.Equal(t, uint(5000), stat.KeyNum)

	// Verify data integrity
	for i := 0; i < 5000; i++ {
		val, err := db.Get(utils.GetTestKey(i))
		assert.Nil(t, err)
		assert.Equal(t, 17+8, len(val))
	}
}

// TestDB_FileRotation_LargeValues tests rapid rotation with large values
func TestDB_FileRotation_LargeValues(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-rotation-large")
	opts.DirPath = dir
	opts.DataFileSize = 64 * 1024 // 64KB
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	// Use large values to quickly trigger rotation
	// Each 16KB + header, 4 entries will trigger rotation
	for i := 0; i < 20; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(16*1024))
		assert.Nil(t, err)
	}

	stat := db.Stat()
	t.Logf("Large value test, DataFileNum: %d, KeyNum: %d", stat.DataFileNum, stat.KeyNum)
	// 20 * 16KB = 320KB, needs 5 64KB files
	assert.True(t, stat.DataFileNum >= 5, "Large values should trigger multiple rotations")
	assert.Equal(t, uint(20), stat.KeyNum)

	// Verify data integrity
	for i := 0; i < 20; i++ {
		val, err := db.Get(utils.GetTestKey(i))
		assert.Nil(t, err)
		assert.Equal(t, 17+16*1024, len(val))
	}
}

// TestDB_FileRotation_UpdatesAcrossFiles tests updates across files
func TestDB_FileRotation_UpdatesAcrossFiles(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-go-rotation-updates")
	opts.DirPath = dir
	opts.DataFileSize = 64 * 1024 // 64KB
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	// Write initial data
	for i := 0; i < 500; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.Nil(t, err)
	}

	initialFiles := len(db.olderFiles)
	t.Logf("File count after initial write: %d", initialFiles+1)

	// Update all keys, trigger more rotations
	for i := 0; i < 500; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.Nil(t, err)
	}

	finalFiles := len(db.olderFiles)
	t.Logf("File count after update: %d", finalFiles+1)
	assert.True(t, finalFiles >= initialFiles, "Update should produce more or same number of files")

	// Verify latest values are correct
	for i := 0; i < 500; i++ {
		val, err := db.Get(utils.GetTestKey(i))
		assert.Nil(t, err)
		assert.NotNil(t, val)
	}

	// Verify reclaimable space increased
	stat := db.Stat()
	t.Logf("Reclaimable space: %d bytes", stat.ReclaimableSize)
	assert.True(t, stat.ReclaimableSize > 0, "Update operation should produce reclaimable space")
}
