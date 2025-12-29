package bitcask

import (
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aixiasang/bitcask/utils"
	"github.com/stretchr/testify/assert"
)

// ==================== Concurrent Tests ====================

func TestConcurrentPut(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-concurrent-put")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	wg := sync.WaitGroup{}
	numGoroutines := 10
	numOps := 1000

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numOps; j++ {
				key := []byte(fmt.Sprintf("key-%d-%d", id, j))
				value := utils.RandomValue(128)
				err := db.Put(key, value)
				assert.Nil(t, err)
			}
		}(i)
	}

	wg.Wait()
	assert.Equal(t, numGoroutines*numOps, db.index.Size())
}

func TestConcurrentGet(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-concurrent-get")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	// Pre-write data
	numKeys := 10000
	for i := 0; i < numKeys; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(128))
		assert.Nil(t, err)
	}

	// Concurrent read
	wg := sync.WaitGroup{}
	numGoroutines := 20
	var successCount int64

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				key := utils.GetTestKey(rand.Intn(numKeys))
				val, err := db.Get(key)
				if err == nil && val != nil {
					atomic.AddInt64(&successCount, 1)
				}
			}
		}()
	}

	wg.Wait()
	assert.True(t, successCount > 0)
	t.Logf("Successful reads: %d", successCount)
}

func TestConcurrentPutGet(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-concurrent-putget")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	wg := sync.WaitGroup{}
	done := make(chan struct{})

	// Writer goroutines
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 2000; j++ {
				select {
				case <-done:
					return
				default:
					key := []byte(fmt.Sprintf("writer-%d-key-%d", id, j))
					db.Put(key, utils.RandomValue(64))
				}
			}
		}(i)
	}

	// Reader goroutines
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 2000; j++ {
				select {
				case <-done:
					return
				default:
					key := []byte(fmt.Sprintf("writer-%d-key-%d", rand.Intn(5), rand.Intn(2000)))
					db.Get(key)
				}
			}
		}(i)
	}

	wg.Wait()
	close(done)
	t.Logf("Total keys: %d", db.index.Size())
}

func TestConcurrentDelete(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-concurrent-delete")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	// Pre-write data
	numKeys := 5000
	for i := 0; i < numKeys; i++ {
		db.Put(utils.GetTestKey(i), utils.RandomValue(64))
	}

	wg := sync.WaitGroup{}
	// Concurrent delete
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			start := id * 500
			for j := start; j < start+500; j++ {
				db.Delete(utils.GetTestKey(j))
			}
		}(i)
	}

	wg.Wait()
	assert.Equal(t, 0, db.index.Size())
}

// ==================== Mixed Operation Tests ====================

func TestMixedOperations(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-mixed-ops")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	wg := sync.WaitGroup{}
	numOps := 5000

	// Put/Get/Delete mixed
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(time.Now().UnixNano()))
			for j := 0; j < numOps; j++ {
				op := r.Intn(100)
				keyIdx := r.Intn(1000)
				key := utils.GetTestKey(keyIdx)

				switch {
				case op < 50: // 50% Put
					db.Put(key, utils.RandomValue(64))
				case op < 80: // 30% Get
					db.Get(key)
				default: // 20% Delete
					db.Delete(key)
				}
			}
		}(i)
	}

	wg.Wait()
	t.Logf("Final key count: %d", db.index.Size())
}

func TestMixedWithBatch(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-mixed-batch")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	wg := sync.WaitGroup{}

	// Normal write goroutines
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				key := []byte(fmt.Sprintf("normal-%d-%d", id, j))
				db.Put(key, utils.RandomValue(32))
			}
		}(i)
	}

	// Batch write goroutines
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for batch := 0; batch < 10; batch++ {
				wb := db.NewWriteBatch(DefaultWriteBatchOptions)
				for j := 0; j < 100; j++ {
					key := []byte(fmt.Sprintf("batch-%d-%d-%d", id, batch, j))
					wb.Put(key, utils.RandomValue(32))
				}
				wb.Commit()
			}
		}(i)
	}

	// Reader goroutines
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				db.ListKeys()
				time.Sleep(time.Millisecond)
			}
		}()
	}

	wg.Wait()
	t.Logf("Final key count: %d", db.index.Size())
}

// ==================== Stress Tests ====================

func TestStressPut(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-stress-put")
	opts.DirPath = dir
	opts.DataFileSize = 32 * 1024 * 1024 // 32MB
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	numKeys := 500000
	start := time.Now()

	for i := 0; i < numKeys; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(256))
		assert.Nil(t, err)
	}

	elapsed := time.Since(start)
	opsPerSec := float64(numKeys) / elapsed.Seconds()
	t.Logf("Stress Put: %d ops in %v (%.2f ops/sec)", numKeys, elapsed, opsPerSec)
	t.Logf("Data files: %d, Keys: %d", len(db.olderFiles)+1, db.index.Size())
}

func TestStressGet(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-stress-get")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	// Pre-write data
	numKeys := 100000
	for i := 0; i < numKeys; i++ {
		db.Put(utils.GetTestKey(i), utils.RandomValue(128))
	}

	// Stress read
	numReads := 500000
	start := time.Now()

	for i := 0; i < numReads; i++ {
		key := utils.GetTestKey(rand.Intn(numKeys))
		_, _ = db.Get(key)
	}

	elapsed := time.Since(start)
	opsPerSec := float64(numReads) / elapsed.Seconds()
	t.Logf("Stress Get: %d ops in %v (%.2f ops/sec)", numReads, elapsed, opsPerSec)
}

// ==================== Failure Recovery Tests ====================

func TestRecoveryAfterClose(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-recovery")
	opts.DirPath = dir

	// First open, write data
	db1, err := Open(opts)
	assert.Nil(t, err)

	numKeys := 10000
	expectedData := make(map[string][]byte)

	for i := 0; i < numKeys; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(64)
		db1.Put(key, value)
		expectedData[string(key)] = value
	}

	// Delete some data
	for i := 0; i < 1000; i++ {
		key := utils.GetTestKey(i)
		db1.Delete(key)
		delete(expectedData, string(key))
	}

	err = db1.Close()
	assert.Nil(t, err)

	// Reopen, verify data
	db2, err := Open(opts)
	assert.Nil(t, err)
	defer destroyDB(db2)

	assert.Equal(t, numKeys-1000, db2.index.Size())

	// Verify all data
	for keyStr, expectedValue := range expectedData {
		val, err := db2.Get([]byte(keyStr))
		assert.Nil(t, err)
		assert.Equal(t, expectedValue, val)
	}

	// Verify deleted data really doesn't exist
	for i := 0; i < 1000; i++ {
		key := utils.GetTestKey(i)
		_, err := db2.Get(key)
		assert.Equal(t, ErrKeyNotFound, err)
	}
}

func TestRecoveryWithBatch(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-recovery-batch")
	opts.DirPath = dir

	// First open, write data using batch
	db1, err := Open(opts)
	assert.Nil(t, err)

	wb := db1.NewWriteBatch(DefaultWriteBatchOptions)
	for i := 0; i < 1000; i++ {
		wb.Put(utils.GetTestKey(i), utils.RandomValue(32))
	}
	err = wb.Commit()
	assert.Nil(t, err)

	// Write another batch
	wb2 := db1.NewWriteBatch(DefaultWriteBatchOptions)
	for i := 1000; i < 2000; i++ {
		wb2.Put(utils.GetTestKey(i), utils.RandomValue(32))
	}
	err = wb2.Commit()
	assert.Nil(t, err)

	err = db1.Close()
	assert.Nil(t, err)

	// Reopen, verify data
	db2, err := Open(opts)
	assert.Nil(t, err)
	defer destroyDB(db2)

	assert.Equal(t, 2000, db2.index.Size())
	assert.Equal(t, uint64(2), db2.seqNo)
}

func TestMultipleRestarts(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-multi-restart")
	opts.DirPath = dir

	// Multiple restarts
	for round := 0; round < 5; round++ {
		db, err := Open(opts)
		assert.Nil(t, err)

		// Write data each round
		baseIdx := round * 1000
		for i := 0; i < 1000; i++ {
			key := utils.GetTestKey(baseIdx + i)
			value := utils.RandomValue(32)
			db.Put(key, value)
		}

		expectedSize := (round + 1) * 1000
		assert.Equal(t, expectedSize, db.index.Size())

		err = db.Close()
		assert.Nil(t, err)
	}

	// Final verification
	db, err := Open(opts)
	assert.Nil(t, err)
	defer destroyDB(db)

	assert.Equal(t, 5000, db.index.Size())
}

// ==================== Boundary Condition Tests ====================

func TestEmptyKeyValue(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-empty")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	// Empty key
	err = db.Put(nil, []byte("value"))
	assert.Equal(t, ErrKeyIsEmpty, err)

	err = db.Put([]byte{}, []byte("value"))
	assert.Equal(t, ErrKeyIsEmpty, err)

	// Empty value
	err = db.Put([]byte("key"), nil)
	assert.Nil(t, err)
	val, err := db.Get([]byte("key"))
	assert.Nil(t, err)
	assert.Equal(t, 0, len(val))

	err = db.Put([]byte("key2"), []byte{})
	assert.Nil(t, err)
	val2, err := db.Get([]byte("key2"))
	assert.Nil(t, err)
	assert.Equal(t, 0, len(val2))
}

func TestLargeKeyValue(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-large")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	// Large key (1KB)
	largeKey := utils.RandomValue(1024)
	err = db.Put(largeKey, []byte("value"))
	assert.Nil(t, err)
	val, err := db.Get(largeKey)
	assert.Nil(t, err)
	assert.Equal(t, []byte("value"), val)

	// Large value (1MB)
	largeValue := utils.RandomValue(1024 * 1024)
	err = db.Put([]byte("large-value-key"), largeValue)
	assert.Nil(t, err)
	val2, err := db.Get([]byte("large-value-key"))
	assert.Nil(t, err)
	assert.Equal(t, largeValue, val2)
}

func TestDataFileRotation(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-rotation")
	opts.DirPath = dir
	opts.DataFileSize = 1024 * 1024 // 1MB
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	// Write enough data to trigger file rotation
	valueSize := 4096
	numWrites := 500

	for i := 0; i < numWrites; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(valueSize)
		err := db.Put(key, value)
		assert.Nil(t, err)
	}

	// Verify multiple data files were created
	assert.True(t, len(db.olderFiles) > 0)
	t.Logf("Number of older files: %d", len(db.olderFiles))

	// Verify all data can be read
	for i := 0; i < numWrites; i++ {
		key := utils.GetTestKey(i)
		val, err := db.Get(key)
		assert.Nil(t, err)
		assert.Equal(t, valueSize+17, len(val)) // value prefix length
	}
}

// ==================== Iterator Tests ====================

func TestIteratorConcurrent(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-iter-concurrent")
	opts.DirPath = dir
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	// Pre-write data
	for i := 0; i < 1000; i++ {
		db.Put(utils.GetTestKey(i), utils.RandomValue(32))
	}

	wg := sync.WaitGroup{}

	// Concurrent iteration (iterator is snapshot-based, may see more data)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			iter := db.NewIterator(DefaultIteratorOptions)
			count := 0
			for iter.Rewind(); iter.Valid(); iter.Next() {
				count++
				_ = iter.Key()
				_, _ = iter.Value()
			}
			iter.Close()
			// Iterator should at least see initial data
			assert.True(t, count >= 1000)
		}()
	}

	// Concurrent write
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				key := []byte(fmt.Sprintf("new-key-%d-%d", id, j))
				db.Put(key, utils.RandomValue(32))
			}
		}(i)
	}

	wg.Wait()
}

// ==================== Index Type Tests ====================

func TestWithSkipListIndex(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-skiplist")
	opts.DirPath = dir
	opts.IndexType = SkipList
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	// Basic operations
	for i := 0; i < 1000; i++ {
		err := db.Put(utils.GetTestKey(i), utils.RandomValue(64))
		assert.Nil(t, err)
	}

	assert.Equal(t, 1000, db.index.Size())

	// Verify read
	for i := 0; i < 1000; i++ {
		val, err := db.Get(utils.GetTestKey(i))
		assert.Nil(t, err)
		assert.NotNil(t, val)
	}

	// Iterator
	iter := db.NewIterator(DefaultIteratorOptions)
	count := 0
	for iter.Rewind(); iter.Valid(); iter.Next() {
		count++
	}
	iter.Close()
	assert.Equal(t, 1000, count)
}

// ==================== File Lock Tests ====================

func TestFileLock(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-filelock")
	opts.DirPath = dir

	// Open first DB instance
	db1, err := Open(opts)
	assert.Nil(t, err)
	assert.NotNil(t, db1)

	// Try to open second DB instance, should fail
	db2, err := Open(opts)
	assert.Equal(t, ErrDatabaseIsUsing, err)
	assert.Nil(t, db2)

	// Close first DB
	err = db1.Close()
	assert.Nil(t, err)

	// Now should be able to open new DB instance
	db3, err := Open(opts)
	assert.Nil(t, err)
	assert.NotNil(t, db3)

	destroyDB(db3)
}

// ==================== Statistics Tests ====================

func TestStatistics(t *testing.T) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-stats")
	opts.DirPath = dir
	opts.DataFileSize = 1024 * 1024 // 1MB
	db, err := Open(opts)
	defer destroyDB(db)
	assert.Nil(t, err)

	// Write data
	for i := 0; i < 5000; i++ {
		db.Put(utils.GetTestKey(i), utils.RandomValue(256))
	}

	// Delete some data to produce reclaimable space
	for i := 0; i < 2000; i++ {
		db.Delete(utils.GetTestKey(i))
	}

	// Update some data
	for i := 2000; i < 3000; i++ {
		db.Put(utils.GetTestKey(i), utils.RandomValue(256))
	}

	stat := db.Stat()
	assert.NotNil(t, stat)
	assert.Equal(t, uint(3000), stat.KeyNum)
	assert.True(t, stat.ReclaimableSize > 0)
	assert.True(t, stat.DiskSize > 0)

	t.Logf("Statistics: Keys=%d, Files=%d, Reclaimable=%d, DiskSize=%d",
		stat.KeyNum, stat.DataFileNum, stat.ReclaimableSize, stat.DiskSize)
}
