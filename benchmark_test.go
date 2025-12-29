package bitcask

import (
	"fmt"
	"math/rand"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/aixiasang/bitcask/utils"
)

// ==================== Basic Operation Benchmarks ====================

func Benchmark_Put(b *testing.B) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-bench-put")
	opts.DirPath = dir

	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(opts.DirPath)
	}()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(1024))
	}
}

func Benchmark_Get(b *testing.B) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-bench-get")
	opts.DirPath = dir

	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(opts.DirPath)
	}()

	for i := 0; i < 100000; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(1024))
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, _ = db.Get(utils.GetTestKey(rand.Intn(100000)))
	}
}

func Benchmark_Delete(b *testing.B) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-bench-delete")
	opts.DirPath = dir

	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(opts.DirPath)
	}()

	for i := 0; i < b.N; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(1024))
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = db.Delete(utils.GetTestKey(i))
	}
}

// ==================== Different Value Size Benchmarks ====================

func Benchmark_Put_SmallValue(b *testing.B) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-bench-put-small")
	opts.DirPath = dir

	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(opts.DirPath)
	}()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(64)) // 64B value
	}
}

func Benchmark_Put_LargeValue(b *testing.B) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-bench-put-large")
	opts.DirPath = dir

	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(opts.DirPath)
	}()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(4096)) // 4KB value
	}
}

// ==================== Concurrent Benchmarks ====================

func Benchmark_Put_Parallel(b *testing.B) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-bench-put-parallel")
	opts.DirPath = dir

	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(opts.DirPath)
	}()

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := []byte(fmt.Sprintf("parallel-key-%d-%d", rand.Int(), i))
			_ = db.Put(key, utils.RandomValue(256))
			i++
		}
	})
}

func Benchmark_Get_Parallel(b *testing.B) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-bench-get-parallel")
	opts.DirPath = dir

	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(opts.DirPath)
	}()

	// Pre-write data
	for i := 0; i < 100000; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(256))
	}

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = db.Get(utils.GetTestKey(rand.Intn(100000)))
		}
	})
}

func Benchmark_Mixed_Parallel(b *testing.B) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-bench-mixed-parallel")
	opts.DirPath = dir

	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(opts.DirPath)
	}()

	// Pre-write data
	for i := 0; i < 50000; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(256))
	}

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			op := rand.Intn(100)
			switch {
			case op < 50: // 50% read
				_, _ = db.Get(utils.GetTestKey(rand.Intn(50000)))
			case op < 80: // 30% write
				_ = db.Put(utils.GetTestKey(rand.Intn(100000)), utils.RandomValue(256))
			default: // 20% delete
				_ = db.Delete(utils.GetTestKey(rand.Intn(50000)))
			}
		}
	})
}

// ==================== Index Type Comparison Benchmarks ====================

func Benchmark_BTree_Put(b *testing.B) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-bench-btree")
	opts.DirPath = dir
	opts.IndexType = BTree

	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(opts.DirPath)
	}()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(256))
	}
}

func Benchmark_SkipList_Put(b *testing.B) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-bench-skiplist")
	opts.DirPath = dir
	opts.IndexType = SkipList

	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(opts.DirPath)
	}()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(256))
	}
}

// ==================== Batch Operation Benchmarks ====================

func Benchmark_WriteBatch(b *testing.B) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-bench-batch")
	opts.DirPath = dir

	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(opts.DirPath)
	}()

	b.ResetTimer()
	b.ReportAllocs()

	wbOpts := DefaultWriteBatchOptions
	for i := 0; i < b.N; i++ {
		wb := db.NewWriteBatch(wbOpts)
		for j := 0; j < 100; j++ {
			_ = wb.Put(utils.GetTestKey(i*100+j), utils.RandomValue(256))
		}
		_ = wb.Commit()
	}
}

// ==================== Iterator Benchmarks ====================

func Benchmark_Iterator(b *testing.B) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-bench-iter")
	opts.DirPath = dir

	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(opts.DirPath)
	}()

	// Pre-write data
	for i := 0; i < 10000; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(256))
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		iter := db.NewIterator(DefaultIteratorOptions)
		for iter.Rewind(); iter.Valid(); iter.Next() {
			_ = iter.Key()
		}
		iter.Close()
	}
}

// ==================== Memory and Performance Combined Tests ====================

func Benchmark_HighConcurrency(b *testing.B) {
	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-bench-high-concurrency")
	opts.DirPath = dir

	db, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		_ = os.RemoveAll(opts.DirPath)
	}()

	// Pre-write data
	for i := 0; i < 10000; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(256))
	}

	b.ResetTimer()
	b.ReportAllocs()
	b.SetParallelism(100) // 100 concurrent

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			op := rand.Intn(100)
			if op < 70 {
				_, _ = db.Get(utils.GetTestKey(rand.Intn(10000)))
			} else {
				_ = db.Put(utils.GetTestKey(rand.Intn(20000)), utils.RandomValue(128))
			}
		}
	})
}

// ==================== Performance Report Test ====================

func TestPerformanceReport(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping performance report in short mode")
	}

	opts := DefaultOptions
	dir, _ := os.MkdirTemp("", "bitcask-perf-report")
	opts.DirPath = dir
	opts.DataFileSize = 64 * 1024 * 1024

	db, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer destroyDB(db)

	// Test write performance
	numOps := 100000
	start := now()
	for i := 0; i < numOps; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(256))
	}
	writeTime := since(start)

	// Test read performance
	start = now()
	for i := 0; i < numOps; i++ {
		_, _ = db.Get(utils.GetTestKey(rand.Intn(numOps)))
	}
	readTime := since(start)

	// Test concurrent performance
	wg := sync.WaitGroup{}
	start = now()
	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < numOps/10; i++ {
				if rand.Intn(2) == 0 {
					_, _ = db.Get(utils.GetTestKey(rand.Intn(numOps)))
				} else {
					_ = db.Put(utils.GetTestKey(numOps+rand.Intn(numOps)), utils.RandomValue(256))
				}
			}
		}()
	}
	wg.Wait()
	concurrentTime := since(start)

	t.Logf("\n========== Performance Report ==========")
	t.Logf("Sequential Write: %d ops in %v (%.2f ops/sec)", numOps, writeTime, float64(numOps)/writeTime.Seconds())
	t.Logf("Sequential Read:  %d ops in %v (%.2f ops/sec)", numOps, readTime, float64(numOps)/readTime.Seconds())
	t.Logf("Concurrent Mixed: %d ops in %v (%.2f ops/sec)", numOps, concurrentTime, float64(numOps)/concurrentTime.Seconds())
	t.Logf("Final Stats: Keys=%d, Files=%d", db.Stat().KeyNum, db.Stat().DataFileNum)
}

func now() time.Time {
	return time.Now()
}

func since(start time.Time) time.Duration {
	return time.Since(start)
}
