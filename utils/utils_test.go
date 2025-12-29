package utils

import (
	"sync"
	"testing"
)

// ==================== LRU Cache Tests ====================

func TestLRUCache_Basic(t *testing.T) {
	cache := NewLRUCache(3, 0)

	// Test Put and Get
	cache.Put("key1", []byte("value1"))
	cache.Put("key2", []byte("value2"))
	cache.Put("key3", []byte("value3"))

	if val, ok := cache.Get("key1"); !ok || string(val) != "value1" {
		t.Errorf("Expected value1, got %s", val)
	}

	// Test capacity limit
	cache.Put("key4", []byte("value4"))

	// key2 should be evicted (since key1 was just accessed)
	if _, ok := cache.Get("key2"); ok {
		t.Error("key2 should be evicted")
	}

	if cache.Len() != 3 {
		t.Errorf("Expected length 3, got %d", cache.Len())
	}
}

func TestLRUCache_Update(t *testing.T) {
	cache := NewLRUCache(5, 0)

	cache.Put("key", []byte("value1"))
	cache.Put("key", []byte("value2"))

	val, ok := cache.Get("key")
	if !ok || string(val) != "value2" {
		t.Errorf("Expected value2, got %s", val)
	}

	if cache.Len() != 1 {
		t.Errorf("Expected length 1, got %d", cache.Len())
	}
}

func TestLRUCache_Delete(t *testing.T) {
	cache := NewLRUCache(5, 0)

	cache.Put("key1", []byte("value1"))
	cache.Put("key2", []byte("value2"))

	if !cache.Delete("key1") {
		t.Error("Delete should return true")
	}

	if _, ok := cache.Get("key1"); ok {
		t.Error("key1 should be deleted")
	}

	if cache.Delete("key1") {
		t.Error("Delete should return false for non-existent key")
	}
}

func TestLRUCache_MaxSize(t *testing.T) {
	// Max 100 bytes
	cache := NewLRUCache(100, 100)

	// Each entry about 50 bytes (key + value)
	cache.Put("key1", make([]byte, 40))
	cache.Put("key2", make([]byte, 40))
	cache.Put("key3", make([]byte, 40)) // Should trigger eviction

	if cache.Len() >= 3 {
		t.Error("Cache should evict entries based on size")
	}
}

func TestLRUCache_Concurrent(t *testing.T) {
	cache := NewLRUCache(1000, 0)
	var wg sync.WaitGroup

	// Concurrent write
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				key := string(rune('a' + id))
				cache.Put(key, []byte{byte(j)})
				cache.Get(key)
			}
		}(i)
	}

	wg.Wait()
}

func TestLRUCache_Stats(t *testing.T) {
	cache := NewLRUCache(10, 0)

	cache.Put("key1", []byte("value1"))

	// Hit
	cache.Get("key1")
	cache.Get("key1")

	// Miss
	cache.Get("key2")

	hits, misses, hitRate := cache.Stats()
	if hits != 2 || misses != 1 {
		t.Errorf("Expected hits=2, misses=1, got hits=%d, misses=%d", hits, misses)
	}
	if hitRate < 0.6 || hitRate > 0.7 {
		t.Errorf("Expected hitRate ~0.67, got %f", hitRate)
	}
}

// ==================== Bloom Filter Tests ====================

func TestBloomFilter_Basic(t *testing.T) {
	bf := NewBloomFilter(1000, 0.01)

	// Add elements
	bf.Add([]byte("key1"))
	bf.Add([]byte("key2"))
	bf.Add([]byte("key3"))

	// Check existence
	if !bf.MayContain([]byte("key1")) {
		t.Error("key1 should be in bloom filter")
	}
	if !bf.MayContain([]byte("key2")) {
		t.Error("key2 should be in bloom filter")
	}

	// Check non-existence (may have false positives)
	falsePositives := 0
	for i := 0; i < 1000; i++ {
		key := []byte{byte(i), byte(i >> 8)}
		if bf.MayContain(key) {
			falsePositives++
		}
	}

	// False positive rate should be low
	fpr := float64(falsePositives) / 1000.0
	if fpr > 0.1 { // Allow higher margin of error
		t.Errorf("False positive rate too high: %f", fpr)
	}

	if bf.Count() != 3 {
		t.Errorf("Expected count 3, got %d", bf.Count())
	}
}

func TestBloomFilter_Serialize(t *testing.T) {
	bf1 := NewBloomFilter(100, 0.01)
	bf1.Add([]byte("key1"))
	bf1.Add([]byte("key2"))

	// Serialize
	data := bf1.Serialize()

	// Deserialize
	bf2 := &BloomFilter{}
	err := bf2.Deserialize(data)
	if err != nil {
		t.Fatalf("Deserialize failed: %v", err)
	}

	// Verify
	if !bf2.MayContain([]byte("key1")) {
		t.Error("key1 should be in deserialized bloom filter")
	}
	if !bf2.MayContain([]byte("key2")) {
		t.Error("key2 should be in deserialized bloom filter")
	}
}

func TestBloomFilter_Merge(t *testing.T) {
	bf1 := NewBloomFilterWithSize(1024, 3)
	bf2 := NewBloomFilterWithSize(1024, 3)

	bf1.Add([]byte("key1"))
	bf2.Add([]byte("key2"))

	ok := bf1.Merge(bf2)
	if !ok {
		t.Error("Merge should succeed")
	}

	if !bf1.MayContain([]byte("key1")) || !bf1.MayContain([]byte("key2")) {
		t.Error("Merged bloom filter should contain both keys")
	}
}

func TestBloomFilter_Concurrent(t *testing.T) {
	bf := NewBloomFilter(10000, 0.01)
	var wg sync.WaitGroup

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				key := []byte{byte(id), byte(j)}
				bf.Add(key)
				bf.MayContain(key)
			}
		}(i)
	}

	wg.Wait()

	if bf.Count() != 1000 {
		t.Errorf("Expected count 1000, got %d", bf.Count())
	}
}

// ==================== Compress Tests ====================

func TestGzipCompressor(t *testing.T) {
	c := NewGzipCompressor(-1)

	// Test compressible data
	original := []byte("hello hello hello hello hello hello hello hello")
	compressed, err := c.Compress(original)
	if err != nil {
		t.Fatalf("Compress failed: %v", err)
	}

	decompressed, err := c.Decompress(compressed)
	if err != nil {
		t.Fatalf("Decompress failed: %v", err)
	}

	if string(decompressed) != string(original) {
		t.Error("Decompressed data doesn't match original")
	}
}

func TestSnappyCompressor(t *testing.T) {
	c := NewSnappyCompressor()

	// Test compressible data
	original := []byte("hello hello hello hello hello hello hello hello world world world")
	compressed, err := c.Compress(original)
	if err != nil {
		t.Fatalf("Compress failed: %v", err)
	}

	decompressed, err := c.Decompress(compressed)
	if err != nil {
		t.Fatalf("Decompress failed: %v", err)
	}

	if string(decompressed) != string(original) {
		t.Errorf("Decompressed data doesn't match original: got %s", decompressed)
	}
}

func TestNoneCompressor(t *testing.T) {
	c := &NoneCompressor{}

	original := []byte("test data")
	compressed, err := c.Compress(original)
	if err != nil {
		t.Fatalf("Compress failed: %v", err)
	}

	if string(compressed) != string(original) {
		t.Error("NoneCompressor should return original data")
	}
}

func TestCompressor_EmptyData(t *testing.T) {
	compressors := []Compressor{
		&NoneCompressor{},
		NewGzipCompressor(-1),
		NewSnappyCompressor(),
	}

	for _, c := range compressors {
		compressed, err := c.Compress([]byte{})
		if err != nil {
			t.Errorf("Compress empty data failed: %v", err)
		}
		decompressed, err := c.Decompress(compressed)
		if err != nil {
			t.Errorf("Decompress empty data failed: %v", err)
		}
		if len(decompressed) != 0 {
			t.Error("Expected empty result")
		}
	}
}

// ==================== BytePool Tests ====================

func TestBytePool(t *testing.T) {
	pool := NewBytePool(1024)

	b1 := pool.Get()
	if len(b1) != 1024 {
		t.Errorf("Expected length 1024, got %d", len(b1))
	}

	pool.Put(b1)

	b2 := pool.Get()
	if len(b2) != 1024 {
		t.Errorf("Expected length 1024, got %d", len(b2))
	}
}

func TestGetBuffer(t *testing.T) {
	// Small buffer
	b1 := GetBuffer(100)
	if len(b1) != 100 {
		t.Errorf("Expected length 100, got %d", len(b1))
	}
	PutBuffer(b1)

	// Medium buffer
	b2 := GetBuffer(2000)
	if len(b2) != 2000 {
		t.Errorf("Expected length 2000, got %d", len(b2))
	}
	PutBuffer(b2)

	// Large buffer
	b3 := GetBuffer(10000)
	if len(b3) != 10000 {
		t.Errorf("Expected length 10000, got %d", len(b3))
	}
	PutBuffer(b3)

	// Extra large buffer (not using pool)
	b4 := GetBuffer(100000)
	if len(b4) != 100000 {
		t.Errorf("Expected length 100000, got %d", len(b4))
	}
}

// ==================== Benchmarks ====================

func BenchmarkLRUCache_Put(b *testing.B) {
	cache := NewLRUCache(10000, 0)
	value := []byte("test value")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := string(rune(i % 10000))
		cache.Put(key, value)
	}
}

func BenchmarkLRUCache_Get(b *testing.B) {
	cache := NewLRUCache(10000, 0)
	value := []byte("test value")

	for i := 0; i < 10000; i++ {
		cache.Put(string(rune(i)), value)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := string(rune(i % 10000))
		cache.Get(key)
	}
}

func BenchmarkBloomFilter_Add(b *testing.B) {
	bf := NewBloomFilter(uint64(b.N), 0.01)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := []byte{byte(i), byte(i >> 8), byte(i >> 16)}
		bf.Add(key)
	}
}

func BenchmarkBloomFilter_MayContain(b *testing.B) {
	bf := NewBloomFilter(100000, 0.01)
	for i := 0; i < 100000; i++ {
		key := []byte{byte(i), byte(i >> 8), byte(i >> 16)}
		bf.Add(key)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := []byte{byte(i), byte(i >> 8), byte(i >> 16)}
		bf.MayContain(key)
	}
}

func BenchmarkGzipCompressor(b *testing.B) {
	c := NewGzipCompressor(-1)
	data := make([]byte, 4096)
	for i := range data {
		data[i] = byte(i % 256)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		compressed, _ := c.Compress(data)
		c.Decompress(compressed)
	}
}
