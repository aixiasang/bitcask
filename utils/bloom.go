package utils

import (
	"encoding/binary"
	"hash/fnv"
	"math"
	"sync"
)

// BloomFilter bloom filter
// Used for fast probabilistic key existence check
type BloomFilter struct {
	mu      sync.RWMutex
	bitset  []uint64 // Bit array
	size    uint64   // Bit array size
	hashNum uint     // Number of hash functions
	count   uint64   // Number of added elements
}

// NewBloomFilter creates bloom filter
// expectedItems: expected number of items
// falsePositiveRate: false positive rate (0.0 - 1.0)
func NewBloomFilter(expectedItems uint64, falsePositiveRate float64) *BloomFilter {
	if falsePositiveRate <= 0 || falsePositiveRate >= 1 {
		falsePositiveRate = 0.01 // Default 1%
	}

	// Calculate optimal bit array size
	// m = -n * ln(p) / (ln(2)^2)
	m := uint64(math.Ceil(-float64(expectedItems) * math.Log(falsePositiveRate) / (math.Ln2 * math.Ln2)))

	// Calculate optimal number of hash functions
	// k = (m/n) * ln(2)
	k := uint(math.Ceil(float64(m) / float64(expectedItems) * math.Ln2))
	if k < 1 {
		k = 1
	}

	// Ensure bit array size is multiple of 64
	m = ((m + 63) / 64) * 64

	return &BloomFilter{
		bitset:  make([]uint64, m/64),
		size:    m,
		hashNum: k,
	}
}

// NewBloomFilterWithSize creates bloom filter with specified size
func NewBloomFilterWithSize(bits uint64, hashNum uint) *BloomFilter {
	bits = ((bits + 63) / 64) * 64
	if hashNum < 1 {
		hashNum = 1
	}
	return &BloomFilter{
		bitset:  make([]uint64, bits/64),
		size:    bits,
		hashNum: hashNum,
	}
}

// Add adds element
func (bf *BloomFilter) Add(key []byte) {
	bf.mu.Lock()
	defer bf.mu.Unlock()

	h1, h2 := bf.hash(key)
	for i := uint(0); i < bf.hashNum; i++ {
		pos := (h1 + uint64(i)*h2) % bf.size
		bf.setBit(pos)
	}
	bf.count++
}

// MayContain checks if element may exist
// Returns true means may exist (possible false positive)
// Returns false means definitely not exist
func (bf *BloomFilter) MayContain(key []byte) bool {
	bf.mu.RLock()
	defer bf.mu.RUnlock()

	h1, h2 := bf.hash(key)
	for i := uint(0); i < bf.hashNum; i++ {
		pos := (h1 + uint64(i)*h2) % bf.size
		if !bf.getBit(pos) {
			return false
		}
	}
	return true
}

// Count returns number of added elements
func (bf *BloomFilter) Count() uint64 {
	bf.mu.RLock()
	defer bf.mu.RUnlock()
	return bf.count
}

// Clear clears bloom filter
func (bf *BloomFilter) Clear() {
	bf.mu.Lock()
	defer bf.mu.Unlock()

	for i := range bf.bitset {
		bf.bitset[i] = 0
	}
	bf.count = 0
}

// EstimatedFillRatio estimates fill ratio
func (bf *BloomFilter) EstimatedFillRatio() float64 {
	bf.mu.RLock()
	defer bf.mu.RUnlock()

	setBits := uint64(0)
	for _, word := range bf.bitset {
		setBits += uint64(popcount(word))
	}
	return float64(setBits) / float64(bf.size)
}

// FalsePositiveRate estimates current false positive rate
func (bf *BloomFilter) FalsePositiveRate() float64 {
	bf.mu.RLock()
	defer bf.mu.RUnlock()

	if bf.count == 0 {
		return 0
	}

	// p = (1 - e^(-k*n/m))^k
	k := float64(bf.hashNum)
	n := float64(bf.count)
	m := float64(bf.size)
	return math.Pow(1-math.Exp(-k*n/m), k)
}

// Merge merges another bloom filter
func (bf *BloomFilter) Merge(other *BloomFilter) bool {
	bf.mu.Lock()
	defer bf.mu.Unlock()

	if bf.size != other.size || bf.hashNum != other.hashNum {
		return false
	}

	other.mu.RLock()
	defer other.mu.RUnlock()

	for i := range bf.bitset {
		bf.bitset[i] |= other.bitset[i]
	}
	bf.count += other.count
	return true
}

// Serialize serializes bloom filter
func (bf *BloomFilter) Serialize() []byte {
	bf.mu.RLock()
	defer bf.mu.RUnlock()

	// Format: size(8) + hashNum(4) + count(8) + bitset
	result := make([]byte, 20+len(bf.bitset)*8)
	binary.LittleEndian.PutUint64(result[0:8], bf.size)
	binary.LittleEndian.PutUint32(result[8:12], uint32(bf.hashNum))
	binary.LittleEndian.PutUint64(result[12:20], bf.count)
	for i, word := range bf.bitset {
		binary.LittleEndian.PutUint64(result[20+i*8:], word)
	}
	return result
}

// Deserialize deserializes bloom filter
func (bf *BloomFilter) Deserialize(data []byte) error {
	bf.mu.Lock()
	defer bf.mu.Unlock()

	if len(data) < 20 {
		return ErrInvalidData
	}

	bf.size = binary.LittleEndian.Uint64(data[0:8])
	bf.hashNum = uint(binary.LittleEndian.Uint32(data[8:12]))
	bf.count = binary.LittleEndian.Uint64(data[12:20])

	expectedLen := 20 + int(bf.size/64)*8
	if len(data) != expectedLen {
		return ErrInvalidData
	}

	bf.bitset = make([]uint64, bf.size/64)
	for i := range bf.bitset {
		bf.bitset[i] = binary.LittleEndian.Uint64(data[20+i*8:])
	}
	return nil
}

// hash uses double hashing
func (bf *BloomFilter) hash(key []byte) (uint64, uint64) {
	h := fnv.New128()
	h.Write(key)
	sum := h.Sum(nil)
	h1 := binary.LittleEndian.Uint64(sum[0:8])
	h2 := binary.LittleEndian.Uint64(sum[8:16])
	return h1, h2
}

// setBit sets specified bit
func (bf *BloomFilter) setBit(pos uint64) {
	bf.bitset[pos/64] |= 1 << (pos % 64)
}

// getBit gets specified bit
func (bf *BloomFilter) getBit(pos uint64) bool {
	return bf.bitset[pos/64]&(1<<(pos%64)) != 0
}

// popcount counts number of 1s in binary
func popcount(x uint64) int {
	count := 0
	for x != 0 {
		count++
		x &= x - 1
	}
	return count
}

// ErrInvalidData invalid data error
var ErrInvalidData = &BloomFilterError{"invalid bloom filter data"}

// BloomFilterError bloom filter error
type BloomFilterError struct {
	msg string
}

func (e *BloomFilterError) Error() string {
	return e.msg
}
