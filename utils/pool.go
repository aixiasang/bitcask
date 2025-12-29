package utils

import (
	"sync"
)

// BytePool byte buffer pool
// Used to reduce memory allocation and improve performance
type BytePool struct {
	pool sync.Pool
	size int
}

// NewBytePool creates byte pool
func NewBytePool(size int) *BytePool {
	return &BytePool{
		pool: sync.Pool{
			New: func() interface{} {
				return make([]byte, size)
			},
		},
		size: size,
	}
}

// Get gets byte slice
func (bp *BytePool) Get() []byte {
	return bp.pool.Get().([]byte)
}

// Put returns byte slice
func (bp *BytePool) Put(b []byte) {
	if cap(b) >= bp.size {
		bp.pool.Put(b[:bp.size])
	}
}

// Global byte pools
var (
	// HeaderPool Entry header buffer pool
	HeaderPool = NewBytePool(32)
	// SmallValuePool small value buffer pool (1KB)
	SmallValuePool = NewBytePool(1024)
	// MediumValuePool medium value buffer pool (4KB)
	MediumValuePool = NewBytePool(4096)
	// LargeValuePool large value buffer pool (64KB)
	LargeValuePool = NewBytePool(65536)
)

// GetBuffer gets appropriate buffer based on size
func GetBuffer(size int) []byte {
	switch {
	case size <= 1024:
		return SmallValuePool.Get()[:size]
	case size <= 4096:
		return MediumValuePool.Get()[:size]
	case size <= 65536:
		return LargeValuePool.Get()[:size]
	default:
		return make([]byte, size)
	}
}

// PutBuffer returns buffer
func PutBuffer(b []byte) {
	cap := cap(b)
	switch {
	case cap >= 65536:
		LargeValuePool.Put(b)
	case cap >= 4096:
		MediumValuePool.Put(b)
	case cap >= 1024:
		SmallValuePool.Put(b)
	}
}
