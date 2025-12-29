package utils

import (
	"container/list"
	"sync"
)

// LRUCache thread-safe LRU cache
type LRUCache struct {
	mu       sync.RWMutex
	capacity int
	cache    map[string]*list.Element
	lruList  *list.List
	size     int64 // Current cache size (bytes)
	maxSize  int64 // Maximum cache size (bytes)

	// Statistics
	hits   uint64
	misses uint64
}

// lruEntry cache entry
type lruEntry struct {
	key   string
	value []byte
}

// NewLRUCache creates LRU cache
// capacity: maximum number of entries
// maxSize: maximum bytes (0 means no limit)
func NewLRUCache(capacity int, maxSize int64) *LRUCache {
	return &LRUCache{
		capacity: capacity,
		cache:    make(map[string]*list.Element),
		lruList:  list.New(),
		maxSize:  maxSize,
	}
}

// Get gets cache value
func (c *LRUCache) Get(key string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.cache[key]; ok {
		c.lruList.MoveToFront(elem)
		c.hits++
		entry := elem.Value.(*lruEntry)
		// Return copy to prevent external modification
		result := make([]byte, len(entry.value))
		copy(result, entry.value)
		return result, true
	}
	c.misses++
	return nil, false
}

// Put puts value into cache
func (c *LRUCache) Put(key string, value []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Copy value to prevent external modification affecting cache
	valueCopy := make([]byte, len(value))
	copy(valueCopy, value)

	if elem, ok := c.cache[key]; ok {
		// Update existing entry
		c.lruList.MoveToFront(elem)
		oldEntry := elem.Value.(*lruEntry)
		c.size -= int64(len(oldEntry.value))
		c.size += int64(len(valueCopy))
		oldEntry.value = valueCopy
	} else {
		// Add new entry
		entry := &lruEntry{key: key, value: valueCopy}
		elem := c.lruList.PushFront(entry)
		c.cache[key] = elem
		c.size += int64(len(valueCopy)) + int64(len(key))
	}

	// Evict entries exceeding capacity
	c.evict()
}

// Delete deletes cache entry
func (c *LRUCache) Delete(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.cache[key]; ok {
		c.removeElement(elem)
		return true
	}
	return false
}

// Clear clears cache
func (c *LRUCache) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.cache = make(map[string]*list.Element)
	c.lruList.Init()
	c.size = 0
}

// Len returns number of cache entries
func (c *LRUCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.cache)
}

// Size returns cache size in bytes
func (c *LRUCache) Size() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.size
}

// Stats returns cache statistics
func (c *LRUCache) Stats() (hits, misses uint64, hitRate float64) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	hits = c.hits
	misses = c.misses
	total := hits + misses
	if total > 0 {
		hitRate = float64(hits) / float64(total)
	}
	return
}

// evict evicts entries exceeding capacity
func (c *LRUCache) evict() {
	// Evict by entry count
	for len(c.cache) > c.capacity {
		c.removeOldest()
	}
	// Evict by size
	if c.maxSize > 0 {
		for c.size > c.maxSize && c.lruList.Len() > 0 {
			c.removeOldest()
		}
	}
}

// removeOldest removes oldest entry
func (c *LRUCache) removeOldest() {
	elem := c.lruList.Back()
	if elem != nil {
		c.removeElement(elem)
	}
}

// removeElement removes specified element
func (c *LRUCache) removeElement(elem *list.Element) {
	c.lruList.Remove(elem)
	entry := elem.Value.(*lruEntry)
	delete(c.cache, entry.key)
	c.size -= int64(len(entry.value)) + int64(len(entry.key))
}

// Contains checks if key exists
func (c *LRUCache) Contains(key string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, ok := c.cache[key]
	return ok
}

// Keys returns all keys (in LRU order, most recent first)
func (c *LRUCache) Keys() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	keys := make([]string, 0, len(c.cache))
	for elem := c.lruList.Front(); elem != nil; elem = elem.Next() {
		keys = append(keys, elem.Value.(*lruEntry).key)
	}
	return keys
}
