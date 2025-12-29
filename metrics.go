package bitcask

import (
	"sync"
	"sync/atomic"
	"time"
)

// Metrics database performance metrics
type Metrics struct {
	// Operation counters
	PutCount    uint64 // Number of Put operations
	GetCount    uint64 // Number of Get operations
	DeleteCount uint64 // Number of Delete operations
	BatchCount  uint64 // Number of Batch commits

	// Byte statistics
	BytesWritten uint64 // Bytes written
	BytesRead    uint64 // Bytes read

	// Latency statistics (ns)
	PutLatencyTotal    uint64 // Total Put latency
	GetLatencyTotal    uint64 // Total Get latency
	DeleteLatencyTotal uint64 // Total Delete latency

	// Cache statistics
	CacheHits   uint64 // Cache hits
	CacheMisses uint64 // Cache misses

	// Bloom filter statistics
	BloomPositive     uint64 // Bloom filter returned possibly present
	BloomNegative     uint64 // Bloom filter returned not present
	BloomFalsePositive uint64 // Bloom filter false positives

	// Merge statistics
	MergeCount     uint64 // Merge count
	MergeDuration  uint64 // Total merge duration (ns)
	MergeReclaimed uint64 // Bytes reclaimed by merge

	// Error statistics
	ReadErrors  uint64 // Read error count
	WriteErrors uint64 // Write error count

	// Time
	StartTime time.Time // Start time
}

// MetricsCollector metrics collector
type MetricsCollector struct {
	mu      sync.RWMutex
	metrics *Metrics
	enabled bool
}

// NewMetricsCollector creates a metrics collector
func NewMetricsCollector() *MetricsCollector {
	return &MetricsCollector{
		metrics: &Metrics{
			StartTime: time.Now(),
		},
		enabled: true,
	}
}

// Enable enables metrics collection
func (mc *MetricsCollector) Enable() {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	mc.enabled = true
}

// Disable disables metrics collection
func (mc *MetricsCollector) Disable() {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	mc.enabled = false
}

// IsEnabled checks if enabled
func (mc *MetricsCollector) IsEnabled() bool {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	return mc.enabled
}

// RecordPut records a Put operation
func (mc *MetricsCollector) RecordPut(bytes uint64, latencyNs uint64) {
	if !mc.IsEnabled() {
		return
	}
	atomic.AddUint64(&mc.metrics.PutCount, 1)
	atomic.AddUint64(&mc.metrics.BytesWritten, bytes)
	atomic.AddUint64(&mc.metrics.PutLatencyTotal, latencyNs)
}

// RecordGet records a Get operation
func (mc *MetricsCollector) RecordGet(bytes uint64, latencyNs uint64) {
	if !mc.IsEnabled() {
		return
	}
	atomic.AddUint64(&mc.metrics.GetCount, 1)
	atomic.AddUint64(&mc.metrics.BytesRead, bytes)
	atomic.AddUint64(&mc.metrics.GetLatencyTotal, latencyNs)
}

// RecordDelete records a Delete operation
func (mc *MetricsCollector) RecordDelete(latencyNs uint64) {
	if !mc.IsEnabled() {
		return
	}
	atomic.AddUint64(&mc.metrics.DeleteCount, 1)
	atomic.AddUint64(&mc.metrics.DeleteLatencyTotal, latencyNs)
}

// RecordBatch records a Batch commit
func (mc *MetricsCollector) RecordBatch() {
	if !mc.IsEnabled() {
		return
	}
	atomic.AddUint64(&mc.metrics.BatchCount, 1)
}

// RecordCacheHit records a cache hit
func (mc *MetricsCollector) RecordCacheHit() {
	if !mc.IsEnabled() {
		return
	}
	atomic.AddUint64(&mc.metrics.CacheHits, 1)
}

// RecordCacheMiss records a cache miss
func (mc *MetricsCollector) RecordCacheMiss() {
	if !mc.IsEnabled() {
		return
	}
	atomic.AddUint64(&mc.metrics.CacheMisses, 1)
}

// RecordBloomPositive records Bloom filter positive
func (mc *MetricsCollector) RecordBloomPositive() {
	if !mc.IsEnabled() {
		return
	}
	atomic.AddUint64(&mc.metrics.BloomPositive, 1)
}

// RecordBloomNegative records Bloom filter negative
func (mc *MetricsCollector) RecordBloomNegative() {
	if !mc.IsEnabled() {
		return
	}
	atomic.AddUint64(&mc.metrics.BloomNegative, 1)
}

// RecordBloomFalsePositive records Bloom filter false positive
func (mc *MetricsCollector) RecordBloomFalsePositive() {
	if !mc.IsEnabled() {
		return
	}
	atomic.AddUint64(&mc.metrics.BloomFalsePositive, 1)
}

// RecordMerge records a merge operation
func (mc *MetricsCollector) RecordMerge(durationNs uint64, reclaimedBytes uint64) {
	if !mc.IsEnabled() {
		return
	}
	atomic.AddUint64(&mc.metrics.MergeCount, 1)
	atomic.AddUint64(&mc.metrics.MergeDuration, durationNs)
	atomic.AddUint64(&mc.metrics.MergeReclaimed, reclaimedBytes)
}

// RecordReadError records a read error
func (mc *MetricsCollector) RecordReadError() {
	if !mc.IsEnabled() {
		return
	}
	atomic.AddUint64(&mc.metrics.ReadErrors, 1)
}

// RecordWriteError records a write error
func (mc *MetricsCollector) RecordWriteError() {
	if !mc.IsEnabled() {
		return
	}
	atomic.AddUint64(&mc.metrics.WriteErrors, 1)
}

// GetMetrics gets current metrics snapshot
func (mc *MetricsCollector) GetMetrics() *Metrics {
	mc.mu.RLock()
	defer mc.mu.RUnlock()

	return &Metrics{
		PutCount:           atomic.LoadUint64(&mc.metrics.PutCount),
		GetCount:           atomic.LoadUint64(&mc.metrics.GetCount),
		DeleteCount:        atomic.LoadUint64(&mc.metrics.DeleteCount),
		BatchCount:         atomic.LoadUint64(&mc.metrics.BatchCount),
		BytesWritten:       atomic.LoadUint64(&mc.metrics.BytesWritten),
		BytesRead:          atomic.LoadUint64(&mc.metrics.BytesRead),
		PutLatencyTotal:    atomic.LoadUint64(&mc.metrics.PutLatencyTotal),
		GetLatencyTotal:    atomic.LoadUint64(&mc.metrics.GetLatencyTotal),
		DeleteLatencyTotal: atomic.LoadUint64(&mc.metrics.DeleteLatencyTotal),
		CacheHits:          atomic.LoadUint64(&mc.metrics.CacheHits),
		CacheMisses:        atomic.LoadUint64(&mc.metrics.CacheMisses),
		BloomPositive:      atomic.LoadUint64(&mc.metrics.BloomPositive),
		BloomNegative:      atomic.LoadUint64(&mc.metrics.BloomNegative),
		BloomFalsePositive: atomic.LoadUint64(&mc.metrics.BloomFalsePositive),
		MergeCount:         atomic.LoadUint64(&mc.metrics.MergeCount),
		MergeDuration:      atomic.LoadUint64(&mc.metrics.MergeDuration),
		MergeReclaimed:     atomic.LoadUint64(&mc.metrics.MergeReclaimed),
		ReadErrors:         atomic.LoadUint64(&mc.metrics.ReadErrors),
		WriteErrors:        atomic.LoadUint64(&mc.metrics.WriteErrors),
		StartTime:          mc.metrics.StartTime,
	}
}

// Reset resets metrics
func (mc *MetricsCollector) Reset() {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	mc.metrics = &Metrics{
		StartTime: time.Now(),
	}
}

// MetricsSnapshot metrics snapshot with derived fields
type MetricsSnapshot struct {
	*Metrics

	// Derived fields
	Uptime             time.Duration // Uptime
	AvgPutLatencyUs    float64       // Average Put latency (us)
	AvgGetLatencyUs    float64       // Average Get latency (us)
	AvgDeleteLatencyUs float64       // Average Delete latency (us)
	CacheHitRate       float64       // Cache hit rate
	BloomEfficiency    float64       // Bloom filter efficiency
	OpsPerSecond       float64       // Operations per second
}

// Snapshot returns full snapshot (including derived fields)
func (mc *MetricsCollector) Snapshot() *MetricsSnapshot {
	m := mc.GetMetrics()
	snapshot := &MetricsSnapshot{Metrics: m}

	// Uptime
	snapshot.Uptime = time.Since(m.StartTime)

	// Average latency
	if m.PutCount > 0 {
		snapshot.AvgPutLatencyUs = float64(m.PutLatencyTotal) / float64(m.PutCount) / 1000
	}
	if m.GetCount > 0 {
		snapshot.AvgGetLatencyUs = float64(m.GetLatencyTotal) / float64(m.GetCount) / 1000
	}
	if m.DeleteCount > 0 {
		snapshot.AvgDeleteLatencyUs = float64(m.DeleteLatencyTotal) / float64(m.DeleteCount) / 1000
	}

	// Cache hit rate
	totalCache := m.CacheHits + m.CacheMisses
	if totalCache > 0 {
		snapshot.CacheHitRate = float64(m.CacheHits) / float64(totalCache)
	}

	// Bloom filter efficiency (proportion of negatives; higher is better)
	totalBloom := m.BloomPositive + m.BloomNegative
	if totalBloom > 0 {
		snapshot.BloomEfficiency = float64(m.BloomNegative) / float64(totalBloom)
	}

	// OPS
	seconds := snapshot.Uptime.Seconds()
	if seconds > 0 {
		totalOps := m.PutCount + m.GetCount + m.DeleteCount
		snapshot.OpsPerSecond = float64(totalOps) / seconds
	}

	return snapshot
}

// LatencyHistogram latency histogram
type LatencyHistogram struct {
	mu      sync.Mutex
	buckets []uint64 // Buckets: 0-1us, 1-10us, 10-100us, 100us-1ms, 1-10ms, 10-100ms, 100ms+
	count   uint64
	sum     uint64
	min     uint64
	max     uint64
}

// NewLatencyHistogram creates a latency histogram
func NewLatencyHistogram() *LatencyHistogram {
	return &LatencyHistogram{
		buckets: make([]uint64, 7),
		min:     ^uint64(0),
	}
}

// Record records latency (ns)
func (h *LatencyHistogram) Record(latencyNs uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.count++
	h.sum += latencyNs

	if latencyNs < h.min {
		h.min = latencyNs
	}
	if latencyNs > h.max {
		h.max = latencyNs
	}

	// Bucketize
	switch {
	case latencyNs < 1000: // < 1us
		h.buckets[0]++
	case latencyNs < 10000: // < 10us
		h.buckets[1]++
	case latencyNs < 100000: // < 100us
		h.buckets[2]++
	case latencyNs < 1000000: // < 1ms
		h.buckets[3]++
	case latencyNs < 10000000: // < 10ms
		h.buckets[4]++
	case latencyNs < 100000000: // < 100ms
		h.buckets[5]++
	default: // >= 100ms
		h.buckets[6]++
	}
}

// Stats returns histogram statistics
func (h *LatencyHistogram) Stats() (count, min, max, avg uint64, buckets []uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()

	count = h.count
	min = h.min
	max = h.max
	if count > 0 {
		avg = h.sum / count
	}
	buckets = make([]uint64, len(h.buckets))
	copy(buckets, h.buckets)
	return
}

// Percentile approximates the latency percentile
func (h *LatencyHistogram) Percentile(p float64) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.count == 0 {
		return 0
	}

	target := uint64(float64(h.count) * p)
	sum := uint64(0)
	boundaries := []uint64{1000, 10000, 100000, 1000000, 10000000, 100000000, ^uint64(0)}

	for i, count := range h.buckets {
		sum += count
		if sum >= target {
			return boundaries[i]
		}
	}
	return h.max
}
