package bitcask

import (
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aixiasang/bitcask/data"
	"github.com/aixiasang/bitcask/fio"
	"github.com/aixiasang/bitcask/index"
	"github.com/aixiasang/bitcask/utils"
)

const (
	seqNoKey     = "seq.no"
	fileLockName = "flock"
)

// DB represents a Bitcask storage engine instance
type DB struct {
	options         Options
	mu              *sync.RWMutex
	fileIds         []int                     // File ID list, only used for loading index
	activeFile      *data.DataFile            // Current active file for writing
	olderFiles      map[uint32]*data.DataFile // Old data files, only for reading
	index           index.Indexer             // In-memory index
	seqNo           uint64                    // Transaction sequence number, globally incrementing
	isMerging       bool                      // Whether merge is in progress
	seqNoFileExists bool                      // Whether the sequence number file exists
	isInitial       bool                      // Whether this is the first initialization of data directory
	fileLock        *fio.FileLock             // File lock for multi-process mutual exclusion
	bytesWrite      uint                      // Accumulated bytes written
	reclaimSize     int64                     // Amount of invalid data that can be reclaimed
	closed          bool                      // Whether database is closed
	
	// Optimization components
	cache           *utils.LRUCache      // LRU cache
	bloomFilter     *utils.BloomFilter   // Bloom filter
	metrics         *MetricsCollector    // Metrics collector
	mergeState      *MergeState          // Merge state
}

// Stat represents database statistics
type Stat struct {
	KeyNum          uint  // Total number of keys
	DataFileNum     uint  // Number of data files
	ReclaimableSize int64 // Amount of data that can be reclaimed by merge
	DiskSize        int64 // Database disk space usage
}

// Open opens a Bitcask storage engine instance
func Open(options Options) (*DB, error) {
	// Validate user-provided options
	if err := checkOptions(options); err != nil {
		return nil, err
	}

	var isInitial bool
	// Check if data directory exists, create if not
	if _, err := os.Stat(options.DirPath); os.IsNotExist(err) {
		isInitial = true
		if err := os.MkdirAll(options.DirPath, os.ModePerm); err != nil {
			return nil, err
		}
	}

	// Check if directory contains data files
	entries, err := os.ReadDir(options.DirPath)
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		isInitial = true
	}

	// Initialize file lock to prevent multi-process concurrent access
	fileLock, err := fio.NewFileLock(options.DirPath)
	if err != nil {
		return nil, err
	}
	locked, err := fileLock.TryLock()
	if err != nil {
		return nil, err
	}
	if !locked {
		return nil, ErrDatabaseIsUsing
	}

	// Initialize DB instance
	db := &DB{
		options:    options,
		mu:         new(sync.RWMutex),
		olderFiles: make(map[uint32]*data.DataFile),
		index:      index.NewIndexer(index.IndexType(options.IndexType)),
		isInitial:  isInitial,
		fileLock:   fileLock,
	}

	// Initialize cache
	if options.EnableCache {
		db.cache = utils.NewLRUCache(options.CacheCapacity, options.CacheMaxSize)
	}

	// Initialize bloom filter
	if options.EnableBloomFilter {
		db.bloomFilter = utils.NewBloomFilter(options.BloomExpectedItems, options.BloomFalsePositiveRate)
	}

	// Initialize metrics collector
	if options.EnableMetrics {
		db.metrics = NewMetricsCollector()
	}

	// Load merge data directory
	if err := db.loadMergeFiles(); err != nil {
		return nil, err
	}

	// Load data files
	if err := db.loadDataFiles(); err != nil {
		return nil, err
	}

	// Load index from hint file
	if err := db.loadIndexFromHintFile(); err != nil {
		return nil, err
	}

	// Load index from data files
	if err := db.loadIndexFromDataFiles(); err != nil {
		return nil, err
	}

	// Reset IO type to standard file IO
	if db.options.MMapAtStartup {
		if err := db.resetIOType(); err != nil {
			return nil, err
		}
	}

	return db, nil
}

// Close closes the database
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return nil
	}

	// Save current transaction sequence number
	seqNoFile, err := data.OpenSeqNoFile(db.options.DirPath)
	if err != nil {
		return err
	}
	record := &data.Entry{
		Key:   []byte(seqNoKey),
		Value: []byte(strconv.FormatUint(db.seqNo, 10)),
	}
	encRecord, _ := data.EncodeEntry(record)
	if err := seqNoFile.Write(encRecord); err != nil {
		return err
	}
	if err := seqNoFile.Sync(); err != nil {
		return err
	}
	_ = seqNoFile.Close()

	// Close current active file
	if db.activeFile != nil {
		if err := db.activeFile.Close(); err != nil {
			return err
		}
	}

	// Close old data files
	for _, file := range db.olderFiles {
		if err := file.Close(); err != nil {
			return err
		}
	}

	// Close index
	if err := db.index.Close(); err != nil {
		return err
	}

	// Release file lock
	if db.fileLock != nil {
		_ = db.fileLock.Unlock()
	}

	db.closed = true
	return nil
}

// Sync persists data files to disk
func (db *DB) Sync() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return ErrDatabaseClosed
	}
	if db.activeFile == nil {
		return nil
	}
	return db.activeFile.Sync()
}

// Stat returns database statistics
func (db *DB) Stat() *Stat {
	db.mu.RLock()
	defer db.mu.RUnlock()

	var dataFiles = uint(len(db.olderFiles))
	if db.activeFile != nil {
		dataFiles += 1
	}

	dirSize, err := DirSize(db.options.DirPath)
	if err != nil {
		dirSize = 0
	}

	return &Stat{
		KeyNum:          uint(db.index.Size()),
		DataFileNum:     dataFiles,
		ReclaimableSize: db.reclaimSize,
		DiskSize:        dirSize,
	}
}

// GetMetrics returns performance metrics snapshot
func (db *DB) GetMetrics() *MetricsSnapshot {
	if db.metrics == nil {
		return nil
	}
	return db.metrics.Snapshot()
}

// GetCacheStats returns cache statistics
func (db *DB) GetCacheStats() (hits, misses uint64, hitRate float64, size int64) {
	if db.cache == nil {
		return 0, 0, 0, 0
	}
	hits, misses, hitRate = db.cache.Stats()
	size = db.cache.Size()
	return
}

// GetBloomFilterStats returns bloom filter statistics
func (db *DB) GetBloomFilterStats() (count uint64, fillRatio, fpr float64) {
	if db.bloomFilter == nil {
		return 0, 0, 0
	}
	count = db.bloomFilter.Count()
	fillRatio = db.bloomFilter.EstimatedFillRatio()
	fpr = db.bloomFilter.FalsePositiveRate()
	return
}

// Put writes Key/Value data, key cannot be empty
func (db *DB) Put(key []byte, value []byte) error {
	var startTime time.Time
	if db.metrics != nil {
		startTime = time.Now()
	}

	// Check if key is valid
	if len(key) == 0 {
		return ErrKeyIsEmpty
	}

	// Construct Entry
	entry := &data.Entry{
		Key:   logRecordKeyWithSeq(key, nonTransactionSeqNo),
		Value: value,
		Type:  data.EntryTypeNormal,
	}

	// Lock and check if database is closed
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return ErrDatabaseClosed
	}

	// Append write to current active file
	pos, err := db.appendLogRecord(entry)
	db.mu.Unlock()
	if err != nil {
		if db.metrics != nil {
			db.metrics.RecordWriteError()
		}
		return err
	}

	// Update in-memory index
	if oldPos := db.index.Put(key, pos); oldPos != nil {
		db.reclaimSize += int64(oldPos.Size)
	}

	// Update bloom filter
	if db.bloomFilter != nil {
		db.bloomFilter.Add(key)
	}

	// Update cache
	if db.cache != nil {
		db.cache.Put(string(key), value)
	}

	// Record metrics
	if db.metrics != nil {
		latency := uint64(time.Since(startTime).Nanoseconds())
		db.metrics.RecordPut(uint64(len(key)+len(value)), latency)
	}

	return nil
}

// Get reads data by key
func (db *DB) Get(key []byte) ([]byte, error) {
	var startTime time.Time
	if db.metrics != nil {
		startTime = time.Now()
	}

	// Check if key is valid
	if len(key) == 0 {
		return nil, ErrKeyIsEmpty
	}

	// Bloom filter quick check
	if db.bloomFilter != nil {
		if !db.bloomFilter.MayContain(key) {
			if db.metrics != nil {
				db.metrics.RecordBloomNegative()
			}
			return nil, ErrKeyNotFound
		}
		if db.metrics != nil {
			db.metrics.RecordBloomPositive()
		}
	}

	// Try to get from cache
	if db.cache != nil {
		if value, ok := db.cache.Get(string(key)); ok {
			if db.metrics != nil {
				latency := uint64(time.Since(startTime).Nanoseconds())
				db.metrics.RecordGet(uint64(len(value)), latency)
				db.metrics.RecordCacheHit()
			}
			return value, nil
		}
		if db.metrics != nil {
			db.metrics.RecordCacheMiss()
		}
	}

	db.mu.RLock()
	defer db.mu.RUnlock()

	// Check if database is closed (check inside lock to avoid race condition)
	if db.closed {
		return nil, ErrDatabaseClosed
	}

	// Get index info for key from in-memory data structure
	logRecordPos := db.index.Get(key)
	// If key doesn't exist, return error
	if logRecordPos == nil {
		// Bloom filter false positive
		if db.bloomFilter != nil && db.metrics != nil {
			db.metrics.RecordBloomFalsePositive()
		}
		return nil, ErrKeyNotFound
	}

	// Get value from data file
	value, err := db.getValueByPosition(logRecordPos)
	if err != nil {
		if db.metrics != nil {
			db.metrics.RecordReadError()
		}
		return nil, err
	}

	// Update cache
	if db.cache != nil {
		db.cache.Put(string(key), value)
	}

	// Record metrics
	if db.metrics != nil {
		latency := uint64(time.Since(startTime).Nanoseconds())
		db.metrics.RecordGet(uint64(len(value)), latency)
	}

	return value, nil
}

// Delete deletes data by key
func (db *DB) Delete(key []byte) error {
	var startTime time.Time
	if db.metrics != nil {
		startTime = time.Now()
	}

	// Check if key is valid
	if len(key) == 0 {
		return ErrKeyIsEmpty
	}

	// Lock to ensure atomicity of check and delete, avoiding race conditions
	db.mu.Lock()
	defer db.mu.Unlock()

	// Check if database is closed (check inside lock to avoid race condition)
	if db.closed {
		return ErrDatabaseClosed
	}

	// Check if key exists, return directly if not
	if pos := db.index.Get(key); pos == nil {
		return nil
	}

	// Construct Entry marked as deleted
	entry := &data.Entry{
		Key:  logRecordKeyWithSeq(key, nonTransactionSeqNo),
		Type: data.EntryTypeDeleted,
	}
	pos, err := db.appendLogRecord(entry)
	if err != nil {
		if db.metrics != nil {
			db.metrics.RecordWriteError()
		}
		return err
	}
	db.reclaimSize += int64(pos.Size)

	// Delete corresponding key from in-memory index
	oldPos, ok := db.index.Delete(key)
	if !ok {
		return ErrIndexUpdateFailed
	}
	if oldPos != nil {
		db.reclaimSize += int64(oldPos.Size)
	}

	// Delete from cache
	if db.cache != nil {
		db.cache.Delete(string(key))
	}

	// Record metrics
	if db.metrics != nil {
		latency := uint64(time.Since(startTime).Nanoseconds())
		db.metrics.RecordDelete(latency)
	}

	return nil
}

// ListKeys returns all keys in the database
func (db *DB) ListKeys() [][]byte {
	iterator := db.index.Iterator(false)
	defer iterator.Close()

	keys := make([][]byte, db.index.Size())
	var idx int
	for iterator.Rewind(); iterator.Valid(); iterator.Next() {
		keys[idx] = iterator.Key()
		idx++
	}
	return keys
}

// Fold iterates over all data and executes user-specified operation
// Returns false from function to terminate iteration
func (db *DB) Fold(fn func(key []byte, value []byte) bool) error {
	db.mu.RLock()
	defer db.mu.RUnlock()

	iterator := db.index.Iterator(false)
	defer iterator.Close()

	for iterator.Rewind(); iterator.Valid(); iterator.Next() {
		value, err := db.getValueByPosition(iterator.Value())
		if err != nil {
			return err
		}
		if !fn(iterator.Key(), value) {
			break
		}
	}
	return nil
}

// getValueByPosition gets value by index position
func (db *DB) getValueByPosition(logRecordPos *data.EntryPos) ([]byte, error) {
	// Find corresponding data file by file id
	var dataFile *data.DataFile
	if db.activeFile != nil && db.activeFile.FileId == logRecordPos.Fid {
		dataFile = db.activeFile
	} else {
		dataFile = db.olderFiles[logRecordPos.Fid]
	}

	// Data file is empty
	if dataFile == nil {
		return nil, ErrDataFileNotFound
	}

	// Read corresponding data by offset
	logRecord, _, err := dataFile.ReadEntry(logRecordPos.Offset)
	if err != nil {
		return nil, err
	}

	if logRecord.Type == data.EntryTypeDeleted {
		return nil, ErrKeyNotFound
	}

	return logRecord.Value, nil
}

// appendLogRecordWithLock appends data to active file (with lock)
func (db *DB) appendLogRecordWithLock(entry *data.Entry) (*data.EntryPos, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.appendLogRecord(entry)
}

// appendLogRecord appends data to active file
func (db *DB) appendLogRecord(entry *data.Entry) (*data.EntryPos, error) {
	// Check if current active data file exists
	// Initialize data file if empty
	if db.activeFile == nil {
		if err := db.setActiveDataFile(); err != nil {
			return nil, err
		}
	}

	// Encode data for writing
	encRecord, size := data.EncodeEntry(entry)

	// If written data reaches active file threshold, close active file and open new one
	if db.activeFile.WriteOff+size > db.options.DataFileSize {
		// First persist data file to ensure existing data is written to disk
		if err := db.activeFile.Sync(); err != nil {
			return nil, err
		}

		// Convert current active file to old data file
		db.olderFiles[db.activeFile.FileId] = db.activeFile

		// Open new data file
		if err := db.setActiveDataFile(); err != nil {
			return nil, err
		}
	}

	writeOff := db.activeFile.WriteOff
	if err := db.activeFile.Write(encRecord); err != nil {
		return nil, err
	}

	db.bytesWrite += uint(size)
	// Decide whether to persist based on user config
	var needSync = db.options.SyncWrites
	if !needSync && db.options.BytesPerSync > 0 && db.bytesWrite >= db.options.BytesPerSync {
		needSync = true
	}
	if needSync {
		if err := db.activeFile.Sync(); err != nil {
			return nil, err
		}
		// Clear accumulated value
		if db.bytesWrite > 0 {
			db.bytesWrite = 0
		}
	}

	// Construct in-memory index info
	pos := &data.EntryPos{
		Fid:    db.activeFile.FileId,
		Offset: writeOff,
		Size:   uint32(size),
	}
	return pos, nil
}

// setActiveDataFile sets current active file
// Must hold mutex lock before calling this method
func (db *DB) setActiveDataFile() error {
	var initialFileId uint32 = 0
	if db.activeFile != nil {
		initialFileId = db.activeFile.FileId + 1
	}
	// Open new data file
	dataFile, err := data.OpenDataFile(db.options.DirPath, initialFileId, fio.StandardFIO)
	if err != nil {
		return err
	}
	db.activeFile = dataFile
	return nil
}

// loadDataFiles loads data files from disk
func (db *DB) loadDataFiles() error {
	dirEntries, err := os.ReadDir(db.options.DirPath)
	if err != nil {
		return err
	}

	var fileIds []int
	// Iterate all files in directory, find all files ending with .data
	for _, entry := range dirEntries {
		if strings.HasSuffix(entry.Name(), data.DataFileNameSuffix) {
			splitNames := strings.Split(entry.Name(), ".")
			fileId, err := strconv.Atoi(splitNames[0])
			// Data directory may be corrupted
			if err != nil {
				return ErrDataDirectoryCorrupted
			}
			fileIds = append(fileIds, fileId)
		}
	}

	// Sort file IDs, load from smallest to largest
	sort.Ints(fileIds)
	db.fileIds = fileIds

	// Iterate each file id, open corresponding data file
	for i, fid := range fileIds {
		ioType := fio.StandardFIO
		if db.options.MMapAtStartup {
			ioType = fio.MemoryMap
		}
		dataFile, err := data.OpenDataFile(db.options.DirPath, uint32(fid), ioType)
		if err != nil {
			return err
		}
		if i == len(fileIds)-1 { // Last one with largest id is current active file
			db.activeFile = dataFile
		} else { // Old data files
			db.olderFiles[uint32(fid)] = dataFile
		}
	}
	return nil
}

// loadIndexFromDataFiles loads index from data files
// Iterates all records in files and updates to in-memory index
func (db *DB) loadIndexFromDataFiles() error {
	// No files means database is empty, return directly
	if len(db.fileIds) == 0 {
		return nil
	}

	// Check if merge has occurred
	hasMerge, nonMergeFileId := false, uint32(0)
	mergeFinishedFileName := filepath.Join(db.options.DirPath, data.MergeFinishedFileName)
	if _, err := os.Stat(mergeFinishedFileName); err == nil {
		fid, err := db.getNonMergeFileId(db.options.DirPath)
		if err != nil {
			return err
		}
		hasMerge = true
		nonMergeFileId = fid
	}

updateIndex := func(key []byte, typ data.EntryType, pos *data.EntryPos) {
		var oldPos *data.EntryPos
		if typ == data.EntryTypeDeleted {
			oldPos, _ = db.index.Delete(key)
			db.reclaimSize += int64(pos.Size)
		} else {
			oldPos = db.index.Put(key, pos)
			// Populate bloom filter
			if db.bloomFilter != nil {
				db.bloomFilter.Add(key)
			}
		}
		if oldPos != nil {
			db.reclaimSize += int64(oldPos.Size)
		}
	}

	// Temporarily store transaction data
	transactionRecords := make(map[uint64][]*data.TransactionRecord)
	var currentSeqNo = nonTransactionSeqNo

	// Iterate all file ids, process records in files
	for i, fid := range db.fileIds {
		var fileId = uint32(fid)
		// If smaller than the most recent non-merged file id, index was already loaded from Hint file
		if hasMerge && fileId < nonMergeFileId {
			continue
		}
		var dataFile *data.DataFile
		if fileId == db.activeFile.FileId {
			dataFile = db.activeFile
		} else {
			dataFile = db.olderFiles[fileId]
		}

		var offset int64 = 0
		for {
			logRecord, size, err := dataFile.ReadEntry(offset)
			if err != nil {
				if err == io.EOF {
					break
				}
				return err
			}

			// Construct and save in-memory index
			logRecordPos := &data.EntryPos{
				Fid:    fileId,
				Offset: offset,
				Size:   uint32(size),
			}

			// Parse key to get transaction sequence number
			realKey, seqNo := parseLogRecordKey(logRecord.Key)
			if seqNo == nonTransactionSeqNo {
				// Non-transaction operation, update in-memory index directly
				updateIndex(realKey, logRecord.Type, logRecordPos)
			} else {
				// Transaction completed, data with corresponding seqNo can be updated to in-memory index
				if logRecord.Type == data.EntryTypeTxnFinished {
					for _, txnRecord := range transactionRecords[seqNo] {
						updateIndex(txnRecord.Record.Key, txnRecord.Record.Type, txnRecord.Pos)
					}
					delete(transactionRecords, seqNo)
				} else {
					logRecord.Key = realKey
					transactionRecords[seqNo] = append(transactionRecords[seqNo], &data.TransactionRecord{
						Record: logRecord,
						Pos:    logRecordPos,
					})
				}
			}

			// Update transaction sequence number
			if seqNo > currentSeqNo {
				currentSeqNo = seqNo
			}

			// Increment offset, read from new position next time
			offset += size
		}

		// If this is current active file, update its WriteOff
		if i == len(db.fileIds)-1 {
			db.activeFile.WriteOff = offset
		}
	}

	// Update transaction sequence number
	db.seqNo = currentSeqNo
	return nil
}

// resetIOType resets IO type to standard file IO
func (db *DB) resetIOType() error {
	if db.activeFile == nil {
		return nil
	}
	if err := db.activeFile.SetIOManager(db.options.DirPath, fio.StandardFIO); err != nil {
		return err
	}
	for _, dataFile := range db.olderFiles {
		if err := dataFile.SetIOManager(db.options.DirPath, fio.StandardFIO); err != nil {
			return err
		}
	}
	return nil
}

// checkOptions validates configuration options
func checkOptions(options Options) error {
	if options.DirPath == "" {
		return ErrInvalidOption
	}
	if options.DataFileSize <= 0 {
		return ErrInvalidOption
	}
	return nil
}

// DirSize gets directory size
func DirSize(dirPath string) (int64, error) {
	var size int64
	err := filepath.Walk(dirPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			size += info.Size()
		}
		return nil
	})
	return size, err
}
