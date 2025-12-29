package bitcask

import (
	"encoding/binary"
	"sync"
	"sync/atomic"

	"github.com/aixiasang/bitcask/data"
)

const nonTransactionSeqNo uint64 = 0

var txnFinKey = []byte("txn-fin")

// WriteBatch atomic batch write operation
// Guarantees atomicity - either all succeed or all fail
type WriteBatch struct {
	options       WriteBatchOptions
	mu            *sync.Mutex
	db            *DB
	pendingWrites map[string]*data.Entry // Temporarily stored user data
	committed     bool                   // Whether committed
}

// NewWriteBatch creates a WriteBatch
func (db *DB) NewWriteBatch(opts WriteBatchOptions) *WriteBatch {
	if db.options.IndexType == SkipList && !db.seqNoFileExists && !db.isInitial {
		panic("cannot use write batch, seqNo file not exists")
	}
	return &WriteBatch{
		options:       opts,
		mu:            new(sync.Mutex),
		db:            db,
		pendingWrites: make(map[string]*data.Entry),
		committed:     false,
	}
}

// Put writes data in batch
func (wb *WriteBatch) Put(key []byte, value []byte) error {
	if len(key) == 0 {
		return ErrKeyIsEmpty
	}
	wb.mu.Lock()
	defer wb.mu.Unlock()

	if wb.committed {
		return ErrBatchClosed
	}

	// Store data temporarily
	entry := &data.Entry{Key: key, Value: value, Type: data.EntryTypeNormal}
	wb.pendingWrites[string(key)] = entry
	return nil
}

// Delete deletes data in batch
func (wb *WriteBatch) Delete(key []byte) error {
	if len(key) == 0 {
		return ErrKeyIsEmpty
	}
	wb.mu.Lock()
	defer wb.mu.Unlock()

	if wb.committed {
		return ErrBatchClosed
	}

	// Check if the key exists in pendingWrites
	if pending, exists := wb.pendingWrites[string(key)]; exists {
		// If it's a newly added key, remove it directly from pendingWrites
		if pending.Type == data.EntryTypeNormal {
			delete(wb.pendingWrites, string(key))
			return nil
		}
	}

	// Check if exists in index (index has internal lock, thread-safe)
	logRecordPos := wb.db.index.Get(key)
	if logRecordPos == nil {
		return nil
	}

	// Store delete marker temporarily
	entry := &data.Entry{Key: key, Type: data.EntryTypeDeleted}
	wb.pendingWrites[string(key)] = entry
	return nil
}

// Commit commits the transaction, writes pending data to data file and updates in-memory index
func (wb *WriteBatch) Commit() error {
	wb.mu.Lock()
	defer wb.mu.Unlock()

	if wb.committed {
		return ErrBatchClosed
	}

	if len(wb.pendingWrites) == 0 {
		return nil
	}
	if uint(len(wb.pendingWrites)) > wb.options.MaxBatchNum {
		return ErrExceedMaxBatchNum
	}

	// Lock to ensure serialized transaction commits
	wb.db.mu.Lock()
	defer wb.db.mu.Unlock()

	// Check if database is closed
	if wb.db.closed {
		return ErrDatabaseClosed
	}

	// Get current latest transaction sequence number
	seqNo := atomic.AddUint64(&wb.db.seqNo, 1)

	// Start writing data to data file
	positions := make(map[string]*data.EntryPos)
	var writeErr error
	for _, entry := range wb.pendingWrites {
		entryPos, err := wb.db.appendLogRecord(&data.Entry{
			Key:   logRecordKeyWithSeq(entry.Key, seqNo),
			Value: entry.Value,
			Type:  entry.Type,
		})
		if err != nil {
			writeErr = err
			break
		}
		positions[string(entry.Key)] = entryPos
	}

	// If write fails, clear pendingWrites and return error
	if writeErr != nil {
		wb.pendingWrites = make(map[string]*data.Entry)
		wb.committed = true
		return writeErr
	}

	// Write a record indicating transaction completion
	finishedRecord := &data.Entry{
		Key:  logRecordKeyWithSeq(txnFinKey, seqNo),
		Type: data.EntryTypeTxnFinished,
	}
	if _, err := wb.db.appendLogRecord(finishedRecord); err != nil {
		wb.pendingWrites = make(map[string]*data.Entry)
		wb.committed = true
		return err
	}

	// Decide whether to persist based on configuration
	if wb.options.SyncWrites && wb.db.activeFile != nil {
		if err := wb.db.activeFile.Sync(); err != nil {
			wb.pendingWrites = make(map[string]*data.Entry)
			wb.committed = true
			return err
		}
	}

	// Update in-memory index, cache and bloom filter
	for _, entry := range wb.pendingWrites {
		pos := positions[string(entry.Key)]
		var oldPos *data.EntryPos
		if entry.Type == data.EntryTypeNormal {
			oldPos = wb.db.index.Put(entry.Key, pos)
			// Update bloom filter
			if wb.db.bloomFilter != nil {
				wb.db.bloomFilter.Add(entry.Key)
			}
			// Update cache
			if wb.db.cache != nil {
				wb.db.cache.Put(string(entry.Key), entry.Value)
			}
		}
		if entry.Type == data.EntryTypeDeleted {
			oldPos, _ = wb.db.index.Delete(entry.Key)
			// Delete from cache
			if wb.db.cache != nil {
				wb.db.cache.Delete(string(entry.Key))
			}
		}
		if oldPos != nil {
			wb.db.reclaimSize += int64(oldPos.Size)
		}
	}

	// Clear pending data, allow continued use
	wb.pendingWrites = make(map[string]*data.Entry)
	return nil
}

// logRecordKeyWithSeq encodes key and seqNo
// key + seqNo => [seqNo][key]
func logRecordKeyWithSeq(key []byte, seqNo uint64) []byte {
	seq := make([]byte, binary.MaxVarintLen64)
	n := binary.PutUvarint(seq[:], seqNo)

	encKey := make([]byte, n+len(key))
	copy(encKey[:n], seq[:n])
	copy(encKey[n:], key)
	return encKey
}

// parseLogRecordKey parses key and seqNo
// [seqNo][key] => key, seqNo
func parseLogRecordKey(key []byte) ([]byte, uint64) {
	seqNo, n := binary.Uvarint(key)
	realKey := key[n:]
	return realKey, seqNo
}
