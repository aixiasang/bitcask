package bitcask

import (
	"errors"
	"fmt"
)

// BitcaskError custom error type with error wrapping and context support
type BitcaskError struct {
	Op      string // Operation name
	Key     string // Related key (optional)
	FileID  uint32 // File ID (optional)
	Offset  int64  // Offset (optional)
	Err     error  // Original error
	Message string // Additional info
}

func (e *BitcaskError) Error() string {
	if e.Key != "" {
		return fmt.Sprintf("bitcask: %s key=%s: %v", e.Op, e.Key, e.Err)
	}
	if e.FileID > 0 {
		return fmt.Sprintf("bitcask: %s file=%d offset=%d: %v", e.Op, e.FileID, e.Offset, e.Err)
	}
	if e.Message != "" {
		return fmt.Sprintf("bitcask: %s: %s: %v", e.Op, e.Message, e.Err)
	}
	return fmt.Sprintf("bitcask: %s: %v", e.Op, e.Err)
}

func (e *BitcaskError) Unwrap() error {
	return e.Err
}

// Is implements errors.Is interface
func (e *BitcaskError) Is(target error) bool {
	return errors.Is(e.Err, target)
}

// Base error definitions
var (
	// ErrKeyIsEmpty key is empty
	ErrKeyIsEmpty = errors.New("the key is empty")

	// ErrKeyNotFound key not found
	ErrKeyNotFound = errors.New("key not found in database")

	// ErrKeyTooLarge key exceeds maximum length
	ErrKeyTooLarge = errors.New("key size exceeds maximum allowed")

	// ErrValueTooLarge value exceeds maximum length
	ErrValueTooLarge = errors.New("value size exceeds maximum allowed")

	// ErrDataFileNotFound data file not found
	ErrDataFileNotFound = errors.New("data file is not found")

	// ErrDataDirectoryCorrupted data directory is corrupted
	ErrDataDirectoryCorrupted = errors.New("the database directory maybe corrupted")

	// ErrExceedMaxBatchNum exceeds maximum batch size
	ErrExceedMaxBatchNum = errors.New("exceed the max batch num")

	// ErrMergeIsProgress merge is in progress
	ErrMergeIsProgress = errors.New("merge is in progress, try again later")

	// ErrDatabaseIsUsing database is being used
	ErrDatabaseIsUsing = errors.New("the database directory is used by another process")

	// ErrMergeRatioUnreached merge ratio not reached threshold
	ErrMergeRatioUnreached = errors.New("the merge ratio does not reach the threshold")

	// ErrNoEnoughSpaceForMerge not enough space for merge
	ErrNoEnoughSpaceForMerge = errors.New("no enough disk space for merge")

	// ErrInvalidCRC invalid CRC checksum
	ErrInvalidCRC = errors.New("invalid crc value, log record maybe corrupted")

	// ErrWriteZeroBytes wrote 0 bytes
	ErrWriteZeroBytes = errors.New("write zero bytes to data file")

	// ErrIndexUpdateFailed index update failed
	ErrIndexUpdateFailed = errors.New("failed to update index")

	// ErrDatabaseClosed database is closed
	ErrDatabaseClosed = errors.New("database is closed")

	// ErrInvalidOption invalid configuration option
	ErrInvalidOption = errors.New("invalid option")

	// ErrReadOnlyMode read-only mode
	ErrReadOnlyMode = errors.New("database is in read-only mode")

	// ErrEntryCorrupted data entry is corrupted
	ErrEntryCorrupted = errors.New("entry data is corrupted")

	// ErrInvalidEntryHeader invalid Entry header
	ErrInvalidEntryHeader = errors.New("invalid entry header")

	// ErrInvalidEntrySize invalid Entry size
	ErrInvalidEntrySize = errors.New("invalid entry size")

	// ErrFileCorrupted file is corrupted
	ErrFileCorrupted = errors.New("data file is corrupted")

	// ErrIteratorClosed iterator is closed
	ErrIteratorClosed = errors.New("iterator is closed")

	// ErrBatchClosed batch operation is closed
	ErrBatchClosed = errors.New("batch is closed or committed")

	// ErrEmptyBatch empty batch
	ErrEmptyBatch = errors.New("batch is empty")
)

// Error wrapping functions

// WrapError wraps error and adds operation context
func WrapError(op string, err error) error {
	if err == nil {
		return nil
	}
	return &BitcaskError{Op: op, Err: err}
}

// WrapKeyError wraps key-related errors
func WrapKeyError(op string, key []byte, err error) error {
	if err == nil {
		return nil
	}
	keyStr := string(key)
	if len(keyStr) > 32 {
		keyStr = keyStr[:32] + "..."
	}
	return &BitcaskError{Op: op, Key: keyStr, Err: err}
}

// WrapFileError wraps file-related errors
func WrapFileError(op string, fileID uint32, offset int64, err error) error {
	if err == nil {
		return nil
	}
	return &BitcaskError{Op: op, FileID: fileID, Offset: offset, Err: err}
}

// IsNotFound checks if error is not found error
func IsNotFound(err error) bool {
	return errors.Is(err, ErrKeyNotFound)
}

// IsCorrupted checks if error is data corruption error
func IsCorrupted(err error) bool {
	return errors.Is(err, ErrInvalidCRC) ||
		errors.Is(err, ErrEntryCorrupted) ||
		errors.Is(err, ErrFileCorrupted) ||
		errors.Is(err, ErrDataDirectoryCorrupted)
}

// IsClosed checks if error is closed error
func IsClosed(err error) bool {
	return errors.Is(err, ErrDatabaseClosed) ||
		errors.Is(err, ErrIteratorClosed) ||
		errors.Is(err, ErrBatchClosed)
}
