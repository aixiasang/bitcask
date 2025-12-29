package data

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// EntryType log record type
type EntryType = byte

const (
	// EntryTypeNormal normal data
	EntryTypeNormal EntryType = iota
	// EntryTypeDeleted deletion marker
	EntryTypeDeleted
	// EntryTypeTxnFinished transaction finished marker
	EntryTypeTxnFinished
)

// Constants
const (
	// crc type keySize valueSize
	// 4 +  1  +  5   +   5 = 15
	maxLogRecordHeaderSize = binary.MaxVarintLen32*2 + 5

	// MaxKeySize maximum key length (64KB)
	MaxKeySize = 64 * 1024

	// MaxValueSize maximum value length (1GB)
	MaxValueSize = 1024 * 1024 * 1024

	// MinEntrySize minimum entry size (header)
	MinEntrySize = 7 // crc(4) + type(1) + keySize(1) + valueSize(1)
)

// Entry data record
// On-disk format:
// +-------+--------+----------+------------+------+-------+
// | CRC32 | Type   | KeySize  | ValueSize  | Key  | Value |
// | 4B    | 1B     | varint   | varint     | var  | var   |
// +-------+--------+----------+------------+------+-------+
type Entry struct {
	Key   []byte
	Value []byte
	Type  EntryType
}

// Error definitions
var (
	ErrInvalidKeySize   = errors.New("invalid key size")
	ErrInvalidValueSize = errors.New("invalid value size")
	ErrInvalidEntryType = errors.New("invalid entry type")
	ErrHeaderTooShort   = errors.New("header data too short")
	ErrCRCMismatch      = errors.New("crc checksum mismatch")
)

// EntryPos data position index information
// Describes the location of data on disk
type EntryPos struct {
	Fid    uint32 // File ID
	Offset int64  // Offset
	Size   uint32 // Data size
}

// IsValid checks if position info is valid
func (p *EntryPos) IsValid() bool {
	return p != nil && p.Size > 0
}

// entryHeader log record header
type entryHeader struct {
	crc        uint32
	recordType EntryType
	keySize    uint32
	valueSize  uint32
}

// Validate checks if header data is valid
func (h *entryHeader) Validate() error {
	if h.keySize > MaxKeySize {
		return ErrInvalidKeySize
	}
	if h.valueSize > MaxValueSize {
		return ErrInvalidValueSize
	}
	if h.recordType > EntryTypeTxnFinished {
		return ErrInvalidEntryType
	}
	return nil
}

// EncodeEntry encodes Entry to byte array
// Returns byte array and length
func EncodeEntry(entry *Entry) ([]byte, int64) {
	if entry == nil {
		return nil, 0
	}

	// Initialize header part
	header := make([]byte, maxLogRecordHeaderSize)

	// 5th byte stores Type
	header[4] = entry.Type

	var index = 5
	// After 5th byte, store key and value lengths
	// Use unsigned varint to save space
	index += binary.PutUvarint(header[index:], uint64(len(entry.Key)))
	index += binary.PutUvarint(header[index:], uint64(len(entry.Value)))

	var size = index + len(entry.Key) + len(entry.Value)
	encBytes := make([]byte, size)

	// Copy header
	copy(encBytes[:index], header[:index])

	// Copy key and value to byte array
	copy(encBytes[index:], entry.Key)
	copy(encBytes[index+len(entry.Key):], entry.Value)

	// CRC checksum for entry data
	crc := crc32.ChecksumIEEE(encBytes[4:])
	binary.LittleEndian.PutUint32(encBytes[:4], crc)

	return encBytes, int64(size)
}

// ValidateEntry validates Entry
func ValidateEntry(entry *Entry) error {
	if entry == nil {
		return errors.New("entry is nil")
	}
	if len(entry.Key) == 0 {
		return ErrInvalidKeySize
	}
	if len(entry.Key) > MaxKeySize {
		return ErrInvalidKeySize
	}
	if len(entry.Value) > MaxValueSize {
		return ErrInvalidValueSize
	}
	if entry.Type > EntryTypeTxnFinished {
		return ErrInvalidEntryType
	}
	return nil
}

// DecodeEntryHeader decodes Entry header
func DecodeEntryHeader(buf []byte) (*entryHeader, int64) {
	if len(buf) < MinEntrySize {
		return nil, 0
	}

	header := &entryHeader{
		crc:        binary.LittleEndian.Uint32(buf[:4]),
		recordType: buf[4],
	}

	var index = 5
	// Read key size
	keySize, n := binary.Uvarint(buf[index:])
	if n <= 0 {
		return nil, 0
	}
	header.keySize = uint32(keySize)
	index += n

	// Read value size
	valueSize, n := binary.Uvarint(buf[index:])
	if n <= 0 {
		return nil, 0
	}
	header.valueSize = uint32(valueSize)
	index += n

	// Validate header
	if err := header.Validate(); err != nil {
		return nil, 0
	}

	return header, int64(index)
}

// GetEntryCRC calculates Entry CRC
func GetEntryCRC(entry *Entry, header []byte) uint32 {
	if entry == nil {
		return 0
	}

	crc := crc32.ChecksumIEEE(header[4:])
	crc = crc32.Update(crc, crc32.IEEETable, entry.Key)
	crc = crc32.Update(crc, crc32.IEEETable, entry.Value)

	return crc
}

// TransactionRecord transaction record
// Used to identify which transaction a record belongs to
type TransactionRecord struct {
	Record *Entry
	Pos    *EntryPos
}
