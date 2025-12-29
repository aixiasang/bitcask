package data

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"path/filepath"

	"github.com/aixiasang/bitcask/fio"
)

var (
	ErrInvalidCRC = errors.New("invalid crc value, log record maybe corrupted")
)

const (
	DataFileNameSuffix    = ".data"
	HintFileName          = "hint-index"
	MergeFinishedFileName = "merge-finished"
	SeqNoFileName         = "seq-no"
)

// DataFile data file
type DataFile struct {
	FileId      uint32        // File ID
	WriteOff    int64         // Write offset
	IoManager   fio.IOManager // IO manager
}

// OpenDataFile opens a data file
func OpenDataFile(dirPath string, fileId uint32, ioType fio.IOType) (*DataFile, error) {
	fileName := GetDataFileName(dirPath, fileId)
	return newDataFile(fileName, fileId, ioType)
}

// OpenHintFile opens hint file
func OpenHintFile(dirPath string) (*DataFile, error) {
	fileName := filepath.Join(dirPath, HintFileName)
	return newDataFile(fileName, 0, fio.StandardFIO)
}

// OpenMergeFinishedFile opens merge finished marker file
func OpenMergeFinishedFile(dirPath string) (*DataFile, error) {
	fileName := filepath.Join(dirPath, MergeFinishedFileName)
	return newDataFile(fileName, 0, fio.StandardFIO)
}

// OpenSeqNoFile opens transaction sequence number file
func OpenSeqNoFile(dirPath string) (*DataFile, error) {
	fileName := filepath.Join(dirPath, SeqNoFileName)
	return newDataFile(fileName, 0, fio.StandardFIO)
}

// GetDataFileName gets data file name
func GetDataFileName(dirPath string, fileId uint32) string {
	return filepath.Join(dirPath, fmt.Sprintf("%09d", fileId)+DataFileNameSuffix)
}

// newDataFile creates a data file
func newDataFile(fileName string, fileId uint32, ioType fio.IOType) (*DataFile, error) {
	// Initialize IOManager
	ioManager, err := fio.NewIOManager(fileName, ioType)
	if err != nil {
		return nil, err
	}
	return &DataFile{
		FileId:    fileId,
		WriteOff:  0,
		IoManager: ioManager,
	}, nil
}

// ReadEntry reads Entry
// Returns Entry and Entry size
func (df *DataFile) ReadEntry(offset int64) (*Entry, int64, error) {
	fileSize, err := df.IoManager.Size()
	if err != nil {
		return nil, 0, err
	}

	// If max header length exceeds file size, only read to end of file
	var headerBytes int64 = maxLogRecordHeaderSize
	if offset+maxLogRecordHeaderSize > fileSize {
		headerBytes = fileSize - offset
	}

	// Read header info
	headerBuf, err := df.readNBytes(headerBytes, offset)
	if err != nil {
		return nil, 0, err
	}

	// Decode header
	header, headerSize := DecodeEntryHeader(headerBuf)
	// Below condition means reached end of file, return EOF
	if header == nil {
		return nil, 0, io.EOF
	}
	if header.crc == 0 && header.keySize == 0 && header.valueSize == 0 {
		return nil, 0, io.EOF
	}

	// Get key and value lengths
	keySize, valueSize := int64(header.keySize), int64(header.valueSize)
	var recordSize = headerSize + keySize + valueSize

	entry := &Entry{Type: header.recordType}

	// Read actual key/value data stored by user
	if keySize > 0 || valueSize > 0 {
		kvBuf, err := df.readNBytes(keySize+valueSize, offset+headerSize)
		if err != nil {
			return nil, 0, err
		}
		// Extract key and value
		entry.Key = kvBuf[:keySize]
		entry.Value = kvBuf[keySize:]
	}

	// Validate data integrity
	crc := GetEntryCRC(entry, headerBuf[:headerSize])
	if crc != header.crc {
		return nil, 0, ErrInvalidCRC
	}

	return entry, recordSize, nil
}

// Write writes data
func (df *DataFile) Write(buf []byte) error {
	n, err := df.IoManager.Write(buf)
	if err != nil {
		return err
	}
	df.WriteOff += int64(n)
	return nil
}

// WriteHintRecord writes hint record
func (df *DataFile) WriteHintRecord(key []byte, pos *EntryPos) error {
	entry := &Entry{
		Key:   key,
		Value: EncodeEntryPos(pos),
	}
	encRecord, _ := EncodeEntry(entry)
	return df.Write(encRecord)
}

// Sync persists data
func (df *DataFile) Sync() error {
	return df.IoManager.Sync()
}

// Close closes data file
func (df *DataFile) Close() error {
	return df.IoManager.Close()
}

// SetIOManager sets IOManager
func (df *DataFile) SetIOManager(dirPath string, ioType fio.IOType) error {
	if err := df.IoManager.Close(); err != nil {
		return err
	}
	ioManager, err := fio.NewIOManager(GetDataFileName(dirPath, df.FileId), ioType)
	if err != nil {
		return err
	}
	df.IoManager = ioManager
	return nil
}

// readNBytes reads specified number of bytes
func (df *DataFile) readNBytes(n int64, offset int64) ([]byte, error) {
	if n <= 0 {
		return nil, nil
	}
	b := make([]byte, n)
	bytesRead, err := df.IoManager.Read(b, offset)
	if err != nil {
		return nil, err
	}
	// If bytes read is less than requested, return the actual read portion
	if int64(bytesRead) < n {
		return b[:bytesRead], io.ErrUnexpectedEOF
	}
	return b, nil
}

// EncodeEntryPos encodes position info
func EncodeEntryPos(pos *EntryPos) []byte {
	buf := make([]byte, 16) // 4 + 8 + 4
	var index = 0
	index += putUvarint(buf[index:], uint64(pos.Fid))
	index += putUvarint(buf[index:], uint64(pos.Offset))
	index += putUvarint(buf[index:], uint64(pos.Size))
	return buf[:index]
}

// DecodeEntryPos decodes position info
func DecodeEntryPos(buf []byte) *EntryPos {
	var index = 0
	fid, n := getUvarint(buf[index:])
	index += n
	offset, n := getUvarint(buf[index:])
	index += n
	size, _ := getUvarint(buf[index:])
	return &EntryPos{
		Fid:    uint32(fid),
		Offset: int64(offset),
		Size:   uint32(size),
	}
}

// putUvarint writes varint
func putUvarint(buf []byte, x uint64) int {
	i := 0
	for x >= 0x80 {
		buf[i] = byte(x) | 0x80
		x >>= 7
		i++
	}
	buf[i] = byte(x)
	return i + 1
}

// getUvarint reads varint
func getUvarint(buf []byte) (uint64, int) {
	var x uint64
	var s uint
	for i, b := range buf {
		if b < 0x80 {
			return x | uint64(b)<<s, i + 1
		}
		x |= uint64(b&0x7f) << s
		s += 7
	}
	return 0, 0
}

// GetCRC gets CRC32 checksum
func GetCRC(data []byte) uint32 {
	return crc32.ChecksumIEEE(data)
}
