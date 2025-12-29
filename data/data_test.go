package data

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/aixiasang/bitcask/fio"
	"github.com/stretchr/testify/assert"
)

func TestEncodeEntry(t *testing.T) {
	// Normal data
	entry1 := &Entry{
		Key:   []byte("name"),
		Value: []byte("bitcask-go"),
		Type:  EntryTypeNormal,
	}
	res1, n1 := EncodeEntry(entry1)
	assert.NotNil(t, res1)
	assert.Greater(t, n1, int64(5))

	// Empty value
	entry2 := &Entry{
		Key:  []byte("name"),
		Type: EntryTypeNormal,
	}
	res2, n2 := EncodeEntry(entry2)
	assert.NotNil(t, res2)
	assert.Greater(t, n2, int64(5))

	// Deleted type
	entry3 := &Entry{
		Key:   []byte("name"),
		Value: []byte("bitcask-go"),
		Type:  EntryTypeDeleted,
	}
	res3, n3 := EncodeEntry(entry3)
	assert.NotNil(t, res3)
	assert.Greater(t, n3, int64(5))
}

func TestDecodeEntryHeader(t *testing.T) {
	// Use EncodeEntry to generate correct format encoding, then test decoding
	entry1 := &Entry{
		Key:   []byte("name"),
		Value: []byte("bitcask-go"),
		Type:  EntryTypeNormal,
	}
	encoded1, _ := EncodeEntry(entry1)
	header1, size1 := DecodeEntryHeader(encoded1)
	assert.NotNil(t, header1)
	assert.Greater(t, size1, int64(5))
	assert.Equal(t, uint32(4), header1.keySize)
	assert.Equal(t, uint32(10), header1.valueSize)
	assert.Equal(t, EntryTypeNormal, header1.recordType)

	// Empty value case
	entry2 := &Entry{
		Key:   []byte("name"),
		Value: []byte{},
		Type:  EntryTypeNormal,
	}
	encoded2, _ := EncodeEntry(entry2)
	header2, size2 := DecodeEntryHeader(encoded2)
	assert.NotNil(t, header2)
	assert.Greater(t, size2, int64(5))
	assert.Equal(t, uint32(4), header2.keySize)
	assert.Equal(t, uint32(0), header2.valueSize)
	assert.Equal(t, EntryTypeNormal, header2.recordType)

	// Deleted type
	entry3 := &Entry{
		Key:   []byte("key"),
		Value: []byte("value"),
		Type:  EntryTypeDeleted,
	}
	encoded3, _ := EncodeEntry(entry3)
	header3, size3 := DecodeEntryHeader(encoded3)
	assert.NotNil(t, header3)
	assert.Greater(t, size3, int64(5))
	assert.Equal(t, EntryTypeDeleted, header3.recordType)
}

func TestOpenDataFile(t *testing.T) {
	dataFile, err := OpenDataFile(os.TempDir(), 0, fio.StandardFIO)
	assert.Nil(t, err)
	assert.NotNil(t, dataFile)

	dataFile1, err := OpenDataFile(os.TempDir(), 111, fio.StandardFIO)
	assert.Nil(t, err)
	assert.NotNil(t, dataFile1)

	dataFile2, err := OpenDataFile(os.TempDir(), 111, fio.StandardFIO)
	assert.Nil(t, err)
	assert.NotNil(t, dataFile2)
}

func TestDataFile_Write(t *testing.T) {
	dataFile, err := OpenDataFile(os.TempDir(), 100, fio.StandardFIO)
	assert.Nil(t, err)
	assert.NotNil(t, dataFile)
	defer func() {
		_ = os.Remove(GetDataFileName(os.TempDir(), 100))
	}()

	err = dataFile.Write([]byte("aaa"))
	assert.Nil(t, err)

	err = dataFile.Write([]byte("bbb"))
	assert.Nil(t, err)

	err = dataFile.Write([]byte("ccc"))
	assert.Nil(t, err)
}

func TestDataFile_Close(t *testing.T) {
	dataFile, err := OpenDataFile(os.TempDir(), 123, fio.StandardFIO)
	assert.Nil(t, err)
	assert.NotNil(t, dataFile)
	defer func() {
		_ = os.Remove(GetDataFileName(os.TempDir(), 123))
	}()

	err = dataFile.Write([]byte("aaa"))
	assert.Nil(t, err)

	err = dataFile.Close()
	assert.Nil(t, err)
}

func TestDataFile_Sync(t *testing.T) {
	dataFile, err := OpenDataFile(os.TempDir(), 456, fio.StandardFIO)
	assert.Nil(t, err)
	assert.NotNil(t, dataFile)
	defer func() {
		_ = os.Remove(GetDataFileName(os.TempDir(), 456))
	}()

	err = dataFile.Write([]byte("aaa"))
	assert.Nil(t, err)

	err = dataFile.Sync()
	assert.Nil(t, err)
}

func TestDataFile_ReadEntry(t *testing.T) {
	// Delete possibly existing old file first
	_ = os.Remove(GetDataFileName(os.TempDir(), 789))

	dataFile, err := OpenDataFile(os.TempDir(), 789, fio.StandardFIO)
	assert.Nil(t, err)
	assert.NotNil(t, dataFile)
	defer func() {
		_ = os.Remove(GetDataFileName(os.TempDir(), 789))
	}()

	// Only one record
	rec1 := &Entry{
		Key:   []byte("name"),
		Value: []byte("bitcask kv go"),
		Type:  EntryTypeNormal,
	}
	encRec1, size1 := EncodeEntry(rec1)
	err = dataFile.Write(encRec1)
	assert.Nil(t, err)

	readRec1, readSize1, err := dataFile.ReadEntry(0)
	assert.Nil(t, err)
	assert.Equal(t, rec1.Key, readRec1.Key)
	assert.Equal(t, rec1.Value, readRec1.Value)
	assert.Equal(t, rec1.Type, readRec1.Type)
	assert.Equal(t, size1, readSize1)

	// Multiple records
	rec2 := &Entry{
		Key:   []byte("name"),
		Value: []byte("a new value"),
		Type:  EntryTypeNormal,
	}
	encRec2, size2 := EncodeEntry(rec2)
	err = dataFile.Write(encRec2)
	assert.Nil(t, err)

	readRec2, readSize2, err := dataFile.ReadEntry(size1)
	assert.Nil(t, err)
	assert.Equal(t, rec2.Key, readRec2.Key)
	assert.Equal(t, rec2.Value, readRec2.Value)
	assert.Equal(t, rec2.Type, readRec2.Type)
	assert.Equal(t, size2, readSize2)

	// Deleted data
	rec3 := &Entry{
		Key:   []byte("name"),
		Value: []byte(""),
		Type:  EntryTypeDeleted,
	}
	encRec3, size3 := EncodeEntry(rec3)
	err = dataFile.Write(encRec3)
	assert.Nil(t, err)

	readRec3, readSize3, err := dataFile.ReadEntry(size1 + size2)
	assert.Nil(t, err)
	assert.Equal(t, rec3.Key, readRec3.Key)
	assert.Equal(t, rec3.Value, readRec3.Value)
	assert.Equal(t, rec3.Type, readRec3.Type)
	assert.Equal(t, size3, readSize3)
}

func TestEncodeDecodeEntryPos(t *testing.T) {
	pos := &EntryPos{
		Fid:    1,
		Offset: 100,
		Size:   50,
	}
	encoded := EncodeEntryPos(pos)
	decoded := DecodeEntryPos(encoded)

	assert.Equal(t, pos.Fid, decoded.Fid)
	assert.Equal(t, pos.Offset, decoded.Offset)
	assert.Equal(t, pos.Size, decoded.Size)
}

func TestGetDataFileName(t *testing.T) {
	dir := os.TempDir()
	fileName := GetDataFileName(dir, 0)
	expected := filepath.Join(dir, "000000000.data")
	assert.Equal(t, expected, fileName)

	fileName2 := GetDataFileName(dir, 123)
	expected2 := filepath.Join(dir, "000000123.data")
	assert.Equal(t, expected2, fileName2)
}
