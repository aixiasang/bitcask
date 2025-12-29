package redis

import (
	"os"
	"testing"
	"time"

	"github.com/aixiasang/bitcask"
	"github.com/stretchr/testify/assert"
)

func getTestDB(t *testing.T) (*bitcask.DB, func()) {
	dir, _ := os.MkdirTemp("", "bitcask-redis-test")
	opts := bitcask.DefaultOptions
	opts.DirPath = dir
	opts.DataFileSize = 64 * 1024 * 1024

	db, err := bitcask.Open(opts)
	assert.Nil(t, err)

	return db, func() {
		_ = db.Close()
		_ = os.RemoveAll(dir)
	}
}

func TestMetadata(t *testing.T) {
	meta := &Metadata{
		Type:    TypeString,
		Expire:  time.Now().UnixMilli() + 10000,
		Version: 12345,
		Size:    100,
		Head:    50,
		Tail:    150,
	}

	encoded := EncodeMetadata(meta)
	assert.Equal(t, MetadataSize, len(encoded))

	decoded := DecodeMetadata(encoded)
	assert.NotNil(t, decoded)
	assert.Equal(t, meta.Type, decoded.Type)
	assert.Equal(t, meta.Expire, decoded.Expire)
	assert.Equal(t, meta.Version, decoded.Version)
	assert.Equal(t, meta.Size, decoded.Size)
	assert.Equal(t, meta.Head, decoded.Head)
	assert.Equal(t, meta.Tail, decoded.Tail)
}

func TestMetadataExpired(t *testing.T) {
	meta := &Metadata{
		Type:   TypeString,
		Expire: time.Now().UnixMilli() - 1000, // Expired
	}
	assert.True(t, meta.IsExpired())

	meta2 := &Metadata{
		Type:   TypeString,
		Expire: 0, // Never expires
	}
	assert.False(t, meta2.IsExpired())

	meta3 := &Metadata{
		Type:   TypeString,
		Expire: time.Now().UnixMilli() + 10000, // Not expired
	}
	assert.False(t, meta3.IsExpired())
}

func TestHashInternalKey(t *testing.T) {
	hk := &HashInternalKey{
		Key:     []byte("mykey"),
		Version: 12345,
		Field:   []byte("myfield"),
	}

	encoded := hk.Encode()
	assert.NotNil(t, encoded)
	assert.Greater(t, len(encoded), 0)
}

func TestSetInternalKey(t *testing.T) {
	sk := &SetInternalKey{
		Key:     []byte("mykey"),
		Version: 12345,
		Member:  []byte("mymember"),
	}

	encoded := sk.Encode()
	assert.NotNil(t, encoded)
	assert.Greater(t, len(encoded), 0)
}

func TestListInternalKey(t *testing.T) {
	lk := &ListInternalKey{
		Key:     []byte("mykey"),
		Version: 12345,
		Index:   100,
	}

	encoded := lk.Encode()
	assert.NotNil(t, encoded)
	assert.Greater(t, len(encoded), 0)
}

func TestZSetInternalKey(t *testing.T) {
	zk := &ZSetInternalKey{
		Key:     []byte("mykey"),
		Version: 12345,
		Member:  []byte("mymember"),
	}

	encoded := zk.Encode()
	assert.NotNil(t, encoded)
	assert.Greater(t, len(encoded), 0)
}

func TestEncodeDecodeScore(t *testing.T) {
	testCases := []float64{
		0,
		1.5,
		-1.5,
		100.123456,
		-100.123456,
	}

	for _, score := range testCases {
		encoded := EncodeScore(score)
		decoded := DecodeScore(encoded)
		assert.Equal(t, score, decoded)
	}
}

func TestStringsHandler(t *testing.T) {
	db, cleanup := getTestDB(t)
	defer cleanup()

	h := NewStringsHandler(db)

	// Test SET and GET (directly operate db layer)
	key := []byte("test-key")
	value := []byte("test-value")

	metaKey := MetaKey(key)
	meta := &Metadata{
		Type:    TypeString,
		Expire:  0,
		Version: uint64(time.Now().UnixNano()),
		Size:    uint64(len(value)),
	}

	err := db.Put(metaKey, EncodeMetadata(meta))
	assert.Nil(t, err)

	dataKey := append([]byte(DataPrefix), key...)
	err = db.Put(dataKey, value)
	assert.Nil(t, err)

	// Test getMetadata
	retrievedMeta, err := h.getMetadata(key, TypeString)
	assert.Nil(t, err)
	assert.NotNil(t, retrievedMeta)
	assert.Equal(t, TypeString, retrievedMeta.Type)

	// Test get data
	retrievedValue, err := db.Get(dataKey)
	assert.Nil(t, err)
	assert.Equal(t, value, retrievedValue)
}

func TestHashHandler(t *testing.T) {
	db, cleanup := getTestDB(t)
	defer cleanup()

	h := NewHashHandler(db)

	key := []byte("test-hash")
	metaKey := MetaKey(key)

	// Create metadata
	meta := &Metadata{
		Type:    TypeHash,
		Expire:  0,
		Version: uint64(time.Now().UnixNano()),
		Size:    0,
	}

	err := db.Put(metaKey, EncodeMetadata(meta))
	assert.Nil(t, err)

	// Add field
	hk := &HashInternalKey{
		Key:     key,
		Version: meta.Version,
		Field:   []byte("field1"),
	}
	err = db.Put(hk.Encode(), []byte("value1"))
	assert.Nil(t, err)

	// Verify retrieval
	retrievedMeta, err := h.getMetadata(key, TypeHash)
	assert.Nil(t, err)
	assert.NotNil(t, retrievedMeta)
}

func TestListHandler(t *testing.T) {
	db, cleanup := getTestDB(t)
	defer cleanup()

	h := NewListHandler(db)

	key := []byte("test-list")
	metaKey := MetaKey(key)

	// Create metadata
	meta := &Metadata{
		Type:    TypeList,
		Expire:  0,
		Version: uint64(time.Now().UnixNano()),
		Size:    0,
		Head:    InitialListIndex,
		Tail:    InitialListIndex,
	}

	err := db.Put(metaKey, EncodeMetadata(meta))
	assert.Nil(t, err)

	// Verify retrieval
	retrievedMeta, err := h.getMetadata(key, TypeList)
	assert.Nil(t, err)
	assert.NotNil(t, retrievedMeta)
	assert.Equal(t, TypeList, retrievedMeta.Type)
}

func TestSetHandler(t *testing.T) {
	db, cleanup := getTestDB(t)
	defer cleanup()

	h := NewSetHandler(db)

	key := []byte("test-set")
	metaKey := MetaKey(key)

	// Create metadata
	meta := &Metadata{
		Type:    TypeSet,
		Expire:  0,
		Version: uint64(time.Now().UnixNano()),
		Size:    0,
	}

	err := db.Put(metaKey, EncodeMetadata(meta))
	assert.Nil(t, err)

	// Add member
	sk := &SetInternalKey{
		Key:     key,
		Version: meta.Version,
		Member:  []byte("member1"),
	}
	err = db.Put(sk.Encode(), nil)
	assert.Nil(t, err)

	// Verify retrieval
	retrievedMeta, err := h.getMetadata(key, TypeSet)
	assert.Nil(t, err)
	assert.NotNil(t, retrievedMeta)
}

func TestZSetHandler(t *testing.T) {
	db, cleanup := getTestDB(t)
	defer cleanup()

	h := NewZSetHandler(db)

	key := []byte("test-zset")
	metaKey := MetaKey(key)

	// Create metadata
	meta := &Metadata{
		Type:    TypeZSet,
		Expire:  0,
		Version: uint64(time.Now().UnixNano()),
		Size:    0,
	}

	err := db.Put(metaKey, EncodeMetadata(meta))
	assert.Nil(t, err)

	// Add member and score
	zk := &ZSetInternalKey{
		Key:     key,
		Version: meta.Version,
		Member:  []byte("member1"),
	}
	err = db.Put(zk.Encode(), EncodeScore(1.5))
	assert.Nil(t, err)

	// Verify retrieval
	retrievedMeta, err := h.getMetadata(key, TypeZSet)
	assert.Nil(t, err)
	assert.NotNil(t, retrievedMeta)
}

func TestGenericHandler(t *testing.T) {
	db, cleanup := getTestDB(t)
	defer cleanup()

	h := NewGenericHandler(db)

	key := []byte("test-key")
	metaKey := MetaKey(key)

	// Create a String type key
	meta := &Metadata{
		Type:    TypeString,
		Expire:  0,
		Version: uint64(time.Now().UnixNano()),
		Size:    10,
	}

	err := db.Put(metaKey, EncodeMetadata(meta))
	assert.Nil(t, err)

	dataKey := append([]byte(DataPrefix), key...)
	err = db.Put(dataKey, []byte("test-value"))
	assert.Nil(t, err)

	// Test getMetadata
	retrievedMeta, err := h.getMetadata(key)
	assert.Nil(t, err)
	assert.NotNil(t, retrievedMeta)
	assert.Equal(t, TypeString, retrievedMeta.Type)
}

func TestMatchPattern(t *testing.T) {
	testCases := []struct {
		pattern  string
		key      string
		expected bool
	}{
		{"*", "anykey", true},
		{"*", "", true},
		{"test*", "test123", true},
		{"test*", "test", true},
		{"test*", "tes", false},
		{"*test", "mytest", true},
		{"*test", "test", true},
		{"*test", "testing", false},
		{"exact", "exact", true},
		{"exact", "notexact", false},
	}

	for _, tc := range testCases {
		result := matchPattern(tc.pattern, tc.key)
		assert.Equal(t, tc.expected, result, "pattern=%s, key=%s", tc.pattern, tc.key)
	}
}

func TestWrongTypeError(t *testing.T) {
	db, cleanup := getTestDB(t)
	defer cleanup()

	key := []byte("test-key")
	metaKey := MetaKey(key)

	// Create a String type key
	meta := &Metadata{
		Type:    TypeString,
		Expire:  0,
		Version: uint64(time.Now().UnixNano()),
		Size:    10,
	}

	err := db.Put(metaKey, EncodeMetadata(meta))
	assert.Nil(t, err)

	// Try to get with Hash handler
	hashHandler := NewHashHandler(db)
	retrievedMeta, err := hashHandler.getMetadata(key, TypeHash)
	assert.Equal(t, ErrWrongType, err)
	assert.Nil(t, retrievedMeta)
}

func TestExpiredKey(t *testing.T) {
	db, cleanup := getTestDB(t)
	defer cleanup()

	key := []byte("test-key")
	metaKey := MetaKey(key)

	// Create an expired key
	meta := &Metadata{
		Type:    TypeString,
		Expire:  time.Now().UnixMilli() - 1000, // Expired
		Version: uint64(time.Now().UnixNano()),
		Size:    10,
	}

	err := db.Put(metaKey, EncodeMetadata(meta))
	assert.Nil(t, err)

	// Should return nil on get
	h := NewStringsHandler(db)
	retrievedMeta, err := h.getMetadata(key, TypeString)
	assert.Nil(t, err)
	assert.Nil(t, retrievedMeta)
}

