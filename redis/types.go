package redis

import (
	"encoding/binary"
	"errors"
	"math"
	"time"
)

// Data type identifiers
const (
	TypeString byte = iota
	TypeList
	TypeHash
	TypeSet
	TypeZSet
)

// Key prefixes
const (
	// Metadata prefix
	MetaPrefix = "m:"
	// Data prefix
	DataPrefix = "d:"
)

// Error definitions
var (
	ErrWrongType     = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	ErrNotInteger    = errors.New("ERR value is not an integer or out of range")
	ErrNotFloat      = errors.New("ERR value is not a valid float")
	ErrIndexOutRange = errors.New("ERR index out of range")
	ErrSyntaxError   = errors.New("ERR syntax error")
	ErrKeyNotExist   = errors.New("ERR no such key")
)

// Metadata represents key metadata
type Metadata struct {
	Type     byte   // Data type
	Expire   int64  // Expiration timestamp (milliseconds), 0 means no expiration
	Version  uint64 // Version number, used to distinguish different instances of the same key
	Size     uint64 // Number of elements
	Head     uint64 // List head pointer
	Tail     uint64 // List tail pointer
}

// MetadataSize is the size of metadata
const MetadataSize = 1 + 8 + 8 + 8 + 8 + 8 // type + expire + version + size + head + tail

// EncodeMetadata encodes metadata
func EncodeMetadata(meta *Metadata) []byte {
	buf := make([]byte, MetadataSize)
	buf[0] = meta.Type
	binary.LittleEndian.PutUint64(buf[1:9], uint64(meta.Expire))
	binary.LittleEndian.PutUint64(buf[9:17], meta.Version)
	binary.LittleEndian.PutUint64(buf[17:25], meta.Size)
	binary.LittleEndian.PutUint64(buf[25:33], meta.Head)
	binary.LittleEndian.PutUint64(buf[33:41], meta.Tail)
	return buf
}

// DecodeMetadata decodes metadata
func DecodeMetadata(buf []byte) *Metadata {
	if len(buf) < MetadataSize {
		return nil
	}
	return &Metadata{
		Type:    buf[0],
		Expire:  int64(binary.LittleEndian.Uint64(buf[1:9])),
		Version: binary.LittleEndian.Uint64(buf[9:17]),
		Size:    binary.LittleEndian.Uint64(buf[17:25]),
		Head:    binary.LittleEndian.Uint64(buf[25:33]),
		Tail:    binary.LittleEndian.Uint64(buf[33:41]),
	}
}

// IsExpired checks if the key is expired
func (m *Metadata) IsExpired() bool {
	if m.Expire == 0 {
		return false
	}
	return time.Now().UnixMilli() > m.Expire
}

// HashInternalKey is the internal key for Hash data
// Format: d:<key>:<version>:<field>
type HashInternalKey struct {
	Key     []byte
	Version uint64
	Field   []byte
}

// Encode encodes HashInternalKey
func (hk *HashInternalKey) Encode() []byte {
	buf := make([]byte, len(DataPrefix)+len(hk.Key)+8+len(hk.Field)+2)
	var index int
	copy(buf[index:], DataPrefix)
	index += len(DataPrefix)
	copy(buf[index:], hk.Key)
	index += len(hk.Key)
	buf[index] = ':'
	index++
	binary.LittleEndian.PutUint64(buf[index:], hk.Version)
	index += 8
	buf[index] = ':'
	index++
	copy(buf[index:], hk.Field)
	return buf[:index+len(hk.Field)]
}

// SetInternalKey is the internal key for Set data
// Format: d:<key>:<version>:<member>
type SetInternalKey struct {
	Key     []byte
	Version uint64
	Member  []byte
}

// Encode encodes SetInternalKey
func (sk *SetInternalKey) Encode() []byte {
	buf := make([]byte, len(DataPrefix)+len(sk.Key)+8+len(sk.Member)+2)
	var index int
	copy(buf[index:], DataPrefix)
	index += len(DataPrefix)
	copy(buf[index:], sk.Key)
	index += len(sk.Key)
	buf[index] = ':'
	index++
	binary.LittleEndian.PutUint64(buf[index:], sk.Version)
	index += 8
	buf[index] = ':'
	index++
	copy(buf[index:], sk.Member)
	return buf[:index+len(sk.Member)]
}

// ListInternalKey is the internal key for List data
// Format: d:<key>:<version>:<index>
type ListInternalKey struct {
	Key     []byte
	Version uint64
	Index   uint64
}

// Encode encodes ListInternalKey
func (lk *ListInternalKey) Encode() []byte {
	buf := make([]byte, len(DataPrefix)+len(lk.Key)+8+8+2)
	var index int
	copy(buf[index:], DataPrefix)
	index += len(DataPrefix)
	copy(buf[index:], lk.Key)
	index += len(lk.Key)
	buf[index] = ':'
	index++
	binary.LittleEndian.PutUint64(buf[index:], lk.Version)
	index += 8
	buf[index] = ':'
	index++
	binary.LittleEndian.PutUint64(buf[index:], lk.Index)
	return buf[:index+8]
}

// ZSetInternalKey is the internal key for ZSet data (member -> score)
// Format: d:<key>:<version>:m:<member>
type ZSetInternalKey struct {
	Key     []byte
	Version uint64
	Member  []byte
}

// Encode encodes ZSetInternalKey
func (zk *ZSetInternalKey) Encode() []byte {
	buf := make([]byte, len(DataPrefix)+len(zk.Key)+8+len(zk.Member)+4)
	var index int
	copy(buf[index:], DataPrefix)
	index += len(DataPrefix)
	copy(buf[index:], zk.Key)
	index += len(zk.Key)
	buf[index] = ':'
	index++
	binary.LittleEndian.PutUint64(buf[index:], zk.Version)
	index += 8
	copy(buf[index:], ":m:")
	index += 3
	copy(buf[index:], zk.Member)
	return buf[:index+len(zk.Member)]
}

// ZSetScoreKey is the ZSet score index key (score -> member)
// Format: d:<key>:<version>:s:<score>:<member>
type ZSetScoreKey struct {
	Key     []byte
	Version uint64
	Score   float64
	Member  []byte
}

// Encode encodes ZSetScoreKey
func (zsk *ZSetScoreKey) Encode() []byte {
	scoreBits := math.Float64bits(zsk.Score)
	// Handle negative number sorting
	if zsk.Score >= 0 {
		scoreBits ^= 1 << 63
	} else {
		scoreBits = ^scoreBits
	}

	// Format: d:<key>:<version>:s:<score>:<member>
	// Length: len(DataPrefix) + len(key) + 1(:) + 8(version) + 3(:s:) + 8(score) + 1(:) + len(member)
	buf := make([]byte, len(DataPrefix)+len(zsk.Key)+1+8+3+8+1+len(zsk.Member))
	var index int
	copy(buf[index:], DataPrefix)
	index += len(DataPrefix)
	copy(buf[index:], zsk.Key)
	index += len(zsk.Key)
	buf[index] = ':'
	index++
	binary.LittleEndian.PutUint64(buf[index:], zsk.Version)
	index += 8
	copy(buf[index:], ":s:")
	index += 3
	binary.BigEndian.PutUint64(buf[index:], scoreBits) // BigEndian for correct ordering
	index += 8
	buf[index] = ':'
	index++
	copy(buf[index:], zsk.Member)
	return buf[:index+len(zsk.Member)]
}

// MetaKey generates metadata key
func MetaKey(key []byte) []byte {
	return append([]byte(MetaPrefix), key...)
}

// EncodeScore encodes score to bytes
func EncodeScore(score float64) []byte {
	buf := make([]byte, 8)
	binary.LittleEndian.PutUint64(buf, math.Float64bits(score))
	return buf
}

// DecodeScore decodes score
func DecodeScore(buf []byte) float64 {
	if len(buf) < 8 {
		return 0
	}
	return math.Float64frombits(binary.LittleEndian.Uint64(buf))
}

// InitialListIndex is the initial index value for List
const InitialListIndex = 1 << 32
