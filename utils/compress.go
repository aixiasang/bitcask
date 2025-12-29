package utils

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"io"
	"sync"
)

// CompressType compression type
type CompressType uint8

const (
	// CompressNone no compression
	CompressNone CompressType = iota
	// CompressGzip Gzip compression
	CompressGzip
	// CompressSnappy Snappy compression (requires additional dependency)
	CompressSnappy
)

// Compressor compressor interface
type Compressor interface {
	// Compress compresses data
	Compress(data []byte) ([]byte, error)
	// Decompress decompresses data
	Decompress(data []byte) ([]byte, error)
	// Type returns compression type
	Type() CompressType
}

// NoneCompressor no compression
type NoneCompressor struct{}

func (c *NoneCompressor) Compress(data []byte) ([]byte, error) {
	return data, nil
}

func (c *NoneCompressor) Decompress(data []byte) ([]byte, error) {
	return data, nil
}

func (c *NoneCompressor) Type() CompressType {
	return CompressNone
}

// GzipCompressor Gzip compressor
type GzipCompressor struct {
	level int
	pool  sync.Pool
}

// NewGzipCompressor creates Gzip compressor
// level: compression level (1-9, gzip.BestSpeed to gzip.BestCompression)
func NewGzipCompressor(level int) *GzipCompressor {
	if level < gzip.BestSpeed || level > gzip.BestCompression {
		level = gzip.DefaultCompression
	}
	return &GzipCompressor{
		level: level,
		pool: sync.Pool{
			New: func() interface{} {
				return new(bytes.Buffer)
			},
		},
	}
}

func (c *GzipCompressor) Compress(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return data, nil
	}

	buf := c.pool.Get().(*bytes.Buffer)
	buf.Reset()
	defer c.pool.Put(buf)

	w, err := gzip.NewWriterLevel(buf, c.level)
	if err != nil {
		return nil, err
	}

	if _, err := w.Write(data); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}

	// Only use compressed data if smaller
	compressed := buf.Bytes()
	if len(compressed) >= len(data) {
		// No compression benefit, return original data with marker
		result := make([]byte, len(data)+1)
		result[0] = byte(CompressNone)
		copy(result[1:], data)
		return result, nil
	}

	result := make([]byte, len(compressed)+1)
	result[0] = byte(CompressGzip)
	copy(result[1:], compressed)
	return result, nil
}

func (c *GzipCompressor) Decompress(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return data, nil
	}

	// Check compression marker
	compressType := CompressType(data[0])
	data = data[1:]

	if compressType == CompressNone {
		return data, nil
	}

	r, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer r.Close()

	return io.ReadAll(r)
}

func (c *GzipCompressor) Type() CompressType {
	return CompressGzip
}

// SnappyCompressor Snappy compressor (pure Go implementation, no external dependency)
type SnappyCompressor struct{}

func NewSnappyCompressor() *SnappyCompressor {
	return &SnappyCompressor{}
}

func (c *SnappyCompressor) Compress(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return data, nil
	}

	// Use simple LZ77 variant compression
	compressed := snappyEncode(data)

	if len(compressed) >= len(data) {
		result := make([]byte, len(data)+1)
		result[0] = byte(CompressNone)
		copy(result[1:], data)
		return result, nil
	}

	result := make([]byte, len(compressed)+1)
	result[0] = byte(CompressSnappy)
	copy(result[1:], compressed)
	return result, nil
}

func (c *SnappyCompressor) Decompress(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return data, nil
	}

	compressType := CompressType(data[0])
	data = data[1:]

	if compressType == CompressNone {
		return data, nil
	}

	return snappyDecode(data)
}

func (c *SnappyCompressor) Type() CompressType {
	return CompressSnappy
}

// Simplified Snappy-style encoding (LZ77 variant)
func snappyEncode(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}

	var dst bytes.Buffer
	// Write original length
	lenBuf := make([]byte, 4)
	binary.LittleEndian.PutUint32(lenBuf, uint32(len(src)))
	dst.Write(lenBuf)

	// Simplified RLE + literal encoding
	i := 0
	for i < len(src) {
		// Find repeated sequence
		matchLen := 0
		matchOff := 0

		// Search for match in previous data
		windowStart := i - 4096
		if windowStart < 0 {
			windowStart = 0
		}

		for j := windowStart; j < i; j++ {
			k := 0
			for i+k < len(src) && k < 255 && src[j+k] == src[i+k] {
				k++
			}
			if k > matchLen && k >= 4 {
				matchLen = k
				matchOff = i - j
			}
		}

		if matchLen >= 4 {
			// Write match: [0xFF][offset 2B][length 1B]
			dst.WriteByte(0xFF)
			offBuf := make([]byte, 2)
			binary.LittleEndian.PutUint16(offBuf, uint16(matchOff))
			dst.Write(offBuf)
			dst.WriteByte(byte(matchLen))
			i += matchLen
		} else {
			// Write literal
			literalStart := i
			for i < len(src) && (i-literalStart) < 255 {
				// Check if there's a good match
				hasMatch := false
				windowStart := i - 4096
				if windowStart < 0 {
					windowStart = 0
				}
				for j := windowStart; j < i; j++ {
					k := 0
					for i+k < len(src) && k < 255 && src[j+k] == src[i+k] {
						k++
					}
					if k >= 4 {
						hasMatch = true
						break
					}
				}
				if hasMatch {
					break
				}
				i++
			}
			// Write literal: [length 1B][data...]
			literalLen := i - literalStart
			if literalLen > 0 {
				dst.WriteByte(byte(literalLen))
				dst.Write(src[literalStart:i])
			}
		}
	}

	return dst.Bytes()
}

func snappyDecode(src []byte) ([]byte, error) {
	if len(src) < 4 {
		return nil, ErrInvalidCompressedData
	}

	// Read original length
	origLen := binary.LittleEndian.Uint32(src[:4])
	src = src[4:]

	dst := make([]byte, 0, origLen)
	i := 0

	for i < len(src) {
		if src[i] == 0xFF {
			// Match
			if i+4 > len(src) {
				return nil, ErrInvalidCompressedData
			}
			offset := int(binary.LittleEndian.Uint16(src[i+1 : i+3]))
			length := int(src[i+3])
			i += 4

			start := len(dst) - offset
			if start < 0 || length <= 0 {
				return nil, ErrInvalidCompressedData
			}
			for j := 0; j < length; j++ {
				dst = append(dst, dst[start+j])
			}
		} else {
			// Literal
			length := int(src[i])
			i++
			if i+length > len(src) {
				return nil, ErrInvalidCompressedData
			}
			dst = append(dst, src[i:i+length]...)
			i += length
		}
	}

	return dst, nil
}

// ErrInvalidCompressedData invalid compressed data error
var ErrInvalidCompressedData = &CompressError{"invalid compressed data"}

// CompressError compression error
type CompressError struct {
	msg string
}

func (e *CompressError) Error() string {
	return e.msg
}

// NewCompressor creates compressor
func NewCompressor(t CompressType) Compressor {
	switch t {
	case CompressGzip:
		return NewGzipCompressor(gzip.DefaultCompression)
	case CompressSnappy:
		return NewSnappyCompressor()
	default:
		return &NoneCompressor{}
	}
}

// CompressRatio calculates compression ratio
func CompressRatio(original, compressed int) float64 {
	if original == 0 {
		return 0
	}
	return float64(compressed) / float64(original)
}
