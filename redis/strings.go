package redis

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/aixiasang/bitcask"
	"github.com/tidwall/redcon"
)

// StringsHandler is the String type command handler
type StringsHandler struct {
	db *bitcask.DB
}

// NewStringsHandler creates a String handler
func NewStringsHandler(db *bitcask.DB) *StringsHandler {
	return &StringsHandler{db: db}
}

// getMetadata gets the metadata of a key
func (h *StringsHandler) getMetadata(key []byte, expectedType byte) (*Metadata, error) {
	metaKey := MetaKey(key)
	metaValue, err := h.db.Get(metaKey)
	if err != nil {
		if err == bitcask.ErrKeyNotFound {
			return nil, nil
		}
		return nil, err
	}

	meta := DecodeMetadata(metaValue)
	if meta == nil {
		return nil, nil
	}

	// Check if expired
	if meta.IsExpired() {
		_ = h.db.Delete(metaKey)
		return nil, nil
	}

	// Check type
	if meta.Type != expectedType {
		return nil, ErrWrongType
	}

	return meta, nil
}

// Set handles SET command
func (h *StringsHandler) Set(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'set' command")
		return
	}

	key := cmd.Args[1]
	value := cmd.Args[2]
	var expire int64 = 0
	var nx, xx bool

	// Parse optional arguments
	for i := 3; i < len(cmd.Args); i++ {
		arg := strings.ToUpper(string(cmd.Args[i]))
		switch arg {
		case "EX": // seconds
			if i+1 >= len(cmd.Args) {
				conn.WriteError("ERR syntax error")
				return
			}
			seconds, err := strconv.ParseInt(string(cmd.Args[i+1]), 10, 64)
			if err != nil || seconds <= 0 {
				conn.WriteError("ERR invalid expire time in 'set' command")
				return
			}
			expire = time.Now().UnixMilli() + seconds*1000
			i++
		case "PX": // milliseconds
			if i+1 >= len(cmd.Args) {
				conn.WriteError("ERR syntax error")
				return
			}
			ms, err := strconv.ParseInt(string(cmd.Args[i+1]), 10, 64)
			if err != nil || ms <= 0 {
				conn.WriteError("ERR invalid expire time in 'set' command")
				return
			}
			expire = time.Now().UnixMilli() + ms
			i++
		case "NX":
			nx = true
		case "XX":
			xx = true
		}
	}

	// NX and XX are mutually exclusive
	if nx && xx {
		conn.WriteError("ERR syntax error")
		return
	}

	metaKey := MetaKey(key)

	// Check NX/XX conditions
	if nx || xx {
		existing, _ := h.db.Get(metaKey)
		if nx && existing != nil {
			conn.WriteNull()
			return
		}
		if xx && existing == nil {
			conn.WriteNull()
			return
		}
	}

	// Create metadata
	meta := &Metadata{
		Type:    TypeString,
		Expire:  expire,
		Version: uint64(time.Now().UnixNano()),
		Size:    uint64(len(value)),
	}

	// Use WriteBatch to ensure atomicity
	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)
	_ = wb.Put(metaKey, EncodeMetadata(meta))
	dataKey := append([]byte(DataPrefix), key...)
	_ = wb.Put(dataKey, value)
	if err := wb.Commit(); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteString("OK")
}

// Get handles GET command
func (h *StringsHandler) Get(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'get' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key, TypeString)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteNull()
		return
	}

	dataKey := append([]byte(DataPrefix), key...)
	value, err := h.db.Get(dataKey)
	if err != nil {
		conn.WriteNull()
		return
	}

	conn.WriteBulk(value)
}

// SetNX handles SETNX command
func (h *StringsHandler) SetNX(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'setnx' command")
		return
	}

	key := cmd.Args[1]
	value := cmd.Args[2]
	metaKey := MetaKey(key)

	// Check if key exists
	existing, _ := h.db.Get(metaKey)
	if existing != nil {
		meta := DecodeMetadata(existing)
		if meta != nil && !meta.IsExpired() {
			conn.WriteInt(0)
			return
		}
	}

	// Create metadata
	meta := &Metadata{
		Type:    TypeString,
		Expire:  0,
		Version: uint64(time.Now().UnixNano()),
		Size:    uint64(len(value)),
	}

	// Use WriteBatch to ensure atomicity
	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)
	_ = wb.Put(metaKey, EncodeMetadata(meta))
	dataKey := append([]byte(DataPrefix), key...)
	_ = wb.Put(dataKey, value)
	if err := wb.Commit(); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt(1)
}

// SetEX handles SETEX command
func (h *StringsHandler) SetEX(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for 'setex' command")
		return
	}

	key := cmd.Args[1]
	seconds, err := strconv.ParseInt(string(cmd.Args[2]), 10, 64)
	if err != nil || seconds <= 0 {
		conn.WriteError("ERR invalid expire time in 'setex' command")
		return
	}
	value := cmd.Args[3]

	metaKey := MetaKey(key)
	meta := &Metadata{
		Type:    TypeString,
		Expire:  time.Now().UnixMilli() + seconds*1000,
		Version: uint64(time.Now().UnixNano()),
		Size:    uint64(len(value)),
	}

	// Use WriteBatch to ensure atomicity
	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)
	_ = wb.Put(metaKey, EncodeMetadata(meta))
	dataKey := append([]byte(DataPrefix), key...)
	_ = wb.Put(dataKey, value)
	if err := wb.Commit(); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteString("OK")
}

// MSet handles MSET command
// Uses WriteBatch to ensure atomicity of all key/value pairs
func (h *StringsHandler) MSet(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 3 || len(cmd.Args)%2 != 1 {
		conn.WriteError("ERR wrong number of arguments for 'mset' command")
		return
	}

	// Use WriteBatch to ensure atomicity
	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)

	for i := 1; i < len(cmd.Args); i += 2 {
		key := cmd.Args[i]
		value := cmd.Args[i+1]

		metaKey := MetaKey(key)
		meta := &Metadata{
			Type:    TypeString,
			Expire:  0,
			Version: uint64(time.Now().UnixNano()),
			Size:    uint64(len(value)),
		}

		_ = wb.Put(metaKey, EncodeMetadata(meta))
		dataKey := append([]byte(DataPrefix), key...)
		_ = wb.Put(dataKey, value)
	}

	if err := wb.Commit(); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteString("OK")
}

// MGet handles MGET command
func (h *StringsHandler) MGet(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'mget' command")
		return
	}

	conn.WriteArray(len(cmd.Args) - 1)
	for i := 1; i < len(cmd.Args); i++ {
		key := cmd.Args[i]
		meta, err := h.getMetadata(key, TypeString)
		if err != nil || meta == nil {
			conn.WriteNull()
			continue
		}

		dataKey := append([]byte(DataPrefix), key...)
		value, err := h.db.Get(dataKey)
		if err != nil {
			conn.WriteNull()
			continue
		}
		conn.WriteBulk(value)
	}
}

// Incr handles INCR command
func (h *StringsHandler) Incr(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'incr' command")
		return
	}
	h.incrBy(conn, cmd.Args[1], 1)
}

// IncrBy handles INCRBY command
func (h *StringsHandler) IncrBy(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'incrby' command")
		return
	}
	increment, err := strconv.ParseInt(string(cmd.Args[2]), 10, 64)
	if err != nil {
		conn.WriteError(ErrNotInteger.Error())
		return
	}
	h.incrBy(conn, cmd.Args[1], increment)
}

// ErrOverflow is the integer overflow error
var ErrOverflow = errors.New("ERR increment or decrement would overflow")

// incrBy is the internal increment operation
func (h *StringsHandler) incrBy(conn redcon.Conn, key []byte, increment int64) {
	var value int64 = 0

	meta, err := h.getMetadata(key, TypeString)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	if meta != nil {
		dataKey := append([]byte(DataPrefix), key...)
		existing, err := h.db.Get(dataKey)
		if err == nil && len(existing) > 0 {
			value, err = strconv.ParseInt(string(existing), 10, 64)
			if err != nil {
				conn.WriteError(ErrNotInteger.Error())
				return
			}
		}
	}

	// Check overflow
	if (increment > 0 && value > math.MaxInt64-increment) ||
		(increment < 0 && value < math.MinInt64-increment) {
		conn.WriteError(ErrOverflow.Error())
		return
	}

	value += increment
	newValue := []byte(strconv.FormatInt(value, 10))

	metaKey := MetaKey(key)
	newMeta := &Metadata{
		Type:    TypeString,
		Expire:  0,
		Version: uint64(time.Now().UnixNano()),
		Size:    uint64(len(newValue)),
	}
	if meta != nil {
		newMeta.Expire = meta.Expire
	}

	if err := h.db.Put(metaKey, EncodeMetadata(newMeta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	dataKey := append([]byte(DataPrefix), key...)
	if err := h.db.Put(dataKey, newValue); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt64(value)
}

// IncrByFloat handles INCRBYFLOAT command
func (h *StringsHandler) IncrByFloat(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'incrbyfloat' command")
		return
	}

	key := cmd.Args[1]
	increment, err := strconv.ParseFloat(string(cmd.Args[2]), 64)
	if err != nil {
		conn.WriteError(ErrNotFloat.Error())
		return
	}

	var value float64 = 0

	meta, mErr := h.getMetadata(key, TypeString)
	if mErr != nil {
		conn.WriteError(mErr.Error())
		return
	}

	if meta != nil {
		dataKey := append([]byte(DataPrefix), key...)
		existing, err := h.db.Get(dataKey)
		if err == nil && len(existing) > 0 {
			value, err = strconv.ParseFloat(string(existing), 64)
			if err != nil {
				conn.WriteError(ErrNotFloat.Error())
				return
			}
		}
	}

	value += increment
	newValue := []byte(strconv.FormatFloat(value, 'f', -1, 64))

	metaKey := MetaKey(key)
	newMeta := &Metadata{
		Type:    TypeString,
		Expire:  0,
		Version: uint64(time.Now().UnixNano()),
		Size:    uint64(len(newValue)),
	}
	if meta != nil {
		newMeta.Expire = meta.Expire
	}

	if err := h.db.Put(metaKey, EncodeMetadata(newMeta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	dataKey := append([]byte(DataPrefix), key...)
	if err := h.db.Put(dataKey, newValue); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteBulk(newValue)
}

// Decr handles DECR command
func (h *StringsHandler) Decr(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'decr' command")
		return
	}
	h.incrBy(conn, cmd.Args[1], -1)
}

// DecrBy handles DECRBY command
func (h *StringsHandler) DecrBy(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'decrby' command")
		return
	}
	decrement, err := strconv.ParseInt(string(cmd.Args[2]), 10, 64)
	if err != nil {
		conn.WriteError(ErrNotInteger.Error())
		return
	}
	h.incrBy(conn, cmd.Args[1], -decrement)
}

// Append handles APPEND command
func (h *StringsHandler) Append(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'append' command")
		return
	}

	key := cmd.Args[1]
	appendValue := cmd.Args[2]

	var existingValue []byte
	meta, err := h.getMetadata(key, TypeString)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	if meta != nil {
		dataKey := append([]byte(DataPrefix), key...)
		existingValue, _ = h.db.Get(dataKey)
	}

	newValue := append(existingValue, appendValue...)

	metaKey := MetaKey(key)
	newMeta := &Metadata{
		Type:    TypeString,
		Expire:  0,
		Version: uint64(time.Now().UnixNano()),
		Size:    uint64(len(newValue)),
	}
	if meta != nil {
		newMeta.Expire = meta.Expire
	}

	if err := h.db.Put(metaKey, EncodeMetadata(newMeta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	dataKey := append([]byte(DataPrefix), key...)
	if err := h.db.Put(dataKey, newValue); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt(len(newValue))
}

// StrLen handles STRLEN command
func (h *StringsHandler) StrLen(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'strlen' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key, TypeString)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteInt(0)
		return
	}

	conn.WriteInt64(int64(meta.Size))
}

// GetRange handles GETRANGE command
func (h *StringsHandler) GetRange(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for 'getrange' command")
		return
	}

	key := cmd.Args[1]
	start, err1 := strconv.ParseInt(string(cmd.Args[2]), 10, 64)
	end, err2 := strconv.ParseInt(string(cmd.Args[3]), 10, 64)
	if err1 != nil || err2 != nil {
		conn.WriteError(ErrNotInteger.Error())
		return
	}

	meta, err := h.getMetadata(key, TypeString)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteBulkString("")
		return
	}

	dataKey := append([]byte(DataPrefix), key...)
	value, err := h.db.Get(dataKey)
	if err != nil {
		conn.WriteBulkString("")
		return
	}

	length := int64(len(value))

	// Handle negative index
	if start < 0 {
		start = length + start
	}
	if end < 0 {
		end = length + end
	}

	// Boundary check
	if start < 0 {
		start = 0
	}
	if end >= length {
		end = length - 1
	}
	if start > end || start >= length {
		conn.WriteBulkString("")
		return
	}

	conn.WriteBulk(value[start : end+1])
}

// SetRange handles SETRANGE command
func (h *StringsHandler) SetRange(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for 'setrange' command")
		return
	}

	key := cmd.Args[1]
	offset, err := strconv.ParseInt(string(cmd.Args[2]), 10, 64)
	if err != nil || offset < 0 {
		conn.WriteError(ErrNotInteger.Error())
		return
	}
	setValue := cmd.Args[3]

	var value []byte
	meta, mErr := h.getMetadata(key, TypeString)
	if mErr != nil {
		conn.WriteError(mErr.Error())
		return
	}

	if meta != nil {
		dataKey := append([]byte(DataPrefix), key...)
		value, _ = h.db.Get(dataKey)
	}

	// Extend value if needed
	needed := int(offset) + len(setValue)
	if needed > len(value) {
		newValue := make([]byte, needed)
		copy(newValue, value)
		value = newValue
	}

	copy(value[offset:], setValue)

	metaKey := MetaKey(key)
	newMeta := &Metadata{
		Type:    TypeString,
		Expire:  0,
		Version: uint64(time.Now().UnixNano()),
		Size:    uint64(len(value)),
	}
	if meta != nil {
		newMeta.Expire = meta.Expire
	}

	if err := h.db.Put(metaKey, EncodeMetadata(newMeta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	dataKey := append([]byte(DataPrefix), key...)
	if err := h.db.Put(dataKey, value); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt(len(value))
}
