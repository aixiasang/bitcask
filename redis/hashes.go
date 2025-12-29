package redis

import (
	"strconv"
	"time"

	"github.com/aixiasang/bitcask"
	"github.com/tidwall/redcon"
)

// HashHandler is the Hash type command handler
type HashHandler struct {
	db *bitcask.DB
}

// NewHashHandler creates a Hash handler
func NewHashHandler(db *bitcask.DB) *HashHandler {
	return &HashHandler{db: db}
}

// getMetadata gets the metadata of a key
func (h *HashHandler) getMetadata(key []byte, expectedType byte) (*Metadata, error) {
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

	if meta.IsExpired() {
		_ = h.db.Delete(metaKey)
		return nil, nil
	}

	if meta.Type != expectedType {
		return nil, ErrWrongType
	}

	return meta, nil
}

// HSet handles HSET command
func (h *HashHandler) HSet(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 4 || len(cmd.Args)%2 != 0 {
		conn.WriteError("ERR wrong number of arguments for 'hset' command")
		return
	}

	key := cmd.Args[1]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeHash,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
		}
	}

	var added int64
	for i := 2; i < len(cmd.Args); i += 2 {
		field := cmd.Args[i]
		value := cmd.Args[i+1]

		hk := &HashInternalKey{
			Key:     key,
			Version: meta.Version,
			Field:   field,
		}
		internalKey := hk.Encode()

		// Check if field already exists
		_, err := h.db.Get(internalKey)
		if err == bitcask.ErrKeyNotFound {
			added++
			meta.Size++
		}

		if err := h.db.Put(internalKey, value); err != nil {
			conn.WriteError("ERR " + err.Error())
			return
		}
	}

	// Update metadata
	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt64(added)
}

// HGet handles HGET command
func (h *HashHandler) HGet(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'hget' command")
		return
	}

	key := cmd.Args[1]
	field := cmd.Args[2]

	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteNull()
		return
	}

	hk := &HashInternalKey{
		Key:     key,
		Version: meta.Version,
		Field:   field,
	}

	value, err := h.db.Get(hk.Encode())
	if err != nil {
		conn.WriteNull()
		return
	}

	conn.WriteBulk(value)
}

// HDel handles HDEL command
func (h *HashHandler) HDel(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'hdel' command")
		return
	}

	key := cmd.Args[1]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteInt(0)
		return
	}

	var deleted int64
	for i := 2; i < len(cmd.Args); i++ {
		field := cmd.Args[i]
		hk := &HashInternalKey{
			Key:     key,
			Version: meta.Version,
			Field:   field,
		}
		internalKey := hk.Encode()

		_, err := h.db.Get(internalKey)
		if err == nil {
			if err := h.db.Delete(internalKey); err == nil {
				deleted++
				meta.Size--
			}
		}
	}

	// Update metadata
	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt64(deleted)
}

// HExists handles HEXISTS command
func (h *HashHandler) HExists(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'hexists' command")
		return
	}

	key := cmd.Args[1]
	field := cmd.Args[2]

	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteInt(0)
		return
	}

	hk := &HashInternalKey{
		Key:     key,
		Version: meta.Version,
		Field:   field,
	}

	_, err = h.db.Get(hk.Encode())
	if err != nil {
		conn.WriteInt(0)
		return
	}
	conn.WriteInt(1)
}

// HGetAll handles HGETALL command
// Uses Iterator for efficient prefix scanning
func (h *HashHandler) HGetAll(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'hgetall' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteArray(0)
		return
	}

	// Use Iterator for prefix scanning
	prefix := (&HashInternalKey{Key: key, Version: meta.Version, Field: []byte{}}).Encode()
	iter := h.db.NewIterator(bitcask.IteratorOptions{Prefix: prefix})
	defer iter.Close()

	var results [][]byte
	for iter.Rewind(); iter.Valid(); iter.Next() {
		k := iter.Key()
		// Extract field
		field := k[len(prefix):]
		value, err := iter.Value()
		if err == nil {
			results = append(results, field, value)
		}
	}

	conn.WriteArray(len(results))
	for _, v := range results {
		conn.WriteBulk(v)
	}
}

// HKeys handles HKEYS command
// Uses Iterator for efficient prefix scanning
func (h *HashHandler) HKeys(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'hkeys' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteArray(0)
		return
	}

	prefix := (&HashInternalKey{Key: key, Version: meta.Version, Field: []byte{}}).Encode()
	iter := h.db.NewIterator(bitcask.IteratorOptions{Prefix: prefix})
	defer iter.Close()

	var fields [][]byte
	for iter.Rewind(); iter.Valid(); iter.Next() {
		k := iter.Key()
		field := k[len(prefix):]
		fields = append(fields, field)
	}

	conn.WriteArray(len(fields))
	for _, f := range fields {
		conn.WriteBulk(f)
	}
}

// HVals handles HVALS command
// Uses Iterator for efficient prefix scanning
func (h *HashHandler) HVals(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'hvals' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteArray(0)
		return
	}

	prefix := (&HashInternalKey{Key: key, Version: meta.Version, Field: []byte{}}).Encode()
	iter := h.db.NewIterator(bitcask.IteratorOptions{Prefix: prefix})
	defer iter.Close()

	var values [][]byte
	for iter.Rewind(); iter.Valid(); iter.Next() {
		value, err := iter.Value()
		if err == nil {
			values = append(values, value)
		}
	}

	conn.WriteArray(len(values))
	for _, v := range values {
		conn.WriteBulk(v)
	}
}

// HLen handles HLEN command
func (h *HashHandler) HLen(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'hlen' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key, TypeHash)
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

// HMSet handles HMSET command
func (h *HashHandler) HMSet(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 4 || len(cmd.Args)%2 != 0 {
		conn.WriteError("ERR wrong number of arguments for 'hmset' command")
		return
	}

	key := cmd.Args[1]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeHash,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
		}
	}

	for i := 2; i < len(cmd.Args); i += 2 {
		field := cmd.Args[i]
		value := cmd.Args[i+1]

		hk := &HashInternalKey{
			Key:     key,
			Version: meta.Version,
			Field:   field,
		}
		internalKey := hk.Encode()

		_, err := h.db.Get(internalKey)
		if err == bitcask.ErrKeyNotFound {
			meta.Size++
		}

		if err := h.db.Put(internalKey, value); err != nil {
			conn.WriteError("ERR " + err.Error())
			return
		}
	}

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteString("OK")
}

// HMGet handles HMGET command
func (h *HashHandler) HMGet(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'hmget' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	conn.WriteArray(len(cmd.Args) - 2)
	for i := 2; i < len(cmd.Args); i++ {
		if meta == nil {
			conn.WriteNull()
			continue
		}

		field := cmd.Args[i]
		hk := &HashInternalKey{
			Key:     key,
			Version: meta.Version,
			Field:   field,
		}

		value, err := h.db.Get(hk.Encode())
		if err != nil {
			conn.WriteNull()
		} else {
			conn.WriteBulk(value)
		}
	}
}

// HIncrBy handles HINCRBY command
func (h *HashHandler) HIncrBy(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for 'hincrby' command")
		return
	}

	key := cmd.Args[1]
	field := cmd.Args[2]
	increment, err := strconv.ParseInt(string(cmd.Args[3]), 10, 64)
	if err != nil {
		conn.WriteError(ErrNotInteger.Error())
		return
	}

	metaKey := MetaKey(key)
	meta, mErr := h.getMetadata(key, TypeHash)
	if mErr != nil {
		conn.WriteError(mErr.Error())
		return
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeHash,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
		}
	}

	hk := &HashInternalKey{
		Key:     key,
		Version: meta.Version,
		Field:   field,
	}
	internalKey := hk.Encode()

	var value int64 = 0
	existing, err := h.db.Get(internalKey)
	if err == bitcask.ErrKeyNotFound {
		meta.Size++
	} else if err == nil {
		value, err = strconv.ParseInt(string(existing), 10, 64)
		if err != nil {
			conn.WriteError(ErrNotInteger.Error())
			return
		}
	}

	value += increment
	newValue := []byte(strconv.FormatInt(value, 10))

	if err := h.db.Put(internalKey, newValue); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt64(value)
}

// HIncrByFloat handles HINCRBYFLOAT command
func (h *HashHandler) HIncrByFloat(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for 'hincrbyfloat' command")
		return
	}

	key := cmd.Args[1]
	field := cmd.Args[2]
	increment, err := strconv.ParseFloat(string(cmd.Args[3]), 64)
	if err != nil {
		conn.WriteError(ErrNotFloat.Error())
		return
	}

	metaKey := MetaKey(key)
	meta, mErr := h.getMetadata(key, TypeHash)
	if mErr != nil {
		conn.WriteError(mErr.Error())
		return
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeHash,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
		}
	}

	hk := &HashInternalKey{
		Key:     key,
		Version: meta.Version,
		Field:   field,
	}
	internalKey := hk.Encode()

	var value float64 = 0
	existing, err := h.db.Get(internalKey)
	if err == bitcask.ErrKeyNotFound {
		meta.Size++
	} else if err == nil {
		value, err = strconv.ParseFloat(string(existing), 64)
		if err != nil {
			conn.WriteError(ErrNotFloat.Error())
			return
		}
	}

	value += increment
	newValue := []byte(strconv.FormatFloat(value, 'f', -1, 64))

	if err := h.db.Put(internalKey, newValue); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteBulk(newValue)
}

// HSetNX handles HSETNX command
func (h *HashHandler) HSetNX(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for 'hsetnx' command")
		return
	}

	key := cmd.Args[1]
	field := cmd.Args[2]
	value := cmd.Args[3]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeHash,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
		}
	}

	hk := &HashInternalKey{
		Key:     key,
		Version: meta.Version,
		Field:   field,
	}
	internalKey := hk.Encode()

	// Check if already exists
	_, err = h.db.Get(internalKey)
	if err == nil {
		conn.WriteInt(0)
		return
	}

	meta.Size++
	if err := h.db.Put(internalKey, value); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt(1)
}
