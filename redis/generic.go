package redis

import (
	"bytes"
	"strconv"
	"time"

	"github.com/aixiasang/bitcask"
	"github.com/tidwall/redcon"
)

// GenericHandler is the generic command handler
type GenericHandler struct {
	db *bitcask.DB
}

// NewGenericHandler creates a generic handler
func NewGenericHandler(db *bitcask.DB) *GenericHandler {
	return &GenericHandler{db: db}
}

// getMetadata gets the metadata of a key
func (h *GenericHandler) getMetadata(key []byte) (*Metadata, error) {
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

	return meta, nil
}

// Del handles DEL command
// Properly cleans up actual data of complex types to avoid data leakage
func (h *GenericHandler) Del(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'del' command")
		return
	}

	var deleted int64
	for i := 1; i < len(cmd.Args); i++ {
		key := cmd.Args[i]
		metaKey := MetaKey(key)

		meta, err := h.getMetadata(key)
		if err != nil || meta == nil {
			continue
		}

		// Delete actual data by type
		h.DeleteDataByType(key, meta)

		// Delete metadata
		if err := h.db.Delete(metaKey); err != nil {
			continue
		}

		deleted++
	}

	conn.WriteInt64(deleted)
}

// DeleteDataByType deletes actual data by type
func (h *GenericHandler) DeleteDataByType(key []byte, meta *Metadata) {
	switch meta.Type {
	case TypeString:
		dataKey := append([]byte(DataPrefix), key...)
		_ = h.db.Delete(dataKey)

	case TypeHash:
		// Delete all Hash fields
		prefix := (&HashInternalKey{Key: key, Version: meta.Version, Field: []byte{}}).Encode()
		h.deleteByPrefix(prefix)

	case TypeSet:
		// Delete all Set members
		prefix := (&SetInternalKey{Key: key, Version: meta.Version, Member: []byte{}}).Encode()
		h.deleteByPrefix(prefix)

	case TypeList:
		// Delete all List elements
		for i := meta.Head; i < meta.Tail; i++ {
			lk := &ListInternalKey{
				Key:     key,
				Version: meta.Version,
				Index:   i,
			}
			_ = h.db.Delete(lk.Encode())
		}

	case TypeZSet:
		// Delete ZSet member->score and score->member indexes
		memberPrefix := (&ZSetInternalKey{Key: key, Version: meta.Version, Member: []byte{}}).Encode()
		h.deleteByPrefix(memberPrefix)
		// Score index uses different prefix, also needs to be deleted
		scorePrefix := (&ZSetScoreKey{Key: key, Version: meta.Version, Score: 0, Member: []byte{}}).Encode()
		// Truncate to prefix before score part
		if len(scorePrefix) > 11 {
		scorePrefix = scorePrefix[:len(scorePrefix)-9] // Remove score(8)+separator(1)
		}
		h.deleteByPrefix(scorePrefix)
	}
}

// deleteByPrefix deletes all keys matching the prefix
func (h *GenericHandler) deleteByPrefix(prefix []byte) {
	items := h.db.ListKeys()
	for _, k := range items {
		if bytes.HasPrefix(k, prefix) {
			_ = h.db.Delete(k)
		}
	}
}

// Exists handles EXISTS command
func (h *GenericHandler) Exists(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'exists' command")
		return
	}

	var count int64
	for i := 1; i < len(cmd.Args); i++ {
		key := cmd.Args[i]
		meta, err := h.getMetadata(key)
		if err == nil && meta != nil {
			count++
		}
	}

	conn.WriteInt64(count)
}

// Keys handles KEYS command
func (h *GenericHandler) Keys(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'keys' command")
		return
	}

	pattern := string(cmd.Args[1])
	items := h.db.ListKeys()

	var keys [][]byte
	for _, k := range items {
		// Only process metadata keys
		if !bytes.HasPrefix(k, []byte(MetaPrefix)) {
			continue
		}

		// Extract actual key
		actualKey := k[len(MetaPrefix):]

		// Check if key is expired
		meta, err := h.getMetadata(actualKey)
		if err != nil || meta == nil {
			continue
		}

		// Simple pattern matching (only supports *)
		if pattern == "*" || matchPattern(pattern, string(actualKey)) {
			keys = append(keys, actualKey)
		}
	}

	conn.WriteArray(len(keys))
	for _, k := range keys {
		conn.WriteBulk(k)
	}
}

// Type handles TYPE command
func (h *GenericHandler) Type(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'type' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteString("none")
		return
	}

	var typeName string
	switch meta.Type {
	case TypeString:
		typeName = "string"
	case TypeList:
		typeName = "list"
	case TypeHash:
		typeName = "hash"
	case TypeSet:
		typeName = "set"
	case TypeZSet:
		typeName = "zset"
	default:
		typeName = "unknown"
	}

	conn.WriteString(typeName)
}

// TTL handles TTL/PTTL command
func (h *GenericHandler) TTL(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'ttl' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteInt(-2) // key does not exist
		return
	}

	if meta.Expire == 0 {
		conn.WriteInt(-1) // no expiration
		return
	}

	// Calculate remaining time
	remaining := meta.Expire - time.Now().UnixMilli()
	if remaining <= 0 {
		conn.WriteInt(-2)
		return
	}

	// TTL returns seconds, PTTL returns milliseconds
	cmdName := string(cmd.Args[0])
	if cmdName == "PTTL" || cmdName == "pttl" {
		conn.WriteInt64(remaining)
	} else {
		conn.WriteInt64(remaining / 1000)
	}
}

// Expire handles EXPIRE/PEXPIRE command
func (h *GenericHandler) Expire(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'expire' command")
		return
	}

	key := cmd.Args[1]
	ttl, err := strconv.ParseInt(string(cmd.Args[2]), 10, 64)
	if err != nil {
		conn.WriteError(ErrNotInteger.Error())
		return
	}

	metaKey := MetaKey(key)
	meta, mErr := h.getMetadata(key)
	if mErr != nil {
		conn.WriteError(mErr.Error())
		return
	}
	if meta == nil {
		conn.WriteInt(0)
		return
	}

	// EXPIRE uses seconds, PEXPIRE uses milliseconds
	cmdName := string(cmd.Args[0])
	if cmdName == "PEXPIRE" || cmdName == "pexpire" {
		meta.Expire = time.Now().UnixMilli() + ttl
	} else {
		meta.Expire = time.Now().UnixMilli() + ttl*1000
	}

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt(1)
}

// Persist handles PERSIST command
func (h *GenericHandler) Persist(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'persist' command")
		return
	}

	key := cmd.Args[1]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteInt(0)
		return
	}

	if meta.Expire == 0 {
		conn.WriteInt(0)
		return
	}

	meta.Expire = 0
	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt(1)
}

// Rename handles RENAME command
// Note: For complex types (Hash/List/Set/ZSet), RENAME keeps the same version
// so that original data can still be accessed
func (h *GenericHandler) Rename(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'rename' command")
		return
	}

	oldKey := cmd.Args[1]
	newKey := cmd.Args[2]

	// Return directly if same key
	if bytes.Equal(oldKey, newKey) {
		conn.WriteString("OK")
		return
	}

	oldMetaKey := MetaKey(oldKey)
	newMetaKey := MetaKey(newKey)

	// Get old key metadata
	oldMeta, err := h.getMetadata(oldKey)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if oldMeta == nil {
		conn.WriteError(ErrKeyNotExist.Error())
		return
	}

	// For String type, need to copy data and update version
	if oldMeta.Type == TypeString {
		oldDataKey := append([]byte(DataPrefix), oldKey...)
		value, err := h.db.Get(oldDataKey)
		if err != nil {
			conn.WriteError("ERR " + err.Error())
			return
		}

		newDataKey := append([]byte(DataPrefix), newKey...)
		if err := h.db.Put(newDataKey, value); err != nil {
			conn.WriteError("ERR " + err.Error())
			return
		}

		// Delete old data
		_ = h.db.Delete(oldDataKey)

		// String type can use new version
		newMeta := &Metadata{
			Type:    oldMeta.Type,
			Expire:  oldMeta.Expire,
			Version: uint64(time.Now().UnixNano()),
			Size:    oldMeta.Size,
		}
		if err := h.db.Put(newMetaKey, EncodeMetadata(newMeta)); err != nil {
			conn.WriteError("ERR " + err.Error())
			return
		}
	} else {
		// Complex types (Hash/List/Set/ZSet) keep the same version
		// Since data is indexed by version, keeping version allows access to original data
		// Note: This means old key and new key share data; after old key is deleted, data is accessed by new key
		newMeta := &Metadata{
			Type:    oldMeta.Type,
			Expire:  oldMeta.Expire,
		Version: oldMeta.Version, // Keep same version!
			Size:    oldMeta.Size,
			Head:    oldMeta.Head,
			Tail:    oldMeta.Tail,
		}
		if err := h.db.Put(newMetaKey, EncodeMetadata(newMeta)); err != nil {
			conn.WriteError("ERR " + err.Error())
			return
		}
	}

	// Delete old metadata
	_ = h.db.Delete(oldMetaKey)

	conn.WriteString("OK")
}

// matchPattern performs simple pattern matching
func matchPattern(pattern, key string) bool {
	if pattern == "*" {
		return true
	}

	// Simple implementation: only supports prefix * and suffix *
	if len(pattern) == 0 {
		return len(key) == 0
	}

	if pattern[0] == '*' {
		return len(key) >= len(pattern)-1 && key[len(key)-(len(pattern)-1):] == pattern[1:]
	}

	if pattern[len(pattern)-1] == '*' {
		return len(key) >= len(pattern)-1 && key[:len(pattern)-1] == pattern[:len(pattern)-1]
	}

	return pattern == key
}
