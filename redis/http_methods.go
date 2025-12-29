package redis

import (
	"bytes"
	"math"
	"strconv"
	"time"

	"github.com/aixiasang/bitcask"
)

// ==================== String Methods ====================

// GetValue gets string value
func (h *StringsHandler) GetValue(key []byte) ([]byte, error) {
	meta, err := h.getMetadata(key, TypeString)
	if err != nil {
		return nil, err
	}
	if meta == nil {
		return nil, bitcask.ErrKeyNotFound
	}

	dataKey := append([]byte(DataPrefix), key...)
	return h.db.Get(dataKey)
}

// SetValue sets string value
func (h *StringsHandler) SetValue(key, value []byte, ttl time.Duration) error {
	var expire int64 = 0
	if ttl > 0 {
		expire = time.Now().UnixMilli() + ttl.Milliseconds()
	}

	meta := &Metadata{
		Type:    TypeString,
		Expire:  expire,
		Version: uint64(time.Now().UnixNano()),
		Size:    uint64(len(value)),
	}

	metaKey := MetaKey(key)
	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)
	_ = wb.Put(metaKey, EncodeMetadata(meta))
	dataKey := append([]byte(DataPrefix), key...)
	_ = wb.Put(dataKey, value)
	return wb.Commit()
}

// SetNXValue sets value only when key does not exist
func (h *StringsHandler) SetNXValue(key, value []byte) (bool, error) {
	metaKey := MetaKey(key)
	existing, _ := h.db.Get(metaKey)
	if existing != nil {
		meta := DecodeMetadata(existing)
		if meta != nil && !meta.IsExpired() {
			return false, nil
		}
	}

	meta := &Metadata{
		Type:    TypeString,
		Expire:  0,
		Version: uint64(time.Now().UnixNano()),
		Size:    uint64(len(value)),
	}

	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)
	_ = wb.Put(metaKey, EncodeMetadata(meta))
	dataKey := append([]byte(DataPrefix), key...)
	_ = wb.Put(dataKey, value)
	return true, wb.Commit()
}

// MSetValue batch sets values
func (h *StringsHandler) MSetValue(pairs map[string]string) error {
	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)

	for key, value := range pairs {
		metaKey := MetaKey([]byte(key))
		meta := &Metadata{
			Type:    TypeString,
			Expire:  0,
			Version: uint64(time.Now().UnixNano()),
			Size:    uint64(len(value)),
		}
		_ = wb.Put(metaKey, EncodeMetadata(meta))
		dataKey := append([]byte(DataPrefix), []byte(key)...)
		_ = wb.Put(dataKey, []byte(value))
	}

	return wb.Commit()
}

// IncrByValue increments integer value
func (h *StringsHandler) IncrByValue(key []byte, increment int64) (int64, error) {
	var value int64 = 0

	meta, err := h.getMetadata(key, TypeString)
	if err != nil {
		return 0, err
	}

	if meta != nil {
		dataKey := append([]byte(DataPrefix), key...)
		existing, err := h.db.Get(dataKey)
		if err == nil && len(existing) > 0 {
			value, err = strconv.ParseInt(string(existing), 10, 64)
			if err != nil {
				return 0, ErrNotInteger
			}
		}
	}

	// Check overflow
	if (increment > 0 && value > math.MaxInt64-increment) ||
		(increment < 0 && value < math.MinInt64-increment) {
		return 0, ErrOverflow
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
		return 0, err
	}

	dataKey := append([]byte(DataPrefix), key...)
	if err := h.db.Put(dataKey, newValue); err != nil {
		return 0, err
	}

	return value, nil
}

// AppendValue appends string
func (h *StringsHandler) AppendValue(key, value []byte) (int64, error) {
	var existing []byte

	meta, err := h.getMetadata(key, TypeString)
	if err != nil {
		return 0, err
	}

	if meta != nil {
		dataKey := append([]byte(DataPrefix), key...)
		existing, _ = h.db.Get(dataKey)
	}

	newValue := append(existing, value...)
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

	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)
	_ = wb.Put(metaKey, EncodeMetadata(newMeta))
	dataKey := append([]byte(DataPrefix), key...)
	_ = wb.Put(dataKey, newValue)
	if err := wb.Commit(); err != nil {
		return 0, err
	}

	return int64(len(newValue)), nil
}

// StrLenValue gets string length
func (h *StringsHandler) StrLenValue(key []byte) (int64, error) {
	meta, err := h.getMetadata(key, TypeString)
	if err != nil {
		return 0, err
	}
	if meta == nil {
		return 0, nil
	}
	return int64(meta.Size), nil
}

// ==================== Generic Methods ====================

// DelKey deletes key
func (h *GenericHandler) DelKey(key []byte) error {
	metaKey := MetaKey(key)
	meta, err := h.getMetadata(key)
	if err != nil || meta == nil {
		return bitcask.ErrKeyNotFound
	}

	h.DeleteDataByType(key, meta)
	return h.db.Delete(metaKey)
}

// ExistsKey checks if key exists
func (h *GenericHandler) ExistsKey(key []byte) bool {
	meta, err := h.getMetadata(key)
	return err == nil && meta != nil
}

// KeysMatch gets all keys matching pattern
func (h *GenericHandler) KeysMatch(pattern string) []string {
	items := h.db.ListKeys()
	var keys []string

	for _, k := range items {
		if !bytes.HasPrefix(k, []byte(MetaPrefix)) {
			continue
		}
		actualKey := k[len(MetaPrefix):]
		meta, err := h.getMetadata(actualKey)
		if err != nil || meta == nil {
			continue
		}
		if pattern == "*" || matchPattern(pattern, string(actualKey)) {
			keys = append(keys, string(actualKey))
		}
	}
	return keys
}

// TypeOf gets key type
func (h *GenericHandler) TypeOf(key []byte) string {
	meta, err := h.getMetadata(key)
	if err != nil || meta == nil {
		return "none"
	}

	switch meta.Type {
	case TypeString:
		return "string"
	case TypeList:
		return "list"
	case TypeHash:
		return "hash"
	case TypeSet:
		return "set"
	case TypeZSet:
		return "zset"
	default:
		return "unknown"
	}
}

// TTLValue gets TTL
func (h *GenericHandler) TTLValue(key []byte) int64 {
	meta, err := h.getMetadata(key)
	if err != nil || meta == nil {
		return -2
	}
	if meta.Expire == 0 {
		return -1
	}
	remaining := meta.Expire - time.Now().UnixMilli()
	if remaining <= 0 {
		return -2
	}
	return remaining / 1000
}

// ExpireKey sets expiration time
func (h *GenericHandler) ExpireKey(key []byte, ttl time.Duration) (bool, error) {
	metaKey := MetaKey(key)
	meta, err := h.getMetadata(key)
	if err != nil {
		return false, err
	}
	if meta == nil {
		return false, nil
	}

	meta.Expire = time.Now().UnixMilli() + ttl.Milliseconds()
	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		return false, err
	}
	return true, nil
}

// PersistKey removes expiration
func (h *GenericHandler) PersistKey(key []byte) (bool, error) {
	metaKey := MetaKey(key)
	meta, err := h.getMetadata(key)
	if err != nil {
		return false, err
	}
	if meta == nil || meta.Expire == 0 {
		return false, nil
	}

	meta.Expire = 0
	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		return false, err
	}
	return true, nil
}

// RenameKey renames key
func (h *GenericHandler) RenameKey(oldKey, newKey []byte) error {
	if bytes.Equal(oldKey, newKey) {
		return nil
	}

	oldMetaKey := MetaKey(oldKey)
	newMetaKey := MetaKey(newKey)

	oldMeta, err := h.getMetadata(oldKey)
	if err != nil {
		return err
	}
	if oldMeta == nil {
		return ErrKeyNotExist
	}

	if oldMeta.Type == TypeString {
		oldDataKey := append([]byte(DataPrefix), oldKey...)
		value, err := h.db.Get(oldDataKey)
		if err != nil {
			return err
		}

		newDataKey := append([]byte(DataPrefix), newKey...)
		if err := h.db.Put(newDataKey, value); err != nil {
			return err
		}
		_ = h.db.Delete(oldDataKey)

		newMeta := &Metadata{
			Type:    oldMeta.Type,
			Expire:  oldMeta.Expire,
			Version: uint64(time.Now().UnixNano()),
			Size:    oldMeta.Size,
		}
		if err := h.db.Put(newMetaKey, EncodeMetadata(newMeta)); err != nil {
			return err
		}
	} else {
		newMeta := &Metadata{
			Type:    oldMeta.Type,
			Expire:  oldMeta.Expire,
			Version: oldMeta.Version,
			Size:    oldMeta.Size,
			Head:    oldMeta.Head,
			Tail:    oldMeta.Tail,
		}
		if err := h.db.Put(newMetaKey, EncodeMetadata(newMeta)); err != nil {
			return err
		}
	}

	return h.db.Delete(oldMetaKey)
}

// ==================== Hash Methods ====================

// HSetValue sets hash field
func (h *HashHandler) HSetValue(key []byte, fields map[string]string) (int64, error) {
	metaKey := MetaKey(key)
	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		return 0, err
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeHash,
			Expire:  0,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
		}
	}

	var added int64
	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)

	for field, value := range fields {
		hk := &HashInternalKey{
			Key:     key,
			Version: meta.Version,
			Field:   []byte(field),
		}
		dataKey := hk.Encode()

		_, err := h.db.Get(dataKey)
		if err == bitcask.ErrKeyNotFound {
			added++
			meta.Size++
		}

		_ = wb.Put(dataKey, []byte(value))
	}

	_ = wb.Put(metaKey, EncodeMetadata(meta))
	return added, wb.Commit()
}

// HGetValue gets hash field
func (h *HashHandler) HGetValue(key, field []byte) ([]byte, error) {
	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		return nil, err
	}
	if meta == nil {
		return nil, bitcask.ErrKeyNotFound
	}

	hk := &HashInternalKey{
		Key:     key,
		Version: meta.Version,
		Field:   field,
	}
	return h.db.Get(hk.Encode())
}

// HDelValue deletes hash field
func (h *HashHandler) HDelValue(key []byte, fields [][]byte) (int64, error) {
	metaKey := MetaKey(key)
	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		return 0, err
	}
	if meta == nil {
		return 0, nil
	}

	var deleted int64
	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)

	for _, field := range fields {
		hk := &HashInternalKey{
			Key:     key,
			Version: meta.Version,
			Field:   field,
		}
		dataKey := hk.Encode()

		_, err := h.db.Get(dataKey)
		if err == nil {
			deleted++
			meta.Size--
			_ = wb.Delete(dataKey)
		}
	}

	if deleted > 0 {
		_ = wb.Put(metaKey, EncodeMetadata(meta))
	}
	return deleted, wb.Commit()
}

// HExistsValue checks if hash field exists
func (h *HashHandler) HExistsValue(key, field []byte) bool {
	meta, err := h.getMetadata(key, TypeHash)
	if err != nil || meta == nil {
		return false
	}

	hk := &HashInternalKey{
		Key:     key,
		Version: meta.Version,
		Field:   field,
	}
	_, err = h.db.Get(hk.Encode())
	return err == nil
}

// HGetAllValue gets all hash fields and values
func (h *HashHandler) HGetAllValue(key []byte) (map[string]string, error) {
	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		return nil, err
	}
	if meta == nil {
		return make(map[string]string), nil
	}

	result := make(map[string]string)
	prefix := (&HashInternalKey{Key: key, Version: meta.Version, Field: []byte{}}).Encode()
	iter := h.db.NewIterator(bitcask.IteratorOptions{Prefix: prefix})
	defer iter.Close()

	for iter.Rewind(); iter.Valid(); iter.Next() {
		k := iter.Key()
		field := k[len(prefix):]
		value, _ := iter.Value()
		result[string(field)] = string(value)
	}

	return result, nil
}

// HKeysValue gets all hash field names
func (h *HashHandler) HKeysValue(key []byte) ([]string, error) {
	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		return nil, err
	}
	if meta == nil {
		return []string{}, nil
	}

	var keys []string
	prefix := (&HashInternalKey{Key: key, Version: meta.Version, Field: []byte{}}).Encode()
	iter := h.db.NewIterator(bitcask.IteratorOptions{Prefix: prefix})
	defer iter.Close()

	for iter.Rewind(); iter.Valid(); iter.Next() {
		k := iter.Key()
		field := k[len(prefix):]
		keys = append(keys, string(field))
	}

	return keys, nil
}

// HValsValue gets all hash values
func (h *HashHandler) HValsValue(key []byte) ([]string, error) {
	meta, err := h.getMetadata(key, TypeHash)
	if err != nil {
		return nil, err
	}
	if meta == nil {
		return []string{}, nil
	}

	var vals []string
	prefix := (&HashInternalKey{Key: key, Version: meta.Version, Field: []byte{}}).Encode()
	iter := h.db.NewIterator(bitcask.IteratorOptions{Prefix: prefix})
	defer iter.Close()

	for iter.Rewind(); iter.Valid(); iter.Next() {
		value, _ := iter.Value()
		vals = append(vals, string(value))
	}

	return vals, nil
}

// HLenValue gets hash field count
func (h *HashHandler) HLenValue(key []byte) int64 {
	meta, err := h.getMetadata(key, TypeHash)
	if err != nil || meta == nil {
		return 0
	}
	return int64(meta.Size)
}

// ==================== List Methods ====================

// LPushValue left push
func (h *ListHandler) LPushValue(key []byte, values [][]byte) (int64, error) {
	return h.pushValue(key, values, true)
}

// RPushValue right push
func (h *ListHandler) RPushValue(key []byte, values [][]byte) (int64, error) {
	return h.pushValue(key, values, false)
}

func (h *ListHandler) pushValue(key []byte, values [][]byte, left bool) (int64, error) {
	metaKey := MetaKey(key)
	meta, err := h.getMetadata(key, TypeList)
	if err != nil {
		return 0, err
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeList,
			Expire:  0,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
			Head:    InitialListIndex,
			Tail:    InitialListIndex,
		}
	}

	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)

	for _, value := range values {
		var index uint64
		if left {
			meta.Head--
			index = meta.Head
		} else {
			index = meta.Tail
			meta.Tail++
		}

		lk := &ListInternalKey{
			Key:     key,
			Version: meta.Version,
			Index:   index,
		}
		_ = wb.Put(lk.Encode(), value)
		meta.Size++
	}

	_ = wb.Put(metaKey, EncodeMetadata(meta))
	return int64(meta.Size), wb.Commit()
}

// LPopValue left pop
func (h *ListHandler) LPopValue(key []byte) ([]byte, error) {
	return h.popValue(key, true)
}

// RPopValue right pop
func (h *ListHandler) RPopValue(key []byte) ([]byte, error) {
	return h.popValue(key, false)
}

func (h *ListHandler) popValue(key []byte, left bool) ([]byte, error) {
	metaKey := MetaKey(key)
	meta, err := h.getMetadata(key, TypeList)
	if err != nil {
		return nil, err
	}
	if meta == nil || meta.Size == 0 {
		return nil, bitcask.ErrKeyNotFound
	}

	var index uint64
	if left {
		index = meta.Head
		meta.Head++
	} else {
		meta.Tail--
		index = meta.Tail
	}

	lk := &ListInternalKey{
		Key:     key,
		Version: meta.Version,
		Index:   index,
	}
	dataKey := lk.Encode()
	value, err := h.db.Get(dataKey)
	if err != nil {
		return nil, err
	}

	meta.Size--

	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)
	_ = wb.Delete(dataKey)
	_ = wb.Put(metaKey, EncodeMetadata(meta))
	return value, wb.Commit()
}

// LLenValue gets list length
func (h *ListHandler) LLenValue(key []byte) int64 {
	meta, err := h.getMetadata(key, TypeList)
	if err != nil || meta == nil {
		return 0
	}
	return int64(meta.Size)
}

// LRangeValue gets elements in range
func (h *ListHandler) LRangeValue(key []byte, start, stop int64) ([]string, error) {
	meta, err := h.getMetadata(key, TypeList)
	if err != nil {
		return nil, err
	}
	if meta == nil || meta.Size == 0 {
		return []string{}, nil
	}

	size := int64(meta.Size)
	if start < 0 {
		start = size + start
	}
	if stop < 0 {
		stop = size + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= size {
		stop = size - 1
	}
	if start > stop {
		return []string{}, nil
	}

	var result []string
	for i := start; i <= stop; i++ {
		lk := &ListInternalKey{
			Key:     key,
			Version: meta.Version,
			Index:   meta.Head + uint64(i),
		}
		value, err := h.db.Get(lk.Encode())
		if err == nil {
			result = append(result, string(value))
		}
	}

	return result, nil
}

// LIndexValue gets element at specified position
func (h *ListHandler) LIndexValue(key []byte, index int64) ([]byte, error) {
	meta, err := h.getMetadata(key, TypeList)
	if err != nil {
		return nil, err
	}
	if meta == nil || meta.Size == 0 {
		return nil, bitcask.ErrKeyNotFound
	}

	size := int64(meta.Size)
	if index < 0 {
		index = size + index
	}
	if index < 0 || index >= size {
		return nil, ErrIndexOutRange
	}

	lk := &ListInternalKey{
		Key:     key,
		Version: meta.Version,
		Index:   meta.Head + uint64(index),
	}
	return h.db.Get(lk.Encode())
}

// ==================== Set Methods ====================

// SAddValue adds member
func (h *SetHandler) SAddValue(key []byte, members [][]byte) (int64, error) {
	metaKey := MetaKey(key)
	meta, err := h.getMetadata(key, TypeSet)
	if err != nil {
		return 0, err
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeSet,
			Expire:  0,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
		}
	}

	var added int64
	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)

	for _, member := range members {
		sk := &SetInternalKey{
			Key:     key,
			Version: meta.Version,
			Member:  member,
		}
		dataKey := sk.Encode()

		_, err := h.db.Get(dataKey)
		if err == bitcask.ErrKeyNotFound {
			added++
			meta.Size++
			_ = wb.Put(dataKey, nil)
		}
	}

	_ = wb.Put(metaKey, EncodeMetadata(meta))
	return added, wb.Commit()
}

// SRemValue removes member
func (h *SetHandler) SRemValue(key []byte, members [][]byte) (int64, error) {
	metaKey := MetaKey(key)
	meta, err := h.getMetadata(key, TypeSet)
	if err != nil {
		return 0, err
	}
	if meta == nil {
		return 0, nil
	}

	var removed int64
	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)

	for _, member := range members {
		sk := &SetInternalKey{
			Key:     key,
			Version: meta.Version,
			Member:  member,
		}
		dataKey := sk.Encode()

		_, err := h.db.Get(dataKey)
		if err == nil {
			removed++
			meta.Size--
			_ = wb.Delete(dataKey)
		}
	}

	if removed > 0 {
		_ = wb.Put(metaKey, EncodeMetadata(meta))
	}
	return removed, wb.Commit()
}

// SIsMemberValue checks if member exists
func (h *SetHandler) SIsMemberValue(key, member []byte) bool {
	meta, err := h.getMetadata(key, TypeSet)
	if err != nil || meta == nil {
		return false
	}

	sk := &SetInternalKey{
		Key:     key,
		Version: meta.Version,
		Member:  member,
	}
	_, err = h.db.Get(sk.Encode())
	return err == nil
}

// SMembersValue gets all members
func (h *SetHandler) SMembersValue(key []byte) ([]string, error) {
	meta, err := h.getMetadata(key, TypeSet)
	if err != nil {
		return nil, err
	}
	if meta == nil {
		return []string{}, nil
	}

	var members []string
	prefix := (&SetInternalKey{Key: key, Version: meta.Version, Member: []byte{}}).Encode()
	iter := h.db.NewIterator(bitcask.IteratorOptions{Prefix: prefix})
	defer iter.Close()

	for iter.Rewind(); iter.Valid(); iter.Next() {
		k := iter.Key()
		member := k[len(prefix):]
		members = append(members, string(member))
	}

	return members, nil
}

// SCardValue gets set size
func (h *SetHandler) SCardValue(key []byte) int64 {
	meta, err := h.getMetadata(key, TypeSet)
	if err != nil || meta == nil {
		return 0
	}
	return int64(meta.Size)
}

// ==================== ZSet Methods ====================

// ZAddValue adds member with score
func (h *ZSetHandler) ZAddValue(key []byte, members map[string]float64) (int64, error) {
	metaKey := MetaKey(key)
	meta, err := h.getMetadata(key, TypeZSet)
	if err != nil {
		return 0, err
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeZSet,
			Expire:  0,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
		}
	}

	var added int64
	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)

	for member, score := range members {
		zk := &ZSetInternalKey{
			Key:     key,
			Version: meta.Version,
			Member:  []byte(member),
		}
		memberKey := zk.Encode()

		// Check if already exists
		oldScoreBytes, err := h.db.Get(memberKey)
		if err == bitcask.ErrKeyNotFound {
			added++
			meta.Size++
		} else if err == nil {
			// Delete old score index
			oldScore := DecodeScore(oldScoreBytes)
			oldScoreKey := &ZSetScoreKey{
				Key:     key,
				Version: meta.Version,
				Score:   oldScore,
				Member:  []byte(member),
			}
			_ = wb.Delete(oldScoreKey.Encode())
		}

		// Save member -> score
		_ = wb.Put(memberKey, EncodeScore(score))

		// Save score -> member
		scoreKey := &ZSetScoreKey{
			Key:     key,
			Version: meta.Version,
			Score:   score,
			Member:  []byte(member),
		}
		_ = wb.Put(scoreKey.Encode(), nil)
	}

	_ = wb.Put(metaKey, EncodeMetadata(meta))
	return added, wb.Commit()
}

// ZRemValue removes member
func (h *ZSetHandler) ZRemValue(key []byte, members [][]byte) (int64, error) {
	metaKey := MetaKey(key)
	meta, err := h.getMetadata(key, TypeZSet)
	if err != nil {
		return 0, err
	}
	if meta == nil {
		return 0, nil
	}

	var removed int64
	wb := h.db.NewWriteBatch(bitcask.DefaultWriteBatchOptions)

	for _, member := range members {
		zk := &ZSetInternalKey{
			Key:     key,
			Version: meta.Version,
			Member:  member,
		}
		memberKey := zk.Encode()

		scoreBytes, err := h.db.Get(memberKey)
		if err == nil {
			removed++
			meta.Size--

			// Delete member -> score
			_ = wb.Delete(memberKey)

			// Delete score -> member
			score := DecodeScore(scoreBytes)
			scoreKey := &ZSetScoreKey{
				Key:     key,
				Version: meta.Version,
				Score:   score,
				Member:  member,
			}
			_ = wb.Delete(scoreKey.Encode())
		}
	}

	if removed > 0 {
		_ = wb.Put(metaKey, EncodeMetadata(meta))
	}
	return removed, wb.Commit()
}

// ZScoreValue gets member score
func (h *ZSetHandler) ZScoreValue(key, member []byte) (float64, bool) {
	meta, err := h.getMetadata(key, TypeZSet)
	if err != nil || meta == nil {
		return 0, false
	}

	zk := &ZSetInternalKey{
		Key:     key,
		Version: meta.Version,
		Member:  member,
	}
	scoreBytes, err := h.db.Get(zk.Encode())
	if err != nil {
		return 0, false
	}
	return DecodeScore(scoreBytes), true
}

// ZRankValue gets member rank
func (h *ZSetHandler) ZRankValue(key, member []byte) (int64, bool) {
	meta, err := h.getMetadata(key, TypeZSet)
	if err != nil || meta == nil {
		return 0, false
	}

	// Get member score
	zk := &ZSetInternalKey{
		Key:     key,
		Version: meta.Version,
		Member:  member,
	}
	scoreBytes, err := h.db.Get(zk.Encode())
	if err != nil {
		return 0, false
	}
	targetScore := DecodeScore(scoreBytes)

	// Iterate all members to calculate rank
	var rank int64
	prefix := (&ZSetInternalKey{Key: key, Version: meta.Version, Member: []byte{}}).Encode()
	iter := h.db.NewIterator(bitcask.IteratorOptions{Prefix: prefix})
	defer iter.Close()

	for iter.Rewind(); iter.Valid(); iter.Next() {
		value, _ := iter.Value()
		score := DecodeScore(value)
		if score < targetScore {
			rank++
		}
	}

	return rank, true
}

// ZRangeValue gets members in rank range
func (h *ZSetHandler) ZRangeValue(key []byte, start, stop int64, withScores bool) ([]interface{}, error) {
	meta, err := h.getMetadata(key, TypeZSet)
	if err != nil {
		return nil, err
	}
	if meta == nil || meta.Size == 0 {
		return []interface{}{}, nil
	}

	size := int64(meta.Size)
	if start < 0 {
		start = size + start
	}
	if stop < 0 {
		stop = size + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= size {
		stop = size - 1
	}
	if start > stop {
		return []interface{}{}, nil
	}

	// Collect all members and scores
	type scoredMember struct {
		member string
		score  float64
	}
	var items []scoredMember

	prefix := (&ZSetInternalKey{Key: key, Version: meta.Version, Member: []byte{}}).Encode()
	iter := h.db.NewIterator(bitcask.IteratorOptions{Prefix: prefix})
	defer iter.Close()

	for iter.Rewind(); iter.Valid(); iter.Next() {
		k := iter.Key()
		member := string(k[len(prefix):])
		value, _ := iter.Value()
		score := DecodeScore(value)
		items = append(items, scoredMember{member, score})
	}

	// Sort by score
	for i := 0; i < len(items)-1; i++ {
		for j := i + 1; j < len(items); j++ {
			if items[i].score > items[j].score {
				items[i], items[j] = items[j], items[i]
			}
		}
	}

	// Extract range
	var result []interface{}
	for i := start; i <= stop && i < int64(len(items)); i++ {
		result = append(result, items[i].member)
		if withScores {
			result = append(result, items[i].score)
		}
	}

	return result, nil
}

// ZCardValue gets sorted set size
func (h *ZSetHandler) ZCardValue(key []byte) int64 {
	meta, err := h.getMetadata(key, TypeZSet)
	if err != nil || meta == nil {
		return 0
	}
	return int64(meta.Size)
}
