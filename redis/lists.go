package redis

import (
	"strconv"
	"time"

	"github.com/aixiasang/bitcask"
	"github.com/tidwall/redcon"
)

// ListHandler is the List type command handler
type ListHandler struct {
	db *bitcask.DB
}

// NewListHandler creates a List handler
func NewListHandler(db *bitcask.DB) *ListHandler {
	return &ListHandler{db: db}
}

// getMetadata gets the metadata of a key
func (h *ListHandler) getMetadata(key []byte, expectedType byte) (*Metadata, error) {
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

// LPush handles LPUSH command
func (h *ListHandler) LPush(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'lpush' command")
		return
	}

	key := cmd.Args[1]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key, TypeList)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeList,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
			Head:    InitialListIndex,
			Tail:    InitialListIndex,
		}
	}

	for i := 2; i < len(cmd.Args); i++ {
		value := cmd.Args[i]
		meta.Head--
		meta.Size++

		lk := &ListInternalKey{
			Key:     key,
			Version: meta.Version,
			Index:   meta.Head,
		}

		if err := h.db.Put(lk.Encode(), value); err != nil {
			conn.WriteError("ERR " + err.Error())
			return
		}
	}

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt64(int64(meta.Size))
}

// RPush handles RPUSH command
func (h *ListHandler) RPush(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'rpush' command")
		return
	}

	key := cmd.Args[1]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key, TypeList)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeList,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
			Head:    InitialListIndex,
			Tail:    InitialListIndex,
		}
	}

	for i := 2; i < len(cmd.Args); i++ {
		value := cmd.Args[i]

		lk := &ListInternalKey{
			Key:     key,
			Version: meta.Version,
			Index:   meta.Tail,
		}

		if err := h.db.Put(lk.Encode(), value); err != nil {
			conn.WriteError("ERR " + err.Error())
			return
		}

		meta.Tail++
		meta.Size++
	}

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt64(int64(meta.Size))
}

// LPop handles LPOP command
func (h *ListHandler) LPop(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'lpop' command")
		return
	}

	key := cmd.Args[1]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key, TypeList)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil || meta.Size == 0 {
		conn.WriteNull()
		return
	}

	lk := &ListInternalKey{
		Key:     key,
		Version: meta.Version,
		Index:   meta.Head,
	}
	internalKey := lk.Encode()

	value, err := h.db.Get(internalKey)
	if err != nil {
		conn.WriteNull()
		return
	}

	// Delete element
	_ = h.db.Delete(internalKey)
	meta.Head++
	meta.Size--

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteBulk(value)
}

// RPop handles RPOP command
func (h *ListHandler) RPop(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'rpop' command")
		return
	}

	key := cmd.Args[1]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key, TypeList)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil || meta.Size == 0 {
		conn.WriteNull()
		return
	}

	lk := &ListInternalKey{
		Key:     key,
		Version: meta.Version,
		Index:   meta.Tail - 1,
	}
	internalKey := lk.Encode()

	value, err := h.db.Get(internalKey)
	if err != nil {
		conn.WriteNull()
		return
	}

	_ = h.db.Delete(internalKey)
	meta.Tail--
	meta.Size--

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteBulk(value)
}

// LLen handles LLEN command
func (h *ListHandler) LLen(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'llen' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key, TypeList)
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

// LRange handles LRANGE command
func (h *ListHandler) LRange(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for 'lrange' command")
		return
	}

	key := cmd.Args[1]
	start, err1 := strconv.ParseInt(string(cmd.Args[2]), 10, 64)
	stop, err2 := strconv.ParseInt(string(cmd.Args[3]), 10, 64)
	if err1 != nil || err2 != nil {
		conn.WriteError(ErrNotInteger.Error())
		return
	}

	meta, err := h.getMetadata(key, TypeList)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil || meta.Size == 0 {
		conn.WriteArray(0)
		return
	}

	size := int64(meta.Size)

	// Handle negative index
	if start < 0 {
		start = size + start
	}
	if stop < 0 {
		stop = size + stop
	}

	// Boundary check
	if start < 0 {
		start = 0
	}
	if stop >= size {
		stop = size - 1
	}
	if start > stop || start >= size {
		conn.WriteArray(0)
		return
	}

	var values [][]byte
	for i := start; i <= stop; i++ {
		lk := &ListInternalKey{
			Key:     key,
			Version: meta.Version,
			Index:   meta.Head + uint64(i),
		}
		value, err := h.db.Get(lk.Encode())
		if err == nil {
			values = append(values, value)
		}
	}

	conn.WriteArray(len(values))
	for _, v := range values {
		conn.WriteBulk(v)
	}
}

// LIndex handles LINDEX command
func (h *ListHandler) LIndex(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'lindex' command")
		return
	}

	key := cmd.Args[1]
	index, err := strconv.ParseInt(string(cmd.Args[2]), 10, 64)
	if err != nil {
		conn.WriteError(ErrNotInteger.Error())
		return
	}

	meta, mErr := h.getMetadata(key, TypeList)
	if mErr != nil {
		conn.WriteError(mErr.Error())
		return
	}
	if meta == nil || meta.Size == 0 {
		conn.WriteNull()
		return
	}

	size := int64(meta.Size)

	// Handle negative index
	if index < 0 {
		index = size + index
	}

	if index < 0 || index >= size {
		conn.WriteNull()
		return
	}

	lk := &ListInternalKey{
		Key:     key,
		Version: meta.Version,
		Index:   meta.Head + uint64(index),
	}

	value, err := h.db.Get(lk.Encode())
	if err != nil {
		conn.WriteNull()
		return
	}

	conn.WriteBulk(value)
}

// LSet handles LSET command
func (h *ListHandler) LSet(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for 'lset' command")
		return
	}

	key := cmd.Args[1]
	index, err := strconv.ParseInt(string(cmd.Args[2]), 10, 64)
	if err != nil {
		conn.WriteError(ErrNotInteger.Error())
		return
	}
	value := cmd.Args[3]

	meta, mErr := h.getMetadata(key, TypeList)
	if mErr != nil {
		conn.WriteError(mErr.Error())
		return
	}
	if meta == nil {
		conn.WriteError(ErrKeyNotExist.Error())
		return
	}

	size := int64(meta.Size)

	// Handle negative index
	if index < 0 {
		index = size + index
	}

	if index < 0 || index >= size {
		conn.WriteError(ErrIndexOutRange.Error())
		return
	}

	lk := &ListInternalKey{
		Key:     key,
		Version: meta.Version,
		Index:   meta.Head + uint64(index),
	}

	if err := h.db.Put(lk.Encode(), value); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteString("OK")
}

// LRem handles LREM command
// Rebuilds the list to ensure data consistency
func (h *ListHandler) LRem(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for 'lrem' command")
		return
	}

	key := cmd.Args[1]
	count, err := strconv.ParseInt(string(cmd.Args[2]), 10, 64)
	if err != nil {
		conn.WriteError(ErrNotInteger.Error())
		return
	}
	target := cmd.Args[3]

	meta, mErr := h.getMetadata(key, TypeList)
	if mErr != nil {
		conn.WriteError(mErr.Error())
		return
	}
	if meta == nil || meta.Size == 0 {
		conn.WriteInt(0)
		return
	}

	metaKey := MetaKey(key)

	// Collect all elements
	var elements [][]byte
	for i := uint64(0); i < meta.Size; i++ {
		lk := &ListInternalKey{
			Key:     key,
			Version: meta.Version,
			Index:   meta.Head + i,
		}
		value, err := h.db.Get(lk.Encode())
		if err == nil {
			elements = append(elements, value)
		}
	}

	// Delete elements based on count direction and quantity
	var removed int64
	var keepElements [][]byte
	targetStr := string(target)

	if count >= 0 {
		// Delete from head
		for _, elem := range elements {
			if string(elem) == targetStr && (count == 0 || removed < count) {
				removed++
			} else {
				keepElements = append(keepElements, elem)
			}
		}
	} else {
		// Delete from tail, first collect indexes to delete
		absCount := abs(count)
		toRemoveIdx := make(map[int]bool)
		for i := len(elements) - 1; i >= 0 && removed < absCount; i-- {
			if string(elements[i]) == targetStr {
				toRemoveIdx[i] = true
				removed++
			}
		}
		for i, elem := range elements {
			if !toRemoveIdx[i] {
				keepElements = append(keepElements, elem)
			}
		}
	}

	if removed == 0 {
		conn.WriteInt(0)
		return
	}

	// Create new version to rebuild list
	newVersion := uint64(time.Now().UnixNano())
	newMeta := &Metadata{
		Type:    TypeList,
		Expire:  meta.Expire,
		Version: newVersion,
		Size:    uint64(len(keepElements)),
		Head:    InitialListIndex,
		Tail:    InitialListIndex + uint64(len(keepElements)),
	}

	// Write retained elements
	for i, elem := range keepElements {
		lk := &ListInternalKey{
			Key:     key,
			Version: newVersion,
			Index:   InitialListIndex + uint64(i),
		}
		if err := h.db.Put(lk.Encode(), elem); err != nil {
			conn.WriteError("ERR " + err.Error())
			return
		}
	}

	// Update metadata
	if err := h.db.Put(metaKey, EncodeMetadata(newMeta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt64(removed)
}

func abs(n int64) int64 {
	if n < 0 {
		return -n
	}
	return n
}
