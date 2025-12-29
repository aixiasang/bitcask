package redis

import (
	"math/rand"
	"time"

	"github.com/aixiasang/bitcask"
	"github.com/tidwall/redcon"
)

// SetHandler is the Set type command handler
type SetHandler struct {
	db *bitcask.DB
}

// NewSetHandler creates a Set handler
func NewSetHandler(db *bitcask.DB) *SetHandler {
	return &SetHandler{db: db}
}

// getMetadata gets the metadata of a key
func (h *SetHandler) getMetadata(key []byte, expectedType byte) (*Metadata, error) {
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

// SAdd handles SADD command
func (h *SetHandler) SAdd(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'sadd' command")
		return
	}

	key := cmd.Args[1]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key, TypeSet)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeSet,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
		}
	}

	var added int64
	for i := 2; i < len(cmd.Args); i++ {
		member := cmd.Args[i]
		sk := &SetInternalKey{
			Key:     key,
			Version: meta.Version,
			Member:  member,
		}
		internalKey := sk.Encode()

		_, err := h.db.Get(internalKey)
		if err == bitcask.ErrKeyNotFound {
			if err := h.db.Put(internalKey, nil); err != nil {
				conn.WriteError("ERR " + err.Error())
				return
			}
			added++
			meta.Size++
		}
	}

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt64(added)
}

// SRem handles SREM command
func (h *SetHandler) SRem(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'srem' command")
		return
	}

	key := cmd.Args[1]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key, TypeSet)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteInt(0)
		return
	}

	var removed int64
	for i := 2; i < len(cmd.Args); i++ {
		member := cmd.Args[i]
		sk := &SetInternalKey{
			Key:     key,
			Version: meta.Version,
			Member:  member,
		}
		internalKey := sk.Encode()

		_, err := h.db.Get(internalKey)
		if err == nil {
			if err := h.db.Delete(internalKey); err == nil {
				removed++
				meta.Size--
			}
		}
	}

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt64(removed)
}

// SIsMember handles SISMEMBER command
func (h *SetHandler) SIsMember(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'sismember' command")
		return
	}

	key := cmd.Args[1]
	member := cmd.Args[2]

	meta, err := h.getMetadata(key, TypeSet)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteInt(0)
		return
	}

	sk := &SetInternalKey{
		Key:     key,
		Version: meta.Version,
		Member:  member,
	}

	_, err = h.db.Get(sk.Encode())
	if err != nil {
		conn.WriteInt(0)
		return
	}
	conn.WriteInt(1)
}

// SMembers handles SMEMBERS command
// Uses Iterator for efficient prefix scanning
func (h *SetHandler) SMembers(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'smembers' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key, TypeSet)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteArray(0)
		return
	}

	prefix := (&SetInternalKey{Key: key, Version: meta.Version, Member: []byte{}}).Encode()
	iter := h.db.NewIterator(bitcask.IteratorOptions{Prefix: prefix})
	defer iter.Close()

	var members [][]byte
	for iter.Rewind(); iter.Valid(); iter.Next() {
		k := iter.Key()
		member := k[len(prefix):]
		members = append(members, member)
	}

	conn.WriteArray(len(members))
	for _, m := range members {
		conn.WriteBulk(m)
	}
}

// SCard handles SCARD command
func (h *SetHandler) SCard(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'scard' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key, TypeSet)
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

// SPop handles SPOP command
// Uses Iterator for efficient prefix scanning
func (h *SetHandler) SPop(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'spop' command")
		return
	}

	key := cmd.Args[1]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key, TypeSet)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil || meta.Size == 0 {
		conn.WriteNull()
		return
	}

	// Use Iterator to get all members
	prefix := (&SetInternalKey{Key: key, Version: meta.Version, Member: []byte{}}).Encode()
	iter := h.db.NewIterator(bitcask.IteratorOptions{Prefix: prefix})
	defer iter.Close()

	var members [][]byte
	var memberKeys [][]byte
	for iter.Rewind(); iter.Valid(); iter.Next() {
		k := iter.Key()
		member := k[len(prefix):]
		members = append(members, member)
		memberKeys = append(memberKeys, k)
	}

	if len(members) == 0 {
		conn.WriteNull()
		return
	}

	// Randomly select one
	idx := rand.Intn(len(members))
	member := members[idx]
	memberKey := memberKeys[idx]

	// Delete selected member
	_ = h.db.Delete(memberKey)
	meta.Size--

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteBulk(member)
}

// SRandMember handles SRANDMEMBER command
// Uses Iterator for efficient prefix scanning
func (h *SetHandler) SRandMember(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'srandmember' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key, TypeSet)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil || meta.Size == 0 {
		conn.WriteNull()
		return
	}

	// Use Iterator to get all members
	prefix := (&SetInternalKey{Key: key, Version: meta.Version, Member: []byte{}}).Encode()
	iter := h.db.NewIterator(bitcask.IteratorOptions{Prefix: prefix})
	defer iter.Close()

	var members [][]byte
	for iter.Rewind(); iter.Valid(); iter.Next() {
		k := iter.Key()
		member := k[len(prefix):]
		members = append(members, member)
	}

	if len(members) == 0 {
		conn.WriteNull()
		return
	}

	idx := rand.Intn(len(members))
	conn.WriteBulk(members[idx])
}

// SDiff handles SDIFF command
func (h *SetHandler) SDiff(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'sdiff' command")
		return
	}

	// Get members of the first set
	firstKey := cmd.Args[1]
	firstMembers := h.getSetMembers(firstKey)

	// Get members of other sets
	otherMembers := make(map[string]bool)
	for i := 2; i < len(cmd.Args); i++ {
		members := h.getSetMembers(cmd.Args[i])
		for _, m := range members {
			otherMembers[string(m)] = true
		}
	}

	// Calculate difference
	var result [][]byte
	for _, m := range firstMembers {
		if !otherMembers[string(m)] {
			result = append(result, m)
		}
	}

	conn.WriteArray(len(result))
	for _, m := range result {
		conn.WriteBulk(m)
	}
}

// SInter handles SINTER command
func (h *SetHandler) SInter(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'sinter' command")
		return
	}

	// Get members of the first set
	firstMembers := h.getSetMembers(cmd.Args[1])
	if len(firstMembers) == 0 {
		conn.WriteArray(0)
		return
	}

	// Convert to map
	memberCount := make(map[string]int)
	for _, m := range firstMembers {
		memberCount[string(m)] = 1
	}

	// Check other sets
	for i := 2; i < len(cmd.Args); i++ {
		members := h.getSetMembers(cmd.Args[i])
		currentSet := make(map[string]bool)
		for _, m := range members {
			currentSet[string(m)] = true
		}

		// Update count
		for k := range memberCount {
			if currentSet[k] {
				memberCount[k]++
			}
		}
	}

	// Find members that exist in all sets
	setCount := len(cmd.Args) - 1
	var result [][]byte
	for k, count := range memberCount {
		if count == setCount {
			result = append(result, []byte(k))
		}
	}

	conn.WriteArray(len(result))
	for _, m := range result {
		conn.WriteBulk(m)
	}
}

// SUnion handles SUNION command
func (h *SetHandler) SUnion(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'sunion' command")
		return
	}

	// Collect all members
	allMembers := make(map[string]bool)
	for i := 1; i < len(cmd.Args); i++ {
		members := h.getSetMembers(cmd.Args[i])
		for _, m := range members {
			allMembers[string(m)] = true
		}
	}

	var result [][]byte
	for k := range allMembers {
		result = append(result, []byte(k))
	}

	conn.WriteArray(len(result))
	for _, m := range result {
		conn.WriteBulk(m)
	}
}

// getSetMembers gets all members of a set
// Uses Iterator for efficient prefix scanning
func (h *SetHandler) getSetMembers(key []byte) [][]byte {
	meta, err := h.getMetadata(key, TypeSet)
	if err != nil || meta == nil {
		return nil
	}

	prefix := (&SetInternalKey{Key: key, Version: meta.Version, Member: []byte{}}).Encode()
	iter := h.db.NewIterator(bitcask.IteratorOptions{Prefix: prefix})
	defer iter.Close()

	var members [][]byte
	for iter.Rewind(); iter.Valid(); iter.Next() {
		k := iter.Key()
		member := k[len(prefix):]
		members = append(members, member)
	}
	return members
}
