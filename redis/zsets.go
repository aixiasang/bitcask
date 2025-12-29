package redis

import (
	"bytes"
	"sort"
	"strconv"
	"time"

	"github.com/aixiasang/bitcask"
	"github.com/tidwall/redcon"
)

// ZSetHandler is the ZSet type command handler
type ZSetHandler struct {
	db *bitcask.DB
}

// NewZSetHandler creates a ZSet handler
func NewZSetHandler(db *bitcask.DB) *ZSetHandler {
	return &ZSetHandler{db: db}
}

// getMetadata gets the metadata of a key
func (h *ZSetHandler) getMetadata(key []byte, expectedType byte) (*Metadata, error) {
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

// ZAdd handles ZADD command
func (h *ZSetHandler) ZAdd(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 4 || (len(cmd.Args)-2)%2 != 0 {
		conn.WriteError("ERR wrong number of arguments for 'zadd' command")
		return
	}

	key := cmd.Args[1]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key, TypeZSet)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeZSet,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
		}
	}

	var added int64
	for i := 2; i < len(cmd.Args); i += 2 {
		score, err := strconv.ParseFloat(string(cmd.Args[i]), 64)
		if err != nil {
			conn.WriteError(ErrNotFloat.Error())
			return
		}
		member := cmd.Args[i+1]

		// Check if member already exists
		zk := &ZSetInternalKey{
			Key:     key,
			Version: meta.Version,
			Member:  member,
		}
		memberKey := zk.Encode()

		oldScoreBytes, err := h.db.Get(memberKey)
		if err == bitcask.ErrKeyNotFound {
			// New member
			added++
			meta.Size++
		} else if err == nil {
			// Delete old score index
			oldScore := DecodeScore(oldScoreBytes)
			oldScoreKey := &ZSetScoreKey{
				Key:     key,
				Version: meta.Version,
				Score:   oldScore,
				Member:  member,
			}
			_ = h.db.Delete(oldScoreKey.Encode())
		}

		// Save member -> score
		if err := h.db.Put(memberKey, EncodeScore(score)); err != nil {
			conn.WriteError("ERR " + err.Error())
			return
		}

		// Save score -> member (for sorting by score)
		scoreKey := &ZSetScoreKey{
			Key:     key,
			Version: meta.Version,
			Score:   score,
			Member:  member,
		}
		if err := h.db.Put(scoreKey.Encode(), nil); err != nil {
			conn.WriteError("ERR " + err.Error())
			return
		}
	}

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt64(added)
}

// ZRem handles ZREM command
func (h *ZSetHandler) ZRem(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for 'zrem' command")
		return
	}

	key := cmd.Args[1]
	metaKey := MetaKey(key)

	meta, err := h.getMetadata(key, TypeZSet)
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

		zk := &ZSetInternalKey{
			Key:     key,
			Version: meta.Version,
			Member:  member,
		}
		memberKey := zk.Encode()

		scoreBytes, err := h.db.Get(memberKey)
		if err != nil {
			continue
		}

		// Delete member -> score
		if err := h.db.Delete(memberKey); err != nil {
			continue
		}

		// Delete score -> member
		score := DecodeScore(scoreBytes)
		scoreKey := &ZSetScoreKey{
			Key:     key,
			Version: meta.Version,
			Score:   score,
			Member:  member,
		}
		_ = h.db.Delete(scoreKey.Encode())

		removed++
		meta.Size--
	}

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteInt64(removed)
}

// ZScore handles ZSCORE command
func (h *ZSetHandler) ZScore(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'zscore' command")
		return
	}

	key := cmd.Args[1]
	member := cmd.Args[2]

	meta, err := h.getMetadata(key, TypeZSet)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteNull()
		return
	}

	zk := &ZSetInternalKey{
		Key:     key,
		Version: meta.Version,
		Member:  member,
	}

	scoreBytes, err := h.db.Get(zk.Encode())
	if err != nil {
		conn.WriteNull()
		return
	}

	score := DecodeScore(scoreBytes)
	conn.WriteBulkString(strconv.FormatFloat(score, 'f', -1, 64))
}

// ZRank handles ZRANK command
func (h *ZSetHandler) ZRank(conn redcon.Conn, cmd redcon.Command) {
	h.zRankInternal(conn, cmd, false)
}

// ZRevRank handles ZREVRANK command
func (h *ZSetHandler) ZRevRank(conn redcon.Conn, cmd redcon.Command) {
	h.zRankInternal(conn, cmd, true)
}

func (h *ZSetHandler) zRankInternal(conn redcon.Conn, cmd redcon.Command, reverse bool) {
	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for 'zrank' command")
		return
	}

	key := cmd.Args[1]
	member := cmd.Args[2]

	meta, err := h.getMetadata(key, TypeZSet)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil {
		conn.WriteNull()
		return
	}

	// Get all members and scores
	members := h.getZSetMembers(key, meta.Version)
	if len(members) == 0 {
		conn.WriteNull()
		return
	}

	// Sort by score
	sort.Slice(members, func(i, j int) bool {
		if reverse {
			return members[i].score > members[j].score
		}
		return members[i].score < members[j].score
	})

	// Find rank
	for i, m := range members {
		if string(m.member) == string(member) {
			conn.WriteInt64(int64(i))
			return
		}
	}

	conn.WriteNull()
}

// ZRange handles ZRANGE command
func (h *ZSetHandler) ZRange(conn redcon.Conn, cmd redcon.Command) {
	h.zRangeInternal(conn, cmd, false)
}

// ZRevRange handles ZREVRANGE command
func (h *ZSetHandler) ZRevRange(conn redcon.Conn, cmd redcon.Command) {
	h.zRangeInternal(conn, cmd, true)
}

func (h *ZSetHandler) zRangeInternal(conn redcon.Conn, cmd redcon.Command, reverse bool) {
	if len(cmd.Args) < 4 {
		conn.WriteError("ERR wrong number of arguments for 'zrange' command")
		return
	}

	key := cmd.Args[1]
	start, err1 := strconv.ParseInt(string(cmd.Args[2]), 10, 64)
	stop, err2 := strconv.ParseInt(string(cmd.Args[3]), 10, 64)
	if err1 != nil || err2 != nil {
		conn.WriteError(ErrNotInteger.Error())
		return
	}

	withScores := false
	if len(cmd.Args) == 5 && bytes.ToUpper(cmd.Args[4])[0] == 'W' {
		withScores = true
	}

	meta, err := h.getMetadata(key, TypeZSet)
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	if meta == nil || meta.Size == 0 {
		conn.WriteArray(0)
		return
	}

	members := h.getZSetMembers(key, meta.Version)
	if len(members) == 0 {
		conn.WriteArray(0)
		return
	}

	// Sort
	sort.Slice(members, func(i, j int) bool {
		if reverse {
			return members[i].score > members[j].score
		}
		return members[i].score < members[j].score
	})

	size := int64(len(members))

	// Handle negative index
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
	if start > stop || start >= size {
		conn.WriteArray(0)
		return
	}

	result := members[start : stop+1]

	if withScores {
		conn.WriteArray(len(result) * 2)
		for _, m := range result {
			conn.WriteBulk(m.member)
			conn.WriteBulkString(strconv.FormatFloat(m.score, 'f', -1, 64))
		}
	} else {
		conn.WriteArray(len(result))
		for _, m := range result {
			conn.WriteBulk(m.member)
		}
	}
}

// ZCard handles ZCARD command
func (h *ZSetHandler) ZCard(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'zcard' command")
		return
	}

	key := cmd.Args[1]
	meta, err := h.getMetadata(key, TypeZSet)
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

// ZCount handles ZCOUNT command
func (h *ZSetHandler) ZCount(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for 'zcount' command")
		return
	}

	key := cmd.Args[1]
	minStr := string(cmd.Args[2])
	maxStr := string(cmd.Args[3])

	var minScore, maxScore float64
	var err error

	if minStr == "-inf" {
		minScore = -1e308
	} else {
		minScore, err = strconv.ParseFloat(minStr, 64)
		if err != nil {
			conn.WriteError(ErrNotFloat.Error())
			return
		}
	}

	if maxStr == "+inf" {
		maxScore = 1e308
	} else {
		maxScore, err = strconv.ParseFloat(maxStr, 64)
		if err != nil {
			conn.WriteError(ErrNotFloat.Error())
			return
		}
	}

	meta, mErr := h.getMetadata(key, TypeZSet)
	if mErr != nil {
		conn.WriteError(mErr.Error())
		return
	}
	if meta == nil {
		conn.WriteInt(0)
		return
	}

	members := h.getZSetMembers(key, meta.Version)
	var count int64
	for _, m := range members {
		if m.score >= minScore && m.score <= maxScore {
			count++
		}
	}

	conn.WriteInt64(count)
}

// ZIncrBy handles ZINCRBY command
func (h *ZSetHandler) ZIncrBy(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 4 {
		conn.WriteError("ERR wrong number of arguments for 'zincrby' command")
		return
	}

	key := cmd.Args[1]
	increment, err := strconv.ParseFloat(string(cmd.Args[2]), 64)
	if err != nil {
		conn.WriteError(ErrNotFloat.Error())
		return
	}
	member := cmd.Args[3]
	metaKey := MetaKey(key)

	meta, mErr := h.getMetadata(key, TypeZSet)
	if mErr != nil {
		conn.WriteError(mErr.Error())
		return
	}

	if meta == nil {
		meta = &Metadata{
			Type:    TypeZSet,
			Version: uint64(time.Now().UnixNano()),
			Size:    0,
		}
	}

	zk := &ZSetInternalKey{
		Key:     key,
		Version: meta.Version,
		Member:  member,
	}
	memberKey := zk.Encode()

	var newScore float64
	oldScoreBytes, err := h.db.Get(memberKey)
	if err == bitcask.ErrKeyNotFound {
		newScore = increment
		meta.Size++
	} else if err == nil {
		oldScore := DecodeScore(oldScoreBytes)
		// Delete old score index
		oldScoreKey := &ZSetScoreKey{
			Key:     key,
			Version: meta.Version,
			Score:   oldScore,
			Member:  member,
		}
		_ = h.db.Delete(oldScoreKey.Encode())
		newScore = oldScore + increment
	}

	// Save new score
	if err := h.db.Put(memberKey, EncodeScore(newScore)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	// Save score index
	scoreKey := &ZSetScoreKey{
		Key:     key,
		Version: meta.Version,
		Score:   newScore,
		Member:  member,
	}
	if err := h.db.Put(scoreKey.Encode(), nil); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	if err := h.db.Put(metaKey, EncodeMetadata(meta)); err != nil {
		conn.WriteError("ERR " + err.Error())
		return
	}

	conn.WriteBulkString(strconv.FormatFloat(newScore, 'f', -1, 64))
}

// ZRangeByScore handles ZRANGEBYSCORE command
func (h *ZSetHandler) ZRangeByScore(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) < 4 {
		conn.WriteError("ERR wrong number of arguments for 'zrangebyscore' command")
		return
	}

	key := cmd.Args[1]
	minStr := string(cmd.Args[2])
	maxStr := string(cmd.Args[3])

	var minScore, maxScore float64
	var err error

	if minStr == "-inf" {
		minScore = -1e308
	} else {
		minScore, err = strconv.ParseFloat(minStr, 64)
		if err != nil {
			conn.WriteError(ErrNotFloat.Error())
			return
		}
	}

	if maxStr == "+inf" {
		maxScore = 1e308
	} else {
		maxScore, err = strconv.ParseFloat(maxStr, 64)
		if err != nil {
			conn.WriteError(ErrNotFloat.Error())
			return
		}
	}

	withScores := false
	for i := 4; i < len(cmd.Args); i++ {
		if bytes.ToUpper(cmd.Args[i])[0] == 'W' {
			withScores = true
		}
	}

	meta, mErr := h.getMetadata(key, TypeZSet)
	if mErr != nil {
		conn.WriteError(mErr.Error())
		return
	}
	if meta == nil {
		conn.WriteArray(0)
		return
	}

	members := h.getZSetMembers(key, meta.Version)

	// Filter and sort
	var result []zsetMember
	for _, m := range members {
		if m.score >= minScore && m.score <= maxScore {
			result = append(result, m)
		}
	}

	sort.Slice(result, func(i, j int) bool {
		return result[i].score < result[j].score
	})

	if withScores {
		conn.WriteArray(len(result) * 2)
		for _, m := range result {
			conn.WriteBulk(m.member)
			conn.WriteBulkString(strconv.FormatFloat(m.score, 'f', -1, 64))
		}
	} else {
		conn.WriteArray(len(result))
		for _, m := range result {
			conn.WriteBulk(m.member)
		}
	}
}

// zsetMember is a ZSet member
type zsetMember struct {
	member []byte
	score  float64
}

// getZSetMembers gets all members
func (h *ZSetHandler) getZSetMembers(key []byte, version uint64) []zsetMember {
	prefix := (&ZSetInternalKey{Key: key, Version: version, Member: []byte{}}).Encode()
	items := h.db.ListKeys()

	var members []zsetMember
	for _, k := range items {
		if bytes.HasPrefix(k, prefix) {
			member := k[len(prefix):]
			scoreBytes, err := h.db.Get(k)
			if err == nil {
				score := DecodeScore(scoreBytes)
				members = append(members, zsetMember{
					member: member,
					score:  score,
				})
			}
		}
	}
	return members
}
