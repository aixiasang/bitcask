package server

import (
	"bytes"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/aixiasang/bitcask"
	"github.com/aixiasang/bitcask/redis"
	"github.com/tidwall/redcon"
)

// Server is the Redis protocol server
type Server struct {
	db      *bitcask.DB
	addr    string
	mu      sync.RWMutex
	server  *redcon.Server
	closed  bool
	stopCh  chan struct{} // Used to stop background goroutine

	// Data structure handlers
	strings *redis.StringsHandler
	lists   *redis.ListHandler
	hashes  *redis.HashHandler
	sets    *redis.SetHandler
	zsets   *redis.ZSetHandler
	generic *redis.GenericHandler
}

// New creates a Redis server
func New(db *bitcask.DB, addr string) *Server {
	s := &Server{
		db:     db,
		addr:   addr,
		stopCh: make(chan struct{}),
	}
	// Initialize data type handlers
	s.strings = redis.NewStringsHandler(db)
	s.lists = redis.NewListHandler(db)
	s.hashes = redis.NewHashHandler(db)
	s.sets = redis.NewSetHandler(db)
	s.zsets = redis.NewZSetHandler(db)
	s.generic = redis.NewGenericHandler(db)
	return s
}

// Start starts the server
func (s *Server) Start() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("server is closed")
	}
	s.mu.Unlock()

	// Start background expire cleanup goroutine
	go s.expireCleanup()

	log.Printf("Redis server starting on %s", s.addr)

	s.server = redcon.NewServer(s.addr,
		s.handleCommand,
		s.handleAccept,
		s.handleClose,
	)

	return s.server.ListenAndServe()
}

// Close closes the server
func (s *Server) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true

	// Stop background goroutine
	close(s.stopCh)

	if s.server != nil {
		return s.server.Close()
	}
	return nil
}

// expireCleanup is the background expire cleanup goroutine
func (s *Server) expireCleanup() {
	ticker := time.NewTicker(time.Second * 10)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			log.Println("Expire cleanup goroutine stopped")
			return
		case <-ticker.C:
			s.cleanExpiredKeys()
		}
	}
}

// cleanExpiredKeys cleans expired keys
func (s *Server) cleanExpiredKeys() {
	items := s.db.ListKeys()

	var expiredCount int
	for _, k := range items {
		if !bytes.HasPrefix(k, []byte(redis.MetaPrefix)) {
			continue
		}

		metaValue, err := s.db.Get(k)
		if err != nil {
			continue
		}

		meta := redis.DecodeMetadata(metaValue)
		if meta == nil {
			continue
		}

		if meta.IsExpired() {
			actualKey := k[len(redis.MetaPrefix):]
			s.generic.DeleteDataByType(actualKey, meta)
			_ = s.db.Delete(k)
			expiredCount++
		}
	}

	if expiredCount > 0 {
		log.Printf("Cleaned %d expired keys", expiredCount)
	}
}

// handleAccept handles new connection
func (s *Server) handleAccept(conn redcon.Conn) bool {
	log.Printf("Client connected: %s", conn.RemoteAddr())
	return true
}

// handleClose handles connection close
func (s *Server) handleClose(conn redcon.Conn, err error) {
	if err != nil {
		log.Printf("Client disconnected: %s, error: %v", conn.RemoteAddr(), err)
	} else {
		log.Printf("Client disconnected: %s", conn.RemoteAddr())
	}
}

// handleCommand handles Redis command
func (s *Server) handleCommand(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) == 0 {
		conn.WriteError("ERR empty command")
		return
	}

	command := strings.ToUpper(string(cmd.Args[0]))

	switch command {
	// Connection and server commands
	case "PING":
		s.handlePing(conn, cmd)
	case "ECHO":
		s.handleEcho(conn, cmd)
	case "QUIT":
		s.handleQuit(conn, cmd)
	case "COMMAND":
		s.handleCommandInfo(conn, cmd)
	case "INFO":
		s.handleInfo(conn, cmd)
	case "DBSIZE":
		s.handleDBSize(conn, cmd)
	case "FLUSHDB", "FLUSHALL":
		s.handleFlush(conn, cmd)

	// Generic key commands
	case "DEL":
		s.generic.Del(conn, cmd)
	case "EXISTS":
		s.generic.Exists(conn, cmd)
	case "KEYS":
		s.generic.Keys(conn, cmd)
	case "TYPE":
		s.generic.Type(conn, cmd)
	case "TTL", "PTTL":
		s.generic.TTL(conn, cmd)
	case "EXPIRE", "PEXPIRE":
		s.generic.Expire(conn, cmd)
	case "PERSIST":
		s.generic.Persist(conn, cmd)
	case "RENAME":
		s.generic.Rename(conn, cmd)

	// String commands
	case "SET":
		s.strings.Set(conn, cmd)
	case "GET":
		s.strings.Get(conn, cmd)
	case "SETNX":
		s.strings.SetNX(conn, cmd)
	case "SETEX":
		s.strings.SetEX(conn, cmd)
	case "MSET":
		s.strings.MSet(conn, cmd)
	case "MGET":
		s.strings.MGet(conn, cmd)
	case "INCR":
		s.strings.Incr(conn, cmd)
	case "INCRBY":
		s.strings.IncrBy(conn, cmd)
	case "INCRBYFLOAT":
		s.strings.IncrByFloat(conn, cmd)
	case "DECR":
		s.strings.Decr(conn, cmd)
	case "DECRBY":
		s.strings.DecrBy(conn, cmd)
	case "APPEND":
		s.strings.Append(conn, cmd)
	case "STRLEN":
		s.strings.StrLen(conn, cmd)
	case "GETRANGE":
		s.strings.GetRange(conn, cmd)
	case "SETRANGE":
		s.strings.SetRange(conn, cmd)

	// List commands
	case "LPUSH":
		s.lists.LPush(conn, cmd)
	case "RPUSH":
		s.lists.RPush(conn, cmd)
	case "LPOP":
		s.lists.LPop(conn, cmd)
	case "RPOP":
		s.lists.RPop(conn, cmd)
	case "LLEN":
		s.lists.LLen(conn, cmd)
	case "LRANGE":
		s.lists.LRange(conn, cmd)
	case "LINDEX":
		s.lists.LIndex(conn, cmd)
	case "LSET":
		s.lists.LSet(conn, cmd)
	case "LREM":
		s.lists.LRem(conn, cmd)

	// Hash commands
	case "HSET":
		s.hashes.HSet(conn, cmd)
	case "HGET":
		s.hashes.HGet(conn, cmd)
	case "HDEL":
		s.hashes.HDel(conn, cmd)
	case "HEXISTS":
		s.hashes.HExists(conn, cmd)
	case "HGETALL":
		s.hashes.HGetAll(conn, cmd)
	case "HKEYS":
		s.hashes.HKeys(conn, cmd)
	case "HVALS":
		s.hashes.HVals(conn, cmd)
	case "HLEN":
		s.hashes.HLen(conn, cmd)
	case "HMSET":
		s.hashes.HMSet(conn, cmd)
	case "HMGET":
		s.hashes.HMGet(conn, cmd)
	case "HINCRBY":
		s.hashes.HIncrBy(conn, cmd)
	case "HINCRBYFLOAT":
		s.hashes.HIncrByFloat(conn, cmd)
	case "HSETNX":
		s.hashes.HSetNX(conn, cmd)

	// Set commands
	case "SADD":
		s.sets.SAdd(conn, cmd)
	case "SREM":
		s.sets.SRem(conn, cmd)
	case "SISMEMBER":
		s.sets.SIsMember(conn, cmd)
	case "SMEMBERS":
		s.sets.SMembers(conn, cmd)
	case "SCARD":
		s.sets.SCard(conn, cmd)
	case "SPOP":
		s.sets.SPop(conn, cmd)
	case "SRANDMEMBER":
		s.sets.SRandMember(conn, cmd)
	case "SDIFF":
		s.sets.SDiff(conn, cmd)
	case "SINTER":
		s.sets.SInter(conn, cmd)
	case "SUNION":
		s.sets.SUnion(conn, cmd)

	// ZSet commands
	case "ZADD":
		s.zsets.ZAdd(conn, cmd)
	case "ZREM":
		s.zsets.ZRem(conn, cmd)
	case "ZSCORE":
		s.zsets.ZScore(conn, cmd)
	case "ZRANK":
		s.zsets.ZRank(conn, cmd)
	case "ZREVRANK":
		s.zsets.ZRevRank(conn, cmd)
	case "ZRANGE":
		s.zsets.ZRange(conn, cmd)
	case "ZREVRANGE":
		s.zsets.ZRevRange(conn, cmd)
	case "ZCARD":
		s.zsets.ZCard(conn, cmd)
	case "ZCOUNT":
		s.zsets.ZCount(conn, cmd)
	case "ZINCRBY":
		s.zsets.ZIncrBy(conn, cmd)
	case "ZRANGEBYSCORE":
		s.zsets.ZRangeByScore(conn, cmd)

	default:
		conn.WriteError(fmt.Sprintf("ERR unknown command '%s'", command))
	}
}

// handlePing handles PING command
func (s *Server) handlePing(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) == 1 {
		conn.WriteString("PONG")
	} else if len(cmd.Args) == 2 {
		conn.WriteBulk(cmd.Args[1])
	} else {
		conn.WriteError("ERR wrong number of arguments for 'ping' command")
	}
}

// handleEcho handles ECHO command
func (s *Server) handleEcho(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for 'echo' command")
		return
	}
	conn.WriteBulk(cmd.Args[1])
}

// handleQuit handles QUIT command
func (s *Server) handleQuit(conn redcon.Conn, cmd redcon.Command) {
	conn.WriteString("OK")
	conn.Close()
}

// handleCommandInfo handles COMMAND command
func (s *Server) handleCommandInfo(conn redcon.Conn, cmd redcon.Command) {
	conn.WriteArray(0)
}

// handleInfo handles INFO command
func (s *Server) handleInfo(conn redcon.Conn, cmd redcon.Command) {
	stat := s.db.Stat()
	info := fmt.Sprintf(
		"# Server\r\nredis_version:bitcask-redis\r\n"+
			"# Keyspace\r\ndb0:keys=%d\r\n"+
			"# Data\r\ndata_files:%d\r\n"+
			"disk_size:%d\r\n"+
			"reclaimable_size:%d\r\n",
		stat.KeyNum, stat.DataFileNum, stat.DiskSize, stat.ReclaimableSize,
	)
	conn.WriteBulkString(info)
}

// handleDBSize handles DBSIZE command
func (s *Server) handleDBSize(conn redcon.Conn, cmd redcon.Command) {
	stat := s.db.Stat()
	conn.WriteInt64(int64(stat.KeyNum))
}

// handleFlush handles FLUSHDB/FLUSHALL command
func (s *Server) handleFlush(conn redcon.Conn, cmd redcon.Command) {
	keys := s.db.ListKeys()
	for _, key := range keys {
		_ = s.db.Delete(key)
	}
	conn.WriteString("OK")
}
