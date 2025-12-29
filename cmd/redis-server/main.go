package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/aixiasang/bitcask"
	redisserver "github.com/aixiasang/bitcask/redis/server"
)

func main() {
	var (
		dataDir   = flag.String("dir", "./redis-data", "data directory")
		redisAddr = flag.String("addr", ":6379", "Redis server address")
		syncWrite = flag.Bool("sync", false, "sync on every write")
	)
	flag.Parse()

	// Create data directory
	if err := os.MkdirAll(*dataDir, 0755); err != nil {
		log.Fatalf("failed to create data directory: %v", err)
	}

	// Open database
	opts := bitcask.DefaultOptions
	opts.DirPath = *dataDir
	opts.SyncWrites = *syncWrite

	db, err := bitcask.Open(opts)
	if err != nil {
		log.Fatalf("failed to open database: %v", err)
	}

	// Create Redis server
	server := redisserver.New(db, *redisAddr)

	// Handle graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		log.Println("shutting down server...")
		server.Close()
		db.Close()
		os.Exit(0)
	}()

	// Start server
	log.Printf("Bitcask Redis server started")
	log.Printf("  Data directory: %s", *dataDir)
	log.Printf("  Redis address: %s", *redisAddr)
	log.Printf("  Sync writes: %v", *syncWrite)
	log.Println()
	log.Println("Supported commands:")
	log.Println("  String: GET, SET, SETNX, SETEX, MSET, MGET, INCR, INCRBY, DECR, DECRBY, APPEND, STRLEN")
	log.Println("  Hash:   HSET, HGET, HDEL, HEXISTS, HGETALL, HKEYS, HVALS, HLEN, HMSET, HMGET")
	log.Println("  List:   LPUSH, RPUSH, LPOP, RPOP, LLEN, LRANGE, LINDEX, LSET, LREM")
	log.Println("  Set:    SADD, SREM, SISMEMBER, SMEMBERS, SCARD, SPOP, SRANDMEMBER, SDIFF, SINTER, SUNION")
	log.Println("  ZSet:   ZADD, ZREM, ZSCORE, ZRANK, ZREVRANK, ZRANGE, ZREVRANGE, ZCARD, ZCOUNT, ZINCRBY")
	log.Println("  Key:    DEL, EXISTS, KEYS, TYPE, TTL, PTTL, EXPIRE, PEXPIRE, PERSIST, RENAME")
	log.Println("  Server: PING, ECHO, QUIT, INFO, DBSIZE, FLUSHDB")
	log.Println()
	log.Println("Connect with redis-cli: redis-cli -p 6379")

	if err := server.Start(); err != nil {
		log.Fatalf("failed to start server: %v", err)
	}
}
