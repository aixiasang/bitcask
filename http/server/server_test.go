package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/aixiasang/bitcask"
	"github.com/aixiasang/bitcask/http/client"
	"github.com/stretchr/testify/assert"
)

func setupTestServer(t *testing.T) (*Server, *client.Client, func()) {
	dir, err := os.MkdirTemp("", "bitcask-http-test-*")
	assert.NoError(t, err)

	opts := bitcask.DefaultOptions
	opts.DirPath = dir

	db, err := bitcask.Open(opts)
	assert.NoError(t, err)

	server := New(db, ":0")

	// Use httptest to create test server
	mux := setupMux(server)
	ts := httptest.NewServer(mux)

	c := client.New(ts.URL)

	cleanup := func() {
		ts.Close()
		db.Close()
		os.RemoveAll(dir)
	}

	return server, c, cleanup
}

func setupMux(s *Server) *httpMux {
	return &httpMux{server: s}
}

type httpMux struct {
	server *Server
}

func (m *httpMux) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path

	switch {
	case path == "/health":
		m.server.handleHealth(w, r)
	case len(path) >= 11 && path[:11] == "/api/v1/kv/":
		m.server.handleKV(w, r)
	case path == "/api/v1/keys":
		m.server.handleKeys(w, r)
	case path == "/api/v1/batch":
		m.server.handleBatch(w, r)
	case path == "/api/v1/stat":
		m.server.handleStat(w, r)
	case path == "/api/v1/merge":
		m.server.handleMerge(w, r)
	case len(path) >= 14 && path[:14] == "/api/v1/redis/":
		m.server.redisLayer.Handle(w, r)
	default:
		w.WriteHeader(404)
	}
}

func TestHTTP_KV_Operations(t *testing.T) {
	_, c, cleanup := setupTestServer(t)
	defer cleanup()

	// Test Put
	err := c.Put("key1", "value1")
	assert.NoError(t, err)

	// Test Get
	value, err := c.Get("key1")
	assert.NoError(t, err)
	assert.Equal(t, "value1", value)

	// Test Delete
	err = c.Delete("key1")
	assert.NoError(t, err)

	// Test Get after delete
	_, err = c.Get("key1")
	assert.Error(t, err)
}

func TestHTTP_Keys(t *testing.T) {
	_, c, cleanup := setupTestServer(t)
	defer cleanup()

	// Put some keys
	for i := 0; i < 5; i++ {
		err := c.Put(fmt.Sprintf("key%d", i), fmt.Sprintf("value%d", i))
		assert.NoError(t, err)
	}

	// Test Keys
	keys, err := c.Keys("", 0)
	assert.NoError(t, err)
	assert.Len(t, keys, 5)

	// Test Keys with prefix
	keys, err = c.Keys("key", 3)
	assert.NoError(t, err)
	assert.Len(t, keys, 3)
}

func TestHTTP_Batch(t *testing.T) {
	_, c, cleanup := setupTestServer(t)
	defer cleanup()

	// Batch put
	ops := []client.BatchOperation{
		{Op: "put", Key: "batch1", Value: "value1"},
		{Op: "put", Key: "batch2", Value: "value2"},
		{Op: "put", Key: "batch3", Value: "value3"},
	}
	err := c.Batch(ops)
	assert.NoError(t, err)

	// Verify
	value, err := c.Get("batch1")
	assert.NoError(t, err)
	assert.Equal(t, "value1", value)

	// Batch delete
	ops = []client.BatchOperation{
		{Op: "delete", Key: "batch1"},
		{Op: "delete", Key: "batch2"},
	}
	err = c.Batch(ops)
	assert.NoError(t, err)

	// Verify
	_, err = c.Get("batch1")
	assert.Error(t, err)
}

func TestHTTP_Stat(t *testing.T) {
	_, c, cleanup := setupTestServer(t)
	defer cleanup()

	stat, err := c.Stat()
	assert.NoError(t, err)
	assert.NotNil(t, stat)
	assert.Contains(t, stat, "key_num")
}

func TestHTTP_Health(t *testing.T) {
	_, c, cleanup := setupTestServer(t)
	defer cleanup()

	err := c.Health()
	assert.NoError(t, err)
}

func TestHTTP_Redis_String(t *testing.T) {
	_, c, cleanup := setupTestServer(t)
	defer cleanup()

	redis := c.Redis()

	// Test SET/GET
	err := redis.Set("rkey1", "rvalue1")
	assert.NoError(t, err)

	value, err := redis.Get("rkey1")
	assert.NoError(t, err)
	assert.Equal(t, "rvalue1", value)

	// Test INCR
	err = redis.Set("counter", "10")
	assert.NoError(t, err)

	count, err := redis.Incr("counter")
	assert.NoError(t, err)
	assert.Equal(t, int64(11), count)

	// Test DEL
	deleted, err := redis.Del("rkey1")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), deleted)
}

func TestHTTP_Redis_Hash(t *testing.T) {
	_, c, cleanup := setupTestServer(t)
	defer cleanup()

	redis := c.Redis()

	// Test HSET/HGET
	added, err := redis.HSet("hash1", "field1", "value1")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), added)

	value, err := redis.HGet("hash1", "field1")
	assert.NoError(t, err)
	assert.Equal(t, "value1", value)

	// Test HGETALL
	redis.HSet("hash1", "field2", "value2")
	all, err := redis.HGetAll("hash1")
	assert.NoError(t, err)
	assert.Len(t, all, 2)

	// Test HLEN
	length, err := redis.HLen("hash1")
	assert.NoError(t, err)
	assert.Equal(t, int64(2), length)
}

func TestHTTP_Redis_List(t *testing.T) {
	_, c, cleanup := setupTestServer(t)
	defer cleanup()

	redis := c.Redis()

	// Test LPUSH/RPUSH
	length, err := redis.LPush("list1", "a", "b", "c")
	assert.NoError(t, err)
	assert.Equal(t, int64(3), length)

	length, err = redis.RPush("list1", "d", "e")
	assert.NoError(t, err)
	assert.Equal(t, int64(5), length)

	// Test LRANGE
	values, err := redis.LRange("list1", 0, -1)
	assert.NoError(t, err)
	assert.Len(t, values, 5)

	// Test LPOP/RPOP
	value, err := redis.LPop("list1")
	assert.NoError(t, err)
	assert.NotEmpty(t, value)

	value, err = redis.RPop("list1")
	assert.NoError(t, err)
	assert.NotEmpty(t, value)

	// Test LLEN
	length, err = redis.LLen("list1")
	assert.NoError(t, err)
	assert.Equal(t, int64(3), length)
}

func TestHTTP_Redis_Set(t *testing.T) {
	_, c, cleanup := setupTestServer(t)
	defer cleanup()

	redis := c.Redis()

	// Test SADD
	added, err := redis.SAdd("set1", "a", "b", "c")
	assert.NoError(t, err)
	assert.Equal(t, int64(3), added)

	// Test SISMEMBER
	exists, err := redis.SIsMember("set1", "a")
	assert.NoError(t, err)
	assert.True(t, exists)

	exists, err = redis.SIsMember("set1", "x")
	assert.NoError(t, err)
	assert.False(t, exists)

	// Test SMEMBERS
	members, err := redis.SMembers("set1")
	assert.NoError(t, err)
	assert.Len(t, members, 3)

	// Test SCARD
	count, err := redis.SCard("set1")
	assert.NoError(t, err)
	assert.Equal(t, int64(3), count)

	// Test SREM
	removed, err := redis.SRem("set1", "a")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), removed)
}

func TestHTTP_Redis_ZSet(t *testing.T) {
	_, c, cleanup := setupTestServer(t)
	defer cleanup()

	redis := c.Redis()

	// Test ZADD
	added, err := redis.ZAdd("zset1", map[string]float64{
		"a": 1.0,
		"b": 2.0,
		"c": 3.0,
	})
	assert.NoError(t, err)
	assert.Equal(t, int64(3), added)

	// Test ZSCORE
	score, exists, err := redis.ZScore("zset1", "b")
	assert.NoError(t, err)
	assert.True(t, exists)
	assert.Equal(t, 2.0, score)

	// Test ZRANK
	rank, exists, err := redis.ZRank("zset1", "b")
	assert.NoError(t, err)
	assert.True(t, exists)
	assert.Equal(t, int64(1), rank)

	// Test ZRANGE
	members, err := redis.ZRange("zset1", 0, -1)
	assert.NoError(t, err)
	assert.Len(t, members, 3)

	// Test ZCARD
	count, err := redis.ZCard("zset1")
	assert.NoError(t, err)
	assert.Equal(t, int64(3), count)

	// Test ZREM
	removed, err := redis.ZRem("zset1", "a")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), removed)
}

func TestHTTP_Redis_TTL(t *testing.T) {
	_, c, cleanup := setupTestServer(t)
	defer cleanup()

	redis := c.Redis()

	// Set with expire
	err := redis.SetEX("expkey", 100, "value")
	assert.NoError(t, err)

	// Test TTL
	ttl, err := redis.TTL("expkey")
	assert.NoError(t, err)
	assert.True(t, ttl > 0 && ttl <= 100)

	// Test EXPIRE
	redis.Set("key2", "value2")
	ok, err := redis.Expire("key2", 60)
	assert.NoError(t, err)
	assert.True(t, ok)

	// Test PERSIST
	ok, err = redis.Persist("key2")
	assert.NoError(t, err)
	assert.True(t, ok)

	ttl, err = redis.TTL("key2")
	assert.NoError(t, err)
	assert.Equal(t, int64(-1), ttl)
}

func TestHTTP_Redis_Ping(t *testing.T) {
	_, c, cleanup := setupTestServer(t)
	defer cleanup()

	redis := c.Redis()

	pong, err := redis.Ping()
	assert.NoError(t, err)
	assert.Equal(t, "PONG", pong)
}
