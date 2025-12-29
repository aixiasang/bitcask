package redis

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/aixiasang/bitcask"
)

// HTTPHandler is the Redis HTTP handler
type HTTPHandler struct {
	db      *bitcask.DB
	strings *StringsHandler
	lists   *ListHandler
	hashes  *HashHandler
	sets    *SetHandler
	zsets   *ZSetHandler
	generic *GenericHandler
}

// NewHTTPHandler creates a Redis HTTP handler
func NewHTTPHandler(db *bitcask.DB) *HTTPHandler {
	return &HTTPHandler{
		db:      db,
		strings: NewStringsHandler(db),
		lists:   NewListHandler(db),
		hashes:  NewHashHandler(db),
		sets:    NewSetHandler(db),
		zsets:   NewZSetHandler(db),
		generic: NewGenericHandler(db),
	}
}

// HTTPRequest is the Redis command request
type HTTPRequest struct {
	Command string   `json:"command"`
	Args    []string `json:"args"`
}

// HTTPResponse is the Redis command response
type HTTPResponse struct {
	Success bool        `json:"success"`
	Result  interface{} `json:"result,omitempty"`
	Error   string      `json:"error,omitempty"`
}

// Handle processes Redis HTTP requests
// Route: /api/v1/redis/{command}
// Or POST /api/v1/redis/ with body {"command": "GET", "args": ["key"]}
func (h *HTTPHandler) Handle(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/redis/")
	parts := strings.Split(path, "/")

	var command string
	var args []string

	if r.Method == "POST" && (path == "" || path == "/") {
		// POST request, read command from body
		var req HTTPRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			h.writeError(w, http.StatusBadRequest, "invalid JSON")
			return
		}
		defer r.Body.Close()
		command = strings.ToUpper(req.Command)
		args = req.Args
	} else {
		// RESTful style request
		command = strings.ToUpper(parts[0])
		args = parts[1:]

		// Merge URL query parameters
		for key, values := range r.URL.Query() {
			for _, v := range values {
				args = append(args, key+"="+v)
			}
		}
	}

	h.executeCommand(w, command, args)
}

// writeJSON writes JSON response
func (h *HTTPHandler) writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

// writeSuccess writes success response
func (h *HTTPHandler) writeSuccess(w http.ResponseWriter, result interface{}) {
	h.writeJSON(w, http.StatusOK, HTTPResponse{Success: true, Result: result})
}

// writeError writes error response
func (h *HTTPHandler) writeError(w http.ResponseWriter, status int, err string) {
	h.writeJSON(w, status, HTTPResponse{Success: false, Error: err})
}

// executeCommand executes Redis command
func (h *HTTPHandler) executeCommand(w http.ResponseWriter, command string, args []string) {
	switch command {
	// String commands
	case "GET":
		h.handleGet(w, args)
	case "SET":
		h.handleSet(w, args)
	case "SETNX":
		h.handleSetNX(w, args)
	case "SETEX":
		h.handleSetEX(w, args)
	case "MSET":
		h.handleMSet(w, args)
	case "MGET":
		h.handleMGet(w, args)
	case "INCR":
		h.handleIncr(w, args)
	case "INCRBY":
		h.handleIncrBy(w, args)
	case "DECR":
		h.handleDecr(w, args)
	case "DECRBY":
		h.handleDecrBy(w, args)
	case "APPEND":
		h.handleAppend(w, args)
	case "STRLEN":
		h.handleStrLen(w, args)

	// Generic commands
	case "DEL":
		h.handleDel(w, args)
	case "EXISTS":
		h.handleExists(w, args)
	case "KEYS":
		h.handleKeys(w, args)
	case "TYPE":
		h.handleType(w, args)
	case "TTL":
		h.handleTTL(w, args)
	case "EXPIRE":
		h.handleExpire(w, args)
	case "PERSIST":
		h.handlePersist(w, args)
	case "RENAME":
		h.handleRename(w, args)

	// Hash commands
	case "HSET":
		h.handleHSet(w, args)
	case "HGET":
		h.handleHGet(w, args)
	case "HDEL":
		h.handleHDel(w, args)
	case "HEXISTS":
		h.handleHExists(w, args)
	case "HGETALL":
		h.handleHGetAll(w, args)
	case "HKEYS":
		h.handleHKeys(w, args)
	case "HVALS":
		h.handleHVals(w, args)
	case "HLEN":
		h.handleHLen(w, args)

	// List commands
	case "LPUSH":
		h.handleLPush(w, args)
	case "RPUSH":
		h.handleRPush(w, args)
	case "LPOP":
		h.handleLPop(w, args)
	case "RPOP":
		h.handleRPop(w, args)
	case "LLEN":
		h.handleLLen(w, args)
	case "LRANGE":
		h.handleLRange(w, args)
	case "LINDEX":
		h.handleLIndex(w, args)

	// Set commands
	case "SADD":
		h.handleSAdd(w, args)
	case "SREM":
		h.handleSRem(w, args)
	case "SISMEMBER":
		h.handleSIsMember(w, args)
	case "SMEMBERS":
		h.handleSMembers(w, args)
	case "SCARD":
		h.handleSCard(w, args)

	// ZSet commands
	case "ZADD":
		h.handleZAdd(w, args)
	case "ZREM":
		h.handleZRem(w, args)
	case "ZSCORE":
		h.handleZScore(w, args)
	case "ZRANK":
		h.handleZRank(w, args)
	case "ZRANGE":
		h.handleZRange(w, args)
	case "ZCARD":
		h.handleZCard(w, args)

	// PING
	case "PING":
		h.writeSuccess(w, "PONG")

	default:
		h.writeError(w, http.StatusBadRequest, "unknown command: "+command)
	}
}

// ===== String commands =====

func (h *HTTPHandler) handleGet(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "GET requires 1 argument")
		return
	}
	value, err := h.strings.GetValue([]byte(args[0]))
	if err != nil {
		if err == bitcask.ErrKeyNotFound {
			h.writeSuccess(w, nil)
		} else {
			h.writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}
	h.writeSuccess(w, string(value))
}

func (h *HTTPHandler) handleSet(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "SET requires at least 2 arguments")
		return
	}
	var ttl time.Duration
	// Parse optional EX parameter
	for i := 2; i < len(args); i++ {
		if strings.ToUpper(args[i]) == "EX" && i+1 < len(args) {
			seconds, err := strconv.ParseInt(args[i+1], 10, 64)
			if err == nil {
				ttl = time.Duration(seconds) * time.Second
			}
		}
	}
	if err := h.strings.SetValue([]byte(args[0]), []byte(args[1]), ttl); err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, "OK")
}

func (h *HTTPHandler) handleSetNX(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "SETNX requires 2 arguments")
		return
	}
	ok, err := h.strings.SetNXValue([]byte(args[0]), []byte(args[1]))
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if ok {
		h.writeSuccess(w, 1)
	} else {
		h.writeSuccess(w, 0)
	}
}

func (h *HTTPHandler) handleSetEX(w http.ResponseWriter, args []string) {
	if len(args) < 3 {
		h.writeError(w, http.StatusBadRequest, "SETEX requires 3 arguments")
		return
	}
	seconds, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid seconds")
		return
	}
	if err := h.strings.SetValue([]byte(args[0]), []byte(args[2]), time.Duration(seconds)*time.Second); err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, "OK")
}

func (h *HTTPHandler) handleMSet(w http.ResponseWriter, args []string) {
	if len(args) < 2 || len(args)%2 != 0 {
		h.writeError(w, http.StatusBadRequest, "MSET requires even number of arguments")
		return
	}
	pairs := make(map[string]string)
	for i := 0; i < len(args); i += 2 {
		pairs[args[i]] = args[i+1]
	}
	if err := h.strings.MSetValue(pairs); err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, "OK")
}

func (h *HTTPHandler) handleMGet(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "MGET requires at least 1 argument")
		return
	}
	result := make([]interface{}, len(args))
	for i, key := range args {
		value, err := h.strings.GetValue([]byte(key))
		if err != nil {
			result[i] = nil
		} else {
			result[i] = string(value)
		}
	}
	h.writeSuccess(w, result)
}

func (h *HTTPHandler) handleIncr(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "INCR requires 1 argument")
		return
	}
	val, err := h.strings.IncrByValue([]byte(args[0]), 1)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, val)
}

func (h *HTTPHandler) handleIncrBy(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "INCRBY requires 2 arguments")
		return
	}
	increment, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid increment")
		return
	}
	val, err := h.strings.IncrByValue([]byte(args[0]), increment)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, val)
}

func (h *HTTPHandler) handleDecr(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "DECR requires 1 argument")
		return
	}
	val, err := h.strings.IncrByValue([]byte(args[0]), -1)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, val)
}

func (h *HTTPHandler) handleDecrBy(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "DECRBY requires 2 arguments")
		return
	}
	decrement, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid decrement")
		return
	}
	val, err := h.strings.IncrByValue([]byte(args[0]), -decrement)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, val)
}

func (h *HTTPHandler) handleAppend(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "APPEND requires 2 arguments")
		return
	}
	length, err := h.strings.AppendValue([]byte(args[0]), []byte(args[1]))
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, length)
}

func (h *HTTPHandler) handleStrLen(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "STRLEN requires 1 argument")
		return
	}
	length, err := h.strings.StrLenValue([]byte(args[0]))
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, length)
}

// ===== Generic commands =====

func (h *HTTPHandler) handleDel(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "DEL requires at least 1 argument")
		return
	}
	count := 0
	for _, key := range args {
		if err := h.generic.DelKey([]byte(key)); err == nil {
			count++
		}
	}
	h.writeSuccess(w, count)
}

func (h *HTTPHandler) handleExists(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "EXISTS requires at least 1 argument")
		return
	}
	count := 0
	for _, key := range args {
		if h.generic.ExistsKey([]byte(key)) {
			count++
		}
	}
	h.writeSuccess(w, count)
}

func (h *HTTPHandler) handleKeys(w http.ResponseWriter, args []string) {
	pattern := "*"
	if len(args) > 0 {
		pattern = args[0]
	}
	keys := h.generic.KeysMatch(pattern)
	h.writeSuccess(w, keys)
}

func (h *HTTPHandler) handleType(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "TYPE requires 1 argument")
		return
	}
	typeName := h.generic.TypeOf([]byte(args[0]))
	h.writeSuccess(w, typeName)
}

func (h *HTTPHandler) handleTTL(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "TTL requires 1 argument")
		return
	}
	ttl := h.generic.TTLValue([]byte(args[0]))
	h.writeSuccess(w, ttl)
}

func (h *HTTPHandler) handleExpire(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "EXPIRE requires 2 arguments")
		return
	}
	seconds, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid seconds")
		return
	}
	ok, err := h.generic.ExpireKey([]byte(args[0]), time.Duration(seconds)*time.Second)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if ok {
		h.writeSuccess(w, 1)
	} else {
		h.writeSuccess(w, 0)
	}
}

func (h *HTTPHandler) handlePersist(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "PERSIST requires 1 argument")
		return
	}
	ok, err := h.generic.PersistKey([]byte(args[0]))
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if ok {
		h.writeSuccess(w, 1)
	} else {
		h.writeSuccess(w, 0)
	}
}

func (h *HTTPHandler) handleRename(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "RENAME requires 2 arguments")
		return
	}
	if err := h.generic.RenameKey([]byte(args[0]), []byte(args[1])); err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, "OK")
}

// ===== Hash commands =====

func (h *HTTPHandler) handleHSet(w http.ResponseWriter, args []string) {
	if len(args) < 3 {
		h.writeError(w, http.StatusBadRequest, "HSET requires at least 3 arguments")
		return
	}
	fields := make(map[string]string)
	for i := 1; i+1 < len(args); i += 2 {
		fields[args[i]] = args[i+1]
	}
	count, err := h.hashes.HSetValue([]byte(args[0]), fields)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, count)
}

func (h *HTTPHandler) handleHGet(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "HGET requires 2 arguments")
		return
	}
	value, err := h.hashes.HGetValue([]byte(args[0]), []byte(args[1]))
	if err != nil {
		h.writeSuccess(w, nil)
		return
	}
	h.writeSuccess(w, string(value))
}

func (h *HTTPHandler) handleHDel(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "HDEL requires at least 2 arguments")
		return
	}
	fields := make([][]byte, len(args)-1)
	for i := 1; i < len(args); i++ {
		fields[i-1] = []byte(args[i])
	}
	count, err := h.hashes.HDelValue([]byte(args[0]), fields)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, count)
}

func (h *HTTPHandler) handleHExists(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "HEXISTS requires 2 arguments")
		return
	}
	exists := h.hashes.HExistsValue([]byte(args[0]), []byte(args[1]))
	if exists {
		h.writeSuccess(w, 1)
	} else {
		h.writeSuccess(w, 0)
	}
}

func (h *HTTPHandler) handleHGetAll(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "HGETALL requires 1 argument")
		return
	}
	result, err := h.hashes.HGetAllValue([]byte(args[0]))
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, result)
}

func (h *HTTPHandler) handleHKeys(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "HKEYS requires 1 argument")
		return
	}
	keys, err := h.hashes.HKeysValue([]byte(args[0]))
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, keys)
}

func (h *HTTPHandler) handleHVals(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "HVALS requires 1 argument")
		return
	}
	vals, err := h.hashes.HValsValue([]byte(args[0]))
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, vals)
}

func (h *HTTPHandler) handleHLen(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "HLEN requires 1 argument")
		return
	}
	length := h.hashes.HLenValue([]byte(args[0]))
	h.writeSuccess(w, length)
}

// ===== List commands =====

func (h *HTTPHandler) handleLPush(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "LPUSH requires at least 2 arguments")
		return
	}
	values := make([][]byte, len(args)-1)
	for i := 1; i < len(args); i++ {
		values[i-1] = []byte(args[i])
	}
	length, err := h.lists.LPushValue([]byte(args[0]), values)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, length)
}

func (h *HTTPHandler) handleRPush(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "RPUSH requires at least 2 arguments")
		return
	}
	values := make([][]byte, len(args)-1)
	for i := 1; i < len(args); i++ {
		values[i-1] = []byte(args[i])
	}
	length, err := h.lists.RPushValue([]byte(args[0]), values)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, length)
}

func (h *HTTPHandler) handleLPop(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "LPOP requires 1 argument")
		return
	}
	value, err := h.lists.LPopValue([]byte(args[0]))
	if err != nil {
		h.writeSuccess(w, nil)
		return
	}
	h.writeSuccess(w, string(value))
}

func (h *HTTPHandler) handleRPop(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "RPOP requires 1 argument")
		return
	}
	value, err := h.lists.RPopValue([]byte(args[0]))
	if err != nil {
		h.writeSuccess(w, nil)
		return
	}
	h.writeSuccess(w, string(value))
}

func (h *HTTPHandler) handleLLen(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "LLEN requires 1 argument")
		return
	}
	length := h.lists.LLenValue([]byte(args[0]))
	h.writeSuccess(w, length)
}

func (h *HTTPHandler) handleLRange(w http.ResponseWriter, args []string) {
	if len(args) < 3 {
		h.writeError(w, http.StatusBadRequest, "LRANGE requires 3 arguments")
		return
	}
	start, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid start")
		return
	}
	stop, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid stop")
		return
	}
	values, err := h.lists.LRangeValue([]byte(args[0]), start, stop)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, values)
}

func (h *HTTPHandler) handleLIndex(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "LINDEX requires 2 arguments")
		return
	}
	index, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid index")
		return
	}
	value, err := h.lists.LIndexValue([]byte(args[0]), index)
	if err != nil {
		h.writeSuccess(w, nil)
		return
	}
	h.writeSuccess(w, string(value))
}

// ===== Set commands =====

func (h *HTTPHandler) handleSAdd(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "SADD requires at least 2 arguments")
		return
	}
	members := make([][]byte, len(args)-1)
	for i := 1; i < len(args); i++ {
		members[i-1] = []byte(args[i])
	}
	count, err := h.sets.SAddValue([]byte(args[0]), members)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, count)
}

func (h *HTTPHandler) handleSRem(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "SREM requires at least 2 arguments")
		return
	}
	members := make([][]byte, len(args)-1)
	for i := 1; i < len(args); i++ {
		members[i-1] = []byte(args[i])
	}
	count, err := h.sets.SRemValue([]byte(args[0]), members)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, count)
}

func (h *HTTPHandler) handleSIsMember(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "SISMEMBER requires 2 arguments")
		return
	}
	exists := h.sets.SIsMemberValue([]byte(args[0]), []byte(args[1]))
	if exists {
		h.writeSuccess(w, 1)
	} else {
		h.writeSuccess(w, 0)
	}
}

func (h *HTTPHandler) handleSMembers(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "SMEMBERS requires 1 argument")
		return
	}
	members, err := h.sets.SMembersValue([]byte(args[0]))
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, members)
}

func (h *HTTPHandler) handleSCard(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "SCARD requires 1 argument")
		return
	}
	count := h.sets.SCardValue([]byte(args[0]))
	h.writeSuccess(w, count)
}

// ===== ZSet commands =====

func (h *HTTPHandler) handleZAdd(w http.ResponseWriter, args []string) {
	if len(args) < 3 || (len(args)-1)%2 != 0 {
		h.writeError(w, http.StatusBadRequest, "ZADD requires key and score-member pairs")
		return
	}
	members := make(map[string]float64)
	for i := 1; i+1 < len(args); i += 2 {
		score, err := strconv.ParseFloat(args[i], 64)
		if err != nil {
			h.writeError(w, http.StatusBadRequest, "invalid score")
			return
		}
		members[args[i+1]] = score
	}
	count, err := h.zsets.ZAddValue([]byte(args[0]), members)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, count)
}

func (h *HTTPHandler) handleZRem(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "ZREM requires at least 2 arguments")
		return
	}
	members := make([][]byte, len(args)-1)
	for i := 1; i < len(args); i++ {
		members[i-1] = []byte(args[i])
	}
	count, err := h.zsets.ZRemValue([]byte(args[0]), members)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, count)
}

func (h *HTTPHandler) handleZScore(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "ZSCORE requires 2 arguments")
		return
	}
	score, exists := h.zsets.ZScoreValue([]byte(args[0]), []byte(args[1]))
	if !exists {
		h.writeSuccess(w, nil)
		return
	}
	h.writeSuccess(w, score)
}

func (h *HTTPHandler) handleZRank(w http.ResponseWriter, args []string) {
	if len(args) < 2 {
		h.writeError(w, http.StatusBadRequest, "ZRANK requires 2 arguments")
		return
	}
	rank, exists := h.zsets.ZRankValue([]byte(args[0]), []byte(args[1]))
	if !exists {
		h.writeSuccess(w, nil)
		return
	}
	h.writeSuccess(w, rank)
}

func (h *HTTPHandler) handleZRange(w http.ResponseWriter, args []string) {
	if len(args) < 3 {
		h.writeError(w, http.StatusBadRequest, "ZRANGE requires 3 arguments")
		return
	}
	start, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid start")
		return
	}
	stop, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid stop")
		return
	}
	withScores := len(args) > 3 && strings.ToUpper(args[3]) == "WITHSCORES"
	members, err := h.zsets.ZRangeValue([]byte(args[0]), start, stop, withScores)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.writeSuccess(w, members)
}

func (h *HTTPHandler) handleZCard(w http.ResponseWriter, args []string) {
	if len(args) < 1 {
		h.writeError(w, http.StatusBadRequest, "ZCARD requires 1 argument")
		return
	}
	count := h.zsets.ZCardValue([]byte(args[0]))
	h.writeSuccess(w, count)
}
