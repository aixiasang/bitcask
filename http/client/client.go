package client

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

// Client HTTP client
type Client struct {
	baseURL    string
	httpClient *http.Client
}

// New creates HTTP client
func New(baseURL string) *Client {
	return &Client{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

// NewWithTimeout creates HTTP client with timeout config
func NewWithTimeout(baseURL string, timeout time.Duration) *Client {
	return &Client{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

// Response common response structure
type Response struct {
	Success bool        `json:"success"`
	Data    interface{} `json:"data,omitempty"`
	Error   string      `json:"error,omitempty"`
}

// BatchOperation batch operation
type BatchOperation struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value"`
}

// RedisRequest Redis command request
type RedisRequest struct {
	Command string   `json:"command"`
	Args    []string `json:"args"`
}

// RedisResponse Redis command response
type RedisResponse struct {
	Success bool        `json:"success"`
	Result  interface{} `json:"result,omitempty"`
	Error   string      `json:"error,omitempty"`
}

// ==================== KV Operations ====================

// Get gets value
func (c *Client) Get(key string) (string, error) {
	resp, err := c.doRequest("GET", "/api/v1/kv/"+url.PathEscape(key), nil)
	if err != nil {
		return "", err
	}

	data, ok := resp.Data.(map[string]interface{})
	if !ok {
		return "", fmt.Errorf("invalid response format")
	}

	value, ok := data["value"].(string)
	if !ok {
		return "", fmt.Errorf("invalid value format")
	}

	return value, nil
}

// GetRaw gets raw byte value
func (c *Client) GetRaw(key string) ([]byte, error) {
	reqURL := fmt.Sprintf("%s/api/v1/kv/%s?raw=true", c.baseURL, url.PathEscape(key))
	resp, err := c.httpClient.Get(reqURL)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("request failed: %d", resp.StatusCode)
	}

	return io.ReadAll(resp.Body)
}

// Put sets value
func (c *Client) Put(key, value string) error {
	body := map[string]string{"value": value}
	_, err := c.doRequest("PUT", "/api/v1/kv/"+url.PathEscape(key), body)
	return err
}

// Delete deletes key
func (c *Client) Delete(key string) error {
	_, err := c.doRequest("DELETE", "/api/v1/kv/"+url.PathEscape(key), nil)
	return err
}

// Keys gets all keys
func (c *Client) Keys(prefix string, limit int) ([]string, error) {
	path := "/api/v1/keys"
	if prefix != "" || limit > 0 {
		params := url.Values{}
		if prefix != "" {
			params.Set("prefix", prefix)
		}
		if limit > 0 {
			params.Set("limit", fmt.Sprintf("%d", limit))
		}
		path += "?" + params.Encode()
	}

	resp, err := c.doRequest("GET", path, nil)
	if err != nil {
		return nil, err
	}

	data, ok := resp.Data.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("invalid response format")
	}

	keysRaw, ok := data["keys"].([]interface{})
	if !ok {
		return []string{}, nil
	}

	keys := make([]string, len(keysRaw))
	for i, k := range keysRaw {
		keys[i] = k.(string)
	}

	return keys, nil
}

// Batch batch operations
func (c *Client) Batch(operations []BatchOperation) error {
	body := struct {
		Operations []BatchOperation `json:"operations"`
	}{Operations: operations}
	_, err := c.doRequest("POST", "/api/v1/batch", body)
	return err
}

// Stat gets statistics
func (c *Client) Stat() (map[string]interface{}, error) {
	resp, err := c.doRequest("GET", "/api/v1/stat", nil)
	if err != nil {
		return nil, err
	}

	data, ok := resp.Data.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("invalid response format")
	}

	return data, nil
}

// Merge triggers merge
func (c *Client) Merge() error {
	_, err := c.doRequest("POST", "/api/v1/merge", nil)
	return err
}

// Health health check
func (c *Client) Health() error {
	_, err := c.doRequest("GET", "/health", nil)
	return err
}

// ==================== Redis Operations ====================

// RedisClient Redis command client
type RedisClient struct {
	client *Client
}

// Redis gets Redis client
func (c *Client) Redis() *RedisClient {
	return &RedisClient{client: c}
}

// Execute executes Redis command
func (r *RedisClient) Execute(command string, args ...string) (interface{}, error) {
	body := RedisRequest{
		Command: command,
		Args:    args,
	}

	reqURL := r.client.baseURL + "/api/v1/redis/"
	jsonBody, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequest("POST", reqURL, bytes.NewReader(jsonBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := r.client.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var result RedisResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}

	if !result.Success {
		return nil, fmt.Errorf("%s", result.Error)
	}

	return result.Result, nil
}

// String commands
func (r *RedisClient) Get(key string) (string, error) {
	result, err := r.Execute("GET", key)
	if err != nil {
		return "", err
	}
	if result == nil {
		return "", nil
	}
	return result.(string), nil
}

func (r *RedisClient) Set(key, value string) error {
	_, err := r.Execute("SET", key, value)
	return err
}

func (r *RedisClient) SetEX(key string, seconds int64, value string) error {
	_, err := r.Execute("SETEX", key, fmt.Sprintf("%d", seconds), value)
	return err
}

func (r *RedisClient) SetNX(key, value string) (bool, error) {
	result, err := r.Execute("SETNX", key, value)
	if err != nil {
		return false, err
	}
	return result.(float64) == 1, nil
}

func (r *RedisClient) MSet(pairs map[string]string) error {
	args := make([]string, 0, len(pairs)*2)
	for k, v := range pairs {
		args = append(args, k, v)
	}
	_, err := r.Execute("MSET", args...)
	return err
}

func (r *RedisClient) MGet(keys ...string) ([]interface{}, error) {
	result, err := r.Execute("MGET", keys...)
	if err != nil {
		return nil, err
	}
	return result.([]interface{}), nil
}

func (r *RedisClient) Incr(key string) (int64, error) {
	result, err := r.Execute("INCR", key)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) IncrBy(key string, increment int64) (int64, error) {
	result, err := r.Execute("INCRBY", key, fmt.Sprintf("%d", increment))
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) Decr(key string) (int64, error) {
	result, err := r.Execute("DECR", key)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) DecrBy(key string, decrement int64) (int64, error) {
	result, err := r.Execute("DECRBY", key, fmt.Sprintf("%d", decrement))
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

// Generic commands
func (r *RedisClient) Del(keys ...string) (int64, error) {
	result, err := r.Execute("DEL", keys...)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) Exists(keys ...string) (int64, error) {
	result, err := r.Execute("EXISTS", keys...)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) Keys(pattern string) ([]string, error) {
	result, err := r.Execute("KEYS", pattern)
	if err != nil {
		return nil, err
	}
	raw := result.([]interface{})
	keys := make([]string, len(raw))
	for i, k := range raw {
		keys[i] = k.(string)
	}
	return keys, nil
}

func (r *RedisClient) Type(key string) (string, error) {
	result, err := r.Execute("TYPE", key)
	if err != nil {
		return "", err
	}
	return result.(string), nil
}

func (r *RedisClient) TTL(key string) (int64, error) {
	result, err := r.Execute("TTL", key)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) Expire(key string, seconds int64) (bool, error) {
	result, err := r.Execute("EXPIRE", key, fmt.Sprintf("%d", seconds))
	if err != nil {
		return false, err
	}
	return result.(float64) == 1, nil
}

func (r *RedisClient) Persist(key string) (bool, error) {
	result, err := r.Execute("PERSIST", key)
	if err != nil {
		return false, err
	}
	return result.(float64) == 1, nil
}

func (r *RedisClient) Rename(oldKey, newKey string) error {
	_, err := r.Execute("RENAME", oldKey, newKey)
	return err
}

// Hash commands
func (r *RedisClient) HSet(key, field, value string) (int64, error) {
	result, err := r.Execute("HSET", key, field, value)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) HGet(key, field string) (string, error) {
	result, err := r.Execute("HGET", key, field)
	if err != nil {
		return "", err
	}
	if result == nil {
		return "", nil
	}
	return result.(string), nil
}

func (r *RedisClient) HDel(key string, fields ...string) (int64, error) {
	args := append([]string{key}, fields...)
	result, err := r.Execute("HDEL", args...)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) HExists(key, field string) (bool, error) {
	result, err := r.Execute("HEXISTS", key, field)
	if err != nil {
		return false, err
	}
	return result.(float64) == 1, nil
}

func (r *RedisClient) HGetAll(key string) (map[string]string, error) {
	result, err := r.Execute("HGETALL", key)
	if err != nil {
		return nil, err
	}
	raw := result.(map[string]interface{})
	m := make(map[string]string, len(raw))
	for k, v := range raw {
		m[k] = v.(string)
	}
	return m, nil
}

func (r *RedisClient) HKeys(key string) ([]string, error) {
	result, err := r.Execute("HKEYS", key)
	if err != nil {
		return nil, err
	}
	raw := result.([]interface{})
	keys := make([]string, len(raw))
	for i, k := range raw {
		keys[i] = k.(string)
	}
	return keys, nil
}

func (r *RedisClient) HVals(key string) ([]string, error) {
	result, err := r.Execute("HVALS", key)
	if err != nil {
		return nil, err
	}
	raw := result.([]interface{})
	vals := make([]string, len(raw))
	for i, v := range raw {
		vals[i] = v.(string)
	}
	return vals, nil
}

func (r *RedisClient) HLen(key string) (int64, error) {
	result, err := r.Execute("HLEN", key)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

// List commands
func (r *RedisClient) LPush(key string, values ...string) (int64, error) {
	args := append([]string{key}, values...)
	result, err := r.Execute("LPUSH", args...)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) RPush(key string, values ...string) (int64, error) {
	args := append([]string{key}, values...)
	result, err := r.Execute("RPUSH", args...)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) LPop(key string) (string, error) {
	result, err := r.Execute("LPOP", key)
	if err != nil {
		return "", err
	}
	if result == nil {
		return "", nil
	}
	return result.(string), nil
}

func (r *RedisClient) RPop(key string) (string, error) {
	result, err := r.Execute("RPOP", key)
	if err != nil {
		return "", err
	}
	if result == nil {
		return "", nil
	}
	return result.(string), nil
}

func (r *RedisClient) LLen(key string) (int64, error) {
	result, err := r.Execute("LLEN", key)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) LRange(key string, start, stop int64) ([]string, error) {
	result, err := r.Execute("LRANGE", key, fmt.Sprintf("%d", start), fmt.Sprintf("%d", stop))
	if err != nil {
		return nil, err
	}
	raw := result.([]interface{})
	vals := make([]string, len(raw))
	for i, v := range raw {
		vals[i] = v.(string)
	}
	return vals, nil
}

func (r *RedisClient) LIndex(key string, index int64) (string, error) {
	result, err := r.Execute("LINDEX", key, fmt.Sprintf("%d", index))
	if err != nil {
		return "", err
	}
	if result == nil {
		return "", nil
	}
	return result.(string), nil
}

// Set commands
func (r *RedisClient) SAdd(key string, members ...string) (int64, error) {
	args := append([]string{key}, members...)
	result, err := r.Execute("SADD", args...)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) SRem(key string, members ...string) (int64, error) {
	args := append([]string{key}, members...)
	result, err := r.Execute("SREM", args...)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) SIsMember(key, member string) (bool, error) {
	result, err := r.Execute("SISMEMBER", key, member)
	if err != nil {
		return false, err
	}
	return result.(float64) == 1, nil
}

func (r *RedisClient) SMembers(key string) ([]string, error) {
	result, err := r.Execute("SMEMBERS", key)
	if err != nil {
		return nil, err
	}
	raw := result.([]interface{})
	members := make([]string, len(raw))
	for i, m := range raw {
		members[i] = m.(string)
	}
	return members, nil
}

func (r *RedisClient) SCard(key string) (int64, error) {
	result, err := r.Execute("SCARD", key)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

// ZSet commands
func (r *RedisClient) ZAdd(key string, members map[string]float64) (int64, error) {
	args := []string{key}
	for member, score := range members {
		args = append(args, fmt.Sprintf("%g", score), member)
	}
	result, err := r.Execute("ZADD", args...)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) ZRem(key string, members ...string) (int64, error) {
	args := append([]string{key}, members...)
	result, err := r.Execute("ZREM", args...)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) ZScore(key, member string) (float64, bool, error) {
	result, err := r.Execute("ZSCORE", key, member)
	if err != nil {
		return 0, false, err
	}
	if result == nil {
		return 0, false, nil
	}
	return result.(float64), true, nil
}

func (r *RedisClient) ZRank(key, member string) (int64, bool, error) {
	result, err := r.Execute("ZRANK", key, member)
	if err != nil {
		return 0, false, err
	}
	if result == nil {
		return 0, false, nil
	}
	return int64(result.(float64)), true, nil
}

func (r *RedisClient) ZRange(key string, start, stop int64) ([]string, error) {
	result, err := r.Execute("ZRANGE", key, fmt.Sprintf("%d", start), fmt.Sprintf("%d", stop))
	if err != nil {
		return nil, err
	}
	raw := result.([]interface{})
	members := make([]string, len(raw))
	for i, m := range raw {
		members[i] = m.(string)
	}
	return members, nil
}

func (r *RedisClient) ZCard(key string) (int64, error) {
	result, err := r.Execute("ZCARD", key)
	if err != nil {
		return 0, err
	}
	return int64(result.(float64)), nil
}

func (r *RedisClient) Ping() (string, error) {
	result, err := r.Execute("PING")
	if err != nil {
		return "", err
	}
	return result.(string), nil
}

// ==================== Internal Methods ====================

func (c *Client) doRequest(method, path string, body interface{}) (*Response, error) {
	reqURL := c.baseURL + path

	var reqBody io.Reader
	if body != nil {
		jsonBody, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reqBody = bytes.NewReader(jsonBody)
	}

	req, err := http.NewRequest(method, reqURL, reqBody)
	if err != nil {
		return nil, err
	}

	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var result Response
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}

	if !result.Success {
		return nil, fmt.Errorf("%s", result.Error)
	}

	return &result, nil
}
