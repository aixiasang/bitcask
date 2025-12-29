package utils

import (
	"crypto/rand"
	"fmt"
	mrand "math/rand"
	"sync"
	"time"
)

var (
	letters   = []byte("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")
	randMu    sync.Mutex
	randInst  = mrand.New(mrand.NewSource(time.Now().UnixNano()))
)

// GetTestKey generates test key
func GetTestKey(i int) []byte {
	return []byte(fmt.Sprintf("bitcask-go-key-%09d", i))
}

// RandomValue generates random value of specified length
func RandomValue(n int) []byte {
	b := make([]byte, n)
	// Use crypto/rand to generate random indices, then map to letters
	randomBytes := make([]byte, n)
	_, err := rand.Read(randomBytes)
	if err != nil {
		// Fallback to math/rand
		randMu.Lock()
		for i := range b {
			b[i] = letters[randInst.Intn(len(letters))]
		}
		randMu.Unlock()
	} else {
		for i := range b {
			b[i] = letters[int(randomBytes[i])%len(letters)]
		}
	}
	return []byte("bitcask-go-value-" + string(b))
}
