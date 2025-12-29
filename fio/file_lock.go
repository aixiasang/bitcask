package fio

import (
	"path/filepath"

	"github.com/gofrs/flock"
)

// FileLock file lock
// Uses gofrs/flock to implement cross-platform file lock
type FileLock struct {
	lock *flock.Flock
}

// NewFileLock creates file lock
func NewFileLock(dirPath string) (*FileLock, error) {
	lockPath := filepath.Join(dirPath, "flock")
	return &FileLock{
		lock: flock.New(lockPath),
	}, nil
}

// TryLock tries to acquire exclusive lock (non-blocking)
func (fl *FileLock) TryLock() (bool, error) {
	return fl.lock.TryLock()
}

// Lock acquires exclusive lock (blocking)
func (fl *FileLock) Lock() error {
	return fl.lock.Lock()
}

// Unlock releases lock
func (fl *FileLock) Unlock() error {
	return fl.lock.Unlock()
}

// Close closes file lock
func (fl *FileLock) Close() error {
	return fl.lock.Unlock()
}
