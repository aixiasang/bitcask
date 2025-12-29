//go:build !windows

package bitcask

import "syscall"

// getAvailableDiskSize gets available disk space (Unix/Linux/macOS)
func (db *DB) getAvailableDiskSize() (uint64, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(db.options.DirPath, &stat); err != nil {
		return 0, err
	}
	return stat.Bavail * uint64(stat.Bsize), nil
}
