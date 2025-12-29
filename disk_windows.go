//go:build windows

package bitcask

import (
	"syscall"
	"unsafe"
)

// getAvailableDiskSize gets available disk space (Windows)
func (db *DB) getAvailableDiskSize() (uint64, error) {
	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	getDiskFreeSpaceEx := kernel32.NewProc("GetDiskFreeSpaceExW")

	dirPath, err := syscall.UTF16PtrFromString(db.options.DirPath)
	if err != nil {
		return 0, err
	}

	var freeBytesAvailable uint64
	var totalBytes uint64
	var totalFreeBytes uint64

	ret, _, err := getDiskFreeSpaceEx.Call(
		uintptr(unsafe.Pointer(dirPath)),
		uintptr(unsafe.Pointer(&freeBytesAvailable)),
		uintptr(unsafe.Pointer(&totalBytes)),
		uintptr(unsafe.Pointer(&totalFreeBytes)),
	)

	if ret == 0 {
		return 0, err
	}

	return freeBytesAvailable, nil
}
