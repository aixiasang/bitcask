package bitcask

import (
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/aixiasang/bitcask/data"
)

const (
	mergeDirName     = "-merge"
	mergeFinishedKey = "merge.finished"
)

// MergeStrategy merge strategy type
type MergeStrategy int

const (
	// MergeStrategyRatio ratio threshold strategy
	MergeStrategyRatio MergeStrategy = iota
	// MergeStrategyFileCount file count strategy
	MergeStrategyFileCount
	// MergeStrategyManual manual trigger strategy
	MergeStrategyManual
)

// MergeState merge state
type MergeState struct {
	InProgress    bool      // Whether in progress
	StartTime     time.Time // Start time
	TotalFiles    int       // Total file count
	ProcessedFiles int       // Processed file count
	TotalRecords  int64     // Total record count
	ProcessedRecords int64   // Processed record count
	ReclaimedBytes int64    // Reclaimed bytes
	LastError     error     // Last error
}

// GetMergeState gets current merge state
func (db *DB) GetMergeState() *MergeState {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.mergeState
}

// Merge cleans up invalid data and generates Hint file
func (db *DB) Merge() error {
	return db.MergeWithCallback(nil)
}

// MergeCallback merge progress callback function
type MergeCallback func(state *MergeState)

// MergeWithCallback merge operation with callback
func (db *DB) MergeWithCallback(callback MergeCallback) error {
	// Check if database is closed
	if db.closed {
		return ErrDatabaseClosed
	}

	// If database is empty, return directly
	if db.activeFile == nil {
		return nil
	}

	db.mu.Lock()
	// If merge is in progress, return
	if db.isMerging {
		db.mu.Unlock()
		return ErrMergeIsProgress
	}

	// Check if data amount to merge reaches threshold
	totalSize, err := DirSize(db.options.DirPath)
	if err != nil {
		db.mu.Unlock()
		return err
	}
	if float32(db.reclaimSize)/float32(totalSize) < DefaultMergeOptions.MergeRatio {
		db.mu.Unlock()
		return ErrMergeRatioUnreached
	}

	// Check if remaining space is sufficient for merge
	availableSize, err := db.getAvailableDiskSize()
	if err != nil {
		db.mu.Unlock()
		return err
	}
	if uint64(totalSize-db.reclaimSize) >= availableSize {
		db.mu.Unlock()
		return ErrNoEnoughSpaceForMerge
	}

	db.isMerging = true
	// Initialize merge state
	db.mergeState = &MergeState{
		InProgress: true,
		StartTime:  time.Now(),
	}
	defer func() {
		db.isMerging = false
		if db.mergeState != nil {
			db.mergeState.InProgress = false
		}
	}()

	// Persist current active file
	if err := db.activeFile.Sync(); err != nil {
		db.mu.Unlock()
		return err
	}

	// Convert current active file to old data file
	db.olderFiles[db.activeFile.FileId] = db.activeFile
	// Open new active file
	if err := db.setActiveDataFile(); err != nil {
		db.mu.Unlock()
		return err
	}
	// Record file id that didn't participate in merge
	nonMergeFileId := db.activeFile.FileId

	// Get all files that need to be merged
	var mergeFiles []*data.DataFile
	for _, file := range db.olderFiles {
		mergeFiles = append(mergeFiles, file)
	}
	db.mergeState.TotalFiles = len(mergeFiles)
	db.mu.Unlock()

	// Sort from smallest to largest
	sort.Slice(mergeFiles, func(i, j int) bool {
		return mergeFiles[i].FileId < mergeFiles[j].FileId
	})

	mergePath := db.getMergePath()
	// If directory exists, merge has occurred before, delete it
	if _, err := os.Stat(mergePath); err == nil {
		if err := os.RemoveAll(mergePath); err != nil {
			return err
		}
	}
	// Create a new merge directory
	if err := os.MkdirAll(mergePath, os.ModePerm); err != nil {
		return err
	}

	// Open a temporary bitcask instance
	mergeOptions := db.options
	mergeOptions.DirPath = mergePath
	mergeOptions.SyncWrites = false
	mergeDB, err := Open(mergeOptions)
	if err != nil {
		return err
	}
	defer func() {
		_ = mergeDB.Close()
	}()

	// Open hint file to store index
	hintFile, err := data.OpenHintFile(mergePath)
	if err != nil {
		return err
	}
	defer func() {
		_ = hintFile.Close()
	}()

	// Iterate and process each data file
	for fileIdx, dataFile := range mergeFiles {
		var offset int64 = 0
		for {
			logRecord, size, err := dataFile.ReadEntry(offset)
			if err != nil {
				if err == io.EOF {
					break
				}
				db.mergeState.LastError = err
				return err
			}

			// Update progress
			atomic.AddInt64(&db.mergeState.TotalRecords, 1)

			// Parse to get the actual key
			realKey, _ := parseLogRecordKey(logRecord.Key)
			logRecordPos := db.index.Get(realKey)
			// Compare with index position in memory, rewrite if valid
			if logRecordPos != nil &&
				logRecordPos.Fid == dataFile.FileId &&
				logRecordPos.Offset == offset {
				// Clear transaction marker
				logRecord.Key = logRecordKeyWithSeq(realKey, nonTransactionSeqNo)
				pos, err := mergeDB.appendLogRecord(logRecord)
				if err != nil {
					db.mergeState.LastError = err
					return err
				}
				// Write current position index to hint file
				if err := hintFile.WriteHintRecord(realKey, pos); err != nil {
					db.mergeState.LastError = err
					return err
				}
				atomic.AddInt64(&db.mergeState.ReclaimedBytes, size)
			}
			atomic.AddInt64(&db.mergeState.ProcessedRecords, 1)
			offset += size
		}
		db.mergeState.ProcessedFiles = fileIdx + 1
		// Callback to notify progress
		if callback != nil {
			callback(db.mergeState)
		}
	}

	// Sync to ensure persistence
	if err := hintFile.Sync(); err != nil {
		return err
	}
	if err := mergeDB.Sync(); err != nil {
		return err
	}

	// Write file indicating merge completion
	mergeFinishedFile, err := data.OpenMergeFinishedFile(mergePath)
	if err != nil {
		return err
	}
	mergeFinRecord := &data.Entry{
		Key:   []byte(mergeFinishedKey),
		Value: []byte(strconv.Itoa(int(nonMergeFileId))),
	}
	encRecord, _ := data.EncodeEntry(mergeFinRecord)
	if err := mergeFinishedFile.Write(encRecord); err != nil {
		return err
	}
	if err := mergeFinishedFile.Sync(); err != nil {
		return err
	}

	return nil
}

// MergeWithStrategy performs merge with specified strategy
func (db *DB) MergeWithStrategy(strategy MergeStrategy, opts *MergeOptions) error {
	switch strategy {
	case MergeStrategyRatio:
		// Check ratio threshold
		totalSize, err := DirSize(db.options.DirPath)
		if err != nil {
			return err
		}
		ratio := opts.MergeRatio
		if ratio == 0 {
			ratio = DefaultMergeOptions.MergeRatio
		}
		if float32(db.reclaimSize)/float32(totalSize) < ratio {
			return ErrMergeRatioUnreached
		}
		return db.Merge()

	case MergeStrategyFileCount:
		// Check file count threshold
		db.mu.RLock()
		fileCount := uint32(len(db.olderFiles))
		db.mu.RUnlock()
		minFileNum := opts.MinMergeFileNum
		if minFileNum == 0 {
			minFileNum = DefaultMergeOptions.MinMergeFileNum
		}
		if fileCount < minFileNum {
			return ErrMergeRatioUnreached
		}
		return db.Merge()

	case MergeStrategyManual:
		// Manual trigger, execute directly
		return db.Merge()

	default:
		return db.Merge()
	}
}

// getMergePath gets merge directory path
func (db *DB) getMergePath() string {
	dir := filepath.Dir(filepath.Clean(db.options.DirPath))
	base := filepath.Base(db.options.DirPath)
	return filepath.Join(dir, base+mergeDirName)
}

// loadMergeFiles loads data files from merge directory
func (db *DB) loadMergeFiles() error {
	mergePath := db.getMergePath()
	// If merge directory doesn't exist, return directly
	if _, err := os.Stat(mergePath); os.IsNotExist(err) {
		return nil
	}

	defer func() {
		_ = os.RemoveAll(mergePath)
	}()

	dirEntries, err := os.ReadDir(mergePath)
	if err != nil {
		return err
	}

	// Find file indicating merge completion to check if merge is done
	var mergeFinished bool
	var mergeFileNames []string
	for _, entry := range dirEntries {
		if entry.Name() == data.MergeFinishedFileName {
			mergeFinished = true
		}
		if entry.Name() == data.SeqNoFileName {
			continue
		}
		if entry.Name() == fileLockName {
			continue
		}
		mergeFileNames = append(mergeFileNames, entry.Name())
	}

	// If merge is not complete, return directly
	if !mergeFinished {
		return nil
	}

	nonMergeFileId, err := db.getNonMergeFileId(mergePath)
	if err != nil {
		return err
	}

	// Delete old data files
	var fileId uint32 = 0
	for ; fileId < nonMergeFileId; fileId++ {
		fileName := data.GetDataFileName(db.options.DirPath, fileId)
		if _, err := os.Stat(fileName); err == nil {
			if err := os.Remove(fileName); err != nil {
				return err
			}
		}
	}

	// Move new data files to data directory
	for _, fileName := range mergeFileNames {
		srcPath := filepath.Join(mergePath, fileName)
		destPath := filepath.Join(db.options.DirPath, fileName)
		if err := os.Rename(srcPath, destPath); err != nil {
			return err
		}
	}

	return nil
}

// getNonMergeFileId gets file id that didn't participate in merge
func (db *DB) getNonMergeFileId(dirPath string) (uint32, error) {
	mergeFinishedFile, err := data.OpenMergeFinishedFile(dirPath)
	if err != nil {
		return 0, err
	}
	record, _, err := mergeFinishedFile.ReadEntry(0)
	if err != nil {
		return 0, err
	}
	nonMergeFileId, err := strconv.Atoi(string(record.Value))
	if err != nil {
		return 0, err
	}
	return uint32(nonMergeFileId), nil
}

// loadIndexFromHintFile loads index from hint file
func (db *DB) loadIndexFromHintFile() error {
	// Check if hint index file exists
	hintFileName := filepath.Join(db.options.DirPath, data.HintFileName)
	if _, err := os.Stat(hintFileName); os.IsNotExist(err) {
		return nil
	}

	// Open hint index file
	hintFile, err := data.OpenHintFile(db.options.DirPath)
	if err != nil {
		return err
	}

	// Read index from file
	var offset int64 = 0
	for {
		logRecord, size, err := hintFile.ReadEntry(offset)
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}

		// Decode to get actual position index
		pos := data.DecodeEntryPos(logRecord.Value)
		db.index.Put(logRecord.Key, pos)
		offset += size
	}
	return nil
}


// BackgroundMerge background scheduled merge
// interval: check interval (seconds)
func (db *DB) BackgroundMerge(interval int, opts *MergeOptions) chan struct{} {
	stop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(time.Duration(interval) * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				_ = db.MergeWithStrategy(MergeStrategyRatio, opts)
			case <-stop:
				return
			}
		}
	}()
	return stop
}

// StopBackgroundMerge stops background merge
func (db *DB) StopBackgroundMerge(stop chan struct{}) {
	if stop != nil {
		close(stop)
	}
}
