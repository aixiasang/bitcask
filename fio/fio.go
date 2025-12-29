package fio

const DataFilePerm = 0644

// IOType IO type
type IOType = byte

const (
	// StandardFIO standard file IO
	StandardFIO IOType = iota
	// MemoryMap memory mapped IO
	MemoryMap
)

// IOManager IO manager interface
// Abstracts IO operations, supports standard file IO and memory mapped IO
type IOManager interface {
	// Read reads data from given position
	Read([]byte, int64) (int, error)

	// Write writes byte array to file
	Write([]byte) (int, error)

	// Sync persists data
	Sync() error

	// Close closes file
	Close() error

	// Size gets file size
	Size() (int64, error)
}

// NewIOManager creates IOManager based on type
func NewIOManager(fileName string, ioType IOType) (IOManager, error) {
	switch ioType {
	case StandardFIO:
		return NewFileIOManager(fileName)
	case MemoryMap:
		return NewMMapIOManager(fileName)
	default:
		return NewFileIOManager(fileName)
	}
}
