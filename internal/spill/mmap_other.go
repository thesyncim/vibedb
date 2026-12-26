//go:build !unix

package spill

const supported = false

// RetainedAddressBytes always returns 0 on non-unix platforms.
func RetainedAddressBytes() uint64 { return 0 }

func mapRegion(*fileHandle, uint64, int) ([]byte, error) { return nil, ErrUnsupported }

func retireRegion([]byte) bool { return true }

func trimRegion(*fileHandle, uint64, []byte) error { return nil }

type fileHandle struct{}

func (*fileHandle) openScratch([]byte) error           { return ErrUnsupported }
func (*fileHandle) WriteAt([]byte, int64) (int, error) { return 0, ErrUnsupported }
func (*fileHandle) Truncate(int64) error               { return ErrUnsupported }
func (*fileHandle) Close() error                       { return ErrUnsupported }
