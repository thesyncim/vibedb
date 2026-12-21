//go:build !unix

package spill

const supported = false

func mapRegion(*fileHandle, uint64, int) ([]byte, error) { return nil, ErrUnsupported }

func retireRegion([]byte) {}

func trimRegion(*fileHandle, uint64, []byte) error { return nil }

type fileHandle struct{}

func (*fileHandle) openScratch([]byte) error           { return ErrUnsupported }
func (*fileHandle) WriteAt([]byte, int64) (int, error) { return 0, ErrUnsupported }
func (*fileHandle) Truncate(int64) error               { return ErrUnsupported }
func (*fileHandle) Close() error                       { return ErrUnsupported }
