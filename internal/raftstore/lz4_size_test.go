package raftstore

import (
	"testing"
	"unsafe"
)

func TestNodeStoreLZ4FieldSize(t *testing.T) {
	var s NodeStore
	sz := unsafe.Sizeof(s)
	fieldSz := unsafe.Sizeof(s.lz4Compressor)
	t.Logf("sizeof(NodeStore) = %d bytes, sizeof(lz4Compressor) = %d bytes", sz, fieldSz)
	if fieldSz > 16 {
		t.Fatalf("NodeStore.lz4Compressor unexpectedly large: %d bytes (want <= 16)", fieldSz)
	}
}
