package clusterbackup

import (
	"testing"
	"unsafe"
)

func TestChunkStreamWriterSize(t *testing.T) {
	sz := unsafe.Sizeof(chunkStreamWriter{})
	t.Logf("sizeof(chunkStreamWriter) = %d bytes", sz)
	if sz > 512 {
		t.Fatalf("chunkStreamWriter unexpectedly large: %d bytes (want <= 512)", sz)
	}
}
