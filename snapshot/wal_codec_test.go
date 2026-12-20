package snapshot

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"testing"
)

func TestWALInvalidGroupOffset(t *testing.T) {
	var l walLog
	if err := l.appendRecord("", 1, []byte{1}); err != errWAL {
		t.Fatal(err)
	}
	for _, size := range []int{walHeader + sha256.Size + 1, walBlockSize + 1} {
		frame := make([]byte, size)
		l.encodeHeader(frame, uint32(size), 0, 0)
		binary.LittleEndian.PutUint64(frame[40:], 1)
		sum := sha256.Sum256(frame[:size-sha256.Size])
		copy(frame[size-sha256.Size:], sum[:])
		for _, mode := range []walReadMode{walPayload, walVerify, walReceive} {
			if err := l.readFrame(bytes.NewReader(frame), mode); err != errWAL {
				t.Fatal(size, mode, err)
			}
		}
	}
}

func BenchmarkWALTarget(b *testing.B) {
	var l walLog
	var frame [walHeader]byte
	b.ReportAllocs()
	for b.Loop() {
		l.encodeHeader(frame[:], 512, 4096, 16)
		if n, ok := l.decodeTarget(frame[:], 512); !ok || n != 16 {
			b.Fatal(n)
		}
	}
}
