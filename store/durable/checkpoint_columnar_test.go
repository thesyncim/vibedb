package durable

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestResetBoolSliceZeroAllocs(t *testing.T) {
	buf := make([]bool, 0, 64)
	buf = resetBoolSlice(buf, 16)
	buf[0], buf[7], buf[15] = true, true, true
	buf = resetBoolSlice(buf, 16)
	for i, v := range buf {
		if v {
			t.Fatalf("buf[%d] not cleared", i)
		}
	}
	if allocs := alloctest.PerRun(100, func() {
		buf = resetBoolSlice(buf, 32)
	}); allocs != 0 {
		t.Fatalf("resetBoolSlice allocs=%v want=0", allocs)
	}
	if len(buf) != 32 {
		t.Fatalf("len=%d want=32", len(buf))
	}
	buf = resetBoolSlice(buf, 128)
	if len(buf) != 128 {
		t.Fatalf("grown len=%d want=128", len(buf))
	}
}

func TestWriteBatchReplaceValueZeroAllocsWithinCap(t *testing.T) {
	b := WriteBatch{writeBatchWorkspace: &writeBatchWorkspace{values: make([]byte, 0, 128)}}
	b.appendEntry([]byte("a"), []byte("12"), false, 0)
	b.appendEntry([]byte("b"), []byte("tail"), false, 0)
	b.replaceValue(0, []byte("123456"))
	if got := string(b.value(b.entries[0])); got != "123456" {
		t.Fatalf("entry 0 got=%q want=123456", got)
	}
	if got := string(b.value(b.entries[1])); got != "tail" {
		t.Fatalf("entry 1 got=%q want=tail", got)
	}
	if allocs := alloctest.PerRun(100, func() {
		b.replaceValue(0, []byte("12"))
		b.replaceValue(0, []byte("123456"))
	}); allocs != 0 {
		t.Fatalf("replaceValue allocs=%v want=0", allocs)
	}
}

func TestCheckpointMembershipChecksummedZeroAllocs(t *testing.T) {
	size := checkpointMembershipCertificateBytes(1)
	buf := make([]byte, size)
	binary.LittleEndian.PutUint32(buf[12:16], 1)
	h := sha256.New()
	_, _ = h.Write(checkpointMembershipDigestDomain)
	_, _ = h.Write(buf[:size-sha256.Size])
	h.Sum(buf[size-sha256.Size : size-sha256.Size])
	gotSize, ok := checkpointMembershipChecksummed(buf)
	if !ok || gotSize != size {
		t.Fatalf("checksummed got=(%d,%v) want=(%d,true)", gotSize, ok, size)
	}
	if allocs := alloctest.PerRun(100, func() {
		s, good := checkpointMembershipChecksummed(buf)
		if !good || s != size {
			t.Fatal("unexpected checksum mismatch")
		}
	}); allocs != 0 {
		t.Fatalf("checkpointMembershipChecksummed allocs=%v want=0", allocs)
	}
	buf[0] ^= 0xff
	if _, good := checkpointMembershipChecksummed(buf); good {
		t.Fatal("corrupt certificate accepted")
	}
}
