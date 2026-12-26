package pageio

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestWriteBufferAlignedReuseAndSync(t *testing.T) {
	wb := NewWriteBuffer(100, 512)
	if wb.Cap() != 512 {
		t.Fatalf("Cap() = %d, want 512", wb.Cap())
	}
	if wb.Len() != 0 {
		t.Fatalf("Len() = %d, want 0", wb.Len())
	}

	dst := wb.Reserve(12)
	copy(dst, "hello-pageio")
	wb.Advance(12)
	wb.Append([]byte("-wal"))
	want := []byte("hello-pageio-wal")
	if !bytes.Equal(wb.Bytes(), want) {
		t.Fatalf("Bytes() = %q, want %q", wb.Bytes(), want)
	}

	// Reserve past initial capacity rounds up to alignment.
	big := wb.Reserve(600)
	if wb.Cap()%512 != 0 || wb.Cap() < 1024 {
		t.Fatalf("grown Cap() = %d, want aligned >= 1024", wb.Cap())
	}
	for i := range big {
		big[i] = byte(i)
	}
	wb.Advance(len(big))
	if wb.Len() != len(want)+600 {
		t.Fatalf("Len() = %d, want %d", wb.Len(), len(want)+600)
	}

	path := filepath.Join(t.TempDir(), "wb.bin")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	if err := PreallocateFileFromSize(f, 0, 8<<10); err != nil {
		t.Fatalf("PreallocateFileFromSize: %v", err)
	}
	if err := wb.FlushAtAndDataSync(f, 0); err != nil {
		t.Fatalf("FlushAtAndDataSync: %v", err)
	}
	if err := wb.FlushAtAndFullSync(f, int64(wb.Len())); err != nil {
		t.Fatalf("FlushAtAndFullSync: %v", err)
	}

	got := make([]byte, wb.Len()*2)
	if _, err := f.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if !bytes.Equal(got[:wb.Len()], wb.Bytes()) || !bytes.Equal(got[wb.Len():], wb.Bytes()) {
		t.Fatal("read-back mismatch after FlushAtAndDataSync/FullSync")
	}

	// Warm reserve + advance + reset must not allocate.
	allocs := testing.AllocsPerRun(100, func() {
		wb.Reset()
		s := wb.Reserve(256)
		s[0] = 1
		s[255] = 2
		wb.Advance(256)
		if err := wb.FlushAt(f, 0); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm WriteBuffer allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkWriteBufferWarmFlush(b *testing.B) {
	path := filepath.Join(b.TempDir(), "wb_bench.bin")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	if err := PreallocateExact(f, 4096); err != nil {
		b.Fatal(err)
	}
	wb := NewWriteBuffer(512, 512)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wb.Reset()
		s := wb.Reserve(512)
		s[0] = byte(i)
		s[511] = byte(i >> 8)
		wb.Advance(512)
		if err := wb.FlushAt(f, 0); err != nil {
			b.Fatal(err)
		}
	}
}

func TestWriteBufferOverflowGuards(t *testing.T) {
	// alignUp near math.MaxInt must not wrap negative.
	if got := alignUp(math.MaxInt-1, 512); got != math.MaxInt-1 {
		t.Fatalf("alignUp(MaxInt-1, 512) = %d, want %d", got, math.MaxInt-1)
	}
	wb := NewWriteBuffer(16, 512)
	wb.Append([]byte("abc"))
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on Reserve size overflow")
		}
	}()
	_ = wb.Reserve(math.MaxInt)
}

func TestWriteFullAtEmptyNoOp(t *testing.T) {
	if err := WriteFullAt(nil, nil, 0); err != nil {
		t.Fatalf("WriteFullAt empty = %v, want nil", err)
	}
}
