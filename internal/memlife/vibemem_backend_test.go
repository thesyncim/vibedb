package memlife

import (
	"testing"

	"github.com/thesyncim/vibemem"
)

func TestVibeMemBackendContract(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	b := NewVibeMemBackend()
	if got := b.Name(); got != "vibemem" {
		t.Fatalf("Name() = %q, want vibemem", got)
	}
	CheckBackendContract(t, b)
}

func TestVibeMemBackendLiveBytesAndPurge(t *testing.T) {
	Reset()
	defer Reset()

	b := NewVibeMemBackend().(*VibeMemBackend)
	defer b.Close()

	r, err := b.Alloc(256, TagStoreMem)
	if err != nil {
		t.Fatalf("Alloc(256): %v", err)
	}
	buf, err := r.Bytes()
	if err != nil {
		t.Fatalf("Bytes: %v", err)
	}
	if len(buf) != 256 {
		t.Fatalf("len(buf) = %d, want 256", len(buf))
	}
	if live := LiveBytes(TagStoreMem); live < 256 {
		t.Fatalf("LiveBytes = %d, want >= 256", live)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if live := LiveBytes(TagStoreMem); live != 0 {
		t.Fatalf("LiveBytes after Close = %d, want 0", live)
	}
	_ = b.Purge()
	AssertNoLeaks(t, TagStoreMem)
}

func BenchmarkVibeMemAllocatorAcquireRelease(b *testing.B) {
	alloc := vibemem.New()
	defer alloc.Close()
	b.ReportAllocs()
	for b.Loop() {
		l, err := alloc.Acquire(256)
		if err != nil {
			b.Fatal(err)
		}
		l.Release()
	}
}
