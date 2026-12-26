package storeio

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/memlife"
)

func writeTestSealedV2File(t *testing.T, dir, name string) (string, [8]byte) {
	t.Helper()
	path := filepath.Join(dir, name)
	magic := [8]byte{'V', 'M', 'E', 'M', '0', '0', '0', '2'}
	payload := bytes.Repeat([]byte{0x11, 0x22, 0x33, 0x44}, 4096)
	if err := WriteSealedV2Atomic(path, magic, 0, OrdinalMeta{Generation: 1, Count: 1, TierACount: 1}, nil, []SealedSectionInput{
		{
			ID:       1,
			ElemSize: 4,
			Length:   uint64(len(payload)),
			Write:    func(w io.Writer) error { _, err := w.Write(payload); return err },
		},
	}); err != nil {
		t.Fatalf("WriteSealedV2Atomic: %v", err)
	}
	return path, magic
}

func TestSealedMmapMemlifeTrackingAndZeroLeaks(t *testing.T) {
	disableDebug := memlife.EnableDebugTracking()
	defer disableDebug()

	before := memlife.Snapshot()
	dir := t.TempDir()
	path, magic := writeTestSealedV2File(t, dir, "memlife.vseal")

	region, err := OpenMmapReadOnly(path)
	if err != nil {
		t.Fatalf("OpenMmapReadOnly: %v", err)
	}
	if region.handle.isOSMapped() {
		afterOpen := memlife.TagSnapshot(memlife.TagStoreIOArena)
		wantBytes := before.Tags[memlife.TagStoreIOArena].LiveBytes + uint64(region.Size())
		wantAllocs := before.Tags[memlife.TagStoreIOArena].LiveAllocs + 1
		if afterOpen.LiveBytes != wantBytes || afterOpen.LiveAllocs != wantAllocs {
			t.Fatalf("after open: liveBytes=%d liveAllocs=%d, want %d/%d",
				afterOpen.LiveBytes, afterOpen.LiveAllocs, wantBytes, wantAllocs)
		}
	}

	// Failed OS unmap must NOT decrement memlife counters or mark unmapped,
	// and a subsequent successful Close must release exactly once.
	if region.handle.isOSMapped() {
		sentinel := errors.New("simulated munmap failure")
		if err := region.closeWith(func([]byte, mmapPlatformHandle) error { return sentinel }); !errors.Is(err, sentinel) {
			t.Fatalf("closeWith failure = %v, want %v", err, sentinel)
		}
		afterFail := memlife.TagSnapshot(memlife.TagStoreIOArena)
		wantBytes := before.Tags[memlife.TagStoreIOArena].LiveBytes + uint64(region.Size())
		wantAllocs := before.Tags[memlife.TagStoreIOArena].LiveAllocs + 1
		if afterFail.LiveBytes != wantBytes || afterFail.LiveAllocs != wantAllocs {
			t.Fatalf("after failed unmap: liveBytes=%d liveAllocs=%d, want %d/%d",
				afterFail.LiveBytes, afterFail.LiveAllocs, wantBytes, wantAllocs)
		}
		if region.unmapped {
			t.Fatal("failed unmap marked region as unmapped")
		}
	}

	// Idempotent concurrent Close after readers drain.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := region.Close(); err != nil {
				t.Errorf("concurrent Close: %v", err)
			}
		}()
	}
	wg.Wait()
	memlife.AssertDeltaZero(t, before, memlife.TagStoreIOArena)

	// OpenSealedV2 + concurrent Pin/Unpin/Close must end with zero leaks.
	c, err := OpenSealedV2(path, magic, SealedOpenOptions{})
	if err != nil {
		t.Fatalf("OpenSealedV2: %v", err)
	}
	reg := c.Region()
	start := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 100 {
				if !reg.Pin() {
					return
				}
				if b, sliceErr := reg.Slice(SectionAlign, 32); sliceErr == nil && len(b) == 32 {
					_ = b[0] ^ b[31]
				}
				reg.Unpin()
			}
		}()
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if closeErr := c.Close(); closeErr != nil {
				t.Errorf("container Close: %v", closeErr)
			}
		}()
	}
	close(start)
	wg.Wait()
	memlife.AssertDeltaZero(t, before, memlife.TagStoreIOArena)

	// Corrupt OpenSealedV2 must close and decrement its mapping automatically.
	if _, err := OpenSealedV2(path, [8]byte{'B', 'A', 'D', '!', '0', '0', '0', '2'}, SealedOpenOptions{}); err == nil {
		t.Fatal("expected bad magic error")
	}
	memlife.AssertDeltaZero(t, before, memlife.TagStoreIOArena)

	// Non-OS-mapped NewReadOnlyRegionFromBytes must not touch memlife counters.
	memReg, err := NewReadOnlyRegionFromBytes(make([]byte, 64))
	if err != nil {
		t.Fatalf("NewReadOnlyRegionFromBytes: %v", err)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagStoreIOArena)
	if err := memReg.Close(); err != nil {
		t.Fatalf("memReg.Close: %v", err)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagStoreIOArena)
}
