package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/memlife"
)

func TestVSB1RoundTripMmapAndCorruption(t *testing.T) {
	id := VSB1Identity{
		StoreID:     [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		Generation:  42,
		PrimaryRoot: PageRef{Offset: 8192, LogicalID: 7, Generation: 41, Length: 4096, Kind: PagePrimaryLeaf},
		FileEnd:     65536,
		RowCount:    32768,
	}
	sec := VSB1Sections{
		VZM1: []byte("vzm1-payload"),
		TBI1: []byte("tbi1-payload-bytes"),
		TDI1: []byte("tdi1-payload-bytes-extra"),
		TVC1: []byte("tvc1-payload"),
		VCS1: []byte("vcs1-payload-stats"),
	}
	raw, err := AppendVSB1Into(nil, id, sec)
	if err != nil {
		t.Fatalf("AppendVSB1Into: %v", err)
	}
	var v VSB1View
	if err := OpenVSB1Into(raw, &v); err != nil {
		t.Fatalf("OpenVSB1Into: %v", err)
	}
	if v.Identity != id {
		t.Fatalf("identity mismatch: got %+v want %+v", v.Identity, id)
	}
	if !bytes.Equal(v.Sections.VZM1, sec.VZM1) ||
		!bytes.Equal(v.Sections.TBI1, sec.TBI1) ||
		!bytes.Equal(v.Sections.TDI1, sec.TDI1) ||
		!bytes.Equal(v.Sections.TVC1, sec.TVC1) ||
		!bytes.Equal(v.Sections.VCS1, sec.VCS1) {
		t.Fatal("section payload mismatch")
	}

	// Atomic write + mmap reload.
	path := filepath.Join(t.TempDir(), "table.vsb1")
	if err := WriteVSB1FileAtomic(path, raw); err != nil {
		t.Fatalf("WriteVSB1FileAtomic: %v", err)
	}
	mf, err := OpenVSB1Mmap(path)
	if err != nil {
		t.Fatalf("OpenVSB1Mmap: %v", err)
	}
	if mf.View.Identity != id || !bytes.Equal(mf.View.Sections.TVC1, sec.TVC1) || !bytes.Equal(mf.View.Sections.VCS1, sec.VCS1) {
		t.Fatal("mmap view mismatch")
	}
	if err := mf.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := mf.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// Fail-closed truncation, bit flips, trailing bytes, bad section offset.
	for _, cut := range []int{0, 4, vsbHdrLen - 1, vsbHdrLen, len(raw) - 1} {
		var tmp VSB1View
		if err := OpenVSB1Into(raw[:cut], &tmp); !errors.Is(err, ErrVSB1Corrupt) {
			t.Fatalf("trunc %d: %v", cut, err)
		}
	}
	badCRC := append([]byte(nil), raw...)
	badCRC[len(badCRC)-1] ^= 1
	var tmp VSB1View
	if err := OpenVSB1Into(badCRC, &tmp); !errors.Is(err, ErrVSB1Corrupt) {
		t.Fatalf("bad crc: %v", err)
	}
	trail := append(append([]byte(nil), raw...), 0)
	if err := OpenVSB1Into(trail, &tmp); !errors.Is(err, ErrVSB1Corrupt) {
		t.Fatalf("trailing byte: %v", err)
	}
	badOff := append([]byte(nil), raw...)
	binary.LittleEndian.PutUint32(badOff[vsbBaseHdrLen:vsbBaseHdrLen+4], vsbHdrLen+1)
	end := len(badOff) - vsbCRCLen
	binary.LittleEndian.PutUint32(badOff[end:], PageChecksum(badOff[:end]))
	if err := OpenVSB1Into(badOff, &tmp); !errors.Is(err, ErrVSB1Corrupt) {
		t.Fatalf("bad offset: %v", err)
	}
}

func TestVSB1ZeroAllocs(t *testing.T) {
	id := VSB1Identity{Generation: 1, RowCount: 128}
	sec := VSB1Sections{TBI1: []byte("abc"), TVC1: []byte("def")}
	raw, _ := AppendVSB1Into(nil, id, sec)
	dst := make([]byte, 0, len(raw))
	var v VSB1View
	dst, _ = AppendVSB1Into(dst[:0], id, sec)
	_ = OpenVSB1Into(raw, &v)
	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"AppendVSB1Into", func() { dst, _ = AppendVSB1Into(dst[:0], id, sec) }},
		{"OpenVSB1Into", func() { _ = OpenVSB1Into(raw, &v) }},
	} {
		if a := testing.AllocsPerRun(50, tc.fn); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", tc.name, a)
		}
	}
}

func FuzzVSB1Bundle(f *testing.F) {
	id := VSB1Identity{Generation: 7, RowCount: 10}
	seed, _ := AppendVSB1Into(nil, id, VSB1Sections{VZM1: []byte{1}, TBI1: []byte{2, 3}})
	f.Add(seed)
	f.Add([]byte("VSB1"))
	f.Fuzz(func(t *testing.T, data []byte) {
		var v VSB1View
		if err := OpenVSB1Into(data, &v); err != nil {
			return
		}
		re, err := AppendVSB1Into(nil, v.Identity, v.Sections)
		if err != nil {
			t.Fatalf("re-encode valid view failed: %v", err)
		}
		if !bytes.Equal(re, data) {
			t.Fatal("canonical round-trip mismatch")
		}
	})
}

func TestVSB1AndImageSpoolMemLifecycle(t *testing.T) {
	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	// 1. VSB1MmapFile normal open/close + double close.
	id := VSB1Identity{Generation: 3, RowCount: 64}
	raw, err := AppendVSB1Into(nil, id, VSB1Sections{VZM1: []byte("z"), VCS1: []byte("s")})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "ok.vsb1")
	if err := WriteVSB1FileAtomic(path, raw); err != nil {
		t.Fatal(err)
	}
	mf, err := OpenVSB1Mmap(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := mf.Close(); err != nil {
		t.Fatal(err)
	}
	if err := mf.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Corrupt VSB1 file must unmap and leave zero memlife delta.
	badPath := filepath.Join(dir, "bad.vsb1")
	bad := append([]byte(nil), raw...)
	bad[len(bad)-1] ^= 0xff
	if err := os.WriteFile(badPath, bad, 0o600); err != nil {
		t.Fatal(err)
	}
	if leaked, err := OpenVSB1Mmap(badPath); err == nil {
		_ = leaked.Close()
		t.Fatal("corrupt VSB1 opened unexpectedly")
	}

	// 3. ImageSpool write/map/close + idempotent double close.
	sp, err := NewImageSpool()
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("a"), 4096)
	if err := sp.WriteAt(payload, 0); err != nil {
		sp.Close()
		t.Fatal(err)
	}
	mapped, err := sp.Map(len(payload))
	if err != nil {
		sp.Close()
		t.Fatal(err)
	}
	if len(mapped) != len(payload) {
		sp.Close()
		t.Fatalf("mapped len = %d, want %d", len(mapped), len(payload))
	}
	sp.Close()
	sp.Close()

	// 4. ImageSpool closed without mapping.
	sp2, err := NewImageSpool()
	if err != nil {
		t.Fatal(err)
	}
	sp2.Close()

	memlife.AssertDeltaZero(t, before, memlife.TagStoreIOArena, memlife.TagSpill)
}
