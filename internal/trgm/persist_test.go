package trgm

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestPersistRoundTripAndSpecialDocIDs(t *testing.T) {
	dir := t.TempDir()

	// 1. Empty index roundtrip.
	t.Run("Empty", func(t *testing.T) {
		idx := New(Config{Unaccent: true})
		path := filepath.Join(dir, "empty.vtrgm")
		if err := idx.Save(path); err != nil {
			t.Fatalf("Save empty: %v", err)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("perm = %#o, want 0600", info.Mode().Perm())
		}
		if err := Verify(path); err != nil {
			t.Fatalf("Verify empty: %v", err)
		}
		got, err := Open(path)
		if err != nil {
			t.Fatalf("Open empty: %v", err)
		}
		if got.Len() != 0 || got.Config() != idx.Config() {
			t.Fatalf("empty roundtrip mismatch: len=%d cfg=%+v", got.Len(), got.Config())
		}
	})

	// 2. Arbitrary extreme uint64 DocIDs (0, MaxUint64, MaxInt64, unsorted).
	t.Run("ExtremeUint64DocIDs", func(t *testing.T) {
		idx := New(Config{})
		docs := []struct {
			id   uint64
			text string
		}{
			{math.MaxUint64, "Supremo Tribunal de Justiça"},
			{0, "Tribunal Constitucional de Portugal"},
			{math.MaxInt64, "Decreto-Lei n.º 10/2026"},
			{math.MaxInt64 + 1, "Acórdão da Relação de Lisboa"},
			{42, "Resolução do Conselho de Ministros"},
		}
		for _, d := range docs {
			idx.Insert(d.id, d.text)
		}

		path := filepath.Join(dir, "extreme.vtrgm")
		if err := idx.Save(path); err != nil {
			t.Fatalf("Save: %v", err)
		}
		if err := Verify(path); err != nil {
			t.Fatalf("Verify: %v", err)
		}
		loaded, err := Open(path)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		scratch := NewSearchScratch()
		got := loaded.SearchSubstringInto("%tribunal%", true, nil, scratch)
		want := []uint64{0, math.MaxUint64}
		if !slices.Equal(got, want) {
			t.Fatalf("extreme docIDs substring = %v, want %v", got, want)
		}
	})

	// 3. Delete all docs -> Compact -> Save/Open.
	t.Run("DeleteAllAndCompact", func(t *testing.T) {
		idx := New(Config{})
		for i := uint64(1); i <= 200; i++ {
			idx.Insert(i, "Decreto-Lei sobre Contratação Pública")
		}
		for i := uint64(1); i <= 200; i++ {
			idx.Delete(i)
		}
		idx.Compact()
		path := filepath.Join(dir, "deleted_all.vtrgm")
		if err := idx.Save(path); err != nil {
			t.Fatalf("Save: %v", err)
		}
		if err := Verify(path); err != nil {
			t.Fatalf("Verify: %v", err)
		}
		loaded, err := Open(path)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if loaded.Len() != 0 {
			t.Fatalf("Len() = %d, want 0", loaded.Len())
		}
	})
}

func TestPersistFailClosedCorruption(t *testing.T) {
	corpus := syntheticPortugueseLegalCorpus(600, 31415)
	idx := New(Config{})
	for i, txt := range corpus {
		idx.Insert(uint64(i+1), txt)
	}
	// Leave some tombstones so Section 2 is also populated.
	for i := 0; i < 600; i += 15 {
		idx.Delete(uint64(i + 1))
	}

	dir := t.TempDir()
	goodPath := filepath.Join(dir, "good.vtrgm")
	if err := idx.Save(goodPath); err != nil {
		t.Fatalf("Save good: %v", err)
	}
	if err := Verify(goodPath); err != nil {
		t.Fatalf("Verify good: %v", err)
	}
	goodBytes, err := os.ReadFile(goodPath)
	if err != nil {
		t.Fatalf("ReadFile good: %v", err)
	}
	totalLen := len(goodBytes)

	mustReject := func(name string, corrupted []byte) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			p := filepath.Join(dir, name+".vtrgm")
			if err := os.WriteFile(p, corrupted, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			if err := Verify(p); err == nil {
				t.Fatalf("Verify(%s) succeeded on corrupt file, want error", name)
			}
			if _, err := Open(p); err == nil {
				t.Fatalf("Open(%s) succeeded on corrupt file, want error", name)
			}
		})
	}

	// 1. Truncations across all regions of the file.
	truncOffsets := []int{0, 1, 7, 32, 63, 64, 65, totalLen / 4, totalLen / 2, (totalLen * 3) / 4, totalLen - 25, totalLen - 24, totalLen - 1}
	for _, off := range truncOffsets {
		if off >= 0 && off < totalLen {
			mustReject("trunc_"+string(rune('0'+off%10))+"_"+formatInt(off), goodBytes[:off])
		}
	}

	// 2. Trailing garbage bytes appended.
	withTrailing := append(append([]byte(nil), goodBytes...), 0x42)
	mustReject("trailing_byte", withTrailing)

	// 3. Single-byte flips in header, body sections (docIDs, tombstones, dict, BP128 packed, tails), and footer.
	flipPositions := []struct {
		name string
		pos  int
	}{
		{"flip_header_magic", 0},
		{"flip_header_version", 8},
		{"flip_header_flags", 12},
		{"flip_header_slotcount", 16},
		{"flip_header_packedbytes", 32},
		{"flip_header_reserved", 48},
		{"flip_header_crc", 56},
		{"flip_body_start", vtrgmHeaderSize + 1},
		{"flip_body_quarter", vtrgmHeaderSize + (totalLen-vtrgmHeaderSize-vtrgmFooterSize)/4},
		{"flip_body_mid", vtrgmHeaderSize + (totalLen-vtrgmHeaderSize-vtrgmFooterSize)/2},
		{"flip_body_three_quarter", vtrgmHeaderSize + (3*(totalLen-vtrgmHeaderSize-vtrgmFooterSize))/4},
		{"flip_body_end", totalLen - vtrgmFooterSize - 1},
		{"flip_footer_crc", totalLen - vtrgmFooterSize},
		{"flip_footer_totalbytes", totalLen - vtrgmFooterSize + 4},
		{"flip_footer_reserved", totalLen - vtrgmFooterSize + 12},
		{"flip_footer_magic", totalLen - 1},
	}
	for _, fp := range flipPositions {
		mut := append([]byte(nil), goodBytes...)
		mut[fp.pos] ^= 0x01
		mustReject(fp.name, mut)
	}

	// 4. Re-signed CRC with bad version or unknown flags must return specific typed errors.
	t.Run("UnsupportedVersionTypedError", func(t *testing.T) {
		mut := append([]byte(nil), goodBytes...)
		binary.LittleEndian.PutUint32(mut[8:12], 99)
		binary.LittleEndian.PutUint32(mut[56:60], crc32.Checksum(mut[0:56], crc32cTable))
		err := VerifyReader(bytes.NewReader(mut), int64(len(mut)))
		if !errors.Is(err, ErrUnsupportedVersion) {
			t.Fatalf("err = %v, want ErrUnsupportedVersion", err)
		}
	})
	t.Run("UnsupportedFlagsTypedError", func(t *testing.T) {
		mut := append([]byte(nil), goodBytes...)
		binary.LittleEndian.PutUint32(mut[12:16], 1<<20)
		binary.LittleEndian.PutUint32(mut[56:60], crc32.Checksum(mut[0:56], crc32cTable))
		err := VerifyReader(bytes.NewReader(mut), int64(len(mut)))
		if !errors.Is(err, ErrUnsupportedFlags) {
			t.Fatalf("err = %v, want ErrUnsupportedFlags", err)
		}
	})
}

func formatInt(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
