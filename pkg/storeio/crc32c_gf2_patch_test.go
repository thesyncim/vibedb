package storeio

import (
	"hash/crc32"
	"math/rand/v2"
	"testing"
)

func TestCRC32CPatchBytesExact(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261223, 9911))
	tab := crc32cCastagnoliTable

	// Explicit edge buffer lengths including 1..65536 boundaries.
	edgeLens := []int{1, 2, 7, 8, 9, 15, 16, 63, 64, 65, 128, 255, 256, 4096, 16384, 65535, 65536}
	for _, n := range edgeLens {
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = byte(rng.Uint32())
		}
		origCRC := crc32.Checksum(buf, tab)
		for _, pLen := range []int{0, 1, 2, 8, 17, 64, 100} {
			if pLen > n {
				continue
			}
			for _, off := range []int{0, n / 3, n - pLen} {
				if off+pLen > n {
					continue
				}
				oldCopy := append([]byte(nil), buf[off:off+pLen]...)
				for i := range pLen {
					buf[off+i] = byte(rng.Uint32())
				}
				got := CRC32CPatchBytes(origCRC, oldCopy, buf[off:off+pLen], n-(off+pLen))
				want := crc32.Checksum(buf, tab)
				if got != want {
					t.Fatalf("len=%d off=%d pLen=%d: got=%#08x want=%#08x", n, off, pLen, got, want)
				}
				// Restore for next sub-check.
				copy(buf[off:off+pLen], oldCopy)
			}
		}
	}

	// 5,000 random (len, off, pLen) cases across 1..65536 bytes.
	buf := make([]byte, 65536)
	var oldBuf [256]byte
	for iter := range 5000 {
		n := 1 + rng.IntN(65536)
		slice := buf[:n]
		for i := 0; i < n; i += 8 {
			slice[i] = byte(rng.Uint32())
		}
		origCRC := crc32.Checksum(slice, tab)
		pLen := min(n, 1+rng.IntN(len(oldBuf)))
		off := rng.IntN(n - pLen + 1)
		copy(oldBuf[:pLen], slice[off:off+pLen])
		for i := range pLen {
			slice[off+i] ^= byte(1 + rng.IntN(255))
		}
		got := CRC32CPatchBytes(origCRC, oldBuf[:pLen], slice[off:off+pLen], n-(off+pLen))
		want := crc32.Checksum(slice, tab)
		if got != want {
			t.Fatalf("iter %d len=%d off=%d pLen=%d: got=%#08x want=%#08x", iter, n, off, pLen, got, want)
		}
	}

	// Sequential overlapping patches touching the exact same byte.
	page := make([]byte, 4096)
	for i := range page {
		page[i] = byte(i * 13)
	}
	curCRC := crc32.Checksum(page, tab)
	for step := range 64 {
		off := 100 + (step % 3)
		oldB := [1]byte{page[off]}
		page[off] ^= byte(step + 1)
		newB := [1]byte{page[off]}
		curCRC = CRC32CPatchBytes(curCRC, oldB[:], newB[:], len(page)-(off+1))
		if want := crc32.Checksum(page, tab); curCRC != want {
			t.Fatalf("overlap step %d: got=%#08x want=%#08x", step, curCRC, want)
		}
	}

	// Strict warm zero-alloc gate.
	old8 := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	new8 := []byte{8, 7, 6, 5, 4, 3, 2, 1}
	if a := testing.AllocsPerRun(1000, func() {
		_ = CRC32CPatchBytes(curCRC, old8, new8, 65500)
	}); a != 0 {
		t.Fatalf("CRC32CPatchBytes allocs = %v, want 0", a)
	}
}

func BenchmarkCRC32CPatchVsFull64KiB(b *testing.B) {
	leaf := make([]byte, 65536)
	for i := range leaf {
		leaf[i] = byte(i*37 + 11)
	}
	origCRC := crc32.Checksum(leaf, crc32cCastagnoliTable)
	old8 := append([]byte(nil), leaf[1024:1032]...)
	new8 := []byte{0xAA, 0xBB, 0xCC, 0xDD, 0x11, 0x22, 0x33, 0x44}
	tail := len(leaf) - 1032

	b.Run("Full_crc32_Checksum_64KiB", func(b *testing.B) {
		for range b.N {
			_ = crc32.Checksum(leaf, crc32cCastagnoliTable)
		}
	})
	b.Run("Full_PageChecksum_64KiB", func(b *testing.B) {
		for range b.N {
			_ = PageChecksum(leaf)
		}
	})
	b.Run("GF2_Patch_8B_in_64KiB", func(b *testing.B) {
		for range b.N {
			_ = CRC32CPatchBytes(origCRC, old8, new8, tail)
		}
	})
}
