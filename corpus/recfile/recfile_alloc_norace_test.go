//go:build !race

package recfile

import (
	"encoding/binary"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"
)

func assertZeroAllocsExact(t *testing.T, name string, runs int, fn func()) {
	t.Helper()
	if allocs := testing.AllocsPerRun(runs, fn); allocs != 0 {
		t.Fatalf("%s allocated %v allocs/op, want 0", name, allocs)
	}
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	fn()
	var lastDelta uint64
	for range 3 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range runs {
			fn()
		}
		runtime.ReadMemStats(&after)
		lastDelta = after.Mallocs - before.Mallocs
		if lastDelta == 0 {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("%s caused %d total mallocs across %d runs, want 0", name, lastDelta, runs)
}

func TestReaderHotPathsZeroAlloc(t *testing.T) {
	dir := t.TempDir()

	// 1. KeyOrderUint32LE with duplicates.
	u32Path := filepath.Join(dir, "u32.vrec")
	const u32RecSize = 24
	if err := WriteFile(u32Path, Config{
		RecordSize: u32RecSize,
		KeyOffset:  4,
		KeyLen:     4,
		SchemaTag:  0xA101,
		Flags:      KeyOrderUint32LE | FlagAllowDuplicateKeys,
	}, func(w *Writer) error {
		for k := uint32(0); k < 512; k++ {
			reps := 1
			if k%7 == 0 {
				reps = 5
			}
			for r := range reps {
				if err := w.Append(makeUint32Record(u32RecSize, 4, k*2, k*10+uint32(r))); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WriteFile u32: %v", err)
	}
	u32R, err := Open(u32Path)
	if err != nil {
		t.Fatalf("Open u32: %v", err)
	}
	defer func() { _ = u32R.Close() }()

	// 2. KeyOrderUint64LE with duplicates.
	u64Path := filepath.Join(dir, "u64.vrec")
	const u64RecSize = 32
	if err := WriteFile(u64Path, Config{
		RecordSize: u64RecSize,
		KeyOffset:  8,
		KeyLen:     8,
		SchemaTag:  0xA102,
		Flags:      KeyOrderUint64LE | FlagAllowDuplicateKeys,
	}, func(w *Writer) error {
		for k := uint64(0); k < 512; k++ {
			reps := 1
			if k%5 == 0 {
				reps = 4
			}
			for r := range reps {
				if err := w.Append(makeUint64Record(u64RecSize, 8, (k<<16)+k, uint32(r))); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WriteFile u64: %v", err)
	}
	u64R, err := Open(u64Path)
	if err != nil {
		t.Fatalf("Open u64: %v", err)
	}
	defer func() { _ = u64R.Close() }()

	// 3. KeyOrderBytes with duplicates.
	bytesPath := filepath.Join(dir, "bytes.vrec")
	const bytesRecSize, bytesKeyLen = 32, 8
	if err := WriteFile(bytesPath, Config{
		RecordSize: bytesRecSize,
		KeyOffset:  4,
		KeyLen:     bytesKeyLen,
		SchemaTag:  0xA103,
		Flags:      KeyOrderBytes | FlagAllowDuplicateKeys,
	}, func(w *Writer) error {
		var kbuf [bytesKeyLen]byte
		for k := uint64(0); k < 512; k++ {
			binary.BigEndian.PutUint64(kbuf[:], k*3)
			reps := 1
			if k%6 == 0 {
				reps = 3
			}
			for r := range reps {
				if err := w.Append(makeBytesRecord(bytesRecSize, 4, kbuf[:], byte(r))); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WriteFile bytes: %v", err)
	}
	bytesR, err := Open(bytesPath)
	if err != nil {
		t.Fatalf("Open bytes: %v", err)
	}
	defer func() { _ = bytesR.Close() }()

	dst32 := make([]byte, u32RecSize)
	dst64 := make([]byte, u64RecSize)
	dstB := make([]byte, bytesRecSize)

	var hitBytesKey [bytesKeyLen]byte
	binary.BigEndian.PutUint64(hitBytesKey[:], 120*3)
	var missBytesKey [bytesKeyLen]byte
	binary.BigEndian.PutUint64(missBytesKey[:], 120*3+1)

	var sinkByte byte
	var sinkSum uint64

	assertZeroAllocsExact(t, "At", 1000, func() {
		if !u32R.At(123, dst32) {
			panic("At miss")
		}
		sinkByte ^= dst32[0]
	})

	assertZeroAllocsExact(t, "AtSlice", 1000, func() {
		sl, ok := u32R.AtSlice(123)
		if !ok {
			panic("AtSlice miss")
		}
		sinkByte ^= sl[0]
	})

	assertZeroAllocsExact(t, "FindUint32_Hit", 1000, func() {
		if !u32R.FindUint32(140*2, dst32) {
			panic("FindUint32 hit failed")
		}
		sinkByte ^= dst32[4]
	})

	assertZeroAllocsExact(t, "FindUint32_Miss", 1000, func() {
		if u32R.FindUint32(140*2+1, dst32) {
			panic("FindUint32 unexpected hit")
		}
	})

	assertZeroAllocsExact(t, "RangeUint32_Multi", 1000, func() {
		s, e := u32R.RangeUint32(140 * 2) // 140 % 7 == 0 -> 5 matches
		if e-s != 5 {
			panic("RangeUint32 count mismatch")
		}
		sinkSum += e - s
	})

	assertZeroAllocsExact(t, "RangeUint32_Miss", 1000, func() {
		s, e := u32R.RangeUint32(140*2 + 1)
		if s != 0 || e != 0 {
			panic("RangeUint32 unexpected hit")
		}
	})

	assertZeroAllocsExact(t, "FindUint64_Hit", 1000, func() {
		if !u64R.FindUint64((200<<16)+200, dst64) {
			panic("FindUint64 hit failed")
		}
		sinkByte ^= dst64[8]
	})

	assertZeroAllocsExact(t, "RangeUint64_Multi", 1000, func() {
		s, e := u64R.RangeUint64((200 << 16) + 200) // 200 % 5 == 0 -> 4 matches
		if e-s != 4 {
			panic("RangeUint64 count mismatch")
		}
		sinkSum += e - s
	})

	assertZeroAllocsExact(t, "FindBytes_Hit", 1000, func() {
		if !bytesR.FindBytes(hitBytesKey[:], dstB) {
			panic("FindBytes hit failed")
		}
		sinkByte ^= dstB[4]
	})

	assertZeroAllocsExact(t, "FindBytes_Miss", 1000, func() {
		if bytesR.FindBytes(missBytesKey[:], dstB) {
			panic("FindBytes unexpected hit")
		}
	})

	assertZeroAllocsExact(t, "RangeBytes_Multi", 1000, func() {
		s, e := bytesR.RangeBytes(hitBytesKey[:]) // 120 % 6 == 0 -> 3 matches
		if e-s != 3 {
			panic("RangeBytes count mismatch")
		}
		sinkSum += e - s
	})

	assertZeroAllocsExact(t, "ForEachRangeUint32", 1000, func() {
		count := 0
		u32R.ForEachRangeUint32(140*2, func(rec []byte) bool {
			sinkByte ^= rec[0]
			count++
			return true
		})
		if count != 5 {
			panic("ForEachRangeUint32 count mismatch")
		}
	})

	assertZeroAllocsExact(t, "ForEachRangeUint64", 1000, func() {
		count := 0
		u64R.ForEachRangeUint64((200<<16)+200, func(rec []byte) bool {
			sinkByte ^= rec[0]
			count++
			return true
		})
		if count != 4 {
			panic("ForEachRangeUint64 count mismatch")
		}
	})

	assertZeroAllocsExact(t, "ForEachRangeBytes", 1000, func() {
		count := 0
		bytesR.ForEachRangeBytes(hitBytesKey[:], func(rec []byte) bool {
			sinkByte ^= rec[0]
			count++
			return true
		})
		if count != 3 {
			panic("ForEachRangeBytes count mismatch")
		}
	})

	_ = sinkByte
	_ = sinkSum
}
