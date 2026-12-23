package storeio

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/rand"
	"testing"
)

func TestHotUpdateAbsorberCoalescingAndColdBypass(t *testing.T) {
	a, err := NewHotUpdateAbsorber(HotAbsorberConfig{
		Slots:        128,
		SketchBytes:  2048,
		HotThreshold: 2,
		MaxProbe:     8,
		AgeEvery:     4096,
	})
	if err != nil {
		t.Fatal(err)
	}

	// First write to a cold key bypasses the ring without polluting slots.
	out, err := a.Put(42, 100, 1, nil)
	if err != nil || out != AbsorbBypass {
		t.Fatalf("first cold put = (%v, %v), want (AbsorbBypass, nil)", out, err)
	}
	if a.Occupied() != 0 {
		t.Fatalf("cold write occupied %d slots, want 0", a.Occupied())
	}

	// Second write crosses hot threshold and enters the ring.
	out, err = a.Put(42, 200, 2, nil)
	if err != nil || out != AbsorbInserted {
		t.Fatalf("second put = (%v, %v), want (AbsorbInserted, nil)", out, err)
	}

	// Subsequent overwrites coalesce in place with zero leaf writes.
	for i := uint64(3); i <= 50; i++ {
		out, err = a.Put(42, i*10, i, nil)
		if err != nil || out != AbsorbCoalesced {
			t.Fatalf("overwrite %d = (%v, %v), want (AbsorbCoalesced, nil)", i, out, err)
		}
	}
	if val, tx, ok := a.Get(42); !ok || val != 500 || tx != 50 {
		t.Fatalf("Get(42) = (%d, %d, %v), want (500, 50, true)", val, tx, ok)
	}

	// Cold sequential scan of 500 unique keys must bypass almost completely
	// (rare Count-Min hash collisions allowed) and MUST NOT evict hot key 42.
	bypassed := 0
	for k := uint64(10000); k < 10500; k++ {
		out, err := a.Put(k, k, 100, func(ek, _, _ uint64) error {
			if ek == 42 {
				t.Fatal("cold sequential writes must not evict hot key 42")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if out == AbsorbBypass {
			bypassed++
		}
	}
	if bypassed < 490 {
		t.Fatalf("cold sequential bypass = %d/500, want >= 490", bypassed)
	}
	if val, tx, ok := a.Get(42); !ok || val != 500 || tx != 50 {
		t.Fatalf("hot key 42 missing after cold scan: (%d, %d, %v)", val, tx, ok)
	}

	// Flush emits the single final coalesced value (500, tx=50) for hot key 42.
	var sawHot bool
	n, err := a.FlushAll(func(k, v, tx uint64) error {
		if k == 42 {
			if v != 500 || tx != 50 {
				t.Fatalf("unexpected hot flush entry (%d, %d, %d)", k, v, tx)
			}
			sawHot = true
		}
		return nil
	})
	if err != nil || !sawHot || n == 0 || a.Occupied() != 0 {
		t.Fatalf("flush = (n=%d, sawHot=%v, occ=%d, err=%v)", n, sawHot, a.Occupied(), err)
	}
}

func TestHotUpdateAbsorberZipfianChurnWriteAmp(t *testing.T) {
	// 100,000 Zipfian (s=1.2) updates over 10,000 keys with an L2-resident
	// 4,096-slot absorber. Compare total leaf writes vs direct leaf rewrites.
	const (
		keySpace   = 10_000
		totalOps   = 100_000
		numSlots   = 4096
		sketchSize = 4096
	)
	a, err := NewHotUpdateAbsorber(HotAbsorberConfig{
		Slots:        numSlots,
		SketchBytes:  sketchSize,
		HotThreshold: 2,
		MaxProbe:     16,
		AgeEvery:     1 << 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(20261223))
	z := rand.NewZipf(rng, 1.2, 1, keySpace-1)

	var leafWrites uint64
	for i := uint64(1); i <= totalOps; i++ {
		k := z.Uint64()
		out, err := a.Put(k, i, i, func(_, _, _ uint64) error {
			leafWrites++
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if out == AbsorbBypass {
			leafWrites++
		}
	}
	if _, err := a.FlushAll(func(_, _, _ uint64) error {
		leafWrites++
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	reduction := float64(totalOps) / float64(leafWrites)
	st := a.Stats()
	t.Logf("Zipf(s=1.2, 100k ops, 10k keys, 4k ring): leafWrites=%d (%.2fx reduction) coalesced=%d inserted=%d evicted=%d bypassed=%d",
		leafWrites, reduction, st.Coalesced, st.Inserted, st.Evicted, st.Bypassed)
	if reduction < 10.0 {
		t.Fatalf("write-amp reduction %.2fx < 10.0x target", reduction)
	}
}

func TestHotUpdateAbsorberCodecAndFailClosed(t *testing.T) {
	a, err := NewHotUpdateAbsorber(HotAbsorberConfig{
		Slots:        64,
		SketchBytes:  64,
		HotThreshold: 2,
		MaxProbe:     8,
		AgeEvery:     4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []uint64{1, 2, 3, 42} {
		_, _ = a.Put(k, k*10, 1, nil)
		_, _ = a.Put(k, k*100, 2, nil)
	}
	raw, err := a.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}

	var decoded HotUpdateAbsorber
	if err := UnmarshalHotAbsorberInto(raw, &decoded); err != nil {
		t.Fatalf("UnmarshalHotAbsorberInto: %v", err)
	}
	if decoded.Occupied() != 4 {
		t.Fatalf("decoded occupied = %d, want 4", decoded.Occupied())
	}
	if v, tx, ok := decoded.Get(42); !ok || v != 4200 || tx != 2 {
		t.Fatalf("decoded Get(42) = (%d, %d, %v), want (4200, 2, true)", v, tx, ok)
	}

	corruptCases := []struct {
		name string
		edit func([]byte) []byte
	}{
		{"truncated", func(b []byte) []byte { return b[:len(b)-1] }},
		{"bad_magic", func(b []byte) []byte { b[0] = 'X'; return b }},
		{"bad_version", func(b []byte) []byte { b[4] = 99; return b }},
		{"bad_reserved", func(b []byte) []byte { b[7] = 1; return b }},
		{"bad_crc", func(b []byte) []byte { b[len(b)-1] ^= 0xff; return b }},
		{"trailing_byte", func(b []byte) []byte { return append(b, 0) }},
		{"bad_slots_pow2_valid_crc", func(b []byte) []byte {
			binary.LittleEndian.PutUint32(b[8:12], 63)
			crcOff := len(b) - vhaTrailerLen
			binary.LittleEndian.PutUint32(b[crcOff:], crc32.Checksum(b[:crcOff], vhaCRCTable))
			return b
		}},
		{"duplicate_slot_valid_crc", func(b []byte) []byte {
			idx0 := binary.LittleEndian.Uint32(b[vhaHeaderLen : vhaHeaderLen+4])
			binary.LittleEndian.PutUint32(b[vhaHeaderLen+vhaEntryLen:vhaHeaderLen+vhaEntryLen+4], idx0)
			crcOff := len(b) - vhaTrailerLen
			binary.LittleEndian.PutUint32(b[crcOff:], crc32.Checksum(b[:crcOff], vhaCRCTable))
			return b
		}},
	}
	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			buf := append([]byte(nil), raw...)
			buf = tc.edit(buf)
			if err := UnmarshalHotAbsorberInto(buf, &decoded); !errors.Is(err, ErrHotAbsorberCorrupt) {
				t.Fatalf("case %s: err = %v, want ErrHotAbsorberCorrupt", tc.name, err)
			}
		})
	}
}

func TestHotUpdateAbsorberZeroAllocsWarm(t *testing.T) {
	a, err := NewHotUpdateAbsorber(HotAbsorberConfig{Slots: 1024, SketchBytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if _, err := a.Put(42, uint64(i), uint64(i), nil); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := a.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	encBuf := make([]byte, 0, len(raw)+32)
	var decoded HotUpdateAbsorber
	if err := UnmarshalHotAbsorberInto(raw, &decoded); err != nil {
		t.Fatal(err)
	}

	if allocs := testing.AllocsPerRun(500, func() {
		if _, pErr := a.Put(42, 99, 10, nil); pErr != nil {
			t.Fatal(pErr)
		}
	}); allocs != 0 {
		t.Fatalf("Put(coalesce) allocs = %.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		_, _, _ = a.Get(42)
	}); allocs != 0 {
		t.Fatalf("Get allocs = %.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		var mErr error
		encBuf, mErr = a.MarshalAppend(encBuf[:0])
		if mErr != nil {
			t.Fatal(mErr)
		}
	}); allocs != 0 {
		t.Fatalf("MarshalAppend allocs = %.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		if uErr := UnmarshalHotAbsorberInto(raw, &decoded); uErr != nil {
			t.Fatal(uErr)
		}
	}); allocs != 0 {
		t.Fatalf("UnmarshalHotAbsorberInto allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkHotUpdateAbsorberZipf100k(b *testing.B) {
	const keySpace = 10_000
	a, err := NewHotUpdateAbsorber(HotAbsorberConfig{
		Slots:        4096,
		SketchBytes:  4096,
		HotThreshold: 2,
		MaxProbe:     16,
	})
	if err != nil {
		b.Fatal(err)
	}
	rng := rand.New(rand.NewSource(20261223))
	z := rand.NewZipf(rng, 1.2, 1, keySpace-1)
	keys := make([]uint64, 1024)
	for i := range keys {
		keys[i] = z.Uint64()
	}

	b.Run("coalesce_hot_key", func(b *testing.B) {
		_, _ = a.Put(42, 1, 1, nil)
		_, _ = a.Put(42, 2, 2, nil)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			if _, err := a.Put(42, uint64(i), uint64(i), nil); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("zipf_mixed_stream", func(b *testing.B) {
		a.Reset()
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			k := keys[i&1023]
			if _, err := a.Put(k, uint64(i), uint64(i), nil); err != nil {
				b.Fatal(err)
			}
		}
	})
}
