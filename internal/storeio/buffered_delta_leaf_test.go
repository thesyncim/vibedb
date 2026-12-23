package storeio

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestVBF1RandomizedParityAndInlineFold(t *testing.T) {
	leaf := NewBufferedDeltaLeaf(64, 1024)
	var sc VBFScratch
	ref := make(map[uint64][]byte)
	rng := rand.New(rand.NewPCG(101, 202))
	var valBuf [32]byte
	var scanOut []VBFRecord

	for step := range 5000 {
		key := rng.Uint64N(300)
		switch rng.IntN(10) {
		case 0, 1:
			if err := leaf.Delete(key, &sc); err != nil {
				t.Fatalf("step %d delete: %v", step, err)
			}
			delete(ref, key)
		default:
			n := rng.IntN(24)
			for i := range n {
				valBuf[i] = byte('a' + (step+i)%26)
			}
			v := slices.Clone(valBuf[:n])
			if err := leaf.Put(key, v, &sc); err != nil {
				t.Fatalf("step %d put: %v", step, err)
			}
			ref[key] = v
		}

		// Point lookup parity.
		got, ok := leaf.Get(key)
		want, wantOK := ref[key]
		if ok != wantOK || !bytes.Equal(got, want) {
			t.Fatalf("step %d Get(%d) = (%q,%v), want (%q,%v)", step, key, got, ok, want, wantOK)
		}

		// Periodic range-scan and VBF1 wire round-trip parity.
		if step%250 == 0 {
			lo := rng.Uint64N(250)
			hi := lo + rng.Uint64N(120)
			scanOut = leaf.RangeScanInto(scanOut[:0], lo, hi, &sc)
			wantKeys := slices.Sorted(maps.Keys(ref))
			idx := 0
			for _, k := range wantKeys {
				if k < lo || k > hi {
					continue
				}
				if idx >= len(scanOut) || scanOut[idx].Key != k || !bytes.Equal(scanOut[idx].Value, ref[k]) {
					t.Fatalf("step %d RangeScan[%d..%d] mismatch at key %d", step, lo, hi, k)
				}
				idx++
			}
			if idx != len(scanOut) {
				t.Fatalf("step %d RangeScan returned %d extra rows", step, len(scanOut)-idx)
			}
		}
	}

	if leaf.Folds() == 0 {
		t.Fatalf("expected inline synchronous folds during 5000 mutations")
	}

	// Verify VBF1 round-trip with pending deltas.
	wire, err := leaf.MarshalVBF1Into(nil)
	if err != nil {
		t.Fatalf("MarshalVBF1Into: %v", err)
	}
	reopened := NewBufferedDeltaLeaf(64, 1024)
	if err := OpenVBF1Into(reopened, wire); err != nil {
		t.Fatalf("OpenVBF1Into: %v", err)
	}
	for k, want := range ref {
		got, ok := reopened.Get(k)
		if !ok || !bytes.Equal(got, want) {
			t.Fatalf("reopened Get(%d) = (%q,%v), want (%q,true)", k, got, ok, want)
		}
	}

	// Fold and verify 100% base fill factor.
	reopened.Fold(&sc)
	if reopened.DeltaCount() != 0 || reopened.BaseFillRatio() != 1.0 {
		t.Fatalf("after Fold: deltas=%d fill=%.4f, want 0 and 1.0", reopened.DeltaCount(), reopened.BaseFillRatio())
	}
	if reopened.BaseCount() != len(ref) {
		t.Fatalf("after Fold: BaseCount=%d, want %d", reopened.BaseCount(), len(ref))
	}
}

func TestVBF1FailClosedCorruptionAndBounds(t *testing.T) {
	leaf := NewBufferedDeltaLeaf(32, 512)
	var sc VBFScratch
	for i := uint64(1); i <= 10; i++ {
		if err := leaf.Put(i*10, []byte(fmt.Sprintf("val-%d", i)), &sc); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	wire, err := leaf.MarshalVBF1Into(nil)
	if err != nil {
		t.Fatalf("MarshalVBF1Into: %v", err)
	}

	dst := NewBufferedDeltaLeaf(32, 512)
	// Truncation.
	if err := OpenVBF1Into(dst, wire[:vbfHdrLen-1]); err != ErrVBF1Corrupt {
		t.Fatalf("truncation: got %v, want ErrVBF1Corrupt", err)
	}
	// Header bit flip.
	badHdr := slices.Clone(wire)
	badHdr[8] ^= 1
	if err := OpenVBF1Into(dst, badHdr); err != ErrVBF1Corrupt {
		t.Fatalf("header flip: got %v, want ErrVBF1Corrupt", err)
	}
	// Payload / CRC bit flip.
	badPay := slices.Clone(wire)
	badPay[len(badPay)-5] ^= 0x80
	if err := OpenVBF1Into(dst, badPay); err != ErrVBF1Corrupt {
		t.Fatalf("payload flip: got %v, want ErrVBF1Corrupt", err)
	}
	// Forged bloom (valid CRCs recomputed? Check badBloom triggers CRC or bloom error).
	badBloom := slices.Clone(wire)
	badBloom[vbfHdrLen] ^= 1
	if err := OpenVBF1Into(dst, badBloom); err != ErrVBF1Corrupt {
		t.Fatalf("bloom flip: got %v, want ErrVBF1Corrupt", err)
	}
	// Oversized value limit.
	huge := make([]byte, vbfMaxValLen+1)
	if err := leaf.Put(999, huge, &sc); err != ErrVBF1Limit {
		t.Fatalf("oversized val: got %v, want ErrVBF1Limit", err)
	}
	// Oversized value > deltaDataCap but <= vbfMaxValLen goes straight to base.
	med := bytes.Repeat([]byte{'m'}, 700)
	if err := leaf.Put(777, med, &sc); err != nil {
		t.Fatalf("med put: %v", err)
	}
	if got, ok := leaf.Get(777); !ok || !bytes.Equal(got, med) {
		t.Fatalf("med Get(777) mismatch: ok=%v len=%d", ok, len(got))
	}
}

func TestVBF1SpaceAmpAndZeroAllocsWarm(t *testing.T) {
	leaf := NewBufferedDeltaLeaf(DefaultDeltaCap, DefaultDeltaDataCap)
	var sc VBFScratch
	val := [16]byte{'r', 'o', 'w', '-', 'p', 'a', 'y', 'l', 'o', 'a', 'd', '-', '0', '0', '0', '1'}
	for i := uint64(0); i < 4096; i++ {
		if err := leaf.Put(i*2, val[:], &sc); err != nil {
			t.Fatalf("seed Put: %v", err)
		}
	}
	leaf.Fold(&sc)
	if fill := leaf.BaseFillRatio(); fill < 0.99 {
		t.Fatalf("folded fill ratio %.4f < 0.99", fill)
	}
	// Fill 100 random delta mutations right before fold; base fill must remain >= 95%
	// (space amp <= 1.05x).
	for i := uint64(0); i < 100; i++ {
		if err := leaf.Put(i*2+1, val[:], &sc); err != nil {
			t.Fatalf("delta Put: %v", err)
		}
	}
	fill := leaf.BaseFillRatio()
	spaceAmp := 1.0 / fill
	t.Logf("4096 base + 100 pending deltas: fill=%.2f%% spaceAmp=%.4fx", fill*100, spaceAmp)
	if fill < 0.95 {
		t.Fatalf("fill ratio %.4f < 0.95 (spaceAmp=%.4fx)", fill, spaceAmp)
	}

	// Zero-alloc warm gates.
	scanOut := make([]VBFRecord, 0, 4200)
	wire, err := leaf.MarshalVBF1Into(make([]byte, 0, 256<<10))
	if err != nil {
		t.Fatalf("MarshalVBF1Into: %v", err)
	}
	reopen := NewBufferedDeltaLeaf(DefaultDeltaCap, DefaultDeltaDataCap)
	_ = OpenVBF1Into(reopen, wire)
	_ = leaf.RangeScanInto(scanOut[:0], 0, 10000, &sc)
	leaf.Fold(&sc)
	_ = leaf.Put(123, val[:], &sc)
	_ = leaf.Delete(123, &sc)
	leaf.Fold(&sc)

	if a := testing.AllocsPerRun(100, func() {
		_, _ = leaf.Get(500)
		_, _ = leaf.Get(501)
	}); a != 0 {
		t.Fatalf("Get allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		_ = leaf.Put(501, val[:], &sc)
		_ = leaf.Delete(501, &sc)
		leaf.Fold(&sc)
	}); a != 0 {
		t.Fatalf("Put/Delete/Fold allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		scanOut = leaf.RangeScanInto(scanOut[:0], 100, 1000, &sc)
	}); a != 0 {
		t.Fatalf("RangeScanInto allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		wire, _ = leaf.MarshalVBF1Into(wire[:0])
		_ = OpenVBF1Into(reopen, wire)
	}); a != 0 {
		t.Fatalf("Marshal/Open allocs = %v, want 0", a)
	}
}

func BenchmarkVBF1VsEagerSortedRewrite(b *testing.B) {
	const baseRows = 4096
	val := [16]byte{'v', 'a', 'l', '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b'}

	b.Run("RandomPut_VBF1", func(b *testing.B) {
		leaf := NewBufferedDeltaLeaf(DefaultDeltaCap, DefaultDeltaDataCap)
		var sc VBFScratch
		for i := uint64(0); i < baseRows; i++ {
			_ = leaf.Put(i*2, val[:], &sc)
		}
		leaf.Fold(&sc)
		// Warm scratch capacity once before timing.
		_ = leaf.Put(1, val[:], &sc)
		leaf.Fold(&sc)
		b.ResetTimer()
		for i := range b.N {
			_ = leaf.Put(uint64((i*2654435761)%(baseRows*2)), val[:], &sc)
		}
	})

	b.Run("RandomPut_EagerRewrite", func(b *testing.B) {
		leaf := NewBufferedDeltaLeaf(1, DefaultDeltaDataCap)
		var sc VBFScratch
		for i := uint64(0); i < baseRows; i++ {
			_ = leaf.Put(i*2, val[:], &sc)
		}
		leaf.Fold(&sc)
		_ = leaf.Put(1, val[:], &sc)
		leaf.Fold(&sc)
		b.ResetTimer()
		for i := range b.N {
			_ = leaf.Put(uint64((i*2654435761)%(baseRows*2)), val[:], &sc)
			leaf.Fold(&sc)
		}
	})

	b.Run("Get_MissDelta_HitBase", func(b *testing.B) {
		leaf := NewBufferedDeltaLeaf(DefaultDeltaCap, DefaultDeltaDataCap)
		var sc VBFScratch
		for i := uint64(0); i < baseRows; i++ {
			_ = leaf.Put(i*2, val[:], &sc)
		}
		leaf.Fold(&sc)
		for i := uint64(0); i < 64; i++ {
			_ = leaf.Put(100000+i, val[:], &sc)
		}
		b.ResetTimer()
		var sink int
		for i := range b.N {
			if v, ok := leaf.Get(uint64((i*37)%baseRows) * 2); ok {
				sink += len(v)
			}
		}
		_ = sink
	})

	b.Run("Get_HitDelta", func(b *testing.B) {
		leaf := NewBufferedDeltaLeaf(DefaultDeltaCap, DefaultDeltaDataCap)
		var sc VBFScratch
		for i := uint64(0); i < baseRows; i++ {
			_ = leaf.Put(i*2, val[:], &sc)
		}
		leaf.Fold(&sc)
		for i := uint64(0); i < 64; i++ {
			_ = leaf.Put(100000+i, val[:], &sc)
		}
		b.ResetTimer()
		var sink int
		for i := range b.N {
			if v, ok := leaf.Get(100000 + uint64(i&63)); ok {
				sink += len(v)
			}
		}
		_ = sink
	})
}
