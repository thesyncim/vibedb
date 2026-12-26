package distributedtxn

import (
	"fmt"
	"hash/crc32"
	"testing"
)

func BenchmarkLane32HOpenManifestSegment(b *testing.B) {
	_, pages := buildManifest(b, 17_000)
	page := pages[0]
	targets := make([]TransactionTargetRef, MaxManifestPageTargets)
	identities := make([]byte, ManifestSegmentBytes)
	b.ReportAllocs()
	b.SetBytes(int64(len(page)))
	b.ResetTimer()
	for range b.N {
		if _, err := OpenManifestSegment(page, targets, identities); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLane32HLockIndex64(b *testing.B) {
	const n = 64
	keys := make([][]byte, n)
	for i := range n {
		keys[i] = []byte(fmt.Sprintf("row-lock-key-%06d", i))
	}
	var ws txnWorkspace
	gidx := ws.getOrCreateGroup(1)
	g := &ws.groups[gidx]
	for i, k := range keys {
		span, err := ws.appendBytes(k)
		if err != nil {
			b.Fatal(err)
		}
		g.locks = append(g.locks, stagedRowLock{
			key:      span,
			strength: RowLockStrengthUpdate,
			active:   true,
		})
		g.activeLocks++
		if err := ws.indexLock(g, k, i); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink int
	for range b.N {
		for _, k := range keys {
			sink += ws.findLock(g, k)
		}
	}
	dtxnSOTABenchSink = uint64(sink)
}

func BenchmarkLane32HDecisionEncodeInto(b *testing.B) {
	rec := DecisionRecord{
		TxnID:        42,
		Status:       TxnDecisionCommitted,
		Participants: []uint64{1, 2, 3, 4},
	}
	var buf [memoryDecisionInlineCap]byte
	b.ReportAllocs()
	b.ResetTimer()
	var sink int
	for range b.N {
		n, err := encodeDecisionInto(buf[:], rec)
		if err != nil {
			b.Fatal(err)
		}
		sink += n
	}
	dtxnSOTABenchSink = uint64(sink)
}

func BenchmarkLane32HCRC32CCompare(b *testing.B) {
	for _, size := range []int{32, 64, 256, 1024} {
		buf := make([]byte, size)
		for i := range buf {
			buf[i] = byte(i*17 + 3)
		}
		b.Run(fmt.Sprintf("stdlib_%dB", size), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(size))
			var sink uint32
			for range b.N {
				sink ^= crc32.Checksum(buf, castagnoli)
			}
			dtxnSOTABenchSink = uint64(sink)
		})
		b.Run(fmt.Sprintf("slicing8_%dB", size), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(size))
			var sink uint32
			for range b.N {
				sink ^= checksumCastagnoliNoEscape(buf)
			}
			dtxnSOTABenchSink = uint64(sink)
		})
	}
}

func TestLane32HCastagnoliSlicing8Parity(t *testing.T) {
	buf := make([]byte, 257)
	for i := range buf {
		buf[i] = byte(i*37 + 13)
	}
	for n := 0; n <= len(buf); n++ {
		got := checksumCastagnoliNoEscape(buf[:n])
		want := crc32.Checksum(buf[:n], castagnoli)
		if got != want {
			t.Fatalf("len=%d: got %#x, want %#x", n, got, want)
		}
	}
}

func TestLane32HComparePrefixSharedAndASCII(t *testing.T) {
	cases := []struct {
		prior   string
		prefix  int
		suffix  string
		wantOrd int
		wantMax bool
	}{
		{"abc", 3, "", 0, true},
		{"abc", 3, "d", -1, true},
		{"abc", 2, "", 1, true},
		{"abc", 2, "d", -1, true},
		{"abc", 2, "c", 0, false},
		{"abc", 2, "b", 1, true},
		{"", 0, "a", -1, true},
		{"", 0, "", 0, true},
	}
	for _, tc := range cases {
		gotOrd, gotMax := comparePrefixShared([]byte(tc.prior), tc.prefix, []byte(tc.suffix))
		if gotOrd != tc.wantOrd || gotMax != tc.wantMax {
			t.Fatalf("comparePrefixShared(%q, %d, %q) = (%d, %v), want (%d, %v)",
				tc.prior, tc.prefix, tc.suffix, gotOrd, gotMax, tc.wantOrd, tc.wantMax)
		}
	}
	if !isASCIIBytes(nil) || !isASCIIBytes([]byte("hello-world-1234567890")) {
		t.Fatal("expected ASCII true")
	}
	if isASCIIBytes([]byte("café")) || isASCIIBytes([]byte("0123456789\x80")) {
		t.Fatal("expected ASCII false")
	}
}

func TestLane32HLockIndexZeroAllocWarm(t *testing.T) {
	var ws txnWorkspace
	keys := make([][]byte, 32)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("lk-%04d", i))
	}
	populate := func() {
		gidx := ws.getOrCreateGroup(1)
		g := &ws.groups[gidx]
		for i, k := range keys {
			span, err := ws.appendBytes(k)
			if err != nil {
				t.Fatal(err)
			}
			g.locks = append(g.locks, stagedRowLock{key: span, strength: RowLockStrengthUpdate, active: true})
			g.activeLocks++
			if err := ws.indexLock(g, k, i); err != nil {
				t.Fatal(err)
			}
		}
		for i, k := range keys {
			if got := ws.findLock(g, k); got != i {
				t.Fatalf("findLock(%q) = %d, want %d", k, got, i)
			}
		}
		if got := ws.findLock(g, []byte("missing")); got != -1 {
			t.Fatalf("findLock(missing) = %d, want -1", got)
		}
		ws.reset()
	}
	populate()
	if !e5RaceEnabled {
		if a := testing.AllocsPerRun(100, populate); a != 0 {
			t.Fatalf("warm lockIndex allocs = %v, want 0", a)
		}
	}
}
