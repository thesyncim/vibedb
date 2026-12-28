package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"testing"
)

func TestOOCSpillStoreVQS1CorruptionAndLeakFree(t *testing.T) {
	dir := t.TempDir()
	budget := NewOOCMemoryBudget(4 << 20)
	store, err := NewOOCSpillStore(dir, budget)
	if err != nil {
		t.Fatal(err)
	}

	// Write a compressible columnar KV block.
	f, err := store.CreateFile()
	if err != nil {
		t.Fatal(err)
	}
	const n = 4096
	keys := make([]int64, n)
	vals := make([]int64, n)
	for i := range n {
		keys[i] = int64(i / 4)
		vals[i] = int64(1000 + (i % 8))
	}
	raw := oocEncodeKVColumnar(nil, keys, vals)
	if err := f.WriteBlock(vqs1KindKV64, n, raw); err != nil {
		t.Fatal(err)
	}
	st := store.Stats()
	if st.CompressionRatio() <= 1.5 {
		t.Fatalf("expected strong LZ4 compression ratio, got %.2fx", st.CompressionRatio())
	}

	// Valid read back.
	rd, err := f.OpenReader()
	if err != nil {
		t.Fatal(err)
	}
	cnt, dec, err := rd.ReadNext(vqs1KindKV64)
	if err != nil || cnt != n || !bytes.Equal(dec, raw) {
		t.Fatalf("roundtrip mismatch: cnt=%d err=%v", cnt, err)
	}
	if _, _, err := rd.ReadNext(vqs1KindKV64); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}

	origBytes, err := os.ReadFile(f.Path())
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.HasPrefix(origBytes, []byte("VQS1")) {
		t.Fatal("expected VQS1 spill header")
	}

	// A foreign magic must fail even with a valid header checksum.
	foreign := bytes.Clone(origBytes)
	foreign[1], foreign[2] = 'S', 'P'
	binary.LittleEndian.PutUint32(foreign[20:24], crc32.Checksum(foreign[:vqs1HdrCRC], oocCRCTable))
	if err := os.WriteFile(f.Path(), foreign, 0o600); err != nil {
		t.Fatal(err)
	}
	rd, err = f.OpenReader()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := rd.ReadNext(vqs1KindKV64); !errors.Is(err, ErrOOCSpillCorrupt) {
		t.Fatalf("foreign magic got %v, want ErrOOCSpillCorrupt", err)
	}

	// 1. Header length bit-flip must fail closed BEFORE trusting rawLen/storedLen.
	hdrFlip := append([]byte(nil), origBytes...)
	hdrFlip[14] ^= 0x80 // flip rawLen high byte
	if err := os.WriteFile(f.Path(), hdrFlip, 0o600); err != nil {
		t.Fatal(err)
	}
	rd, _ = f.OpenReader()
	if _, _, err := rd.ReadNext(vqs1KindKV64); !errors.Is(err, ErrOOCSpillCorrupt) {
		t.Fatalf("header flip got %v, want ErrOOCSpillCorrupt", err)
	}

	// 2. Payload bit-flip must fail closed via body CRC32C.
	bodyFlip := append([]byte(nil), origBytes...)
	bodyFlip[vqs1HdrLen+5] ^= 0x01
	if err := os.WriteFile(f.Path(), bodyFlip, 0o600); err != nil {
		t.Fatal(err)
	}
	rd, _ = f.OpenReader()
	if _, _, err := rd.ReadNext(vqs1KindKV64); !errors.Is(err, ErrOOCSpillCorrupt) {
		t.Fatalf("body flip got %v, want ErrOOCSpillCorrupt", err)
	}

	// 3. Truncation must fail closed with ErrOOCSpillTruncated.
	if err := os.WriteFile(f.Path(), origBytes[:len(origBytes)-7], 0o600); err != nil {
		t.Fatal(err)
	}
	rd, _ = f.OpenReader()
	if _, _, err := rd.ReadNext(vqs1KindKV64); !errors.Is(err, ErrOOCSpillTruncated) {
		t.Fatalf("truncation got %v, want ErrOOCSpillTruncated", err)
	}

	// 4. Oversized length overflow (even with valid hdrCRC) must fail closed.
	overflow := make([]byte, vqs1HdrLen+vqs1CRCLen)
	copy(overflow[0:4], "VQS1")
	overflow[4] = vqs1Ver
	overflow[5] = vqs1KindKV64
	overflow[6] = vqs1CodecLZ4
	binary.LittleEndian.PutUint32(overflow[12:16], 0x7FFFFFFF)
	binary.LittleEndian.PutUint32(overflow[16:20], 0x7FFFFFFF)
	binary.LittleEndian.PutUint32(overflow[20:24], crc32.Checksum(overflow[:vqs1HdrCRC], oocCRCTable)) // valid hdrCRC -> must still reject length overflow!
	if err := os.WriteFile(f.Path(), overflow, 0o600); err != nil {
		t.Fatal(err)
	}
	rd, _ = f.OpenReader()
	if _, _, err := rd.ReadNext(vqs1KindKV64); !errors.Is(err, ErrOOCSpillCorrupt) {
		t.Fatalf("overflow got %v, want ErrOOCSpillCorrupt", err)
	}

	// 5. Guaranteed 0 temp-file leaks on Close (even with another unremoved file).
	if _, err := store.CreateFile(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	rem, err := OOCRemainingTempFiles(dir)
	if err != nil || rem != 0 {
		t.Fatalf("expected 0 remaining temp files after Close, got %d err=%v", rem, err)
	}
	if store.Stats().ActiveFiles != 0 {
		t.Fatalf("expected ActiveFiles=0, got %d", store.Stats().ActiveFiles)
	}
}

func TestOOCInRAMZeroSpillAndParityWithSkew(t *testing.T) {
	// 1. In-RAM zero-spill fast path for all 3 operators.
	dir := t.TempDir()
	budget := NewOOCMemoryBudget(8 << 20)
	store, err := NewOOCSpillStore(dir, budget)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	const n = 2000
	build := make([]OOCRowKV, n)
	probe := make([]OOCRowKV, n)
	for i := range n {
		build[i] = OOCRowKV{Key: int64(i % 500), Val: int64(i)}
		probe[i] = OOCRowKV{Key: int64(i % 500), Val: int64(i * 10)}
	}
	var gotMatches, gotSum uint64
	jst, err := store.HashJoin(
		func(y func(OOCRowKV) bool) error {
			for _, r := range build {
				if !y(r) {
					break
				}
			}
			return nil
		},
		func(y func(OOCRowKV) bool) error {
			for _, r := range probe {
				if !y(r) {
					break
				}
			}
			return nil
		},
		func(k, bv, pv int64) {
			gotMatches++
			gotSum += uint64(k + bv + pv)
		},
	)
	if err != nil || jst.Spilled {
		t.Fatalf("expected zero-spill in-RAM join, got err=%v stats=%+v", err, jst)
	}
	// Reference nested-loop parity.
	var wantMatches, wantSum uint64
	ref := make(map[int64][]int64)
	for _, r := range build {
		ref[r.Key] = append(ref[r.Key], r.Val)
	}
	for _, p := range probe {
		for _, bv := range ref[p.Key] {
			wantMatches++
			wantSum += uint64(p.Key + bv + p.Val)
		}
	}
	if gotMatches != wantMatches || gotSum != wantSum {
		t.Fatalf("in-RAM join mismatch: got=(%d,%d) want=(%d,%d)", gotMatches, gotSum, wantMatches, wantSum)
	}

	// 2. Extreme single-key skew hash join (forces BNL fallback strictly within budget).
	tinyDir := t.TempDir()
	tinyBudget := NewOOCMemoryBudget(128 << 10)
	tinyStore, err := NewOOCSpillStore(tinyDir, tinyBudget)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tinyStore.Close() }()

	const skewB = 5000
	const skewP = 20
	var sHits, sSum uint64
	sst, err := tinyStore.HashJoin(
		func(y func(OOCRowKV) bool) error {
			for i := range skewB {
				if !y(OOCRowKV{Key: 42, Val: int64(i)}) {
					break
				}
			}
			return nil
		},
		func(y func(OOCRowKV) bool) error {
			for i := range skewP {
				if !y(OOCRowKV{Key: 42, Val: int64(i * 100)}) {
					break
				}
			}
			return nil
		},
		func(k, bv, pv int64) {
			sHits++
			sSum += uint64(k + bv + pv)
		},
	)
	if err != nil {
		t.Fatalf("skew join failed: %v", err)
	}
	if !sst.Spilled || sst.PeakBudgetUsed > tinyBudget.Limit() || tinyBudget.Used() != 0 {
		t.Fatalf("skew join violated cap/spill contract: stats=%+v used=%d", sst, tinyBudget.Used())
	}
	if sHits != skewB*skewP {
		t.Fatalf("skew join hits=%d, want %d", sHits, skewB*skewP)
	}
	if rem, _ := OOCRemainingTempFiles(tinyDir); rem != 0 {
		t.Fatalf("skew join leaked %d temp files", rem)
	}
}

func TestOOCHardMemoryCap2MRowsParity(t *testing.T) {
	// 2,000,000 rows (~32 MiB raw KV tuples, ~80 MiB raw Agg/Sort structs)
	// processed strictly inside a 4 MiB / 8 MiB hard RAM budget!
	const totalRows = 2_000_000
	const cap4MiB = 4 << 20
	const cap8MiB = 8 << 20

	// 1. OOCSpillStore.GroupBy: 2,000,000 rows across 400,000 distinct keys (exceeds 4 MiB HT by >5x).
	t.Run("groupby_2M_4MiB", func(t *testing.T) {
		dir := t.TempDir()
		budget := NewOOCMemoryBudget(cap4MiB)
		store, err := NewOOCSpillStore(dir, budget)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = store.Close() }()

		const distinctKeys = 400_000
		var gotGroups, gotCountSum, gotValSum uint64
		st, err := store.GroupBy(func(yield func(OOCRowKV) bool) error {
			for i := range totalRows {
				k := int64(i % distinctKeys)
				v := int64((i * 7) & 0xFF)
				if !yield(OOCRowKV{Key: k, Val: v}) {
					return nil
				}
			}
			return nil
		}, func(ar OOCAggRow) {
			gotGroups++
			gotCountSum += uint64(ar.Count)
			gotValSum += uint64(ar.Sum)
		})
		if err != nil {
			t.Fatalf("OOCGroupBy 2M: %v", err)
		}
		if !st.Spilled {
			t.Fatal("expected OOCGroupBy 2M to spill under 4 MiB budget")
		}
		if budget.Peak() > cap4MiB || budget.Used() != 0 {
			t.Fatalf("budget violation: peak=%d limit=%d used=%d", budget.Peak(), cap4MiB, budget.Used())
		}
		var wantValSum uint64
		for i := range totalRows {
			wantValSum += uint64((i * 7) & 0xFF)
		}
		if gotGroups != distinctKeys || gotCountSum != totalRows || gotValSum != wantValSum {
			t.Fatalf("groupby parity failed: groups=%d/%d cnt=%d/%d sum=%d/%d",
				gotGroups, distinctKeys, gotCountSum, totalRows, gotValSum, wantValSum)
		}
		if rem, _ := OOCRemainingTempFiles(dir); rem != 0 {
			t.Fatalf("groupby leaked %d spill files", rem)
		}
		t.Logf("OOCGroupBy 2M/4MiB: peak=%.2f MiB, rawSpill=%.2f MiB, diskSpill=%.2f MiB (%.2fx LZ4), maxDepth=%d",
			float64(budget.Peak())/(1<<20), float64(st.SpillBytesRaw)/(1<<20),
			float64(st.SpillBytesDisk)/(1<<20), store.Stats().CompressionRatio(), st.MaxDepth)
	})

	// 2. OOCSpillStore.HashJoin: 1M build x 1M probe = 2M input rows inside 4 MiB hard cap.
	t.Run("hashjoin_2M_4MiB", func(t *testing.T) {
		dir := t.TempDir()
		budget := NewOOCMemoryBudget(cap4MiB)
		store, err := NewOOCSpillStore(dir, budget)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = store.Close() }()

		const half = 1_000_000
		var gotMatches, gotSum uint64
		st, err := store.HashJoin(
			func(yield func(OOCRowKV) bool) error {
				for i := range half {
					if !yield(OOCRowKV{Key: int64(i), Val: int64(i & 0xFF)}) {
						return nil
					}
				}
				return nil
			},
			func(yield func(OOCRowKV) bool) error {
				for i := range half {
					// 50% match rate (even keys match, odd keys miss).
					k := int64((i * 2) % (half * 2))
					if !yield(OOCRowKV{Key: k, Val: int64(i & 0x3F)}) {
						return nil
					}
				}
				return nil
			},
			func(k, bv, pv int64) {
				gotMatches++
				gotSum += uint64(k + bv + pv)
			},
		)
		if err != nil {
			t.Fatalf("OOCHashJoin 2M: %v", err)
		}
		if !st.Spilled || budget.Peak() > cap4MiB || budget.Used() != 0 {
			t.Fatalf("join contract violated: spilled=%v peak=%d limit=%d used=%d",
				st.Spilled, budget.Peak(), cap4MiB, budget.Used())
		}
		var wantMatches, wantSum uint64
		for i := range half {
			k := int64((i * 2) % (half * 2))
			if k < half {
				wantMatches++
				wantSum += uint64(k + (k & 0xFF) + int64(i&0x3F))
			}
		}
		if gotMatches != wantMatches || gotSum != wantSum {
			t.Fatalf("join parity failed: matches=%d/%d sum=%d/%d", gotMatches, wantMatches, gotSum, wantSum)
		}
		if rem, _ := OOCRemainingTempFiles(dir); rem != 0 {
			t.Fatalf("join leaked %d spill files", rem)
		}
		t.Logf("OOCHashJoin 2M/4MiB: peak=%.2f MiB, rawSpill=%.2f MiB, diskSpill=%.2f MiB (%.2fx LZ4), maxDepth=%d",
			float64(budget.Peak())/(1<<20), float64(st.SpillBytesRaw)/(1<<20),
			float64(st.SpillBytesDisk)/(1<<20), store.Stats().CompressionRatio(), st.MaxDepth)
	})

	// 3. OOCSpillStore.ExternalSortInt64: 2,000,000 rows sorted strictly inside 8 MiB budget.
	t.Run("sort_int64_2M_8MiB", func(t *testing.T) {
		dir := t.TempDir()
		budget := NewOOCMemoryBudget(cap8MiB)
		store, err := NewOOCSpillStore(dir, budget)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = store.Close() }()

		var count uint64
		var prev int64
		hasPrev := false
		var xorSum uint64
		st, err := store.ExternalSortInt64(func(yield func(OOCRowKV) bool) error {
			// Deterministic pseudo-random permutation via LCG mod 2M (coprime).
			x := uint64(1234567)
			for i := range totalRows {
				x = (x*6364136223846793005 + 1442695040888963407)
				k := int64(x & 0x7FFFFFFFFFFFFFFF)
				v := int64(i)
				if !yield(OOCRowKV{Key: k, Val: v}) {
					return nil
				}
			}
			return nil
		}, func(r OOCRowKV) {
			if hasPrev && r.Key < prev {
				panic(fmt.Sprintf("out of order: %d < %d", r.Key, prev))
			}
			prev = r.Key
			hasPrev = true
			count++
			xorSum ^= uint64(r.Key) ^ uint64(r.Val)
		})
		if err != nil {
			t.Fatalf("OOCExternalSortInt64 2M: %v", err)
		}
		if !st.Spilled || budget.Peak() > cap8MiB || budget.Used() != 0 {
			t.Fatalf("sort contract violated: spilled=%v peak=%d limit=%d used=%d",
				st.Spilled, budget.Peak(), cap8MiB, budget.Used())
		}
		if count != totalRows {
			t.Fatalf("sort count=%d, want %d", count, totalRows)
		}
		if rem, _ := OOCRemainingTempFiles(dir); rem != 0 {
			t.Fatalf("sort leaked %d spill files", rem)
		}
		t.Logf("OOCExternalSortInt64 2M/8MiB: peak=%.2f MiB, rawSpill=%.2f MiB, diskSpill=%.2f MiB (%.2fx LZ4), passes=%d",
			float64(budget.Peak())/(1<<20), float64(st.SpillBytesRaw)/(1<<20),
			float64(st.SpillBytesDisk)/(1<<20), store.Stats().CompressionRatio(), st.MergePasses)
	})
}

func TestOOCExternalSortGermanStringsParity(t *testing.T) {
	dir := t.TempDir()
	budget := NewOOCMemoryBudget(128 << 10)
	store, err := NewOOCSpillStore(dir, budget)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	const n = 20_000
	input := make([]OOCGermanRow, n)
	for i := range n {
		var s string
		if i%3 == 0 {
			s = fmt.Sprintf("pref-%06d-same-prefix-long-tail", (i*997)%n)
		} else {
			s = fmt.Sprintf("k%05d", (i*613)%n)
		}
		input[i] = MakeOOCGermanRow(s, int64(i))
	}
	want := append([]OOCGermanRow(nil), input...)
	slices.SortFunc(want, compareOOCGermanRow)

	var got []OOCGermanRow
	st, err := store.ExternalSortGermanStrings(func(yield func(OOCGermanRow) bool) error {
		for _, r := range input {
			if !yield(r) {
				return nil
			}
		}
		return nil
	}, func(r OOCGermanRow) {
		got = append(got, r)
	})
	if err != nil {
		t.Fatalf("OOCExternalSortGermanStrings: %v", err)
	}
	if !st.Spilled || budget.Peak() > budget.Limit() || budget.Used() != 0 {
		t.Fatalf("german sort contract violated: spilled=%v peak=%d limit=%d used=%d",
			st.Spilled, budget.Peak(), budget.Limit(), budget.Used())
	}
	if len(got) != len(want) {
		t.Fatalf("len=%d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d mismatch: got=%+v want=%+v", i, got[i], want[i])
		}
	}
	if rem, _ := OOCRemainingTempFiles(dir); rem != 0 {
		t.Fatalf("german sort leaked %d spill files", rem)
	}
}

func BenchmarkOOC_SpillJoinGroupBySort(b *testing.B) {
	b.Run("hashjoin_500k_4MiB", func(b *testing.B) {
		const half = 250_000
		for i := 0; i < b.N; i++ {
			dir := b.TempDir()
			budget := NewOOCMemoryBudget(4 << 20)
			store, err := NewOOCSpillStore(dir, budget)
			if err != nil {
				b.Fatal(err)
			}
			var hits uint64
			st, err := store.HashJoin(
				func(y func(OOCRowKV) bool) error {
					for r := range half {
						if !y(OOCRowKV{Key: int64(r), Val: int64(r & 0xFF)}) {
							return nil
						}
					}
					return nil
				},
				func(y func(OOCRowKV) bool) error {
					for r := range half {
						if !y(OOCRowKV{Key: int64(r), Val: int64(r & 0x3F)}) {
							return nil
						}
					}
					return nil
				},
				func(k, bv, pv int64) { hits++ },
			)
			_ = store.Close()
			if err != nil || hits != half {
				b.Fatalf("join err=%v hits=%d", err, hits)
			}
			b.ReportMetric(store.Stats().CompressionRatio(), "lz4_x")
			b.ReportMetric(float64(st.PeakBudgetUsed)/(1<<20), "peak_MiB")
		}
		if sec := b.Elapsed().Seconds(); sec > 0 {
			b.ReportMetric(float64(b.N)*500_000/sec, "rows/s")
			b.ReportMetric(float64(b.N)*500_000*16/sec/(1<<20), "MB/s")
		}
	})

	b.Run("groupby_500k_4MiB", func(b *testing.B) {
		const n = 500_000
		for i := 0; i < b.N; i++ {
			dir := b.TempDir()
			budget := NewOOCMemoryBudget(4 << 20)
			store, err := NewOOCSpillStore(dir, budget)
			if err != nil {
				b.Fatal(err)
			}
			var groups uint64
			st, err := store.GroupBy(
				func(y func(OOCRowKV) bool) error {
					for r := range n {
						if !y(OOCRowKV{Key: int64(r % 200_000), Val: int64(r & 0xFF)}) {
							return nil
						}
					}
					return nil
				},
				func(OOCAggRow) { groups++ },
			)
			_ = store.Close()
			if err != nil || groups != 200_000 {
				b.Fatalf("groupby err=%v groups=%d", err, groups)
			}
			b.ReportMetric(store.Stats().CompressionRatio(), "lz4_x")
			b.ReportMetric(float64(st.PeakBudgetUsed)/(1<<20), "peak_MiB")
		}
		if sec := b.Elapsed().Seconds(); sec > 0 {
			b.ReportMetric(float64(b.N)*n/sec, "rows/s")
			b.ReportMetric(float64(b.N)*n*16/sec/(1<<20), "MB/s")
		}
	})

	b.Run("sort_int64_500k_4MiB", func(b *testing.B) {
		const n = 500_000
		for i := 0; i < b.N; i++ {
			dir := b.TempDir()
			budget := NewOOCMemoryBudget(4 << 20)
			store, err := NewOOCSpillStore(dir, budget)
			if err != nil {
				b.Fatal(err)
			}
			var out uint64
			st, err := store.ExternalSortInt64(
				func(y func(OOCRowKV) bool) error {
					x := uint64(42)
					for r := range n {
						x = x*6364136223846793005 + 1442695040888963407
						if !y(OOCRowKV{Key: int64(x & 0x7FFFFFFFFFFFFFFF), Val: int64(r)}) {
							return nil
						}
					}
					return nil
				},
				func(OOCRowKV) { out++ },
			)
			_ = store.Close()
			if err != nil || out != n {
				b.Fatalf("sort err=%v out=%d", err, out)
			}
			b.ReportMetric(store.Stats().CompressionRatio(), "lz4_x")
			b.ReportMetric(float64(st.PeakBudgetUsed)/(1<<20), "peak_MiB")
		}
		if sec := b.Elapsed().Seconds(); sec > 0 {
			b.ReportMetric(float64(b.N)*n/sec, "rows/s")
			b.ReportMetric(float64(b.N)*n*16/sec/(1<<20), "MB/s")
		}
	})
}
