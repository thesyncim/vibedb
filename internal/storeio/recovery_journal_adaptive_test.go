package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func createTestAdaptiveJournal(t *testing.T, initialCap, maxCap uint64) (*RecoveryJournal, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "adaptive.rjournal")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatalf("open adaptive journal file: %v", err)
	}
	header := testJournalHeader(t, 0)
	header.AdaptiveCapacity = true
	header.InitialCapacity = initialCap
	header.MaxCapacity = maxCap
	rj, err := CreateRecoveryJournal(file, header)
	if err != nil {
		_ = file.Close()
		t.Fatalf("CreateRecoveryJournal adaptive: %v", err)
	}
	return rj, path
}

func TestRecoveryJournalAdaptiveCompactStartAndTierGrowth(t *testing.T) {
	const maxCap = uint64(2 << 20) // 2 MiB ceiling
	rj, path := createTestAdaptiveJournal(t, 0, maxCap)

	// Starts compact at 64 KiB instead of eagerly preallocating 2 MiB (~31.5x smaller).
	if got := rj.Capacity(); got != RecoveryJournalAdaptiveInitialCapacityBytes {
		t.Fatalf("initial adaptive capacity = %d, want %d", got, RecoveryJournalAdaptiveInitialCapacityBytes)
	}
	if got := rj.MaxCapacity(); got != maxCap {
		t.Fatalf("adaptive max capacity = %d, want %d", got, maxCap)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	wantInitialFile := int64(recoveryJournalRegionStart) + int64(RecoveryJournalAdaptiveInitialCapacityBytes)
	if info.Size() != wantInitialFile {
		t.Fatalf("initial adaptive file size = %d, want %d", info.Size(), wantInitialFile)
	}
	eagerSize := int64(recoveryJournalRegionStart) + int64(maxCap)
	reduction := float64(eagerSize) / float64(info.Size())
	t.Logf("small-table adaptive journal size: %d B vs eager 2 MiB %d B (%.1fx reduction)", info.Size(), eagerSize, reduction)
	if reduction < 30.0 {
		t.Fatalf("small-table reduction = %.2fx, want >= 30x", reduction)
	}

	// Append 4 KiB records across every geometric tier boundary:
	// 64 KiB -> 256 KiB -> 1 MiB -> 2 MiB (MaxCapacity).
	val := bytes.Repeat([]byte("a"), 4000) // padded to 4096 B per record
	padded := uint64(RecoveryRecordPaddedSize(RecoveryJournalMinSectorSize, len("k-0000"), len(val)))
	if padded != 4096 {
		t.Fatalf("unexpected padded record size %d, want 4096", padded)
	}

	wantTiers := []uint64{64 << 10, 256 << 10, 1 << 20, 2 << 20}
	seenTiers := []uint64{rj.Capacity()}
	gen := uint64(2)
	totalRecords := 0

	for rj.Fits(len("k-0000"), len(val)) {
		key := fmt.Sprintf("k-%04d", totalRecords)
		prevCap := rj.Capacity()
		if _, err := rj.Append(RecoveryRecordKindPut, gen, []byte(key), val); err != nil {
			t.Fatalf("Append gen=%d cap=%d cursor=%d: %v", gen, rj.Capacity(), rj.Cursor(), err)
		}
		if err := rj.Sync(false); err != nil {
			t.Fatalf("Sync gen=%d: %v", gen, err)
		}
		totalRecords++
		gen++

		if rj.Capacity() != prevCap {
			seenTiers = append(seenTiers, rj.Capacity())
			// Verify on-disk size matches the newly grown tier immediately.
			tierInfo, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			wantTierSize := int64(recoveryJournalRegionStart) + int64(rj.Capacity())
			if tierInfo.Size() != wantTierSize {
				t.Fatalf("tier %d file size = %d, want %d", rj.Capacity(), tierInfo.Size(), wantTierSize)
			}
			// Simulate crash & reopen right after every tier transition!
			if err := rj.Close(); err != nil {
				t.Fatalf("Close at tier %d: %v", prevCap, err)
			}
			rj = reopenTestJournal(t, path)
			if rj.Capacity() != seenTiers[len(seenTiers)-1] || rj.MaxCapacity() != maxCap {
				t.Fatalf("reopened tier header = %+v", rj.Header())
			}
			replayed := replayAll(t, rj, 1)
			if len(replayed) != totalRecords {
				t.Fatalf("reopen at tier %d replayed %d records, want %d", rj.Capacity(), len(replayed), totalRecords)
			}
		}
	}

	if len(seenTiers) != len(wantTiers) {
		t.Fatalf("observed tiers = %v, want %v", seenTiers, wantTiers)
	}
	for i := range wantTiers {
		if seenTiers[i] != wantTiers[i] {
			t.Fatalf("tier[%d] = %d, want %d (all=%v)", i, seenTiers[i], wantTiers[i], seenTiers)
		}
	}

	// Exceeding MaxCapacity must fail closed with ErrRecoveryJournalFull.
	beforeCursor := rj.Cursor()
	beforeSeq := rj.NextSequence()
	if _, err := rj.Append(RecoveryRecordKindPut, gen, []byte("overflow"), val); !errors.Is(err, ErrRecoveryJournalFull) {
		t.Fatalf("Append past MaxCapacity = %v, want ErrRecoveryJournalFull", err)
	}
	if rj.Cursor() != beforeCursor || rj.NextSequence() != beforeSeq {
		t.Fatalf("full append mutated state: cursor=%d/%d seq=%d/%d", rj.Cursor(), beforeCursor, rj.NextSequence(), beforeSeq)
	}

	// A checkpoint after a full window keeps the space for the next one. After
	// each window that needs little of it, half of it goes, down to 64 KiB.
	lastGen := gen - 1
	if err := rj.Recycle(lastGen, true); err != nil {
		t.Fatalf("Recycle: %v", err)
	}
	if rj.Capacity() != maxCap || rj.Cursor() != 0 {
		t.Fatalf("recycled a full window to capacity=%d cursor=%d, want %d/0", rj.Capacity(), rj.Cursor(), maxCap)
	}
	for want := maxCap / 2; want >= RecoveryJournalAdaptiveInitialCapacityBytes; want /= 2 {
		lastGen++
		appendPut(t, rj, lastGen, "small", "window")
		if err := rj.Recycle(lastGen, true); err != nil {
			t.Fatalf("Recycle: %v", err)
		}
		if rj.Capacity() != want {
			t.Fatalf("recycled a small window to capacity=%d, want %d", rj.Capacity(), want)
		}
	}
	if rj.Capacity() != RecoveryJournalAdaptiveInitialCapacityBytes || rj.Cursor() != 0 {
		t.Fatalf("post-recycle capacity=%d cursor=%d, want %d/0",
			rj.Capacity(), rj.Cursor(), RecoveryJournalAdaptiveInitialCapacityBytes)
	}
	shrunkInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if shrunkInfo.Size() != wantInitialFile {
		t.Fatalf("post-recycle shrunk size = %d, want %d", shrunkInfo.Size(), wantInitialFile)
	}
	if err := rj.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen shrunk journal, verify empty live window, then write & replay again across a growth tier.
	rj = reopenTestJournal(t, path)
	defer rj.Close()
	if rj.Capacity() != RecoveryJournalAdaptiveInitialCapacityBytes || rj.BaseGeneration() != lastGen {
		t.Fatalf("reopened shrunk header = %+v", rj.Header())
	}
	if recs := replayAll(t, rj, lastGen); len(recs) != 0 {
		t.Fatalf("reopened shrunk journal replayed %d stale records", len(recs))
	}
	// Single 400 KiB record must jump cleanly 64 KiB -> 1 MiB in one tier transition!
	bigVal := bytes.Repeat([]byte("z"), 400<<10)
	if _, err := rj.Append(RecoveryRecordKindPut, lastGen+1, []byte("big"), bigVal); err != nil {
		t.Fatalf("big Append after shrink: %v", err)
	}
	if err := rj.Sync(true); err != nil {
		t.Fatal(err)
	}
	if got := rj.Capacity(); got != 1<<20 {
		t.Fatalf("400 KiB jump capacity = %d, want 1 MiB (%d)", got, 1<<20)
	}
	recs := replayAll(t, rj, lastGen)
	if len(recs) != 1 || !bytes.Equal(recs[0].Value, bigVal) {
		t.Fatalf("replayed big record mismatch: len=%d", len(recs))
	}
}

func TestRecoveryJournalAdaptiveBatchesAndConditionalGrowth(t *testing.T) {
	const maxCap = uint64(1 << 20)

	t.Run("atomic_batch", func(t *testing.T) {
		rj, path := createTestAdaptiveJournal(t, 64<<10, maxCap)
		val := bytes.Repeat([]byte("b"), 40<<10)
		entries := []RecoveryBatchEntry{
			{Kind: RecoveryRecordKindPut, Key: []byte("a"), Value: val},
			{Kind: RecoveryRecordKindPut, Key: []byte("b"), Value: val},
		}
		if !rj.FitsBatch(entries) {
			t.Fatal("FitsBatch = false for 80 KiB batch on 1 MiB adaptive journal")
		}
		if _, err := rj.AppendBatch(2, entries); err != nil {
			t.Fatalf("AppendBatch: %v", err)
		}
		if err := rj.Sync(true); err != nil {
			t.Fatal(err)
		}
		if rj.Capacity() != 256<<10 {
			t.Fatalf("capacity after 80 KiB batch = %d, want 256 KiB", rj.Capacity())
		}
		if err := rj.Close(); err != nil {
			t.Fatal(err)
		}
		rj = reopenTestJournal(t, path)
		defer rj.Close()
		recs := replayAll(t, rj, 1)
		if len(recs) != 1 || len(recs[0].Entries) != 2 || !bytes.Equal(recs[0].Entries[1].Value, val) {
			t.Fatalf("reopened batch mismatch: %+v", recs)
		}
	})

	t.Run("delta_batch", func(t *testing.T) {
		rj, path := createTestAdaptiveJournal(t, 64<<10, maxCap)
		val := bytes.Repeat([]byte("d"), 40<<10)
		entries := []RecoveryBatchEntry{
			{Kind: RecoveryRecordKindPut, Key: []byte("k1"), Value: val},
			{Kind: RecoveryRecordKindPut, Key: []byte("k2"), Value: val},
		}
		if !rj.FitsDeltaBatch(entries) {
			t.Fatal("FitsDeltaBatch = false for 80 KiB delta batch on 1 MiB adaptive journal")
		}
		if _, err := rj.AppendDeltaBatch(3, entries); err != nil {
			t.Fatalf("AppendDeltaBatch: %v", err)
		}
		if err := rj.Sync(true); err != nil {
			t.Fatal(err)
		}
		if rj.Capacity() != 256<<10 {
			t.Fatalf("capacity after 80 KiB delta batch = %d, want 256 KiB", rj.Capacity())
		}
		if err := rj.Close(); err != nil {
			t.Fatal(err)
		}
		rj = reopenTestJournal(t, path)
		defer rj.Close()
		recs := replayAll(t, rj, 1)
		if len(recs) != 1 || recs[0].Kind != RecoveryRecordKindDeltaBatch || len(recs[0].Entries) != 2 {
			t.Fatalf("reopened delta batch mismatch: %+v", recs)
		}
	})

	t.Run("conditional_batch", func(t *testing.T) {
		rj, path := createTestAdaptiveJournal(t, 64<<10, maxCap)
		val := bytes.Repeat([]byte("c"), 40<<10)
		entries := []RecoveryBatchEntry{
			{Kind: RecoveryRecordKindPut, Key: []byte("k1"), Value: val},
			{Kind: RecoveryRecordKindPut, Key: []byte("k2"), Value: val},
		}
		if !rj.FitsConditionalBatch(entries) {
			t.Fatal("FitsConditionalBatch = false for 80 KiB conditional batch on 1 MiB adaptive journal")
		}
		markerID := [16]byte{9, 8, 7}
		if _, err := rj.AppendConditionalBatch(2, markerID, 1, 42, entries); err != nil {
			t.Fatalf("AppendConditionalBatch: %v", err)
		}
		if err := rj.Sync(true); err != nil {
			t.Fatal(err)
		}
		if rj.Capacity() != 256<<10 {
			t.Fatalf("capacity after 80 KiB conditional batch = %d, want 256 KiB", rj.Capacity())
		}
		if err := rj.Close(); err != nil {
			t.Fatal(err)
		}
		rj = reopenTestJournal(t, path)
		defer rj.Close()
		recs := replayAll(t, rj, 1)
		if len(recs) != 1 || recs[0].Kind != RecoveryRecordKindConditionalBatch || len(recs[0].Entries) != 2 {
			t.Fatalf("reopened conditional batch mismatch: %+v", recs)
		}
	})
}

func TestRecoveryJournalAdaptiveCrashAndFaultRecovery(t *testing.T) {
	t.Run("torn_growth_header_falls_back_to_prior_tier", func(t *testing.T) {
		rj, path := createTestAdaptiveJournal(t, 64<<10, 2<<20)
		// Fill 60 KiB inside the 64 KiB initial tier.
		val := bytes.Repeat([]byte("x"), 15<<10)
		for i := range 3 {
			appendPut(t, rj, uint64(i+2), fmt.Sprintf("k%d", i), string(val))
		}
		beforeCap := rj.Capacity()
		beforeCursor := rj.Cursor()
		beforeSeq := rj.NextSequence()

		fj := NewFaultJournal(rj)
		fj.Program(JournalFaultPlan{Phase: JournalFaultTornRecycle})
		// Next 20 KiB record crosses 64 KiB -> triggers GrowCapacity -> torn header write!
		if _, err := rj.Append(RecoveryRecordKindPut, 5, []byte("trigger"), bytes.Repeat([]byte("y"), 20<<10)); err == nil {
			t.Fatal("torn adaptive growth returned nil error")
		}
		if !fj.Faulted() {
			t.Fatal("torn recycle fault did not fire during adaptive growth")
		}
		if rj.Capacity() != beforeCap || rj.Cursor() != beforeCursor || rj.NextSequence() != beforeSeq {
			t.Fatalf("failed adaptive growth mutated state: cap=%d/%d cursor=%d/%d seq=%d/%d",
				rj.Capacity(), beforeCap, rj.Cursor(), beforeCursor, rj.NextSequence(), beforeSeq)
		}
		if err := rj.Close(); err != nil {
			t.Fatal(err)
		}

		reopened := reopenTestJournal(t, path)
		defer reopened.Close()
		if reopened.Capacity() != beforeCap {
			t.Fatalf("reopened capacity = %d, want fallback %d", reopened.Capacity(), beforeCap)
		}
		recs := replayAll(t, reopened, 1)
		if len(recs) != 3 {
			t.Fatalf("replayed %d records after torn growth, want 3", len(recs))
		}
	})

	t.Run("enospc_prealloc_on_tier_growth_is_side_effect_free", func(t *testing.T) {
		rj, path := createTestAdaptiveJournal(t, 64<<10, 2<<20)
		appendPut(t, rj, 2, "k0", "v0")
		beforeCap := rj.Capacity()
		beforeCursor := rj.Cursor()
		beforeSeq := rj.NextSequence()

		saved := recoveryJournalPreallocate
		recoveryJournalPreallocate = func(*os.File, int64) error { return syscall.ENOSPC }
		_, err := rj.Append(RecoveryRecordKindPut, 3, []byte("big"), bytes.Repeat([]byte("q"), 80<<10))
		recoveryJournalPreallocate = saved
		if !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("ENOSPC tier growth = %v, want ENOSPC", err)
		}
		if rj.Capacity() != beforeCap || rj.Cursor() != beforeCursor || rj.NextSequence() != beforeSeq {
			t.Fatalf("ENOSPC growth changed state")
		}
		_ = rj.Close()

		reopened := reopenTestJournal(t, path)
		defer reopened.Close()
		recs := replayAll(t, reopened, 1)
		if len(recs) != 1 || string(recs[0].Key) != "k0" {
			t.Fatalf("replayed %+v after ENOSPC growth", recs)
		}
	})

	t.Run("torn_append_right_after_tier_growth_truncates_cleanly", func(t *testing.T) {
		rj, path := createTestAdaptiveJournal(t, 64<<10, 2<<20)
		appendPut(t, rj, 2, "k0", string(bytes.Repeat([]byte("m"), 40<<10)))

		fj := NewFaultJournal(rj)
		// AppendIndex 0 is the next non-header write (the record that runs after GrowCapacity!).
		fj.Program(JournalFaultPlan{Phase: JournalFaultTornAppend, AppendIndex: 0})
		if _, err := rj.Append(RecoveryRecordKindPut, 3, []byte("torn"), bytes.Repeat([]byte("n"), 40<<10)); !errors.Is(err, syscall.EIO) && err == nil {
			t.Fatalf("expected torn append error, got %v", err)
		}
		if !fj.Faulted() {
			t.Fatal("torn append fault did not fire")
		}
		_ = rj.Close()

		reopened := reopenTestJournal(t, path)
		defer reopened.Close()
		if reopened.Capacity() != 256<<10 {
			t.Fatalf("reopened grown capacity = %d, want 256 KiB", reopened.Capacity())
		}
		recs := replayAll(t, reopened, 1)
		if len(recs) != 1 || string(recs[0].Key) != "k0" {
			t.Fatalf("replayed %d records after torn post-growth append, want 1", len(recs))
		}
	})

	t.Run("crash_after_shrink_header_sync_before_truncate_self_heals_on_reopen", func(t *testing.T) {
		rj, path := createTestAdaptiveJournal(t, 64<<10, 2<<20)
		appendPut(t, rj, 2, "big", string(bytes.Repeat([]byte("s"), 300<<10)))
		if rj.Capacity() != 1<<20 {
			t.Fatalf("grown capacity = %d, want 1 MiB", rj.Capacity())
		}
		if err := rj.Recycle(2, true); err != nil {
			t.Fatal(err)
		}
		for gen := uint64(3); rj.Capacity() > 64<<10; gen++ {
			appendPut(t, rj, gen, "small", "window")
			if err := rj.Recycle(gen, true); err != nil {
				t.Fatal(err)
			}
		}
		if err := rj.Close(); err != nil {
			t.Fatal(err)
		}

		// Simulate a crash after the shrunk header synced but before file.Truncate ran
		// by extending the trailing unused bytes back out to 1 MiB + header.
		f, err := os.OpenFile(path, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(int64(recoveryJournalRegionStart) + int64(1<<20)); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		_ = f.Close()

		// Read-only inspection must succeed WITHOUT mutating file size.
		rf, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		insp, err := InspectRecoveryJournal(rf)
		if err != nil {
			_ = rf.Close()
			t.Fatalf("InspectRecoveryJournal: %v", err)
		}
		if insp.Header().Capacity != 64<<10 {
			t.Fatalf("inspected capacity = %d, want 64 KiB", insp.Header().Capacity)
		}
		_ = insp.Close()
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() != int64(recoveryJournalRegionStart)+int64(1<<20) {
			t.Fatalf("read-only inspection mutated file size to %d", info.Size())
		}

		// Mutable reopen must self-heal the leaked trailing suffix back down to 64 KiB.
		reopened := reopenTestJournal(t, path)
		defer reopened.Close()
		info, err = os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		wantHealed := int64(recoveryJournalRegionStart) + int64(64<<10)
		if info.Size() != wantHealed {
			t.Fatalf("self-healed file size = %d, want %d", info.Size(), wantHealed)
		}
	})
}

func TestRecoveryJournalAdaptiveHeaderValidationFailsClosed(t *testing.T) {
	valid := testJournalHeader(t, 64<<10)
	valid.AdaptiveCapacity = true
	valid.InitialCapacity = 64 << 10
	valid.MaxCapacity = 2 << 20
	valid.RecycleCount = 1

	buf := make([]byte, RecoveryJournalHeaderSize)
	if _, err := EncodeRecoveryJournalHeader(buf, valid); err != nil {
		t.Fatalf("EncodeRecoveryJournalHeader valid adaptive: %v", err)
	}
	got, err := DecodeRecoveryJournalHeader(buf)
	if err != nil || got != valid {
		t.Fatalf("DecodeRecoveryJournalHeader = (%+v,%v), want %+v", got, err, valid)
	}

	// Struct-level invalid combinations must fail EncodeRecoveryJournalHeader.
	for name, mutate := range map[string]func(*RecoveryJournalHeader){
		"adaptive_and_sealed":   func(h *RecoveryJournalHeader) { h.SealedCapacity = true },
		"adaptive_and_portable": func(h *RecoveryJournalHeader) { h.PortableCapacity = true },
		"zero_max":              func(h *RecoveryJournalHeader) { h.MaxCapacity = 0 },
		"zero_initial":          func(h *RecoveryJournalHeader) { h.InitialCapacity = 0 },
		"initial_gt_max":        func(h *RecoveryJournalHeader) { h.InitialCapacity = h.MaxCapacity + 512 },
		"capacity_lt_initial":   func(h *RecoveryJournalHeader) { h.Capacity = h.InitialCapacity - 512 },
		"unaligned_max":         func(h *RecoveryJournalHeader) { h.MaxCapacity++ },
		"unaligned_initial":     func(h *RecoveryJournalHeader) { h.InitialCapacity++ },
		"max_above_hard_limit":  func(h *RecoveryJournalHeader) { h.MaxCapacity = RecoveryJournalMaxCapacityBytes + 512 },
		"non_adaptive_with_max": func(h *RecoveryJournalHeader) { h.AdaptiveCapacity = false },
	} {
		t.Run("encode_"+name, func(t *testing.T) {
			bad := valid
			mutate(&bad)
			if _, err := EncodeRecoveryJournalHeader(make([]byte, RecoveryJournalHeaderSize), bad); !errors.Is(err, ErrRecoveryJournalCorrupt) {
				t.Fatalf("EncodeRecoveryJournalHeader(%s) = %v, want ErrRecoveryJournalCorrupt", name, err)
			}
		})
	}

	// Wire-level resealed tamperings must fail DecodeRecoveryJournalHeader.
	for name, mutate := range map[string]func([]byte){
		"unknown_flag_bit3": func(b []byte) {
			binary.LittleEndian.PutUint32(b[88:92], recoveryJournalFlagAdaptiveCapacity|(1<<3))
		},
		"adaptive_plus_sealed_bits": func(b []byte) {
			binary.LittleEndian.PutUint32(b[88:92], recoveryJournalFlagAdaptiveCapacity|recoveryJournalFlagSealedCapacity)
		},
		"reserved_byte_108_nonzero": func(b []byte) { b[108] = 1 },
		"reserved_tail_nonzero":     func(b []byte) { b[RecoveryJournalHeaderSize-9] = 1 },
		"adaptive_bit_cleared_with_bounds_present": func(b []byte) {
			binary.LittleEndian.PutUint32(b[88:92], 0)
		},
	} {
		t.Run("decode_"+name, func(t *testing.T) {
			corrupt := append([]byte(nil), buf...)
			mutate(corrupt)
			resealSidecarHeader(corrupt)
			if _, err := DecodeRecoveryJournalHeader(corrupt); !errors.Is(err, ErrRecoveryJournalCorrupt) {
				t.Fatalf("DecodeRecoveryJournalHeader(%s) = %v, want ErrRecoveryJournalCorrupt", name, err)
			}
		})
	}
}

func TestRecoveryJournalAdaptiveWarmAppendZeroAlloc(t *testing.T) {
	rj, _ := createTestAdaptiveJournal(t, 64<<10, 2<<20)
	defer rj.Close()
	rj.writeAt = func(p []byte, _ int64) (int, error) { return len(p), nil }

	key := []byte("user:1")
	val := []byte(`{"id":1,"status":"active"}`)
	// Warm scratch buffer once.
	if _, err := rj.Append(RecoveryRecordKindPut, 2, key, val); err != nil {
		t.Fatal(err)
	}
	gen := uint64(3)
	if allocs := testing.AllocsPerRun(200, func() {
		rj.cursor = 0
		rj.family = recoveryRecordFamilyEmpty
		rj.atomicLastGeneration = 0
		rj.header.BaseGeneration = gen - 1
		if !rj.Fits(len(key), len(val)) {
			panic("adaptive Fits returned false")
		}
		if _, err := rj.Append(RecoveryRecordKindPut, gen, key, val); err != nil {
			panic(err)
		}
		gen++
	}); allocs != 0 {
		t.Fatalf("warm adaptive Append allocations = %g, want 0", allocs)
	}
}

// A journal that grew to an odd number of sectors halves to a whole one.
func TestRecoveryJournalHalvesToWholeSectors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "odd.rjournal")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	rj, err := CreateRecoveryJournal(file, RecoveryJournalHeader{
		StoreID: [16]byte{1}, JournalID: [16]byte{2},
		PageSize: 4096, SectorSize: RecoveryJournalMinSectorSize,
		BaseGeneration: 1, AdaptiveCapacity: true, MaxCapacity: 2 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	const sector = RecoveryJournalMinSectorSize
	if err := rj.GrowCapacity(1025*sector, true); err != nil {
		t.Fatal(err)
	}
	if _, err := rj.Append(RecoveryRecordKindPut, 2, []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := rj.Recycle(2, true); err != nil {
		t.Fatal(err)
	}
	if got := rj.Capacity(); got != 512*sector {
		t.Fatalf("capacity %d", got)
	}
	if err := rj.Close(); err != nil {
		t.Fatal(err)
	}
	rj = reopenTestJournal(t, path)
	if err := rj.Close(); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkRecoveryJournalAdaptiveSmallTableFootprintAndAppend(b *testing.B) {
	b.Run("SmallTableDiskFootprint_AdaptiveVsEager", func(b *testing.B) {
		const maxCap = uint64(2 << 20)
		var adaptiveSize, eagerSize int64
		for range b.N {
			dir := b.TempDir()
			af, err := os.OpenFile(filepath.Join(dir, "a.rjournal"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
			if err != nil {
				b.Fatal(err)
			}
			ah := RecoveryJournalHeader{
				StoreID: [16]byte{1}, JournalID: [16]byte{2},
				PageSize: 4096, SectorSize: RecoveryJournalMinSectorSize,
				BaseGeneration: 1, AdaptiveCapacity: true, MaxCapacity: maxCap,
			}
			arj, err := CreateRecoveryJournal(af, ah)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := arj.Append(RecoveryRecordKindPut, 2, []byte("k1"), []byte(`{"row":1}`)); err != nil {
				b.Fatal(err)
			}
			_ = arj.Close()
			if info, err := os.Stat(filepath.Join(dir, "a.rjournal")); err == nil {
				adaptiveSize = info.Size()
			}

			ef, err := os.OpenFile(filepath.Join(dir, "e.rjournal"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
			if err != nil {
				b.Fatal(err)
			}
			eh := RecoveryJournalHeader{
				StoreID: [16]byte{1}, JournalID: [16]byte{3},
				PageSize: 4096, SectorSize: RecoveryJournalMinSectorSize,
				BaseGeneration: 1, Capacity: maxCap,
			}
			erj, err := CreateRecoveryJournal(ef, eh)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := erj.Append(RecoveryRecordKindPut, 2, []byte("k1"), []byte(`{"row":1}`)); err != nil {
				b.Fatal(err)
			}
			_ = erj.Close()
			if info, err := os.Stat(filepath.Join(dir, "e.rjournal")); err == nil {
				eagerSize = info.Size()
			}
		}
		b.ReportMetric(float64(adaptiveSize), "adaptive-disk-B")
		b.ReportMetric(float64(eagerSize), "eager-disk-B")
		b.ReportMetric(float64(eagerSize)/float64(adaptiveSize), "reduction-x")
	})

	b.Run("WarmAppendCPU", func(b *testing.B) {
		path := filepath.Join(b.TempDir(), "bench.rjournal")
		file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			b.Fatal(err)
		}
		defer file.Close()
		rj, err := CreateAdaptiveRecoveryJournal(file, RecoveryJournalHeader{
			StoreID: [16]byte{1}, JournalID: [16]byte{2},
			PageSize: 4096, SectorSize: RecoveryJournalMinSectorSize,
			BaseGeneration: 1, MaxCapacity: 2 << 20,
		})
		if err != nil {
			b.Fatal(err)
		}
		rj.writeAt = func(p []byte, _ int64) (int, error) { return len(p), nil }
		key := []byte("benchmark-key")
		val := []byte(`{"value":"adaptive-journal-benchmark-payload"}`)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			rj.cursor = 0
			rj.family = recoveryRecordFamilyEmpty
			rj.atomicLastGeneration = 0
			rj.header.BaseGeneration = uint64(i + 1)
			if _, err := rj.Append(RecoveryRecordKindPut, uint64(i+2), key, val); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestRecoveryJournalIdleWindow(t *testing.T) {
	rj, path := createTestAdaptiveJournal(t, 64<<10, 2<<20)
	appendPut(t, rj, 2, "first", "original")
	if err := rj.RecycleForClose(1, true); !errors.Is(err, ErrGenerationOrder) {
		t.Fatalf("uncovered window: %v", err)
	}
	if err := rj.RecycleForClose(2, true); err != nil {
		t.Fatal(err)
	}
	if err := rj.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Size() != recoveryJournalRegionStart+4096 {
		t.Fatal(info, err)
	}
	rj = reopenTestJournal(t, path)
	rj.UseAdaptiveWorkingCapacity()
	if rj.Capacity() != 4096 || rj.Cursor() != 0 || rj.BaseGeneration() != 2 {
		t.Fatal(rj.Header())
	}
	appendPut(t, rj, 3, "large", string(bytes.Repeat([]byte("x"), 8192)))
	if rj.Capacity() != 64<<10 || rj.Header().InitialCapacity != 64<<10 {
		t.Fatal(rj.Header())
	}
	if err := rj.Close(); err != nil {
		t.Fatal(err)
	}
	rj = reopenTestJournal(t, path)
	defer rj.Close()
	if n := len(replayAll(t, rj, 2)); n != 1 {
		t.Fatalf("replayed %d records after regrowth", n)
	}
}
