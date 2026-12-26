package pitr

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func archiveRecords(t *testing.T, store ObjectStore, segments ...[]WALRecord) {
	t.Helper()
	ctx := context.Background()
	archiver := NewArchiver(store)
	if _, err := archiver.ArchiveBaseBackup(ctx, "genesis", 0, 1, []ArtifactInput{{Path: "node/genesis.vibejson", Data: []byte("{}")}}); err != nil {
		t.Fatal(err)
	}
	segID, prev := uint64(1), [32]byte{}
	for _, recs := range segments {
		raw, sum := buildSegment(t, segID, prev, CompressionNone, recs)
		if _, _, err := archiver.ArchiveWALSegment(ctx, raw); err != nil {
			t.Fatal(err)
		}
		segID, prev = segID+1, sum
	}
}

func entryRecord(lsn uint64, ts int64, group string, index uint64) WALRecord {
	return WALRecord{LSN: lsn, TimestampUnixNano: ts, Kind: RecordPut, Key: EntryKey(group, index), Value: []byte("x")}
}

func TestArchiveGapRecordMakesArchiveNonContinuousAndRefusesTargetsPastIt(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiveRecords(t, store,
		[]WALRecord{entryRecord(1, 10, "g", 1), entryRecord(2, 20, "g", 2)},
		[]WALRecord{
			{LSN: 3, TimestampUnixNano: 30, Kind: RecordGap, Key: GapKey("g"), Value: EncodeGap(3, 7)},
			entryRecord(4, 40, "g", 8),
		},
	)
	status, err := InspectArchive(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if !status.ChainVerified || status.Continuous || len(status.Gaps) != 1 {
		t.Fatalf("status = %+v", status)
	}
	if gap := status.Gaps[0]; gap.Group != "g" || gap.FromIndex != 3 || gap.ToIndex != 7 || gap.LSN != 3 || !gap.Recorded {
		t.Fatalf("gap = %+v", gap)
	}
	if len(status.Groups) != 1 || status.Groups[0].FirstIndex != 1 || status.Groups[0].LastIndex != 8 || status.Groups[0].Entries != 3 {
		t.Fatalf("groups = %+v", status.Groups)
	}

	replayer := NewReplayer(store)
	for _, target := range []RecoveryTarget{TargetLatest(), TargetLSN(4), TargetLSN(3), TargetTime(40)} {
		if _, err := replayer.Recover(ctx, target, nil, nil); !errors.Is(err, ErrArchiveGap) {
			t.Fatalf("target %+v past the gap: err = %v, want ErrArchiveGap", target, err)
		}
	}
	res, err := replayer.Recover(ctx, TargetLSN(2), nil, nil)
	if err != nil || res.RecoveredLSN != 2 {
		t.Fatalf("target before the gap: res=%+v err=%v", res, err)
	}
	if res, err = replayer.Recover(ctx, TargetTime(29), nil, nil); err != nil || res.RecoveredLSN != 2 || res.RecoveredTimestampUnixNano != 20 {
		t.Fatalf("time target before the gap: res=%+v err=%v", res, err)
	}

	// A base backup at or after the gap's LSN makes later targets exportable.
	if _, err := NewArchiver(store).ArchiveBaseBackup(ctx, "after-gap", 3, 35, []ArtifactInput{{Path: "node/base.vibejson", Data: []byte("{}")}}); err != nil {
		t.Fatal(err)
	}
	if res, err = replayer.Recover(ctx, TargetLatest(), nil, nil); err != nil || res.BaseLSN != 3 || res.RecoveredLSN != 4 {
		t.Fatalf("target with a base newer than the gap: res=%+v err=%v", res, err)
	}
}

func TestArchiveUnrecordedIndexDiscontinuityIsReported(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiveRecords(t, store, []WALRecord{entryRecord(1, 10, "g", 4), entryRecord(2, 20, "g", 6)})
	status, err := InspectArchive(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if status.Continuous || len(status.Gaps) != 1 || status.Gaps[0].Recorded || status.Gaps[0].FromIndex != 5 || status.Gaps[0].ToIndex != 5 {
		t.Fatalf("status = %+v", status)
	}
	if status.Groups[0].FirstIndex != 4 {
		t.Fatalf("range start = %+v", status.Groups)
	}
	if _, err := NewReplayer(store).Recover(ctx, TargetLatest(), nil, nil); !errors.Is(err, ErrArchiveGap) {
		t.Fatalf("err = %v, want ErrArchiveGap", err)
	}
}

func TestArchiveDuplicateIndexIsCorruption(t *testing.T) {
	store := NewMemoryStore()
	archiveRecords(t, store, []WALRecord{entryRecord(1, 10, "g", 4), entryRecord(2, 20, "g", 4)})
	if _, err := InspectArchive(context.Background(), store); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("err = %v, want ErrCorrupted", err)
	}
}

func TestRecoverTimeTargetAfterLastRecordIsOutOfRange(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	last := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	archiveRecords(t, store, []WALRecord{entryRecord(1, last.Add(-time.Minute).UnixNano(), "g", 1), entryRecord(2, last.UnixNano(), "g", 2)})
	_, err := NewReplayer(store).Recover(ctx, TargetTime(last.Add(time.Nanosecond).UnixNano()), nil, nil)
	if !errors.Is(err, ErrTargetOutOfRange) || !strings.Contains(err.Error(), last.Format(time.RFC3339Nano)) {
		t.Fatalf("err = %v, want ErrTargetOutOfRange naming %s", err, last.Format(time.RFC3339Nano))
	}
	if res, err := NewReplayer(store).Recover(ctx, TargetTime(last.UnixNano()), nil, nil); err != nil || res.RecoveredLSN != 2 {
		t.Fatalf("target at the last record: res=%+v err=%v", res, err)
	}
}

func TestClaimArchiveOwnerRefusesSecondIdentity(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if err := ClaimArchiveOwner(ctx, store, "node-a"); err != nil {
		t.Fatal(err)
	}
	if err := ClaimArchiveOwner(ctx, store, "node-a"); err != nil {
		t.Fatalf("same identity reclaim: %v", err)
	}
	err := ClaimArchiveOwner(ctx, store, "node-b")
	if !errors.Is(err, ErrArchiveOwnedByOther) || !strings.Contains(err.Error(), "node-a") {
		t.Fatalf("err = %v, want ErrArchiveOwnedByOther naming node-a", err)
	}
	owners, err := ArchiveOwners(ctx, store)
	if err != nil || len(owners) != 1 || owners[0] != "node-a" {
		t.Fatalf("owners = %v err=%v", owners, err)
	}
}

func BenchmarkContinuityObserve(b *testing.B) {
	const groups = 16
	const recs = 1024
	records := make([]WALRecord, recs)
	for i := range recs {
		g := fmt.Sprintf("group-%02d", i%groups)
		idx := uint64(i/groups + 1)
		records[i] = WALRecord{
			LSN:               uint64(i + 1),
			TimestampUnixNano: int64(i + 1),
			Kind:              RecordPut,
			Key:               EntryKey(g, idx),
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		tr := newContinuityTracker()
		for i := range records {
			gap, err := tr.observe(records[i])
			if err != nil || gap != nil {
				b.Fatalf("unexpected gap=%v err=%v", gap, err)
			}
		}
	}
}

func TestContinuityObserveAliasing(t *testing.T) {
	tr := newContinuityTracker()
	keyBuf := make([]byte, 0, 128)
	var lsn uint64
	const groups = 8
	for idx := uint64(1); idx <= 4; idx++ {
		for g := range groups {
			lsn++
			name := fmt.Sprintf("grp-%02d", g)
			keyBuf = fmt.Appendf(keyBuf[:0], "%s%s/%020d", entryKeyPrefix, name, idx)
			gap, err := tr.observe(WALRecord{
				LSN:               lsn,
				TimestampUnixNano: int64(lsn),
				Kind:              RecordPut,
				Key:               keyBuf,
			})
			if err != nil || gap != nil {
				t.Fatalf("observe(%s,%d): gap=%v err=%v", name, idx, gap, err)
			}
			// Immediately overwrite the caller's mutable key buffer.
			for j := range keyBuf {
				keyBuf[j] = 'X'
			}
		}
	}
	// Also observe a recorded gap via the same overwritten scratch buffer.
	lsn++
	keyBuf = fmt.Appendf(keyBuf[:0], "%sgrp-03", gapKeyPrefix)
	gap, err := tr.observe(WALRecord{
		LSN:               lsn,
		TimestampUnixNano: int64(lsn),
		Kind:              RecordGap,
		Key:               keyBuf,
		Value:             EncodeGap(5, 6),
	})
	if err != nil || gap == nil || gap.Group != "grp-03" || gap.FromIndex != 5 || gap.ToIndex != 6 {
		t.Fatalf("gap observe: gap=%+v err=%v", gap, err)
	}
	for j := range keyBuf {
		keyBuf[j] = 'Y'
	}

	got := tr.ranges()
	if len(got) != groups {
		t.Fatalf("ranges len = %d, want %d", len(got), groups)
	}
	for g := range groups {
		wantName := fmt.Sprintf("grp-%02d", g)
		wantLast := uint64(4)
		if g == 3 {
			wantLast = 6
		}
		if got[g].Group != wantName || got[g].FirstIndex != 1 || got[g].LastIndex != wantLast || got[g].Entries != 4 {
			t.Fatalf("range[%d] = %+v, want group=%s first=1 last=%d entries=4", g, got[g], wantName, wantLast)
		}
	}
}
