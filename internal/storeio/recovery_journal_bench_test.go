package storeio

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/pageio"
)

// BenchmarkRecoveryJournalAppendSync measures the recovery journal's
// acknowledgement primitive: one bounded record append plus one sync on the
// journal file alone. It is the lower bound of a DurabilitySync in-place
// acknowledgement once the journal lane replaces the full copy-on-write chain
// and its two ordered barriers.
//
// The two strengths isolate the sync floor from everything else:
//
//   - PowerSafe issues the F_FULLFSYNC-class barrier (the DurabilitySync
//     default on Darwin). Its cost is dominated by the drive-cache drain, on
//     the order of milliseconds on an Apple internal SSD, and that floor is the
//     same one SQLite's power-safe lane pays.
//   - Filesystem issues the ordinary fdatasync-class barrier. It survives
//     process failure without the device-cache drain and exposes the
//     ordinary-lane cost, on the order of tens of microseconds.
//
// Device bytes per acknowledgement is reported as a custom metric: exactly one
// sector-padded record reaches the device, independent of the store's page
// geometry, versus the multi-kilobyte page-COW-plus-root a per-mutation
// publication writes.
func BenchmarkRecoveryJournalAppendSync(b *testing.B) {
	value := make([]byte, 64)
	key := []byte("benchmark-key")
	for _, strength := range []struct {
		name      string
		powerSafe bool
	}{
		{"PowerSafe", true},
		{"Filesystem", false},
	} {
		b.Run(strength.name, func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "bench.rjournal")
			file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
			if err != nil {
				b.Fatalf("open: %v", err)
			}
			defer file.Close()
			// A generous capacity so recycles never enter the measured loop.
			rj, err := CreateRecoveryJournal(file, RecoveryJournalHeader{
				StoreID:        [16]byte{1},
				JournalID:      [16]byte{2},
				PageSize:       4096,
				SectorSize:     RecoveryJournalMinSectorSize,
				BaseGeneration: 1,
				Capacity:       uint64(b.N+8) * uint64(recoveryRecordPadded(RecoveryJournalMinSectorSize, len(key), len(value))),
			})
			if err != nil {
				b.Fatalf("create: %v", err)
			}
			padded := recoveryRecordPadded(RecoveryJournalMinSectorSize, len(key), len(value))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := rj.Append(recoveryRecordKindPut, uint64(i+2), key, value); err != nil {
					b.Fatalf("append: %v", err)
				}
				if err := rj.Sync(strength.powerSafe); err != nil {
					b.Fatalf("sync: %v", err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(padded), "device-bytes/ack")
		})
	}
}

// BenchmarkRecoveryJournalAppendBatchCheckpoint measures the CPU portion of an
// ordinary buffered checkpoint: prove one batch fits, append it, and account
// its exact padded bytes. The write seam intentionally accepts the encoded
// bytes in memory so this isolates framing/checksum work from filesystem sync.
func BenchmarkRecoveryJournalAppendBatchCheckpoint(b *testing.B) {
	entries := make([]RecoveryBatchEntry, 64)
	for i := range entries {
		entries[i] = RecoveryBatchEntry{
			Kind:  RecoveryRecordKindPut,
			Key:   fmt.Appendf(nil, "benchmark-key-%04d", i),
			Value: []byte(`{"value":"journal-checkpoint-payload"}`),
		}
	}
	path := filepath.Join(b.TempDir(), "batch.rjournal")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer file.Close()
	rj, err := CreateRecoveryJournal(file, RecoveryJournalHeader{
		StoreID:        [16]byte{1},
		JournalID:      [16]byte{2},
		PageSize:       4096,
		SectorSize:     RecoveryJournalMinSectorSize,
		BaseGeneration: 1,
		Capacity:       RecoveryJournalMaxCapacityBytes,
	})
	if err != nil {
		b.Fatalf("create: %v", err)
	}
	rj.writeAt = func(p []byte, _ int64) (int, error) {
		return len(p), nil
	}
	b.ReportAllocs()
	b.SetBytes(int64(RecoveryBatchRecordPaddedSize(
		rj.header.SectorSize, entries,
	)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rj.cursor = 0
		plan, err := rj.PrepareBatch(entries)
		if err != nil {
			b.Fatalf("prepare batch: %v", err)
		}
		if !rj.PreparedBatchFits(plan) {
			b.Fatal("batch does not fit")
		}
		if _, err := rj.AppendPreparedBatch(
			uint64(i+2), entries, plan,
		); err != nil {
			b.Fatalf("append batch: %v", err)
		}
		if got := plan.PaddedSize(); got <= 0 {
			b.Fatalf("padded size = %d", got)
		}
	}
}

// BenchmarkRecoveryJournalDurableCommit measures single-row and 16-row durable
// commits across both sector-aligned (512 B) and packed (8 B) journals using
// DataSync (WALSyncFsync) and explicit FullSync (F_FULLFSYNC on Darwin).
func BenchmarkRecoveryJournalDurableCommit(b *testing.B) {
	singleKey := []byte("row/00000001")
	singleVal := []byte(`{"id":1,"status":"active","amount":4200,"note":"oltp-single-row-commit"}`)

	batch16 := make([]RecoveryBatchEntry, 16)
	for i := range batch16 {
		batch16[i] = RecoveryBatchEntry{
			Kind:  RecoveryRecordKindPut,
			Key:   fmt.Appendf(nil, "row/%08d", i),
			Value: fmt.Appendf(nil, `{"id":%d,"status":"active","amount":%d}`, i, i*100),
		}
	}

	modes := []struct {
		name      string
		sector    uint32
		fullSync  bool
		batchSize int
		buffered  bool
	}{
		{"1row_sector512_DataSync", RecoveryJournalMinSectorSize, false, 1, false},
		{"1row_sector512_FullSync", RecoveryJournalMinSectorSize, true, 1, false},
		{"1row_packed8_DataSync", RecoveryJournalPackedAlignment, false, 1, false},
		{"1row_packed8_FullSync", RecoveryJournalPackedAlignment, true, 1, false},
		{"16row_sector512_DataSync", RecoveryJournalMinSectorSize, false, 16, false},
		{"16row_sector512_DataSync_Buffered", RecoveryJournalMinSectorSize, false, 16, true},
		{"16row_sector512_FullSync", RecoveryJournalMinSectorSize, true, 16, false},
		{"16row_packed8_DataSync_Buffered", RecoveryJournalPackedAlignment, false, 16, true},
	}

	for _, m := range modes {
		b.Run(m.name, func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "durable.rjournal")
			file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
			if err != nil {
				b.Fatalf("open: %v", err)
			}
			defer file.Close()

			var perCommit int
			if m.batchSize == 1 {
				perCommit = recoveryRecordPadded(m.sector, len(singleKey), len(singleVal))
			} else {
				perCommit = RecoveryBatchRecordPaddedSize(m.sector, batch16)
			}
			// Cap preallocated file size so huge b.N runs stay compact and recycle cleanly.
			const capBytes = uint64(4 << 20)
			rj, err := CreateRecoveryJournal(file, RecoveryJournalHeader{
				StoreID:        [16]byte{1},
				JournalID:      [16]byte{2},
				PageSize:       4096,
				SectorSize:     m.sector,
				BaseGeneration: 1,
				Capacity:       capBytes,
			})
			if err != nil {
				b.Fatalf("create: %v", err)
			}
			defer rj.Close()
			if m.fullSync {
				rj.journalDataSync = pageio.FullSync
			}
			if m.buffered {
				if err := rj.SetBufferedWrites(true); err != nil {
					b.Fatalf("SetBufferedWrites: %v", err)
				}
			}

			var plan RecoveryBatchPlan
			if m.batchSize > 1 {
				plan, err = rj.PrepareBatch(batch16)
				if err != nil {
					b.Fatalf("PrepareBatch: %v", err)
				}
			}
			gen := uint64(2)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if rj.Cursor()+uint64(perCommit) > rj.Capacity() {
					b.StopTimer()
					if err := rj.Recycle(gen-1, true); err != nil {
						b.Fatalf("recycle: %v", err)
					}
					b.StartTimer()
				}
				if m.batchSize == 1 {
					if _, err := rj.Append(RecoveryRecordKindPut, gen, singleKey, singleVal); err != nil {
						b.Fatalf("append: %v", err)
					}
				} else {
					if _, err := rj.AppendPreparedBatch(gen, batch16, plan); err != nil {
						b.Fatalf("append batch: %v", err)
					}
				}
				if err := rj.Sync(true); err != nil {
					b.Fatalf("sync: %v", err)
				}
				gen++
			}
			b.StopTimer()
			b.ReportMetric(float64(perCommit), "device-bytes/commit")
		})
	}
}
