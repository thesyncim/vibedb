package durable

import (
	"errors"
	"fmt"
	"math"
	"os"
)

const (
	// repackBulkArenaDefaultCeiling caps the whole-store in-RAM bulk-build
	// arena used by Repack. Stores exceeding this ceiling (or half of
	// options.ResidentBytes when smaller) bypass the in-RAM bulk arena and
	// stream cleanly through the bounded 4 MiB WriteBatch path so multi-GB
	// repacks never OOM the node.
	repackBulkArenaDefaultCeiling int64 = 16 << 20
	// repackBulkRecordBytes is the conservative per-record slice-header
	// footprint of PrimaryBulkBytesRecord on 64-bit hosts.
	repackBulkRecordBytes int64 = 48
)

// repackBulkArenaMaxBytes is a package-private test seam overriding the default
// 16 MiB bulk-arena cap.
var repackBulkArenaMaxBytes int64 = repackBulkArenaDefaultCeiling

var errRepackUseStreaming = errors.New("vibedb: repack streaming fallback")

func repackBulkArenaCeiling(options Options) int64 {
	ceiling := repackBulkArenaMaxBytes
	if ceiling <= 0 {
		ceiling = repackBulkArenaDefaultCeiling
	}
	if options.ResidentBytes > 0 {
		halfResident := options.ResidentBytes / 2
		if halfResident < ceiling {
			ceiling = halfResident
		}
	}
	if ceiling < 0 {
		return 0
	}
	return ceiling
}

// Offline repack (vacuum-into) is the second half of the allocator/locality
// answer. Tablet-affine placement bounds how far steady-state churn scatters a
// live store; repack is the explicit, offline reset that restores a store to the
// compact geometry a monotonic batched load produces and no reclaimable free
// space — after a run of churn has spent it.
//
// It is deliberately not incremental. Reading a quiescent store in order and
// rewriting bounded batches through the ordinary mutation engine reuses the
// exact schema/index/overflow/opaque semantics exercised by serving writes.

// RepackReport summarises one offline repack.
type RepackReport struct {
	Documents         int
	SourceFileEnd     int64
	OutputFileEnd     int64
	OutputDeviceBytes uint64
}

// Repack rewrites a quiescent store into a freshly clustered one. It opens src
// through the ordinary read path, streams every live (key, value) in bytewise
// lexical order via the snapshot scan, and writes them to out through bounded
// native byte batches. The result holds no source-store reclaimable space and
// preserves every configured storage capability.
//
// src must be a quiescent, cleanly closed store: Repack opens it and takes a
// snapshot, so a concurrent writer would race the scan. out must be empty.
func Repack(src, out *os.File, options Options) (RepackReport, error) {
	var report RepackReport
	if src == nil || out == nil {
		return report, fmt.Errorf(
			"vibedb: repack requires non-nil source and output files",
		)
	}
	source, err := Open(src, options)
	if err != nil {
		return report, err
	}
	defer source.Close()
	if state := source.state.Load(); state != nil {
		report.SourceFileEnd = int64(state.fileEnd)
	}

	snapshot, err := source.Snapshot()
	if err != nil {
		return report, err
	}
	defer snapshot.Close()
	normalized, err := options.normalized()
	if err != nil {
		return report, err
	}

	// Inline JSON stores within the bounded bulk-arena memory ceiling retain
	// the pristine bulk-build geometry. Determine overflow eligibility and
	// exact totalArenaBytes in a read-only pass (stopping immediately if any
	// value overflows or the ceiling is crossed), then pre-allocate the arena
	// once with zero intermediate backing growth. Larger stores, schema stores,
	// and opaque stores stream cleanly through the bounded 4 MiB WriteBatch
	// path below so multi-GB repacks never OOM the node.
	bulkEligible := options.Table.Schema == nil && !normalized.OpaqueValues &&
		len(normalized.ColumnarCols) == 0
	bulkDocuments := 0
	var totalArenaBytes int64
	bulkCeiling := repackBulkArenaCeiling(options)
	if bulkEligible {
		scanErr := snapshot.RangeRaw(func(key, value []byte) error {
			bulkDocuments++
			if len(value) > normalized.InlineValueBytes {
				bulkEligible = false
				return errRepackUseStreaming
			}
			keyLen := int64(len(key))
			valLen := int64(len(value))
			if keyLen > bulkCeiling-totalArenaBytes ||
				valLen > bulkCeiling-totalArenaBytes-keyLen {
				bulkEligible = false
				return errRepackUseStreaming
			}
			totalArenaBytes += keyLen + valLen
			if int64(bulkDocuments) > (bulkCeiling-totalArenaBytes)/repackBulkRecordBytes ||
				totalArenaBytes > int64(math.MaxInt) {
				bulkEligible = false
				return errRepackUseStreaming
			}
			return nil
		})
		if scanErr != nil && !errors.Is(scanErr, errRepackUseStreaming) {
			return report, scanErr
		}
	}
	if bulkEligible {
		if bulkDocuments == 0 {
			empty, createErr := Create(out, options)
			if createErr != nil {
				return report, createErr
			}
			if state := empty.state.Load(); state != nil {
				report.OutputFileEnd = int64(state.fileEnd)
			}
			return report, empty.Close()
		}
		records := make([]PrimaryBulkBytesRecord, 0, bulkDocuments)
		arena := make([]byte, 0, int(totalArenaBytes))
		if err := snapshot.RangeRaw(func(key, value []byte) error {
			keyAt := len(arena)
			arena = append(arena, key...)
			keyCopy := arena[keyAt:len(arena):len(arena)]
			valueAt := len(arena)
			arena = append(arena, value...)
			valueCopy := arena[valueAt:len(arena):len(arena)]
			records = append(records, PrimaryBulkBytesRecord{
				Key: keyCopy, Value: valueCopy,
			})
			return nil
		}); err != nil {
			return report, err
		}
		fileEnd, err := CreateFromByteRecords(records, out, options)
		if err != nil {
			return report, err
		}
		report.Documents = len(records)
		report.OutputFileEnd = fileEnd
		return report, nil
	}

	buildOptions := options
	buildOptions.Durability = DurabilityBufferedVisible
	normalized, err = buildOptions.normalized()
	if err != nil {
		return report, err
	}
	target, err := Create(out, buildOptions)
	if err != nil {
		return report, err
	}
	targetOpen := true
	defer func() {
		if targetOpen {
			_ = target.CloseDiscard()
		}
	}()

	// Keep both record count and retained bytes bounded. Offsets point into one
	// arena, avoiding a string conversion and one heap object per key/value.
	repackBatchRecords := min(256, normalized.MaxBatchDocuments)
	const repackBatchBytes = 4 << 20
	type record struct{ keyAt, keyEnd, valueAt, valueEnd int }
	records := make([]record, 0, repackBatchRecords)
	arena := make([]byte, 0, min(
		repackBatchBytes, normalized.MaxDocumentBytes+normalized.MaxKeyBytes,
	))
	flush := func() error {
		if len(records) == 0 {
			return nil
		}
		if err := target.updatePrimaryBatchPrivate(func(batch *WriteBatch) error {
			for _, row := range records {
				if err := batch.Put(
					arena[row.keyAt:row.keyEnd],
					arena[row.valueAt:row.valueEnd],
				); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		records = records[:0]
		arena = arena[:0]
		return nil
	}
	if err := snapshot.RangeRaw(func(key, value []byte) error {
		if len(records) != 0 && (len(records) == cap(records) ||
			len(arena)+len(key)+len(value) > repackBatchBytes) {
			if err := flush(); err != nil {
				return err
			}
		}
		keyAt := len(arena)
		arena = append(arena, key...)
		keyEnd := len(arena)
		valueAt := len(arena)
		arena = append(arena, value...)
		records = append(records, record{
			keyAt: keyAt, keyEnd: keyEnd,
			valueAt: valueAt, valueEnd: len(arena),
		})
		report.Documents++
		return nil
	}); err != nil {
		return report, err
	}
	if err := flush(); err != nil {
		return report, err
	}
	if err := target.Flush(); err != nil {
		return report, err
	}
	report.OutputDeviceBytes = target.Stats().DeviceBytes
	if state := target.state.Load(); state != nil {
		report.OutputFileEnd = int64(state.fileEnd)
	}
	if err := target.Close(); err != nil {
		return report, err
	}
	targetOpen = false
	return report, nil
}
