package pitr

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// RecoveryTargetKind selects how a PITR recovery stops.
type RecoveryTargetKind uint8

const (
	TargetKindLatest RecoveryTargetKind = iota
	TargetKindLSN
	TargetKindTime
)

// RecoveryTarget specifies the desired point-in-time recovery target.
type RecoveryTarget struct {
	Kind              RecoveryTargetKind
	LSN               uint64
	TimestampUnixNano int64
}

// TargetLatest recovers to the latest available LSN in the archive.
func TargetLatest() RecoveryTarget {
	return RecoveryTarget{Kind: TargetKindLatest}
}

// TargetLSN recovers up to and including the exact specified LSN.
func TargetLSN(lsn uint64) RecoveryTarget {
	return RecoveryTarget{Kind: TargetKindLSN, LSN: lsn}
}

// TargetTime recovers up to and including records with TimestampUnixNano <= tsUnixNano.
func TargetTime(tsUnixNano int64) RecoveryTarget {
	return RecoveryTarget{Kind: TargetKindTime, TimestampUnixNano: tsUnixNano}
}

// BaseArtifactHandler receives each verified base-backup artifact during recovery.
type BaseArtifactHandler func(artifact BackupArtifact, data []byte) error

// WALRecordHandler receives each verified WAL record during recovery.
// Key and Value slices are valid only for the duration of the callback.
type WALRecordHandler func(rec WALRecord) error

// RecoveryResult summarizes a completed PITR recovery. RecoveredTimestampUnixNano
// is the archive timestamp of the last replayed record (or of the base backup
// when no record was replayed).
type RecoveryResult struct {
	BackupID                   string
	BaseLSN                    uint64
	RecoveredLSN               uint64
	RecoveredTimestampUnixNano int64
	SegmentsReplayed           int
	RecordsReplayed            int64
}

func formatRecoveryTime(ns int64) string {
	return time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
}

// Replayer performs cryptographically verified point-in-time recovery from an ObjectStore.
type Replayer struct {
	store ObjectStore
}

// NewReplayer creates a new Replayer backed by store.
func NewReplayer(store ObjectStore) *Replayer {
	return &Replayer{store: store}
}

// Recover selects the latest base backup at or before target, verifies every artifact's
// SHA-256 digest, verifies the WAL segment SHA-256 chain and LSN continuity fail-closed,
// and replays strictly records with LSN > baseLSN up to target.
func (r *Replayer) Recover(
	ctx context.Context,
	target RecoveryTarget,
	baseHandler BaseArtifactHandler,
	recordHandler WALRecordHandler,
) (RecoveryResult, error) {
	if err := ctx.Err(); err != nil {
		return RecoveryResult{}, err
	}
	if target.Kind != TargetKindLatest && target.Kind != TargetKindLSN && target.Kind != TargetKindTime {
		return RecoveryResult{}, ErrInvalidTarget
	}

	manifests, err := loadAllManifests(ctx, r.store)
	if err != nil {
		return RecoveryResult{}, err
	}
	if len(manifests) == 0 {
		return RecoveryResult{}, fmt.Errorf("%w: no base backups in archive", ErrTargetOutOfRange)
	}

	selected := selectBaseBackup(manifests, target)
	if selected == nil {
		return RecoveryResult{}, fmt.Errorf("%w: target is earlier than oldest base backup", ErrTargetOutOfRange)
	}

	var walObjs []ObjectInfo
	if !(target.Kind == TargetKindLSN && target.LSN == selected.manifest.BaseLSN) {
		walObjs, err = r.store.List(ctx, prefixWAL)
		if err != nil {
			return RecoveryResult{}, fmt.Errorf("pitr: list wal segments: %w", err)
		}
		if target.Kind == TargetKindLSN && target.LSN > selected.manifest.BaseLSN {
			if len(walObjs) == 0 {
				return RecoveryResult{}, fmt.Errorf("%w: target LSN %d exceeds archive LSN %d", ErrTargetOutOfRange, target.LSN, selected.manifest.BaseLSN)
			}
			lastKey := walObjs[len(walObjs)-1].Key
			_, lastLSN, _, keyOK := parseWALSegmentObjectKey(lastKey)
			if !keyOK {
				lastHdr, err := readSegmentHeaderFromStore(ctx, r.store, lastKey)
				if err != nil {
					return RecoveryResult{}, err
				}
				lastLSN = lastHdr.LastLSN
			}
			if lastLSN < target.LSN {
				return RecoveryResult{}, fmt.Errorf("%w: target LSN %d exceeds archive LSN %d", ErrTargetOutOfRange, target.LSN, lastLSN)
			}
		}
		if target.Kind == TargetKindTime {
			latest := selected.manifest.TimestampUnixNano
			if len(walObjs) > 0 {
				lastHdr, err := readSegmentHeaderFromStore(ctx, r.store, walObjs[len(walObjs)-1].Key)
				if err != nil {
					return RecoveryResult{}, err
				}
				latest = max(latest, lastHdr.MaxTimestamp)
			}
			if target.TimestampUnixNano > latest {
				return RecoveryResult{}, fmt.Errorf("%w: target time %s is after the latest archived record; the latest recoverable time is %s",
					ErrTargetOutOfRange, formatRecoveryTime(target.TimestampUnixNano), formatRecoveryTime(latest))
			}
		}
	}

	// Verify and replay base backup artifacts fail-closed.
	for _, art := range selected.manifest.Artifacts {
		if err := ctx.Err(); err != nil {
			return RecoveryResult{}, err
		}
		bKey := blobObjectKey(art.SHA256)
		data, err := r.store.Get(ctx, bKey)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return RecoveryResult{}, fmt.Errorf("%w: missing backup artifact blob %q for %q", ErrCorrupted, art.SHA256, art.Path)
			}
			return RecoveryResult{}, fmt.Errorf("pitr: read backup artifact blob %q: %w", bKey, err)
		}
		if int64(len(data)) != art.SizeBytes {
			return RecoveryResult{}, fmt.Errorf("%w: artifact %q size mismatch: manifest=%d actual=%d", ErrCorrupted, art.Path, art.SizeBytes, len(data))
		}
		actualSHA := sha256Hex(data)
		if actualSHA != art.SHA256 {
			return RecoveryResult{}, fmt.Errorf("%w: artifact %q sha256 mismatch: manifest=%s actual=%s", ErrCorrupted, art.Path, art.SHA256, actualSHA)
		}
		if baseHandler != nil {
			if err := baseHandler(art, data); err != nil {
				return RecoveryResult{}, err
			}
		}
	}

	res := RecoveryResult{
		BackupID:                   selected.manifest.BackupID,
		BaseLSN:                    selected.manifest.BaseLSN,
		RecoveredLSN:               selected.manifest.BaseLSN,
		RecoveredTimestampUnixNano: selected.manifest.TimestampUnixNano,
	}
	tracker := newContinuityTracker()
	var lastTimestamp int64

	// If recovering to exact BaseLSN, no WAL replay beyond BaseLSN is needed.
	if target.Kind == TargetKindLSN && target.LSN == selected.manifest.BaseLSN {
		return res, nil
	}

	if len(walObjs) == 0 {
		return res, nil
	}

	decoder := getPooledDecoder()
	defer putPooledDecoder(decoder)
	var prevHdr SegmentHeader
	var prevSHA [32]byte
	hasPrev := false
	bridgedBase := false
	stopped := false

	for _, obj := range walObjs {
		if err := ctx.Err(); err != nil {
			return RecoveryResult{}, err
		}

		// Parse (FirstLSN, LastLSN, SegmentID) from object key to skip segments
		// entirely at or before BaseLSN without downloading or hashing them.
		keyFirst, keyLast, keySegID, keyOK := parseWALSegmentObjectKey(obj.Key)
		if keyOK && keyLast <= selected.manifest.BaseLSN {
			continue
		}

		raw, err := r.store.Get(ctx, obj.Key)
		if err != nil {
			return RecoveryResult{}, fmt.Errorf("pitr: read wal segment %q: %w", obj.Key, err)
		}

		// Verify header and SHA-256 exactly ONCE per segment.
		hdr, sum, err := decoder.DecodeHeader(raw)
		if err != nil {
			return RecoveryResult{}, fmt.Errorf("pitr: segment %q: %w", obj.Key, err)
		}
		if keyOK && (hdr.FirstLSN != keyFirst || hdr.LastLSN != keyLast || hdr.SegmentID != keySegID) {
			return RecoveryResult{}, fmt.Errorf("%w: segment %q key metadata (%d,%d,%d) != header (%d,%d,%d)",
				ErrCorrupted, obj.Key, keyFirst, keyLast, keySegID, hdr.FirstLSN, hdr.LastLSN, hdr.SegmentID)
		}
		if hasPrev {
			if hdr.FirstLSN != prevHdr.LastLSN+1 {
				return RecoveryResult{}, fmt.Errorf("%w: segment %q FirstLSN=%d != prev LastLSN+1=%d", ErrLSNGap, obj.Key, hdr.FirstLSN, prevHdr.LastLSN+1)
			}
			if hdr.PrevSegmentSHA256 != prevSHA {
				return RecoveryResult{}, fmt.Errorf("%w: segment %q PrevSegmentSHA256 mismatch", ErrChainBroken, obj.Key)
			}
		}
		prevHdr = hdr
		prevSHA = sum
		hasPrev = true

		// Skip segments entirely at or before BaseLSN (fallback when key did not parse).
		if hdr.LastLSN <= selected.manifest.BaseLSN {
			continue
		}

		// Ensure there is no gap between BaseLSN and the first segment containing LSN > BaseLSN.
		if !bridgedBase {
			if hdr.FirstLSN > selected.manifest.BaseLSN+1 {
				return RecoveryResult{}, fmt.Errorf("%w: missing LSNs between base backup LSN %d and segment %q FirstLSN %d", ErrLSNGap, selected.manifest.BaseLSN, obj.Key, hdr.FirstLSN)
			}
			bridgedBase = true
		}

		segmentContributed := false
		err = decoder.decodePayload(raw, hdr, func(rec WALRecord) error {
			if rec.LSN <= selected.manifest.BaseLSN {
				return nil
			}
			if stopped {
				// Keep letting decodePayload validate remaining records in this segment fail-closed.
				return nil
			}
			switch target.Kind {
			case TargetKindLSN:
				if rec.LSN > target.LSN {
					stopped = true
					return nil
				}
			case TargetKindTime:
				if rec.TimestampUnixNano > target.TimestampUnixNano {
					stopped = true
					return nil
				}
			}
			gap, gapErr := tracker.observe(rec)
			if gapErr != nil {
				return gapErr
			}
			if gap != nil {
				return gapError(gap, selected.manifest.BaseLSN)
			}
			lastTimestamp = rec.TimestampUnixNano
			if recordHandler != nil {
				if err := recordHandler(rec); err != nil {
					return err
				}
			}
			res.RecoveredLSN = rec.LSN
			res.RecoveredTimestampUnixNano = lastTimestamp
			res.RecordsReplayed++
			segmentContributed = true
			return nil
		})
		if err != nil {
			return RecoveryResult{}, err
		}
		if segmentContributed {
			res.SegmentsReplayed++
		}
		if stopped || (target.Kind == TargetKindLSN && res.RecoveredLSN == target.LSN) {
			break
		}
	}

	if target.Kind == TargetKindLSN && res.RecoveredLSN < target.LSN {
		return RecoveryResult{}, fmt.Errorf("%w: target LSN %d exceeds archive LSN %d", ErrTargetOutOfRange, target.LSN, res.RecoveredLSN)
	}

	return res, nil
}
