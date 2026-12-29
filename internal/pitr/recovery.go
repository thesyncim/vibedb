package pitr

import (
	"context"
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
			lastLSN, err := readSegmentLastLSN(ctx, r.store, walObjs[len(walObjs)-1].Key)
			if err != nil {
				return RecoveryResult{}, err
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
	if _, _, err := verifyBaseArtifacts(ctx, r.store, selected.manifest.Artifacts, nil, baseHandler); err != nil {
		return RecoveryResult{}, err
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
	var chain walChainValidator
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
		if err := chain.verifyKeyAndHeader(obj.Key, hdr, keyFirst, keyLast, keySegID, keyOK, false, false, 0); err != nil {
			return RecoveryResult{}, err
		}
		chain.advance(hdr, sum)

		// Skip segments entirely at or before BaseLSN (fallback when key did not parse).
		if hdr.LastLSN <= selected.manifest.BaseLSN {
			continue
		}

		// Ensure there is no gap between BaseLSN and the first segment containing LSN > BaseLSN.
		if err := chain.checkBaseBridge(obj.Key, hdr.FirstLSN, selected.manifest.BaseLSN); err != nil {
			return RecoveryResult{}, err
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
