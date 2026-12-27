package pitr

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	pb "go.etcd.io/raft/v3/raftpb"
)

// ArchivedEntry is one verified Raft log entry decoded from a VPIT archive.
type ArchivedEntry struct {
	Group             string
	Index             uint64
	LSN               uint64
	TimestampUnixNano int64
	Data              []byte
}

// RestoreSink receives verified archived Raft log entries in strict contiguous
// Raft index order during PITR replay.
type RestoreSink interface {
	ApplyArchivedEntry(ctx context.Context, entry ArchivedEntry) error
}

// RestoreSinkFunc adapts a function to RestoreSink.
type RestoreSinkFunc func(ctx context.Context, entry ArchivedEntry) error

func (fn RestoreSinkFunc) ApplyArchivedEntry(ctx context.Context, entry ArchivedEntry) error {
	return fn(ctx, entry)
}

// MachineRestoreSink replays verified archived Raft log entries directly into
// a target *replicatedstate.Machine.
type MachineRestoreSink struct {
	Machine *replicatedstate.Machine
	// Term overrides the Raft term passed in ApplyMeta (defaults to 1).
	Term uint64
	// SkippedCount counts entries already covered by the machine's base applied
	// index that were skipped idempotently.
	SkippedCount uint64
}

// ApplyArchivedEntry applies one verified archived Raft entry to Machine.
// Entries already covered by Machine.Applied() are skipped idempotently;
// a gap above Applied+1 fails closed with ErrArchiveGap.
func (s *MachineRestoreSink) ApplyArchivedEntry(ctx context.Context, entry ArchivedEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s == nil || s.Machine == nil {
		return fmt.Errorf("%w: nil target machine", ErrInvalidTarget)
	}
	pub := s.Machine.Published()
	if entry.Index <= pub.Applied {
		s.SkippedCount++
		return nil
	}
	if entry.Index != pub.Applied+1 {
		return fmt.Errorf("%w: group %q entry index %d skips beyond machine applied index %d",
			ErrArchiveGap, entry.Group, entry.Index, pub.Applied)
	}
	term := s.Term
	if term == 0 {
		term = 1
	}
	payload := entry.Data
	var stamp raftmodel.EntryStamp
	if _, rawErr := replication.OpenCommand(entry.Data); rawErr != nil {
		if decodedStamp, decodedPayload, err := raftmodel.SplitEntryData(entry.Data); err == nil {
			if _, decErr := replication.OpenCommand(decodedPayload); decErr == nil {
				stamp = decodedStamp
				payload = decodedPayload
			}
		}
	}
	if stamp == (raftmodel.EntryStamp{}) && entry.TimestampUnixNano > 0 {
		wall := entry.TimestampUnixNano
		logical := int32(0)
		if !pub.CommitClock.IsEmpty() {
			if wall < pub.CommitClock.WallTime {
				wall = pub.CommitClock.WallTime
				logical = pub.CommitClock.Logical + 1
			} else if wall == pub.CommitClock.WallTime {
				logical = pub.CommitClock.Logical + 1
			}
		}
		stamp = raftmodel.EntryStamp{
			Wall:    wall,
			Logical: logical,
			Form:    raftmodel.EntryStampAbsolute,
		}
	}
	meta := raftmodel.ApplyMeta{
		Index: entry.Index,
		Term:  term,
		Type:  pb.EntryNormal,
		Stamp: stamp,
	}
	_, err := s.Machine.ApplyNormal(meta, payload)
	return err
}

// ReplayOptions controls PITR archive continuity validation, filtering, and
// replay bounds.
type ReplayOptions struct {
	// Group selects which Raft group to replay. Required when the archive
	// contains more than one group; if empty and the archive holds a single
	// group, that group is selected automatically.
	Group string
	// UntilIndex stops replay after entries with Raft index <= UntilIndex.
	// Zero means no upper Raft index bound.
	UntilIndex uint64
	// UntilTimeUnixNano stops replay after entries with
	// TimestampUnixNano <= UntilTimeUnixNano. Zero means no upper time bound.
	UntilTimeUnixNano int64
	// BaseHandler optionally receives verified base-backup artifacts before
	// WAL replay begins.
	BaseHandler BaseArtifactHandler
}

// ReplayResult reports exact progress and bounds for a completed archive replay.
type ReplayResult struct {
	Group                   string `json:"group"`
	BackupID                string `json:"backup_id,omitempty"`
	BaseLSN                 uint64 `json:"base_lsn,omitempty"`
	AppliedCount            uint64 `json:"applied_count"`
	SkippedCount            uint64 `json:"skipped_count,omitempty"`
	FirstIndex              uint64 `json:"first_index"`
	FinalIndex              uint64 `json:"final_index"`
	FinalLSN                uint64 `json:"final_lsn"`
	FinalTimestampUnixNano  int64  `json:"final_timestamp_unix_nano"`
	SegmentsScanned         int    `json:"segments_scanned"`
	StoppedBeforeGap        bool   `json:"stopped_before_gap,omitempty"`
	TargetIndex             uint64 `json:"target_index,omitempty"`
	TargetTimestampUnixNano int64  `json:"target_timestamp_unix_nano,omitempty"`
}

// ReplayArchive cryptographically verifies the archive's base backup (if any)
// and VPIT WAL segment chain, checks per-group Raft log continuity (rejecting
// unbridged gaps unless explicitly bounded before the gap via UntilIndex or
// UntilTimeUnixNano), filters committed entries for opts.Group up to the target
// index/timestamp, and replays them in order into sink.
func ReplayArchive(
	ctx context.Context,
	store ObjectStore,
	opts ReplayOptions,
	sink RestoreSink,
) (ReplayResult, error) {
	return replayArchive(ctx, store, opts, sink, false)
}

func replayArchive(
	ctx context.Context,
	store ObjectStore,
	opts ReplayOptions,
	sink RestoreSink,
	singlePass bool,
) (ReplayResult, error) {
	if err := ctx.Err(); err != nil {
		return ReplayResult{}, err
	}
	if store == nil {
		return ReplayResult{}, fmt.Errorf("%w: nil object store", ErrCorrupted)
	}
	if sink == nil {
		return ReplayResult{}, fmt.Errorf("%w: nil restore sink", ErrInvalidTarget)
	}
	if opts.UntilTimeUnixNano < 0 {
		return ReplayResult{}, fmt.Errorf("%w: negative target timestamp %d", ErrInvalidTarget, opts.UntilTimeUnixNano)
	}

	manifests, err := loadAllManifests(ctx, store)
	if err != nil {
		return ReplayResult{}, err
	}
	walObjs, err := store.List(ctx, prefixWAL)
	if err != nil {
		return ReplayResult{}, fmt.Errorf("pitr: list wal segments: %w", err)
	}
	if len(manifests) == 0 && len(walObjs) == 0 {
		return ReplayResult{}, fmt.Errorf("%w: archive is empty", ErrTargetOutOfRange)
	}

	res := ReplayResult{
		Group:                   strings.TrimSpace(opts.Group),
		TargetIndex:             opts.UntilIndex,
		TargetTimestampUnixNano: opts.UntilTimeUnixNano,
	}

	// Select and verify base backup if present.
	var selected *loadedManifest
	if len(manifests) > 0 {
		switch {
		case opts.UntilTimeUnixNano > 0:
			selected = selectBaseBackup(manifests, TargetTime(opts.UntilTimeUnixNano))
			if selected == nil {
				return ReplayResult{}, fmt.Errorf("%w: target time %s is earlier than oldest base backup",
					ErrTargetOutOfRange, formatRecoveryTime(opts.UntilTimeUnixNano))
			}
		case opts.UntilIndex > 0:
			// Base backups track archive LSN, not per-group Raft index; pick
			// the earliest backup so we do not skip entries before UntilIndex.
			selected = &manifests[0]
		default:
			selected = &manifests[len(manifests)-1]
		}
		for _, art := range selected.manifest.Artifacts {
			if err := ctx.Err(); err != nil {
				return ReplayResult{}, err
			}
			bKey := blobObjectKey(art.SHA256)
			data, getErr := store.Get(ctx, bKey)
			if getErr != nil {
				if errors.Is(getErr, ErrNotFound) {
					return ReplayResult{}, fmt.Errorf("%w: missing backup artifact blob %q for %q", ErrCorrupted, art.SHA256, art.Path)
				}
				return ReplayResult{}, fmt.Errorf("pitr: read backup artifact blob %q: %w", bKey, getErr)
			}
			if int64(len(data)) != art.SizeBytes {
				return ReplayResult{}, fmt.Errorf("%w: artifact %q size mismatch: manifest=%d actual=%d", ErrCorrupted, art.Path, art.SizeBytes, len(data))
			}
			if actualSHA := sha256Hex(data); actualSHA != art.SHA256 {
				return ReplayResult{}, fmt.Errorf("%w: artifact %q sha256 mismatch: manifest=%s actual=%s", ErrCorrupted, art.Path, art.SHA256, actualSHA)
			}
			if opts.BaseHandler != nil {
				if err := opts.BaseHandler(art, data); err != nil {
					return ReplayResult{}, err
				}
			}
		}
		res.BackupID = selected.manifest.BackupID
		res.BaseLSN = selected.manifest.BaseLSN
		res.FinalLSN = selected.manifest.BaseLSN
		res.FinalTimestampUnixNano = selected.manifest.TimestampUnixNano
	}

	decoder := getPooledDecoder()
	defer putPooledDecoder(decoder)

	// Pass 1: verify every relevant WAL segment's SHA-256 chain, LSN continuity,
	// group identity, and per-group Raft index continuity fail-closed BEFORE
	// applying any entries to sink so a corrupt or gapped archive never
	// partially mutates the restore target. Only segment keys and the terminal
	// stop LSN are retained (bounded memory — entry payloads are never buffered
	// across the whole archive).
	selectedGroup := strings.TrimSpace(opts.Group)
	selectedGroupBytes := []byte(selectedGroup)
	var discoveredGroups bytemap.Set
	tracker := newContinuityTracker()
	type validatedSegment struct {
		key        string
		sha256     [32]byte
		entryCount uint64
		maxLSN     uint64
	}
	var (
		prevHdr           SegmentHeader
		prevSHA           [32]byte
		hasPrev           bool
		bridgedBase       bool
		stopped           bool
		validatedSegments []validatedSegment
		plannedCount      uint64
		lastPlannedIndex  uint64
		baseLSN           uint64
	)
	if selected != nil {
		baseLSN = selected.manifest.BaseLSN
	}

	for _, obj := range walObjs {
		if err := ctx.Err(); err != nil {
			return ReplayResult{}, err
		}
		keyFirst, keyLast, keySegID, keyOK := parseWALSegmentObjectKey(obj.Key)
		if selected != nil && keyOK && keyLast <= baseLSN {
			continue
		}

		raw, getErr := store.Get(ctx, obj.Key)
		if getErr != nil {
			return ReplayResult{}, fmt.Errorf("pitr: read wal segment %q: %w", obj.Key, getErr)
		}
		hdr, sum, decErr := decoder.DecodeHeader(raw)
		if decErr != nil {
			return ReplayResult{}, fmt.Errorf("pitr: segment %q: %w", obj.Key, decErr)
		}
		if keyOK && (hdr.FirstLSN != keyFirst || hdr.LastLSN != keyLast || hdr.SegmentID != keySegID) {
			return ReplayResult{}, fmt.Errorf("%w: segment %q key metadata (%d,%d,%d) != header (%d,%d,%d)",
				ErrCorrupted, obj.Key, keyFirst, keyLast, keySegID, hdr.FirstLSN, hdr.LastLSN, hdr.SegmentID)
		}
		if hasPrev {
			if hdr.FirstLSN != prevHdr.LastLSN+1 {
				return ReplayResult{}, fmt.Errorf("%w: segment %q FirstLSN=%d != prev LastLSN+1=%d",
					ErrLSNGap, obj.Key, hdr.FirstLSN, prevHdr.LastLSN+1)
			}
			if hdr.PrevSegmentSHA256 != prevSHA {
				return ReplayResult{}, fmt.Errorf("%w: segment %q PrevSegmentSHA256 mismatch", ErrChainBroken, obj.Key)
			}
		} else if hdr.FirstLSN > 1 {
			if selected == nil || baseLSN < hdr.FirstLSN-1 {
				return ReplayResult{}, fmt.Errorf("%w: first segment %q starts at LSN %d with no covering base backup",
					ErrLSNGap, obj.Key, hdr.FirstLSN)
			}
		} else {
			var zeroSHA [32]byte
			if hdr.PrevSegmentSHA256 != zeroSHA {
				return ReplayResult{}, fmt.Errorf("%w: genesis segment %q must have zero PrevSegmentSHA256",
					ErrChainBroken, obj.Key)
			}
		}
		prevHdr = hdr
		prevSHA = sum
		hasPrev = true

		if selected != nil && hdr.LastLSN <= baseLSN {
			continue
		}
		if selected != nil && !bridgedBase {
			if hdr.FirstLSN > baseLSN+1 {
				return ReplayResult{}, fmt.Errorf("%w: missing LSNs between base backup LSN %d and segment %q FirstLSN %d",
					ErrLSNGap, baseLSN, obj.Key, hdr.FirstLSN)
			}
			bridgedBase = true
		}

		res.SegmentsScanned++
		var (
			segEntryCount uint64
			segMaxLSN     uint64
		)
		err = decoder.decodePayload(raw, hdr, func(rec WALRecord) error {
			if selected != nil && rec.LSN <= baseLSN {
				return nil
			}
			if rec.Kind == RecordGap {
				gapGroup, fromIdx, _, gapDecErr := decodeGapRecordBytes(rec)
				if gapDecErr != nil {
					return gapDecErr
				}
				discoveredGroups.Add(gapGroup)
				if len(selectedGroupBytes) != 0 && !bytes.Equal(gapGroup, selectedGroupBytes) {
					return nil
				}
				if stopped {
					res.StoppedBeforeGap = true
					return nil
				}
				// Check if the caller's explicit bound stopped strictly BEFORE this gap.
				if opts.UntilIndex > 0 && opts.UntilIndex < fromIdx {
					stopped = true
					res.StoppedBeforeGap = true
					return nil
				}
				if opts.UntilTimeUnixNano > 0 && rec.TimestampUnixNano > opts.UntilTimeUnixNano {
					stopped = true
					res.StoppedBeforeGap = true
					return nil
				}
				gap, obsErr := tracker.observe(rec)
				if obsErr != nil {
					return obsErr
				}
				if gap != nil {
					return gapError(gap, baseLSN)
				}
				return nil
			}
			if rec.Kind != RecordPut {
				return nil
			}
			group, index, ok := parseEntryKeyBytes(rec.Key)
			if !ok {
				return nil
			}
			discoveredGroups.Add(group)
			if len(selectedGroupBytes) == 0 {
				selectedGroup = string(group)
				selectedGroupBytes = []byte(selectedGroup)
			} else if !bytes.Equal(group, selectedGroupBytes) {
				if strings.TrimSpace(opts.Group) == "" {
					return fmt.Errorf("%w: archive contains multiple groups (%q, %q); specify --group-id",
						ErrInvalidTarget, selectedGroup, string(group))
				}
				return nil
			}
			if stopped {
				return nil
			}
			// Check upper bounds BEFORE checking continuity with this post-bound entry,
			// so a gap strictly after UntilIndex / UntilTimeUnixNano does not reject
			// a target that was explicitly bounded before the gap.
			if opts.UntilIndex > 0 && index > opts.UntilIndex {
				// If there was a gap between the previous entry and opts.UntilIndex,
				// that gap lies BEFORE or AT our bound and MUST be rejected!
				if lastIdx, has := tracker.lastIndex(group); has && lastIdx < opts.UntilIndex {
					return gapError(&ArchiveGap{
						Group:             selectedGroup,
						FromIndex:         lastIdx + 1,
						ToIndex:           index - 1,
						LSN:               rec.LSN,
						TimestampUnixNano: rec.TimestampUnixNano,
					}, baseLSN)
				}
				stopped = true
				if lastIdx, has := tracker.lastIndex(group); has && index > lastIdx+1 {
					res.StoppedBeforeGap = true
				}
				return nil
			}
			if opts.UntilTimeUnixNano > 0 && rec.TimestampUnixNano > opts.UntilTimeUnixNano {
				stopped = true
				if lastIdx, has := tracker.lastIndex(group); has && index > lastIdx+1 {
					res.StoppedBeforeGap = true
				}
				return nil
			}
			gap, obsErr := tracker.observe(rec)
			if obsErr != nil {
				return obsErr
			}
			if gap != nil {
				return gapError(gap, baseLSN)
			}
			plannedCount++
			lastPlannedIndex = index
			segEntryCount++
			segMaxLSN = rec.LSN
			if singlePass {
				if err := ctx.Err(); err != nil {
					return err
				}
				entry := ArchivedEntry{
					Group:             selectedGroup,
					Index:             index,
					LSN:               rec.LSN,
					TimestampUnixNano: rec.TimestampUnixNano,
					Data:              rec.Value,
				}
				if applyErr := sink.ApplyArchivedEntry(ctx, entry); applyErr != nil {
					return fmt.Errorf("pitr: replay group %q index %d (lsn %d): %w",
						entry.Group, entry.Index, entry.LSN, applyErr)
				}
				if res.FirstIndex == 0 {
					res.FirstIndex = entry.Index
				}
				res.FinalIndex = entry.Index
				res.FinalLSN = entry.LSN
				res.FinalTimestampUnixNano = entry.TimestampUnixNano
				res.AppliedCount++
			}
			return nil
		})
		if err != nil {
			return ReplayResult{}, err
		}
		if !singlePass && segEntryCount > 0 {
			validatedSegments = append(validatedSegments, validatedSegment{
				key:        obj.Key,
				sha256:     sum,
				entryCount: segEntryCount,
				maxLSN:     segMaxLSN,
			})
		}
		if stopped {
			break
		}
	}

	if selectedGroup == "" {
		if strings.TrimSpace(opts.Group) != "" {
			return ReplayResult{}, fmt.Errorf("%w: group %q not found in archive", ErrTargetOutOfRange, opts.Group)
		}
		if selected == nil {
			return ReplayResult{}, fmt.Errorf("%w: no archived Raft entries found", ErrTargetOutOfRange)
		}
	}
	res.Group = selectedGroup

	if strings.TrimSpace(opts.Group) != "" {
		if !discoveredGroups.Has(selectedGroupBytes) && len(walObjs) > 0 {
			return ReplayResult{}, fmt.Errorf("%w: group %q not found in archive", ErrTargetOutOfRange, selectedGroup)
		}
	}
	if opts.UntilIndex > 0 {
		if plannedCount == 0 || lastPlannedIndex < opts.UntilIndex {
			return ReplayResult{}, fmt.Errorf("%w: target index %d exceeds highest continuous archived index %d for group %q",
				ErrTargetOutOfRange, opts.UntilIndex, lastPlannedIndex, selectedGroup)
		}
	}
	if opts.UntilTimeUnixNano > 0 && plannedCount == 0 && selected == nil {
		return ReplayResult{}, fmt.Errorf("%w: no archived entries at or before %s for group %q",
			ErrTargetOutOfRange, formatRecoveryTime(opts.UntilTimeUnixNano), selectedGroup)
	}
	if singlePass {
		return res, nil
	}

	// Pass 2: stream records directly from each validated segment into sink
	// without buffering all archived payloads in memory. Re-verify each
	// segment's header and SHA-256 digest against Pass 1 to guard against
	// concurrent object-store mutation between passes.
	var beforeSkipped uint64
	if ms, ok := sink.(*MachineRestoreSink); ok {
		beforeSkipped = ms.SkippedCount
	}
	errStopSegment := errors.New("pitr: stop segment replay")
	for _, seg := range validatedSegments {
		if err := ctx.Err(); err != nil {
			return ReplayResult{}, err
		}
		raw, getErr := store.Get(ctx, seg.key)
		if getErr != nil {
			return ReplayResult{}, fmt.Errorf("pitr: replay read wal segment %q: %w", seg.key, getErr)
		}
		hdr, sum, decErr := decoder.DecodeHeader(raw)
		if decErr != nil {
			return ReplayResult{}, fmt.Errorf("pitr: replay segment %q: %w", seg.key, decErr)
		}
		if sum != seg.sha256 {
			return ReplayResult{}, fmt.Errorf("%w: segment %q changed between verification and replay", ErrCorrupted, seg.key)
		}
		var segApplied uint64
		err = decoder.decodePayload(raw, hdr, func(rec WALRecord) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if selected != nil && rec.LSN <= baseLSN {
				return nil
			}
			if rec.LSN > seg.maxLSN {
				return errStopSegment
			}
			if rec.Kind != RecordPut {
				return nil
			}
			group, index, ok := parseEntryKeyBytes(rec.Key)
			if !ok || !bytes.Equal(group, selectedGroupBytes) {
				return nil
			}
			entry := ArchivedEntry{
				Group:             selectedGroup,
				Index:             index,
				LSN:               rec.LSN,
				TimestampUnixNano: rec.TimestampUnixNano,
				Data:              append([]byte(nil), rec.Value...),
			}
			if applyErr := sink.ApplyArchivedEntry(ctx, entry); applyErr != nil {
				return fmt.Errorf("pitr: replay group %q index %d (lsn %d): %w",
					entry.Group, entry.Index, entry.LSN, applyErr)
			}
			if res.FirstIndex == 0 {
				res.FirstIndex = entry.Index
			}
			res.FinalIndex = entry.Index
			res.FinalLSN = entry.LSN
			res.FinalTimestampUnixNano = entry.TimestampUnixNano
			res.AppliedCount++
			segApplied++
			if segApplied == seg.entryCount {
				return errStopSegment
			}
			return nil
		})
		if err != nil && !errors.Is(err, errStopSegment) {
			return ReplayResult{}, err
		}
		if segApplied != seg.entryCount {
			return ReplayResult{}, fmt.Errorf("%w: segment %q replayed %d entries, expected %d",
				ErrCorrupted, seg.key, segApplied, seg.entryCount)
		}
	}
	if ms, ok := sink.(*MachineRestoreSink); ok {
		skipped := ms.SkippedCount - beforeSkipped
		res.SkippedCount = skipped
		if res.AppliedCount >= skipped {
			res.AppliedCount -= skipped
		}
	}
	return res, nil
}
