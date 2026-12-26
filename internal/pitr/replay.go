package pitr

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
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

// RestoreOptions configures RestoreToPointInTime.
type RestoreOptions struct {
	Group             string
	UntilIndex        uint64
	UntilTimeUnixNano int64
	// OutputDir is the target directory for file-based restore artifacts
	// (base/, replayed.vpit, restored.vdb, restore_manifest.vibejson).
	// Optional when Machine is supplied.
	OutputDir string
	// Machine, when non-nil, receives the replayed Raft entries directly via
	// MachineRestoreSink.
	Machine *replicatedstate.Machine
	// Term optionally overrides the Raft term passed to MachineRestoreSink.
	Term uint64
	// MaxOutputSegmentBytes optionally overrides the uncompressed byte threshold
	// at which replayed.vpit flushes a new chained VPIT segment. Zero defaults to
	// DefaultOutputSegmentBytes (32 MiB). Values exceeding DefaultMaxDecompressedSize
	// are rejected fail-closed with ErrInvalidTarget.
	MaxOutputSegmentBytes int
}

// RestoreManifest is written atomically as restore_manifest.vibejson into
// OutputDir after a verified PITR restore succeeds.
type RestoreManifest struct {
	Version                int    `json:"version"`
	Group                  string `json:"group"`
	BackupID               string `json:"backup_id,omitempty"`
	BaseLSN                uint64 `json:"base_lsn,omitempty"`
	AppliedCount           uint64 `json:"applied_count"`
	SkippedCount           uint64 `json:"skipped_count,omitempty"`
	FirstIndex             uint64 `json:"first_index"`
	FinalIndex             uint64 `json:"final_index"`
	FinalLSN               uint64 `json:"final_lsn"`
	FinalTimestampUnixNano int64  `json:"final_timestamp_unix_nano"`
	RestoredKeys           uint64 `json:"restored_keys"`
	StoppedBeforeGap       bool   `json:"stopped_before_gap,omitempty"`
	ReplayedSHA256         string `json:"replayed_sha256,omitempty"`
	ReplayedSegments       int    `json:"replayed_segments,omitempty"`
	RestoredAtUnixNano     int64  `json:"restored_at_unix_nano"`
}

// RestoreResult summarizes a completed RestoreToPointInTime operation.
type RestoreResult struct {
	Replay              ReplayResult `json:"replay"`
	OutputDir           string       `json:"output_dir,omitempty"`
	ManifestPath        string       `json:"manifest_path,omitempty"`
	ReplayedSegmentPath string       `json:"replayed_segment_path,omitempty"`
	RestoredDBPath      string       `json:"restored_db_path,omitempty"`
	BaseDir             string       `json:"base_dir,omitempty"`
	RestoredKeys        uint64       `json:"restored_keys"`
	ReplayedSHA256      string       `json:"replayed_sha256,omitempty"`
	ReplayedSegments    int          `json:"replayed_segments,omitempty"`
}

// RestoreToPointInTime validates archive continuity, filters archived entries
// up to the requested Raft index or timestamp, and restores state into either
// opts.Machine, opts.OutputDir (materializing restored.vdb, replayed.vpit,
// verified base/, and restore_manifest.vibejson), or both.
func RestoreToPointInTime(
	ctx context.Context,
	store ObjectStore,
	opts RestoreOptions,
) (RestoreResult, error) {
	if err := ctx.Err(); err != nil {
		return RestoreResult{}, err
	}
	if store == nil {
		return RestoreResult{}, fmt.Errorf("%w: nil object store", ErrCorrupted)
	}
	outDir := strings.TrimSpace(opts.OutputDir)
	if opts.Machine == nil && outDir == "" {
		return RestoreResult{}, fmt.Errorf("%w: specify either Machine or OutputDir", ErrInvalidTarget)
	}
	if opts.MaxOutputSegmentBytes > DefaultMaxDecompressedSize {
		return RestoreResult{}, fmt.Errorf("%w: max output segment size %d exceeds decoder limit %d",
			ErrInvalidTarget, opts.MaxOutputSegmentBytes, DefaultMaxDecompressedSize)
	}

	// Direct machine-only replay.
	if opts.Machine != nil && outDir == "" {
		sink := &MachineRestoreSink{Machine: opts.Machine, Term: opts.Term}
		replayRes, err := ReplayArchive(ctx, store, ReplayOptions{
			Group:             opts.Group,
			UntilIndex:        opts.UntilIndex,
			UntilTimeUnixNano: opts.UntilTimeUnixNano,
		}, sink)
		if err != nil {
			return RestoreResult{}, err
		}
		return RestoreResult{Replay: replayRes}, nil
	}

	absOut, err := filepath.Abs(outDir)
	if err != nil {
		return RestoreResult{}, fmt.Errorf("pitr: resolve output directory: %w", err)
	}
	_, statErr := os.Stat(absOut)
	outExisted := statErr == nil
	if err := os.MkdirAll(absOut, 0o750); err != nil {
		return RestoreResult{}, fmt.Errorf("pitr: create output directory: %w", err)
	}
	committed := false
	defer func() {
		if !committed && !outExisted {
			_ = os.RemoveAll(absOut)
		}
	}()

	stageDir, err := os.MkdirTemp(absOut, ".pitr-restore-stage-*")
	if err != nil {
		return RestoreResult{}, fmt.Errorf("pitr: create restore staging dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(stageDir)
	}()

	stageBaseDir := filepath.Join(stageDir, "base")
	wroteBase := false
	baseHandler := func(art BackupArtifact, data []byte) error {
		if err := ValidateKey(art.Path); err != nil {
			return fmt.Errorf("%w: invalid artifact path %q", ErrCorrupted, art.Path)
		}
		dest := filepath.Join(stageBaseDir, filepath.FromSlash(art.Path))
		rel, relErr := filepath.Rel(stageBaseDir, dest)
		if relErr != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return fmt.Errorf("%w: artifact path escapes base dir: %q", ErrInvalidKey, art.Path)
		}
		if err := writeFileAtomic(dest, data); err != nil {
			return err
		}
		wroteBase = true
		return nil
	}

	// Open staged durable table to materialize replayed KV/mutation state.
	stageDBPath := filepath.Join(stageDir, "restored.vdb")
	dbFile, restoredCol, err := openStagedRestoreDB(stageDBPath)
	if err != nil {
		return RestoreResult{}, err
	}
	dbClosed := false
	closeDB := func() error {
		if dbClosed {
			return nil
		}
		dbClosed = true
		cErr := restoredCol.Close()
		fErr := dbFile.Close()
		return errors.Join(cErr, fErr)
	}
	defer func() {
		_ = closeDB()
	}()

	segWriter := newSegmentStreamWriter(filepath.Join(stageDir, "replayed.vpit"), opts.MaxOutputSegmentBytes, DefaultCompression)
	defer func() {
		_ = segWriter.Close()
	}()
	batcher := newRestoreTableBatcher(restoredCol)

	var replayedLSN uint64
	var machineSink *MachineRestoreSink
	if opts.Machine != nil {
		machineSink = &MachineRestoreSink{Machine: opts.Machine, Term: opts.Term}
	}

	sink := RestoreSinkFunc(func(ctx context.Context, entry ArchivedEntry) error {
		if machineSink != nil {
			if err := machineSink.ApplyArchivedEntry(ctx, entry); err != nil {
				return err
			}
		}
		replayedLSN++
		if err := segWriter.AppendRecord(WALRecord{
			LSN:               replayedLSN,
			TimestampUnixNano: entry.TimestampUnixNano,
			Kind:              RecordPut,
			Key:               EntryKey(entry.Group, entry.Index),
			Value:             entry.Data,
		}); err != nil {
			return err
		}
		return batcher.ApplyEntry(entry)
	})

	// When restoring exclusively to OutputDir (no live Machine), every output
	// artifact is isolated inside stageDir and discarded atomically on any
	// verification, continuity, or target error. Stream in a single pass to
	// avoid downloading every archive segment twice from remote stores like S3.
	singlePass := opts.Machine == nil
	replayRes, err := replayArchive(ctx, store, ReplayOptions{
		Group:             opts.Group,
		UntilIndex:        opts.UntilIndex,
		UntilTimeUnixNano: opts.UntilTimeUnixNano,
		BaseHandler:       baseHandler,
	}, sink, singlePass)
	if err != nil {
		return RestoreResult{}, err
	}

	if err := batcher.Flush(); err != nil {
		return RestoreResult{}, fmt.Errorf("pitr: flush restore batch to staged db: %w", err)
	}
	restoredKeys := uint64(restoredCol.Len())
	if err := restoredCol.Flush(); err != nil {
		return RestoreResult{}, fmt.Errorf("pitr: flush staged restore db: %w", err)
	}
	if err := closeDB(); err != nil {
		return RestoreResult{}, fmt.Errorf("pitr: finalize staged restore db: %w", err)
	}

	var baseDir string
	if wroteBase {
		baseDir = filepath.Join(absOut, "base")
		if err := os.RemoveAll(baseDir); err != nil {
			return RestoreResult{}, fmt.Errorf("pitr: replace base output dir: %w", err)
		}
		if err := os.Rename(stageBaseDir, baseDir); err != nil {
			return RestoreResult{}, fmt.Errorf("pitr: commit staged base dir: %w", err)
		}
	}

	restoredDBPath := filepath.Join(absOut, "restored.vdb")
	stageJournalPath := durable.RecoveryJournalPath(stageDBPath)
	destJournalPath := durable.RecoveryJournalPath(restoredDBPath)
	if _, jErr := os.Stat(stageJournalPath); jErr == nil {
		if err := os.Rename(stageJournalPath, destJournalPath); err != nil {
			return RestoreResult{}, fmt.Errorf("pitr: commit restored db journal: %w", err)
		}
	} else if errors.Is(jErr, os.ErrNotExist) {
		if err := os.Remove(destJournalPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return RestoreResult{}, fmt.Errorf("pitr: clear stale restored db journal: %w", err)
		}
	} else {
		return RestoreResult{}, fmt.Errorf("pitr: stat staged db journal: %w", jErr)
	}
	if err := os.Rename(stageDBPath, restoredDBPath); err != nil {
		return RestoreResult{}, fmt.Errorf("pitr: commit restored db: %w", err)
	}

	var (
		replayedPath     string
		replayedSHA      string
		replayedSegments int
	)
	if replayedLSN > 0 {
		replayedPath = filepath.Join(absOut, "replayed.vpit")
		segs, lastSegSum, _, commitErr := segWriter.Commit(replayedPath)
		if commitErr != nil {
			return RestoreResult{}, fmt.Errorf("pitr: encode replayed segment: %w", commitErr)
		}
		replayedSegments = segs
		replayedSHA = hex.EncodeToString(lastSegSum[:])
	}

	manifest := RestoreManifest{
		Version:                manifestFormatVersion,
		Group:                  replayRes.Group,
		BackupID:               replayRes.BackupID,
		BaseLSN:                replayRes.BaseLSN,
		AppliedCount:           replayRes.AppliedCount,
		SkippedCount:           replayRes.SkippedCount,
		FirstIndex:             replayRes.FirstIndex,
		FinalIndex:             replayRes.FinalIndex,
		FinalLSN:               replayRes.FinalLSN,
		FinalTimestampUnixNano: replayRes.FinalTimestampUnixNano,
		RestoredKeys:           restoredKeys,
		StoppedBeforeGap:       replayRes.StoppedBeforeGap,
		ReplayedSHA256:         replayedSHA,
		ReplayedSegments:       replayedSegments,
		RestoredAtUnixNano:     time.Now().UTC().UnixNano(),
	}
	manifestRaw, err := vibejson.Marshal(&manifest)
	if err != nil {
		return RestoreResult{}, fmt.Errorf("pitr: marshal restore manifest: %w", err)
	}
	manifestPath := filepath.Join(absOut, "restore_manifest.vibejson")
	if err := writeFileAtomic(manifestPath, manifestRaw); err != nil {
		return RestoreResult{}, err
	}
	if err := syncDir(absOut); err != nil {
		return RestoreResult{}, fmt.Errorf("pitr: fsync output directory: %w", err)
	}
	committed = true

	return RestoreResult{
		Replay:              replayRes,
		OutputDir:           absOut,
		ManifestPath:        manifestPath,
		ReplayedSegmentPath: replayedPath,
		RestoredDBPath:      restoredDBPath,
		BaseDir:             baseDir,
		RestoredKeys:        restoredKeys,
		ReplayedSHA256:      replayedSHA,
		ReplayedSegments:    replayedSegments,
	}, nil
}

// RestoredDBOptions returns the canonical durable.Options used to create and
// reopen the restored.vdb table produced by RestoreToPointInTime.
func RestoredDBOptions() durable.Options {
	return durable.Options{
		OpaqueValues:      true,
		MaxDocumentBytes:  4 << 20,
		MaxBatchDocuments: 1024,
		MaxBatchBytes:     16 << 20,
		ResidentBytes:     128 << 20,
	}
}

func openStagedRestoreDB(stageDBPath string) (*os.File, *durable.Table, error) {
	dbFile, err := os.OpenFile(stageDBPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, nil, fmt.Errorf("pitr: create staged restore db: %w", err)
	}
	restoredCol, err := durable.Create(dbFile, RestoredDBOptions())
	if err != nil {
		_ = dbFile.Close()
		return nil, nil, fmt.Errorf("pitr: initialize staged restore db: %w", err)
	}
	return dbFile, restoredCol, nil
}

type restorePendingMutation struct {
	keyOff   int
	keyLen   int
	valOff   int
	valLen   int
	isDelete bool
}

// restoreTableBatcher buffers mutations replayed into restored.vdb up to
// MaxBatchDocuments / MaxBatchBytes before committing them in a single
// col.Update call. Same-key mutations within a batch coalesce in exact LSN
// order (last-write-wins, retaining explicit tombstones for keys that may
// already exist in earlier flushed batches) so ordering semantics are identical
// to per-entry Update commits while reducing fsync overhead by up to 1024x.
type replayKeySlot struct {
	hash     uint64
	idxPlus1 int32
	_        int32
}

// replayKeyIndex is a pointer-free open-addressing map from borrowed key bytes
// (referencing restoreTableBatcher.keys) to entry index. It avoids allocating
// heap strings for map lookups/inserts and holds zero GC pointers.
type replayKeyIndex struct {
	slots []replayKeySlot
	mask  uint64
	count int
}

func newReplayKeyIndex(capHint int) replayKeyIndex {
	want := capHint + (capHint >> 2) + 4
	n := 16
	for n < want {
		n <<= 1
	}
	return replayKeyIndex{
		slots: make([]replayKeySlot, n),
		mask:  uint64(n - 1),
	}
}

func hashReplayKey(key []byte) uint64 {
	var h uint64 = 14695981039346656037
	for _, b := range key {
		h ^= uint64(b)
		h *= 1099511628211
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return h
}

func (idx *replayKeyIndex) reset() {
	clear(idx.slots)
	idx.count = 0
}

func (idx *replayKeyIndex) find(entries []restorePendingMutation, keys []byte, key []byte, h uint64) (int, bool) {
	if len(idx.slots) == 0 {
		return 0, false
	}
	mask := idx.mask
	i := h & mask
	for {
		s := idx.slots[i]
		if s.idxPlus1 == 0 {
			return 0, false
		}
		if s.hash == h {
			e := entries[s.idxPlus1-1]
			if bytes.Equal(keys[e.keyOff:e.keyOff+e.keyLen], key) {
				return int(s.idxPlus1 - 1), true
			}
		}
		i = (i + 1) & mask
	}
}

func (idx *replayKeyIndex) grow(newCap int) {
	old := idx.slots
	idx.slots = make([]replayKeySlot, newCap)
	idx.mask = uint64(newCap - 1)
	mask := idx.mask
	for _, s := range old {
		if s.idxPlus1 == 0 {
			continue
		}
		i := s.hash & mask
		for idx.slots[i].idxPlus1 != 0 {
			i = (i + 1) & mask
		}
		idx.slots[i] = s
	}
}

func (idx *replayKeyIndex) put(entryIdx int, h uint64) {
	if len(idx.slots) == 0 {
		idx.grow(16)
	} else if (idx.count+1)*5 > len(idx.slots)*4 {
		idx.grow(len(idx.slots) << 1)
	}
	mask := idx.mask
	i := h & mask
	for idx.slots[i].idxPlus1 != 0 {
		i = (i + 1) & mask
	}
	idx.slots[i] = replayKeySlot{hash: h, idxPlus1: int32(entryIdx + 1)}
	idx.count++
}

type restoreTableBatcher struct {
	col          *durable.Table
	maxDocs      int
	maxBytes     int
	maxKeyBytes  int
	maxDocBytes  int
	entries      []restorePendingMutation
	posByKey     replayKeyIndex
	keys         []byte
	vals         []byte
	logicalBytes int
	flushCount   int
}

func newRestoreTableBatcher(col *durable.Table) *restoreTableBatcher {
	return newRestoreTableBatcherWithLimits(col, col.MaxBatchDocuments(), col.MaxBatchBytes())
}

func newRestoreTableBatcherWithLimits(col *durable.Table, maxDocs, maxBytes int) *restoreTableBatcher {
	if maxDocs <= 0 || maxDocs > col.MaxBatchDocuments() {
		maxDocs = col.MaxBatchDocuments()
	}
	if maxBytes <= 0 || maxBytes > col.MaxBatchBytes() {
		maxBytes = col.MaxBatchBytes()
	}
	return &restoreTableBatcher{
		col:         col,
		maxDocs:     maxDocs,
		maxBytes:    maxBytes,
		maxKeyBytes: col.MaxKeyBytes(),
		maxDocBytes: col.MaxDocumentBytes(),
		entries:     make([]restorePendingMutation, 0, min(maxDocs, 256)),
		posByKey:    newReplayKeyIndex(min(maxDocs, 256)),
	}
}

func (b *restoreTableBatcher) add(key, val []byte, isDelete bool) error {
	if len(key) > b.maxKeyBytes {
		return durable.ErrKeyTooLarge
	}
	if !isDelete && len(val) > b.maxDocBytes {
		return durable.ErrDocumentTooLarge
	}
	newValLen := 0
	if !isDelete {
		newValLen = len(val)
	}

	h := hashReplayKey(key)
	if at, exists := b.posByKey.find(b.entries, b.keys, key, h); exists {
		oldValLen := b.entries[at].valLen
		newLogical := b.logicalBytes - oldValLen + newValLen
		newArena := len(b.keys) + len(b.vals) + newValLen
		if (newLogical > b.maxBytes || newArena > b.maxBytes) && len(b.entries) > 0 {
			if err := b.Flush(); err != nil {
				return err
			}
		} else {
			if isDelete {
				b.entries[at].valOff = 0
				b.entries[at].valLen = 0
				b.entries[at].isDelete = true
			} else {
				valOff := len(b.vals)
				b.vals = append(b.vals, val...)
				b.entries[at].valOff = valOff
				b.entries[at].valLen = len(val)
				b.entries[at].isDelete = false
			}
			b.logicalBytes = newLogical
			return nil
		}
	}

	addBytes := len(key) + newValLen
	newArena := len(b.keys) + len(b.vals) + addBytes
	if len(b.entries) > 0 && (len(b.entries) >= b.maxDocs || b.logicalBytes+addBytes > b.maxBytes || newArena > b.maxBytes) {
		if err := b.Flush(); err != nil {
			return err
		}
	}

	keyOff := len(b.keys)
	b.keys = append(b.keys, key...)
	var valOff int
	if !isDelete {
		valOff = len(b.vals)
		b.vals = append(b.vals, val...)
	}
	b.entries = append(b.entries, restorePendingMutation{
		keyOff:   keyOff,
		keyLen:   len(key),
		valOff:   valOff,
		valLen:   newValLen,
		isDelete: isDelete,
	})
	b.posByKey.put(len(b.entries)-1, h)
	b.logicalBytes += addBytes
	return nil
}

func decodeArchivedCommand(data []byte) ([]byte, replication.CommandView, bool) {
	payload := data
	cmd, err := replication.OpenCommand(payload)
	if err != nil {
		if _, stripped, splitErr := raftmodel.SplitEntryData(data); splitErr == nil {
			if strippedCmd, openErr := replication.OpenCommand(stripped); openErr == nil {
				payload = stripped
				cmd = strippedCmd
				err = nil
			}
		}
	}
	return payload, cmd, err == nil && cmd.Kind() == replication.CommandMutationBatch
}

func (b *restoreTableBatcher) ApplyEntry(entry ArchivedEntry) error {
	if len(entry.Data) == 0 {
		return nil
	}
	payload, cmd, isBatch := decodeArchivedCommand(entry.Data)
	if isBatch {
		if cmd.MutationCount() == 0 {
			return nil
		}
		relBatches := cmd.RelationBatches()
		for relBatches.Next() {
			muts := relBatches.Batch().Mutations()
			for muts.Next() {
				m := muts.Mutation()
				switch m.Kind {
				case replication.MutationPut,
					replication.MutationPutIfAbsent,
					replication.MutationPutAbsent,
					replication.MutationPutPresent,
					replication.MutationPutAbsentOrEqual,
					replication.MutationPutDigestEqual:
					if err := b.add(m.Key, m.Value, false); err != nil {
						return err
					}
				case replication.MutationDelete,
					replication.MutationDeleteDigestEqual:
					if err := b.add(m.Key, nil, true); err != nil {
						return err
					}
				}
			}
		}
		return nil
	}
	// Non-mutation Raft command (or opaque archived command): preserve raw bytes under its entry key.
	return b.add(EntryKey(entry.Group, entry.Index), payload, false)
}

func (b *restoreTableBatcher) Flush() error {
	if len(b.entries) == 0 {
		return nil
	}
	if err := b.col.Update(func(batch *durable.WriteBatch) error {
		for _, e := range b.entries {
			k := b.keys[e.keyOff : e.keyOff+e.keyLen]
			if e.isDelete {
				if err := batch.Delete(k); err != nil {
					return err
				}
				continue
			}
			v := b.vals[e.valOff : e.valOff+e.valLen]
			if err := batch.Put(k, v); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	b.entries = b.entries[:0]
	b.keys = b.keys[:0]
	b.vals = b.vals[:0]
	b.posByKey.reset()
	b.logicalBytes = 0
	b.flushCount++
	return nil
}

func applyEntryToRestoredTable(col *durable.Table, entry ArchivedEntry) error {
	if len(entry.Data) == 0 {
		return nil
	}
	payload, cmd, isBatch := decodeArchivedCommand(entry.Data)
	if isBatch {
		if cmd.MutationCount() == 0 {
			return nil
		}
		return col.Update(func(batch *durable.WriteBatch) error {
			relBatches := cmd.RelationBatches()
			for relBatches.Next() {
				muts := relBatches.Batch().Mutations()
				for muts.Next() {
					m := muts.Mutation()
					switch m.Kind {
					case replication.MutationPut,
						replication.MutationPutIfAbsent,
						replication.MutationPutAbsent,
						replication.MutationPutPresent,
						replication.MutationPutAbsentOrEqual,
						replication.MutationPutDigestEqual:
						if err := batch.Put(m.Key, m.Value); err != nil {
							return err
						}
					case replication.MutationDelete,
						replication.MutationDeleteDigestEqual:
						if err := batch.Delete(m.Key); err != nil {
							return err
						}
					}
				}
			}
			return nil
		})
	}
	// Non-mutation Raft command (or opaque archived command): preserve raw bytes under its entry key.
	return col.Update(func(batch *durable.WriteBatch) error {
		return batch.Put(EntryKey(entry.Group, entry.Index), payload)
	})
}
