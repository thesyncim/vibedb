package pitr

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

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
