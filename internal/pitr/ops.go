package pitr

import (
	"cmp"
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/thesyncim/vibejson"
)

// StoreConfig describes how to open a PITR ObjectStore (local filesystem or S3-compatible).
type StoreConfig struct {
	ArchiveDir        string
	S3Bucket          string
	S3Endpoint        string
	S3Region          string
	S3Prefix          string
	S3AccessKeyID     string
	S3SecretAccessKey string
	S3SessionToken    string
	S3UsePathStyle    bool
	S3Transport       http.RoundTripper
}

// Enabled reports whether either local filesystem or S3 archiving is configured.
func (c StoreConfig) Enabled() bool {
	return strings.TrimSpace(c.ArchiveDir) != "" || strings.TrimSpace(c.S3Bucket) != ""
}

// ParseArchiveURI parses a local filesystem path, file:// URI, or s3://bucket[/prefix] URI
// into a StoreConfig, populating S3 endpoint/region/credentials from environment variables
// when not specified in the URI.
func ParseArchiveURI(uri string) (StoreConfig, error) {
	trimmed := strings.TrimSpace(uri)
	if trimmed == "" {
		return StoreConfig{}, fmt.Errorf("%w: empty archive URI", ErrInvalidKey)
	}
	if strings.HasPrefix(trimmed, "s3://") {
		u, err := url.Parse(trimmed)
		if err != nil || u.Host == "" {
			return StoreConfig{}, fmt.Errorf("%w: invalid s3 archive URI %q", ErrInvalidKey, uri)
		}
		prefix := strings.Trim(u.Path, "/")
		if prefix != "" {
			if err := ValidatePrefix(prefix); err != nil {
				return StoreConfig{}, fmt.Errorf("pitr: invalid s3 prefix %q: %w", prefix, err)
			}
		}
		cfg := StoreConfig{S3Bucket: u.Host, S3Prefix: prefix}
		resolveS3Defaults(&cfg)
		return cfg, nil
	}
	if strings.HasPrefix(trimmed, "file://") {
		u, err := url.Parse(trimmed)
		if err != nil || u.Path == "" {
			return StoreConfig{}, fmt.Errorf("%w: invalid file archive URI %q", ErrInvalidKey, uri)
		}
		return StoreConfig{ArchiveDir: u.Path}, nil
	}
	if strings.Contains(trimmed, "://") {
		return StoreConfig{}, fmt.Errorf("%w: unsupported archive URI scheme in %q", ErrInvalidKey, uri)
	}
	return StoreConfig{ArchiveDir: trimmed}, nil
}

// OpenStore opens an ObjectStore according to cfg.
func OpenStore(cfg StoreConfig) (ObjectStore, error) {
	dir := strings.TrimSpace(cfg.ArchiveDir)
	bucket := strings.TrimSpace(cfg.S3Bucket)
	if dir != "" && bucket != "" {
		return nil, fmt.Errorf("pitr: archive dir and s3 bucket are mutually exclusive")
	}
	if dir != "" {
		return NewFileStore(dir)
	}
	if bucket != "" {
		resolveS3Defaults(&cfg)
		return NewS3Store(S3Config{
			Endpoint:        cfg.S3Endpoint,
			Region:          cfg.S3Region,
			Bucket:          bucket,
			Prefix:          cfg.S3Prefix,
			AccessKeyID:     cfg.S3AccessKeyID,
			SecretAccessKey: cfg.S3SecretAccessKey,
			SessionToken:    cfg.S3SessionToken,
			UsePathStyle:    cfg.S3UsePathStyle,
			Transport:       cfg.S3Transport,
		})
	}
	return nil, fmt.Errorf("pitr: neither archive dir nor s3 bucket configured")
}

func resolveS3Defaults(cfg *StoreConfig) {
	cfg.S3Region = cmp.Or(strings.TrimSpace(cfg.S3Region), firstNonEmptyEnv("PITR_S3_REGION", "AWS_REGION", "AWS_DEFAULT_REGION"), "us-east-1")
	cfg.S3Endpoint = cmp.Or(strings.TrimSpace(cfg.S3Endpoint), firstNonEmptyEnv("PITR_S3_ENDPOINT", "AWS_ENDPOINT_URL"), fmt.Sprintf("https://s3.%s.amazonaws.com", cfg.S3Region))
	cfg.S3AccessKeyID = cmp.Or(strings.TrimSpace(cfg.S3AccessKeyID), os.Getenv("AWS_ACCESS_KEY_ID"))
	cfg.S3SecretAccessKey = cmp.Or(strings.TrimSpace(cfg.S3SecretAccessKey), os.Getenv("AWS_SECRET_ACCESS_KEY"))
	cfg.S3SessionToken = cmp.Or(strings.TrimSpace(cfg.S3SessionToken), os.Getenv("AWS_SESSION_TOKEN"))
	cfg.S3UsePathStyle = cfg.S3UsePathStyle || parseEnvBool("PITR_S3_PATH_STYLE")
}

func firstNonEmptyEnv(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func parseEnvBool(key string) bool {
	v := strings.TrimSpace(os.Getenv(key))
	return v == "1" || strings.EqualFold(v, "true") || strings.EqualFold(v, "yes")
}

// BackupSummary describes a verified base or incremental backup in an archive.
type BackupSummary struct {
	BackupID          string `json:"backup_id"`
	BaseLSN           uint64 `json:"base_lsn"`
	TimestampUnixNano int64  `json:"timestamp_unix_nano"`
	BaseBackupID      string `json:"base_backup_id,omitempty"`
	ParentBackupID    string `json:"parent_backup_id,omitempty"`
	ChainDepth        uint32 `json:"chain_depth,omitempty"`
	ReusedChunkCount  uint64 `json:"reused_chunk_count,omitempty"`
	NewChunkCount     uint64 `json:"new_chunk_count,omitempty"`
	SavedBytes        uint64 `json:"saved_bytes,omitempty"`
	ArtifactCount     int    `json:"artifact_count"`
	TotalBytes        int64  `json:"total_bytes"`
}

// SegmentSummary describes a verified WAL segment in an archive.
type SegmentSummary struct {
	Key               string `json:"key"`
	SegmentID         uint64 `json:"segment_id"`
	FirstLSN          uint64 `json:"first_lsn"`
	LastLSN           uint64 `json:"last_lsn"`
	MinTimestamp      int64  `json:"min_timestamp_unix_nano"`
	MaxTimestamp      int64  `json:"max_timestamp_unix_nano"`
	RecordCount       uint32 `json:"record_count"`
	SizeBytes         int64  `json:"size_bytes"`
	UncompressedBytes uint32 `json:"uncompressed_bytes"`
	Compression       string `json:"compression"`
	SHA256            string `json:"sha256"`
}

// ArchiveStatus summarizes the verified contents of a PITR archive.
// ChainVerified covers the SHA-256 segment chain and LSN continuity only.
// Continuous additionally requires that every group's Raft indexes are
// contiguous from its range start: it is false when Gaps is non-empty.
type ArchiveStatus struct {
	Owners            []string         `json:"owners"`
	BackupCount       int              `json:"backup_count"`
	Backups           []BackupSummary  `json:"backups"`
	SegmentCount      int              `json:"segment_count"`
	Segments          []SegmentSummary `json:"segments"`
	EarliestLSN       uint64           `json:"earliest_lsn"`
	LatestLSN         uint64           `json:"latest_lsn"`
	EarliestTimestamp int64            `json:"earliest_timestamp_unix_nano"`
	LatestTimestamp   int64            `json:"latest_timestamp_unix_nano"`
	TotalRecords      uint64           `json:"total_records"`
	TotalArchiveBytes int64            `json:"total_archive_bytes"`
	ChainVerified     bool             `json:"chain_verified"`
	Continuous        bool             `json:"continuous"`
	Groups            []GroupRange     `json:"groups"`
	Gaps              []ArchiveGap     `json:"gaps"`
}

type archiveStats struct {
	backups           []BackupSummary
	segments          []SegmentSummary
	earliestLSN       uint64
	latestLSN         uint64
	earliestTimestamp int64
	latestTimestamp   int64
	totalRecords      uint64
	totalArchiveBytes int64
}

func (s *archiveStats) recordTimestamp(minTS, maxTS int64) {
	if s.earliestTimestamp == 0 || (minTS > 0 && minTS < s.earliestTimestamp) {
		s.earliestTimestamp = minTS
	}
	if maxTS > s.latestTimestamp {
		s.latestTimestamp = maxTS
	}
}

func (s *archiveStats) recordBackup(m *BaseBackupManifest, totalBytes int64) {
	s.backups = append(s.backups, BackupSummary{
		BackupID: m.BackupID, BaseLSN: m.BaseLSN, TimestampUnixNano: m.TimestampUnixNano,
		BaseBackupID: m.BaseBackupID, ParentBackupID: m.ParentBackupID, ChainDepth: m.ChainDepth,
		ReusedChunkCount: m.ReusedChunkCount, NewChunkCount: m.NewChunkCount, SavedBytes: m.SavedBytes,
		ArtifactCount: len(m.Artifacts), TotalBytes: totalBytes,
	})
	s.latestLSN = max(s.latestLSN, m.BaseLSN)
	s.recordTimestamp(m.TimestampUnixNano, m.TimestampUnixNano)
}

func (s *archiveStats) recordSegment(key string, hdr SegmentHeader, sum [32]byte, sizeBytes int64) {
	s.segments = append(s.segments, SegmentSummary{
		Key: key, SegmentID: hdr.SegmentID, FirstLSN: hdr.FirstLSN, LastLSN: hdr.LastLSN,
		MinTimestamp: hdr.MinTimestamp, MaxTimestamp: hdr.MaxTimestamp, RecordCount: hdr.RecordCount,
		SizeBytes: sizeBytes, UncompressedBytes: hdr.UncompressedLen,
		Compression: compressionName(hdr.Compression), SHA256: hex.EncodeToString(sum[:]),
	})
	s.totalRecords += uint64(hdr.RecordCount)
	s.totalArchiveBytes += sizeBytes
	if s.earliestLSN == 0 || hdr.FirstLSN < s.earliestLSN {
		s.earliestLSN = hdr.FirstLSN
	}
	s.latestLSN = max(s.latestLSN, hdr.LastLSN)
	s.recordTimestamp(hdr.MinTimestamp, hdr.MaxTimestamp)
}

func (s *archiveStats) finalize(manifests []loadedManifest) {
	if s.earliestLSN == 0 && len(manifests) > 0 {
		s.earliestLSN = manifests[0].manifest.BaseLSN
	}
}

func compressionName(c CompressionKind) string {
	switch c {
	case CompressionNone:
		return "none"
	case CompressionLZ4:
		return "lz4"
	default:
		return fmt.Sprintf("unknown(%d)", c)
	}
}

// InspectArchive verifies every base backup manifest, referenced artifact blob, and
// WAL segment SHA-256 chain fail-closed, returning a structured ArchiveStatus summary.
func InspectArchive(ctx context.Context, store ObjectStore) (ArchiveStatus, error) {
	if err := validateOutputOp(ctx, store, 0); err != nil {
		return ArchiveStatus{}, err
	}

	manifests, err := loadAllManifests(ctx, store)
	if err != nil {
		return ArchiveStatus{}, err
	}

	owners, err := ArchiveOwners(ctx, store)
	if err != nil {
		return ArchiveStatus{}, err
	}
	stats := archiveStats{
		backups:  make([]BackupSummary, 0, len(manifests)),
		segments: make([]SegmentSummary, 0),
	}
	gaps := make([]ArchiveGap, 0)
	tracker := newContinuityTracker()

	idx := buildManifestIndex(manifests)
	for _, m := range manifests {
		if m.manifest.ChainDepth > 0 {
			if _, err := resolveManifestChainRoot(m.manifest, &idx); err != nil {
				return ArchiveStatus{}, err
			}
		}
	}

	var blobCache blobVerifyCache
	for _, m := range manifests {
		backupBytes, newBytes, err := verifyBaseArtifacts(ctx, store, m.manifest.Artifacts, &blobCache, nil)
		if err != nil {
			return ArchiveStatus{}, err
		}
		stats.totalArchiveBytes += newBytes
		stats.recordBackup(m.manifest, backupBytes)
	}

	walObjs, err := store.List(ctx, prefixWAL)
	if err != nil {
		return ArchiveStatus{}, fmt.Errorf("pitr: list wal segments: %w", err)
	}

	decoder := getPooledDecoder()
	defer putPooledDecoder(decoder)
	var chain walChainValidator
	var oldestBaseLSN uint64
	if len(manifests) > 0 {
		oldestBaseLSN = manifests[0].manifest.BaseLSN
	}

	for _, obj := range walObjs {
		if err := ctx.Err(); err != nil {
			return ArchiveStatus{}, err
		}
		raw, err := store.Get(ctx, obj.Key)
		if err != nil {
			return ArchiveStatus{}, fmt.Errorf("pitr: read wal segment %q: %w", obj.Key, err)
		}
		hdr, sum, err := decoder.DecodeHeader(raw)
		if err != nil {
			return ArchiveStatus{}, fmt.Errorf("pitr: segment %q: %w", obj.Key, err)
		}
		keyFirst, keyLast, keySegID, keyOK := parseWALSegmentObjectKey(obj.Key)
		// A non-genesis first WAL segment is valid only when manifests[0] covers FirstLSN-1.
		if err := chain.verifyKeyAndHeader(obj.Key, hdr, keyFirst, keyLast, keySegID, keyOK, true, len(manifests) > 0, oldestBaseLSN); err != nil {
			return ArchiveStatus{}, err
		}
		chain.advance(hdr, sum)

		if err := decoder.decodePayload(raw, hdr, func(rec WALRecord) error {
			gap, err := tracker.observe(rec)
			if err != nil {
				return err
			}
			if gap != nil {
				gaps = append(gaps, *gap)
			}
			return nil
		}); err != nil {
			return ArchiveStatus{}, fmt.Errorf("pitr: segment %q: %w", obj.Key, err)
		}
		stats.recordSegment(obj.Key, hdr, sum, int64(len(raw)))
	}

	stats.finalize(manifests)
	return ArchiveStatus{
		Owners: owners, BackupCount: len(stats.backups), Backups: stats.backups,
		SegmentCount: len(stats.segments), Segments: stats.segments,
		EarliestLSN: stats.earliestLSN, LatestLSN: stats.latestLSN,
		EarliestTimestamp: stats.earliestTimestamp, LatestTimestamp: stats.latestTimestamp,
		TotalRecords: stats.totalRecords, TotalArchiveBytes: stats.totalArchiveBytes,
		ChainVerified: true, Continuous: len(gaps) == 0, Groups: tracker.ranges(), Gaps: gaps,
	}, nil
}

// PruneBeforeTime resolves cutoffUnixNano to the highest archived LSN with
// timestamp <= cutoffUnixNano and delegates to PruneBefore.
func PruneBeforeTime(ctx context.Context, store ObjectStore, cutoffUnixNano int64) (PruneResult, uint64, error) {
	if err := validateOutputOp(ctx, store, 0); err != nil {
		return PruneResult{}, 0, err
	}

	manifests, err := loadAllManifests(ctx, store)
	if err != nil {
		return PruneResult{}, 0, err
	}
	var cutoffLSN uint64
	found := false
	updateCutoff := func(lsn uint64) {
		if !found || lsn > cutoffLSN {
			cutoffLSN = lsn
			found = true
		}
	}
	for _, m := range manifests {
		if m.manifest.TimestampUnixNano <= cutoffUnixNano {
			updateCutoff(m.manifest.BaseLSN)
		}
	}

	walObjs, err := store.List(ctx, prefixWAL)
	if err != nil {
		return PruneResult{}, 0, fmt.Errorf("pitr: list wal segments: %w", err)
	}
	decoder := getPooledDecoder()
	defer putPooledDecoder(decoder)

	for _, obj := range walObjs {
		if err := ctx.Err(); err != nil {
			return PruneResult{}, 0, err
		}
		raw, err := store.Get(ctx, obj.Key)
		if err != nil {
			return PruneResult{}, 0, fmt.Errorf("pitr: read wal segment %q: %w", obj.Key, err)
		}
		hdr, _, err := decoder.DecodeHeader(raw)
		if err != nil {
			return PruneResult{}, 0, fmt.Errorf("pitr: segment %q: %w", obj.Key, err)
		}
		if hdr.MinTimestamp > cutoffUnixNano {
			continue
		}
		if hdr.MaxTimestamp <= cutoffUnixNano {
			updateCutoff(hdr.LastLSN)
			continue
		}
		if err := decoder.decodePayload(raw, hdr, func(rec WALRecord) error {
			if rec.TimestampUnixNano <= cutoffUnixNano {
				updateCutoff(rec.LSN)
			}
			return nil
		}); err != nil {
			return PruneResult{}, 0, err
		}
	}

	if !found {
		return PruneResult{}, 0, nil
	}
	res, err := PruneBefore(ctx, store, cutoffLSN)
	if err != nil {
		return PruneResult{}, cutoffLSN, err
	}
	return res, cutoffLSN, nil
}

// ExportManifest describes a completed WAL export written to an output
// directory. An export holds verified archived records; it is not a database
// and nothing in VibeDB can rebuild a database from it.
type ExportManifest struct {
	Version                          int    `json:"version"`
	BackupID                         string `json:"backup_id"`
	BaseLSN                          uint64 `json:"base_lsn"`
	ExportedThroughLSN               uint64 `json:"exported_through_lsn"`
	ExportedThroughTimestampUnixNano int64  `json:"exported_through_timestamp_unix_nano"`
	Segments                         int    `json:"segments"`
	Records                          int64  `json:"records"`
	TargetKind                       string `json:"target_kind"`
	TargetLSN                        uint64 `json:"target_lsn,omitempty"`
	TargetTimestampUnixNano          int64  `json:"target_timestamp_unix_nano,omitempty"`
	ExportedAtUnixNano               int64  `json:"exported_at_unix_nano"`
	RecordsSHA256                    string `json:"records_sha256,omitempty"`
	RecordsSegments                  int    `json:"records_segments,omitempty"`
}

// ExportDirResult reports the outputs written by ExportToDir.
type ExportDirResult struct {
	Recovery        RecoveryResult
	ManifestPath    string
	RecordsPath     string
	RecordsSegments int
	BaseDir         string
}

func targetKindName(k RecoveryTargetKind) string {
	switch k {
	case TargetKindLatest:
		return "latest"
	case TargetKindLSN:
		return "lsn"
	case TargetKindTime:
		return "timestamp"
	default:
		return "unknown"
	}
}

// ExportToDir verifies the archive from the selected base backup up to target
// and writes the verified base artifacts (base/), the verified records
// re-encoded as one or more SHA-256-chained VPIT segments (wal_export.vpit),
// and export_manifest.vibejson into outDir. When the exported uncompressed
// payload fits within DefaultOutputSegmentBytes (32 MiB), wal_export.vpit is a
// single VPIT segment readable by both SegmentDecoder.Decode and DecodeStream;
// larger exports stream chunked segments in O(1) memory, all decodable via
// SegmentDecoder.DecodeStream / DecodeFile. It fails closed, writing no
// manifest, on any integrity, chain, continuity or target error.
func ExportToDir(ctx context.Context, store ObjectStore, target RecoveryTarget, outDir string) (ExportDirResult, error) {
	return exportToDirWithChunkSize(ctx, store, target, outDir, DefaultOutputSegmentBytes)
}

func validateOutputOp(ctx context.Context, store ObjectStore, maxSegmentBytes int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if store == nil {
		return fmt.Errorf("%w: nil object store", ErrCorrupted)
	}
	if maxSegmentBytes > DefaultMaxDecompressedSize {
		return fmt.Errorf("%w: max output segment size %d exceeds decoder limit %d", ErrInvalidTarget, maxSegmentBytes, DefaultMaxDecompressedSize)
	}
	return nil
}

func (s *stagedOutput) commitSegments(w *segmentStreamWriter, name string, count int64, label string) (path string, lastSum, fileSHA [32]byte, segs int, err error) {
	if count == 0 {
		return "", [32]byte{}, [32]byte{}, 0, nil
	}
	path = filepath.Join(s.absOut, name)
	segs, lastSum, fileSHA, err = w.Commit(path)
	if err != nil {
		return "", [32]byte{}, [32]byte{}, 0, fmt.Errorf("pitr: encode %s: %w", label, err)
	}
	return path, lastSum, fileSHA, segs, nil
}

func exportToDirWithChunkSize(ctx context.Context, store ObjectStore, target RecoveryTarget, outDir string, maxSegmentBytes int) (ExportDirResult, error) {
	if err := validateOutputOp(ctx, store, maxSegmentBytes); err != nil {
		return ExportDirResult{}, err
	}
	if strings.TrimSpace(outDir) == "" {
		return ExportDirResult{}, fmt.Errorf("%w: empty output directory", ErrInvalidKey)
	}
	st, err := newStagedOutput(outDir, ".pitr-export-stage-*")
	if err != nil {
		return ExportDirResult{}, err
	}
	defer st.close()

	baseDir := filepath.Join(st.absOut, "base")
	segWriter := newSegmentStreamWriter(filepath.Join(st.stageDir, "wal_export.vpit"), maxSegmentBytes, DefaultCompression)
	defer func() { _ = segWriter.Close() }()

	recRes, err := NewReplayer(store).Recover(ctx, target, st.writeBaseArtifact, segWriter.AppendRecord)
	if err != nil {
		return ExportDirResult{}, err
	}
	if _, err := st.commitBase(); err != nil {
		return ExportDirResult{}, err
	}
	if st.wroteBase {
		_ = syncDir(st.absOut)
	}

	recordsPath, _, fileSHA, recordsSegments, err := st.commitSegments(segWriter, "wal_export.vpit", recRes.RecordsReplayed, "exported WAL segment")
	if err != nil {
		return ExportDirResult{}, err
	}
	var recordsSHA string
	if recordsPath != "" {
		recordsSHA = hex.EncodeToString(fileSHA[:])
	}

	manifest := ExportManifest{
		Version:                          manifestFormatVersion,
		BackupID:                         recRes.BackupID,
		BaseLSN:                          recRes.BaseLSN,
		ExportedThroughLSN:               recRes.RecoveredLSN,
		ExportedThroughTimestampUnixNano: recRes.RecoveredTimestampUnixNano,
		Segments:                         recRes.SegmentsReplayed,
		Records:                          recRes.RecordsReplayed,
		TargetKind:                       targetKindName(target.Kind),
		TargetLSN:                        target.LSN,
		TargetTimestampUnixNano:          target.TimestampUnixNano,
		ExportedAtUnixNano:               time.Now().UTC().UnixNano(),
		RecordsSHA256:                    recordsSHA,
		RecordsSegments:                  recordsSegments,
	}
	manifestPath, err := commitManifest(st, "export_manifest.vibejson", &manifest, false)
	if err != nil {
		return ExportDirResult{}, err
	}

	return ExportDirResult{
		Recovery:        recRes,
		ManifestPath:    manifestPath,
		RecordsPath:     recordsPath,
		RecordsSegments: recordsSegments,
		BaseDir:         baseDir,
	}, nil
}

type stagedOutput struct {
	absOut     string
	stageDir   string
	baseDir    string
	outExisted bool
	wroteBase  bool
	committed  bool
}

func newStagedOutput(outDir, tempPattern string) (*stagedOutput, error) {
	absOut, err := filepath.Abs(outDir)
	if err != nil {
		return nil, fmt.Errorf("pitr: resolve output directory: %w", err)
	}
	_, statErr := os.Stat(absOut)
	outExisted := statErr == nil
	if err := os.MkdirAll(absOut, 0o750); err != nil {
		return nil, fmt.Errorf("pitr: create output directory: %w", err)
	}
	stageDir, err := os.MkdirTemp(absOut, tempPattern)
	if err != nil {
		if !outExisted {
			_ = os.RemoveAll(absOut)
		}
		return nil, fmt.Errorf("pitr: create staging dir: %w", err)
	}
	return &stagedOutput{
		absOut:     absOut,
		stageDir:   stageDir,
		baseDir:    filepath.Join(stageDir, "base"),
		outExisted: outExisted,
	}, nil
}

func (s *stagedOutput) close() {
	_ = os.RemoveAll(s.stageDir)
	if !s.committed && !s.outExisted {
		_ = os.RemoveAll(s.absOut)
	}
}

func (s *stagedOutput) writeBaseArtifact(art BackupArtifact, data []byte) error {
	if err := ValidateKey(art.Path); err != nil {
		return fmt.Errorf("%w: invalid artifact path %q", ErrCorrupted, art.Path)
	}
	dest, err := safeJoinUnder(s.baseDir, art.Path)
	if err != nil {
		return fmt.Errorf("%w: artifact path escapes base dir: %q", ErrInvalidKey, art.Path)
	}
	if err := writeFileAtomic(dest, data); err != nil {
		return err
	}
	s.wroteBase = true
	return nil
}

func (s *stagedOutput) commitBase() (string, error) {
	if !s.wroteBase {
		return "", nil
	}
	baseDir := filepath.Join(s.absOut, "base")
	if err := os.RemoveAll(baseDir); err != nil {
		return "", fmt.Errorf("pitr: replace base output dir: %w", err)
	}
	if err := os.Rename(s.baseDir, baseDir); err != nil {
		return "", fmt.Errorf("pitr: commit staged base dir: %w", err)
	}
	return baseDir, nil
}

func commitManifest[T any](s *stagedOutput, name string, v *T, strictSync bool) (string, error) {
	raw, err := vibejson.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("pitr: marshal %s: %w", name, err)
	}
	path := filepath.Join(s.absOut, name)
	if err := writeFileAtomic(path, raw); err != nil {
		return "", err
	}
	if strictSync {
		if err := syncDir(s.absOut); err != nil {
			return "", fmt.Errorf("pitr: fsync output directory: %w", err)
		}
	} else {
		_ = syncDir(s.absOut)
	}
	s.committed = true
	return path, nil
}

func writeFileAtomic(target string, data []byte) error {
	parent := filepath.Dir(target)
	if err := os.MkdirAll(parent, 0o750); err != nil {
		return fmt.Errorf("pitr: create parent directory %q: %w", parent, err)
	}
	tmp, err := os.CreateTemp(parent, fileStoreTempPrefix)
	if err != nil {
		return fmt.Errorf("pitr: create temp file in %q: %w", parent, err)
	}
	return writeTempAndRename(tmp, tmp.Name(), target, data, false)
}
