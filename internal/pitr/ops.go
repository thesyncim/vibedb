package pitr

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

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
		cfg := StoreConfig{
			S3Bucket:          u.Host,
			S3Prefix:          prefix,
			S3Endpoint:        firstNonEmptyEnv("PITR_S3_ENDPOINT", "AWS_ENDPOINT_URL"),
			S3Region:          firstNonEmptyEnv("PITR_S3_REGION", "AWS_REGION", "AWS_DEFAULT_REGION"),
			S3AccessKeyID:     os.Getenv("AWS_ACCESS_KEY_ID"),
			S3SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
			S3SessionToken:    os.Getenv("AWS_SESSION_TOKEN"),
			S3UsePathStyle:    parseEnvBool("PITR_S3_PATH_STYLE"),
		}
		if cfg.S3Region == "" {
			cfg.S3Region = "us-east-1"
		}
		if cfg.S3Endpoint == "" {
			cfg.S3Endpoint = fmt.Sprintf("https://s3.%s.amazonaws.com", cfg.S3Region)
		}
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
		endpoint := strings.TrimSpace(cfg.S3Endpoint)
		if endpoint == "" {
			endpoint = firstNonEmptyEnv("PITR_S3_ENDPOINT", "AWS_ENDPOINT_URL")
		}
		region := strings.TrimSpace(cfg.S3Region)
		if region == "" {
			region = firstNonEmptyEnv("PITR_S3_REGION", "AWS_REGION", "AWS_DEFAULT_REGION")
		}
		if region == "" {
			region = "us-east-1"
		}
		if endpoint == "" {
			endpoint = fmt.Sprintf("https://s3.%s.amazonaws.com", region)
		}
		accessKey := strings.TrimSpace(cfg.S3AccessKeyID)
		if accessKey == "" {
			accessKey = os.Getenv("AWS_ACCESS_KEY_ID")
		}
		secretKey := strings.TrimSpace(cfg.S3SecretAccessKey)
		if secretKey == "" {
			secretKey = os.Getenv("AWS_SECRET_ACCESS_KEY")
		}
		sessionToken := strings.TrimSpace(cfg.S3SessionToken)
		if sessionToken == "" {
			sessionToken = os.Getenv("AWS_SESSION_TOKEN")
		}
		return NewS3Store(S3Config{
			Endpoint:        endpoint,
			Region:          region,
			Bucket:          bucket,
			Prefix:          cfg.S3Prefix,
			AccessKeyID:     accessKey,
			SecretAccessKey: secretKey,
			SessionToken:    sessionToken,
			UsePathStyle:    cfg.S3UsePathStyle || parseEnvBool("PITR_S3_PATH_STYLE"),
			Transport:       cfg.S3Transport,
		})
	}
	return nil, fmt.Errorf("pitr: neither archive dir nor s3 bucket configured")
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
	v := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	return v == "1" || v == "true" || v == "yes"
}

// BackupSummary describes a verified base backup in an archive.
type BackupSummary struct {
	BackupID          string `json:"backup_id"`
	BaseLSN           uint64 `json:"base_lsn"`
	TimestampUnixNano int64  `json:"timestamp_unix_nano"`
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

// ArchiveStatus summarizes the verified contents and cryptographic chain state of a PITR archive.
type ArchiveStatus struct {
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
	if err := ctx.Err(); err != nil {
		return ArchiveStatus{}, err
	}
	if store == nil {
		return ArchiveStatus{}, fmt.Errorf("%w: nil object store", ErrCorrupted)
	}

	manifests, err := loadAllManifests(ctx, store)
	if err != nil {
		return ArchiveStatus{}, err
	}

	status := ArchiveStatus{
		Backups:  make([]BackupSummary, 0, len(manifests)),
		Segments: make([]SegmentSummary, 0),
	}

	verifiedBlobs := make(map[string]int64)
	for _, m := range manifests {
		if err := ctx.Err(); err != nil {
			return ArchiveStatus{}, err
		}
		var backupBytes int64
		for _, art := range m.manifest.Artifacts {
			if cachedSize, ok := verifiedBlobs[art.SHA256]; ok {
				if cachedSize != art.SizeBytes {
					return ArchiveStatus{}, fmt.Errorf("%w: artifact %q size mismatch: manifest=%d actual=%d",
						ErrCorrupted, art.Path, art.SizeBytes, cachedSize)
				}
				backupBytes += art.SizeBytes
				continue
			}
			bKey := blobObjectKey(art.SHA256)
			data, err := store.Get(ctx, bKey)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					return ArchiveStatus{}, fmt.Errorf("%w: missing backup artifact blob %q for %q", ErrCorrupted, art.SHA256, art.Path)
				}
				return ArchiveStatus{}, fmt.Errorf("pitr: read backup artifact blob %q: %w", bKey, err)
			}
			if int64(len(data)) != art.SizeBytes {
				return ArchiveStatus{}, fmt.Errorf("%w: artifact %q size mismatch: manifest=%d actual=%d",
					ErrCorrupted, art.Path, art.SizeBytes, len(data))
			}
			actualSHA := sha256Hex(data)
			if actualSHA != art.SHA256 {
				return ArchiveStatus{}, fmt.Errorf("%w: artifact %q sha256 mismatch: manifest=%s actual=%s",
					ErrCorrupted, art.Path, art.SHA256, actualSHA)
			}
			verifiedBlobs[art.SHA256] = int64(len(data))
			status.TotalArchiveBytes += int64(len(data))
			backupBytes += art.SizeBytes
		}
		status.Backups = append(status.Backups, BackupSummary{
			BackupID:          m.manifest.BackupID,
			BaseLSN:           m.manifest.BaseLSN,
			TimestampUnixNano: m.manifest.TimestampUnixNano,
			ArtifactCount:     len(m.manifest.Artifacts),
			TotalBytes:        backupBytes,
		})
		if m.manifest.BaseLSN > status.LatestLSN {
			status.LatestLSN = m.manifest.BaseLSN
		}
		if status.EarliestTimestamp == 0 || (m.manifest.TimestampUnixNano > 0 && m.manifest.TimestampUnixNano < status.EarliestTimestamp) {
			status.EarliestTimestamp = m.manifest.TimestampUnixNano
		}
		if m.manifest.TimestampUnixNano > status.LatestTimestamp {
			status.LatestTimestamp = m.manifest.TimestampUnixNano
		}
	}
	status.BackupCount = len(status.Backups)

	walObjs, err := store.List(ctx, prefixWAL)
	if err != nil {
		return ArchiveStatus{}, fmt.Errorf("pitr: list wal segments: %w", err)
	}

	decoder := getPooledDecoder()
	defer putPooledDecoder(decoder)

	var prevHdr SegmentHeader
	var prevSHA [32]byte
	hasPrev := false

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
		if keyOK && (hdr.FirstLSN != keyFirst || hdr.LastLSN != keyLast || hdr.SegmentID != keySegID) {
			return ArchiveStatus{}, fmt.Errorf("%w: segment %q key metadata (%d,%d,%d) != header (%d,%d,%d)",
				ErrCorrupted, obj.Key, keyFirst, keyLast, keySegID, hdr.FirstLSN, hdr.LastLSN, hdr.SegmentID)
		}

		if hasPrev {
			if hdr.FirstLSN != prevHdr.LastLSN+1 {
				return ArchiveStatus{}, fmt.Errorf("%w: segment %q FirstLSN=%d != prev LastLSN+1=%d",
					ErrLSNGap, obj.Key, hdr.FirstLSN, prevHdr.LastLSN+1)
			}
			if hdr.PrevSegmentSHA256 != prevSHA {
				return ArchiveStatus{}, fmt.Errorf("%w: segment %q PrevSegmentSHA256 mismatch", ErrChainBroken, obj.Key)
			}
		} else if hdr.FirstLSN > 1 {
			// A non-genesis first WAL segment is valid only when the oldest retained
			// base backup covers FirstLSN-1 (e.g., after PruneBefore removed older
			// segments). Checking only manifests[0] ensures a deleted early segment
			// is never masked by a newer base backup.
			if len(manifests) == 0 || manifests[0].manifest.BaseLSN < hdr.FirstLSN-1 {
				return ArchiveStatus{}, fmt.Errorf("%w: first segment %q starts at LSN %d with no covering oldest base backup",
					ErrLSNGap, obj.Key, hdr.FirstLSN)
			}
		} else {
			var zeroSHA [32]byte
			if hdr.PrevSegmentSHA256 != zeroSHA {
				return ArchiveStatus{}, fmt.Errorf("%w: genesis segment %q must have zero PrevSegmentSHA256",
					ErrChainBroken, obj.Key)
			}
		}

		prevHdr = hdr
		prevSHA = sum
		hasPrev = true

		status.Segments = append(status.Segments, SegmentSummary{
			Key:               obj.Key,
			SegmentID:         hdr.SegmentID,
			FirstLSN:          hdr.FirstLSN,
			LastLSN:           hdr.LastLSN,
			MinTimestamp:      hdr.MinTimestamp,
			MaxTimestamp:      hdr.MaxTimestamp,
			RecordCount:       hdr.RecordCount,
			SizeBytes:         int64(len(raw)),
			UncompressedBytes: hdr.UncompressedLen,
			Compression:       compressionName(hdr.Compression),
			SHA256:            hex.EncodeToString(sum[:]),
		})
		status.TotalRecords += uint64(hdr.RecordCount)
		status.TotalArchiveBytes += int64(len(raw))

		if status.EarliestLSN == 0 || hdr.FirstLSN < status.EarliestLSN {
			status.EarliestLSN = hdr.FirstLSN
		}
		if hdr.LastLSN > status.LatestLSN {
			status.LatestLSN = hdr.LastLSN
		}
		if status.EarliestTimestamp == 0 || (hdr.MinTimestamp > 0 && hdr.MinTimestamp < status.EarliestTimestamp) {
			status.EarliestTimestamp = hdr.MinTimestamp
		}
		if hdr.MaxTimestamp > status.LatestTimestamp {
			status.LatestTimestamp = hdr.MaxTimestamp
		}
	}

	status.SegmentCount = len(status.Segments)
	if status.EarliestLSN == 0 && len(manifests) > 0 {
		status.EarliestLSN = manifests[0].manifest.BaseLSN
	}
	status.ChainVerified = true
	return status, nil
}

// PruneBeforeTime resolves cutoffUnixNano to the highest archived LSN with
// timestamp <= cutoffUnixNano and delegates to PruneBefore.
func PruneBeforeTime(ctx context.Context, store ObjectStore, cutoffUnixNano int64) (PruneResult, uint64, error) {
	if err := ctx.Err(); err != nil {
		return PruneResult{}, 0, err
	}
	if store == nil {
		return PruneResult{}, 0, fmt.Errorf("%w: nil object store", ErrCorrupted)
	}

	manifests, err := loadAllManifests(ctx, store)
	if err != nil {
		return PruneResult{}, 0, err
	}
	var cutoffLSN uint64
	found := false
	for _, m := range manifests {
		if m.manifest.TimestampUnixNano <= cutoffUnixNano {
			if !found || m.manifest.BaseLSN > cutoffLSN {
				cutoffLSN = m.manifest.BaseLSN
				found = true
			}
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
			if !found || hdr.LastLSN > cutoffLSN {
				cutoffLSN = hdr.LastLSN
				found = true
			}
			continue
		}
		if err := decoder.decodePayload(raw, hdr, func(rec WALRecord) error {
			if rec.TimestampUnixNano <= cutoffUnixNano {
				if !found || rec.LSN > cutoffLSN {
					cutoffLSN = rec.LSN
					found = true
				}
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

// RestoredState is the canonical vibejson wrapper written to state.vibejson.
type RestoredState struct {
	Entries []RestoredEntry `json:"entries"`
}

// RestoredEntry represents a surviving key-value entry materialized by RestoreToDir.
type RestoredEntry struct {
	Key               string `json:"key"`
	Value             string `json:"value,omitempty"`
	KeyHex            string `json:"key_hex"`
	ValueHex          string `json:"value_hex"`
	LSN               uint64 `json:"lsn"`
	TimestampUnixNano int64  `json:"timestamp_unix_nano"`
}

// RestoreManifest describes a completed point-in-time restore written to an output directory.
type RestoreManifest struct {
	Version                 int    `json:"version"`
	BackupID                string `json:"backup_id"`
	BaseLSN                 uint64 `json:"base_lsn"`
	RecoveredLSN            uint64 `json:"recovered_lsn"`
	SegmentsReplayed        int    `json:"segments_replayed"`
	RecordsReplayed         int64  `json:"records_replayed"`
	TargetKind              string `json:"target_kind"`
	TargetLSN               uint64 `json:"target_lsn,omitempty"`
	TargetTimestampUnixNano int64  `json:"target_timestamp_unix_nano,omitempty"`
	RestoredAtUnixNano      int64  `json:"restored_at_unix_nano"`
	StateEntryCount         int    `json:"state_entry_count"`
	StateSHA256             string `json:"state_sha256"`
}

// RestoreDirResult reports the outputs written by RestoreToDir.
type RestoreDirResult struct {
	Recovery        RecoveryResult
	ManifestPath    string
	StatePath       string
	WALReplayPath   string
	BaseDir         string
	StateEntryCount int
	StateSHA256     string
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

type stateValue struct {
	key               []byte
	value             []byte
	lsn               uint64
	timestampUnixNano int64
}

// RestoreToDir performs a cryptographically verified point-in-time recovery from store
// up to target and materializes the verified base artifacts, replayed WAL segment,
// deterministic key-value state snapshot, and restore manifest into outDir.
// On any integrity, chain, or target error, RestoreToDir fails closed without writing
// restore_manifest.vibejson.
func RestoreToDir(ctx context.Context, store ObjectStore, target RecoveryTarget, outDir string) (RestoreDirResult, error) {
	if err := ctx.Err(); err != nil {
		return RestoreDirResult{}, err
	}
	if store == nil {
		return RestoreDirResult{}, fmt.Errorf("%w: nil object store", ErrCorrupted)
	}
	if strings.TrimSpace(outDir) == "" {
		return RestoreDirResult{}, fmt.Errorf("%w: empty output directory", ErrInvalidKey)
	}
	absOut, err := filepath.Abs(outDir)
	if err != nil {
		return RestoreDirResult{}, fmt.Errorf("pitr: resolve output directory: %w", err)
	}
	_, statErr := os.Stat(absOut)
	outExisted := statErr == nil
	if err := os.MkdirAll(absOut, 0o750); err != nil {
		return RestoreDirResult{}, fmt.Errorf("pitr: create output directory: %w", err)
	}
	committed := false
	defer func() {
		if !committed && !outExisted {
			_ = os.RemoveAll(absOut)
		}
	}()

	stageDir, err := os.MkdirTemp(absOut, ".pitr-restore-stage-*")
	if err != nil {
		return RestoreDirResult{}, fmt.Errorf("pitr: create restore staging dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(stageDir)
	}()

	stageBaseDir := filepath.Join(stageDir, "base")
	baseDir := filepath.Join(absOut, "base")
	wroteBaseArtifact := false
	state := make(map[string]stateValue)
	replayEnc := NewSegmentEncoder()
	replayEnc.Reset(1, [32]byte{}, DefaultCompression)

	replayer := NewReplayer(store)
	recRes, err := replayer.Recover(ctx, target,
		func(art BackupArtifact, data []byte) error {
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
			wroteBaseArtifact = true
			// If the base backup includes a canonical state.vibejson snapshot, seed the
			// materialized state from it before WAL replay applies subsequent mutations.
			if art.Path == "state.vibejson" {
				var baseState RestoredState
				if unmarshalErr := vibejson.Unmarshal(data, &baseState); unmarshalErr == nil {
					for _, e := range baseState.Entries {
						kb, kErr := hex.DecodeString(e.KeyHex)
						if kErr != nil {
							kb = []byte(e.Key)
						}
						vb, vErr := hex.DecodeString(e.ValueHex)
						if vErr != nil {
							vb = []byte(e.Value)
						}
						state[string(kb)] = stateValue{
							key:               kb,
							value:             vb,
							lsn:               e.LSN,
							timestampUnixNano: e.TimestampUnixNano,
						}
					}
				}
			}
			return nil
		},
		func(rec WALRecord) error {
			kCopy := append([]byte(nil), rec.Key...)
			var vCopy []byte
			if len(rec.Value) > 0 {
				vCopy = append([]byte(nil), rec.Value...)
			}
			switch rec.Kind {
			case RecordPut:
				state[string(kCopy)] = stateValue{
					key:               kCopy,
					value:             vCopy,
					lsn:               rec.LSN,
					timestampUnixNano: rec.TimestampUnixNano,
				}
			case RecordDelete:
				delete(state, string(kCopy))
			}
			return replayEnc.AppendRecord(WALRecord{
				LSN:               rec.LSN,
				TimestampUnixNano: rec.TimestampUnixNano,
				Kind:              rec.Kind,
				Key:               kCopy,
				Value:             vCopy,
			})
		},
	)
	if err != nil {
		return RestoreDirResult{}, err
	}

	if wroteBaseArtifact {
		if err := os.RemoveAll(baseDir); err != nil {
			return RestoreDirResult{}, fmt.Errorf("pitr: replace base output dir: %w", err)
		}
		if err := os.Rename(stageBaseDir, baseDir); err != nil {
			return RestoreDirResult{}, fmt.Errorf("pitr: commit staged base dir: %w", err)
		}
		_ = syncDir(absOut)
	}

	var walReplayPath string
	if recRes.RecordsReplayed > 0 {
		segBytes, _, encErr := replayEnc.Finalize()
		if encErr != nil {
			return RestoreDirResult{}, fmt.Errorf("pitr: encode replayed WAL segment: %w", encErr)
		}
		walReplayPath = filepath.Join(absOut, "wal_replay.vpit")
		if err := writeFileAtomic(walReplayPath, segBytes); err != nil {
			return RestoreDirResult{}, err
		}
	}

	keys := make([]string, 0, len(state))
	for k := range state {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	entries := make([]RestoredEntry, 0, len(keys))
	for _, k := range keys {
		sv := state[k]
		entry := RestoredEntry{
			KeyHex:            hex.EncodeToString(sv.key),
			ValueHex:          hex.EncodeToString(sv.value),
			LSN:               sv.lsn,
			TimestampUnixNano: sv.timestampUnixNano,
		}
		if utf8.Valid(sv.key) {
			entry.Key = string(sv.key)
		} else {
			entry.Key = entry.KeyHex
		}
		if utf8.Valid(sv.value) {
			entry.Value = string(sv.value)
		}
		entries = append(entries, entry)
	}

	stateDoc := RestoredState{Entries: entries}
	stateRaw, err := vibejson.Marshal(&stateDoc)
	if err != nil {
		return RestoreDirResult{}, fmt.Errorf("pitr: marshal restored state: %w", err)
	}
	stateSHA := sha256Hex(stateRaw)
	statePath := filepath.Join(absOut, "state.vibejson")
	if err := writeFileAtomic(statePath, stateRaw); err != nil {
		return RestoreDirResult{}, err
	}

	manifest := RestoreManifest{
		Version:                 manifestFormatVersion,
		BackupID:                recRes.BackupID,
		BaseLSN:                 recRes.BaseLSN,
		RecoveredLSN:            recRes.RecoveredLSN,
		SegmentsReplayed:        recRes.SegmentsReplayed,
		RecordsReplayed:         recRes.RecordsReplayed,
		TargetKind:              targetKindName(target.Kind),
		TargetLSN:               target.LSN,
		TargetTimestampUnixNano: target.TimestampUnixNano,
		RestoredAtUnixNano:      time.Now().UTC().UnixNano(),
		StateEntryCount:         len(entries),
		StateSHA256:             stateSHA,
	}
	manifestRaw, err := vibejson.Marshal(&manifest)
	if err != nil {
		return RestoreDirResult{}, fmt.Errorf("pitr: marshal restore manifest: %w", err)
	}
	manifestPath := filepath.Join(absOut, "restore_manifest.vibejson")
	if err := writeFileAtomic(manifestPath, manifestRaw); err != nil {
		return RestoreDirResult{}, err
	}
	committed = true

	return RestoreDirResult{
		Recovery:        recRes,
		ManifestPath:    manifestPath,
		StatePath:       statePath,
		WALReplayPath:   walReplayPath,
		BaseDir:         baseDir,
		StateEntryCount: len(entries),
		StateSHA256:     stateSHA,
	}, nil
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
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if len(data) > 0 {
		n, err := tmp.Write(data)
		if err != nil {
			_ = tmp.Close()
			return fmt.Errorf("pitr: write temp file %q: %w", tmpPath, err)
		}
		if n != len(data) {
			_ = tmp.Close()
			return fmt.Errorf("pitr: short write %q: %d != %d", tmpPath, n, len(data))
		}
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("pitr: fsync temp file %q: %w", tmpPath, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("pitr: close temp file %q: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, target); err != nil {
		return fmt.Errorf("pitr: rename %q -> %q: %w", tmpPath, target, err)
	}
	cleanup = false
	_ = syncDir(parent)
	return nil
}

// ComputeSHA256Hex returns the lowercase hex SHA-256 digest of data.
func ComputeSHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
