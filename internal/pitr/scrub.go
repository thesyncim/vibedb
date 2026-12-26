package pitr

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

var snapshotArtifactMagic = [8]byte{'V', 'D', 'B', 'S', 'N', 'A', 'P', 0}

// ScrubOptions configures deep offline PITR archive verification.
type ScrubOptions struct {
	// MaxHLCGap, when > 0, flags consecutive WAL record or segment timestamps
	// separated by more than MaxHLCGap as a wal_hlc_gap finding.
	MaxHLCGap time.Duration
	// RequireMonotonicTimestamps flags any per-record backward HLC timestamp
	// movement across WAL records (cross-segment MaxTimestamp regressions are
	// always checked).
	RequireMonotonicTimestamps bool
	// BytesPerSecond and BurstBytes optionally throttle scrub I/O.
	BytesPerSecond int64
	BurstBytes     int64
	// FailOnOrphans turns orphan temp files or unreferenced blobs into findings.
	FailOnOrphans bool
}

// ScrubFinding records one exact verification failure detected by ScrubArchive.
type ScrubFinding struct {
	Kind         string `json:"kind"`
	BackupID     string `json:"backup_id,omitempty"`
	ArtifactPath string `json:"artifact_path,omitempty"`
	BlobSHA256   string `json:"blob_sha256,omitempty"`
	SegmentKey   string `json:"segment_key,omitempty"`
	LSN          uint64 `json:"lsn,omitempty"`
	Detail       string `json:"detail"`
}

// ScrubReport is the machine-readable scorecard returned by ScrubArchive.
type ScrubReport struct {
	OK                 bool             `json:"ok"`
	Owners             []string         `json:"owners"`
	BackupCount        int              `json:"backup_count"`
	Backups            []BackupSummary  `json:"backups"`
	SegmentCount       int              `json:"segment_count"`
	Segments           []SegmentSummary `json:"segments"`
	BlobsVerified      int              `json:"blobs_verified"`
	BlobsBytes         int64            `json:"blobs_bytes"`
	EarliestLSN        uint64           `json:"earliest_lsn"`
	LatestLSN          uint64           `json:"latest_lsn"`
	EarliestTimestamp  int64            `json:"earliest_timestamp_unix_nano"`
	LatestTimestamp    int64            `json:"latest_timestamp_unix_nano"`
	TotalRecords       uint64           `json:"total_records"`
	TotalArchiveBytes  int64            `json:"total_archive_bytes"`
	ChainVerified      bool             `json:"chain_verified"`
	Continuous         bool             `json:"continuous"`
	ParentChainsClosed bool             `json:"parent_chains_closed"`
	Groups             []GroupRange     `json:"groups"`
	Gaps               []ArchiveGap     `json:"gaps"`
	OrphanBlobs        []string         `json:"orphan_blobs,omitempty"`
	OrphanTempFiles    []string         `json:"orphan_temp_files,omitempty"`
	Findings           []ScrubFinding   `json:"findings"`
}

// ScrubArchive performs a deep, non-mutating, bounded-memory verification of
// every manifest, incremental parent chain, content-addressed blob (including
// inner LZ4 snapshot artifact chunks when present), and WAL segment (header,
// SHA-256, LZ4 decompression, hash chain, LSN continuity, Raft index
// continuity, and HLC timestamp continuity).
func ScrubArchive(ctx context.Context, store ObjectStore, opts ScrubOptions) (ScrubReport, error) {
	if err := ctx.Err(); err != nil {
		return ScrubReport{}, err
	}
	if store == nil {
		return ScrubReport{}, fmt.Errorf("%w: nil object store", ErrCorrupted)
	}

	limiter := NewRateLimiter(opts.BytesPerSecond, opts.BurstBytes)
	report := ScrubReport{
		Backups:            make([]BackupSummary, 0),
		Segments:           make([]SegmentSummary, 0),
		Groups:             make([]GroupRange, 0),
		Gaps:               make([]ArchiveGap, 0),
		Findings:           make([]ScrubFinding, 0),
		ChainVerified:      true,
		ParentChainsClosed: true,
	}

	owners, err := ArchiveOwners(ctx, store)
	if err != nil {
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:   "owner_metadata_corrupt",
			Detail: err.Error(),
		})
	} else {
		report.Owners = owners
	}

	// 1. Load and validate all backup manifests without stopping on first error.
	manifestObjs, err := store.List(ctx, prefixBackups)
	if err != nil {
		return ScrubReport{}, fmt.Errorf("pitr: list backup manifests: %w", err)
	}
	manifests := make([]loadedManifest, 0, len(manifestObjs))
	for _, obj := range manifestObjs {
		if err := ctx.Err(); err != nil {
			return ScrubReport{}, err
		}
		raw, getErr := store.Get(ctx, obj.Key)
		if getErr != nil {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:   "manifest_unreadable",
				Detail: fmt.Sprintf("manifest %q: %v", obj.Key, getErr),
			})
			continue
		}
		if err := limiter.WaitN(ctx, len(raw)); err != nil {
			return ScrubReport{}, err
		}
		m, decErr := UnmarshalBaseBackupManifest(raw)
		if decErr != nil {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:   "manifest_corrupt",
				Detail: fmt.Sprintf("manifest %q: %v", obj.Key, decErr),
			})
			continue
		}
		expectedKey := backupManifestObjectKey(m.BaseLSN, m.BackupID)
		if obj.Key != expectedKey {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:     "manifest_key_mismatch",
				BackupID: m.BackupID,
				LSN:      m.BaseLSN,
				Detail:   fmt.Sprintf("manifest key %q does not match expected %q", obj.Key, expectedKey),
			})
		}
		manifests = append(manifests, loadedManifest{key: obj.Key, manifest: m})
	}
	sort.Slice(manifests, func(i, j int) bool {
		if manifests[i].manifest.BaseLSN != manifests[j].manifest.BaseLSN {
			return manifests[i].manifest.BaseLSN < manifests[j].manifest.BaseLSN
		}
		if manifests[i].manifest.TimestampUnixNano != manifests[j].manifest.TimestampUnixNano {
			return manifests[i].manifest.TimestampUnixNano < manifests[j].manifest.TimestampUnixNano
		}
		return manifests[i].manifest.BackupID < manifests[j].manifest.BackupID
	})

	// 2. Verify incremental parent-chain closure across all valid manifests.
	idx := manifestIndex{manifests: manifests}
	if len(manifests) > 0 {
		idx.byID.Reserve(len(manifests))
		for i, m := range manifests {
			if idx.byID.HasString(m.manifest.BackupID) {
				report.ParentChainsClosed = false
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:     "duplicate_backup_id",
					BackupID: m.manifest.BackupID,
					Detail:   fmt.Sprintf("duplicate backup_id %q in archive", m.manifest.BackupID),
				})
				continue
			}
			idx.byID.PutString(m.manifest.BackupID, uint32(i))
		}
	}
	var visited bytemap.Set
	for _, m := range manifests {
		if m.manifest.ChainDepth == 0 {
			continue
		}
		if err := checkManifestChainForScrub(m.manifest, &idx, &visited, &report); err != nil {
			report.ParentChainsClosed = false
		}
	}

	// 3. Stream-verify every referenced artifact blob with bounded memory.
	const verifiedBlobOK uint8 = 1 << 0
	type verifiedBlobInfo struct {
		size  int64
		flags uint8
	}
	var verifiedBlobIdx bytemap.Table[uint32]
	var verifiedBlobs []verifiedBlobInfo
	readBuf := make([]byte, 64<<10)
	var snapPayloadBuf []byte

	for _, m := range manifests {
		if err := ctx.Err(); err != nil {
			return ScrubReport{}, err
		}
		var backupBytes int64
		for _, art := range m.manifest.Artifacts {
			if pos, seen := verifiedBlobIdx.GetString(art.SHA256); seen {
				cached := verifiedBlobs[pos]
				if cached.flags&verifiedBlobOK != 0 && cached.size != art.SizeBytes {
					report.Findings = append(report.Findings, ScrubFinding{
						Kind:         "blob_size_mismatch",
						BackupID:     m.manifest.BackupID,
						ArtifactPath: art.Path,
						BlobSHA256:   art.SHA256,
						Detail:       fmt.Sprintf("manifest declares %d bytes, blob has %d bytes", art.SizeBytes, cached.size),
					})
				}
				backupBytes += art.SizeBytes
				continue
			}

			size, blobFindings, snapBuf, streamErr := scrubBlobStreaming(ctx, store, limiter, m.manifest.BackupID, art, readBuf, snapPayloadBuf)
			if streamErr != nil {
				return ScrubReport{}, streamErr
			}
			snapPayloadBuf = snapBuf
			info := verifiedBlobInfo{size: size}
			if len(blobFindings) > 0 {
				report.Findings = append(report.Findings, blobFindings...)
			} else {
				info.flags = verifiedBlobOK
				report.BlobsVerified++
				report.BlobsBytes += size
				report.TotalArchiveBytes += size
			}
			verifiedBlobIdx.PutString(art.SHA256, uint32(len(verifiedBlobs)))
			verifiedBlobs = append(verifiedBlobs, info)
			backupBytes += art.SizeBytes
		}
		report.Backups = append(report.Backups, BackupSummary{
			BackupID:          m.manifest.BackupID,
			BaseLSN:           m.manifest.BaseLSN,
			TimestampUnixNano: m.manifest.TimestampUnixNano,
			BaseBackupID:      m.manifest.BaseBackupID,
			ParentBackupID:    m.manifest.ParentBackupID,
			ChainDepth:        m.manifest.ChainDepth,
			ReusedChunkCount:  m.manifest.ReusedChunkCount,
			NewChunkCount:     m.manifest.NewChunkCount,
			SavedBytes:        m.manifest.SavedBytes,
			ArtifactCount:     len(m.manifest.Artifacts),
			TotalBytes:        backupBytes,
		})
		if m.manifest.BaseLSN > report.LatestLSN {
			report.LatestLSN = m.manifest.BaseLSN
		}
		if report.EarliestTimestamp == 0 || (m.manifest.TimestampUnixNano > 0 && m.manifest.TimestampUnixNano < report.EarliestTimestamp) {
			report.EarliestTimestamp = m.manifest.TimestampUnixNano
		}
		if m.manifest.TimestampUnixNano > report.LatestTimestamp {
			report.LatestTimestamp = m.manifest.TimestampUnixNano
		}
	}
	report.BackupCount = len(report.Backups)

	// 4. Deep-verify every WAL segment (header, SHA-256, LZ4 decompression,
	// LSN continuity, hash chain, Raft index continuity, and HLC continuity).
	walObjs, err := store.List(ctx, prefixWAL)
	if err != nil {
		return ScrubReport{}, fmt.Errorf("pitr: list wal segments: %w", err)
	}
	decoder := getPooledDecoder()
	defer putPooledDecoder(decoder)
	tracker := newContinuityTracker()

	var (
		prevHdr      SegmentHeader
		prevSHA      [32]byte
		hasPrev      bool
		prevRecordTS int64
		hasPrevRecTS bool
	)

	for _, obj := range walObjs {
		if err := ctx.Err(); err != nil {
			return ScrubReport{}, err
		}
		raw, getErr := store.Get(ctx, obj.Key)
		if getErr != nil {
			report.ChainVerified = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "segment_unreadable",
				SegmentKey: obj.Key,
				Detail:     getErr.Error(),
			})
			continue
		}
		if err := limiter.WaitN(ctx, len(raw)); err != nil {
			return ScrubReport{}, err
		}

		hdr, sum, decErr := decoder.DecodeHeader(raw)
		if decErr != nil {
			report.ChainVerified = false
			kind := "segment_header_corrupt"
			if strings.Contains(decErr.Error(), "sha256") {
				kind = "segment_checksum_mismatch"
			}
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       kind,
				SegmentKey: obj.Key,
				Detail:     decErr.Error(),
			})
			continue
		}

		keyFirst, keyLast, keySegID, keyOK := parseWALSegmentObjectKey(obj.Key)
		if keyOK && (hdr.FirstLSN != keyFirst || hdr.LastLSN != keyLast || hdr.SegmentID != keySegID) {
			report.ChainVerified = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "segment_key_mismatch",
				SegmentKey: obj.Key,
				LSN:        hdr.FirstLSN,
				Detail:     fmt.Sprintf("key (%d,%d,%d) != header (%d,%d,%d)", keyFirst, keyLast, keySegID, hdr.FirstLSN, hdr.LastLSN, hdr.SegmentID),
			})
		}

		if hasPrev {
			if hdr.FirstLSN != prevHdr.LastLSN+1 {
				report.ChainVerified = false
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:       "wal_lsn_gap",
					SegmentKey: obj.Key,
					LSN:        hdr.FirstLSN,
					Detail:     fmt.Sprintf("FirstLSN=%d != previous LastLSN+1=%d", hdr.FirstLSN, prevHdr.LastLSN+1),
				})
			}
			if hdr.PrevSegmentSHA256 != prevSHA {
				report.ChainVerified = false
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:       "wal_chain_broken",
					SegmentKey: obj.Key,
					LSN:        hdr.FirstLSN,
					Detail:     "PrevSegmentSHA256 does not match prior segment",
				})
			}
			// Cross-segment HLC continuity checks.
			if prevHdr.MaxTimestamp > 0 && hdr.MaxTimestamp > 0 && hdr.MaxTimestamp < prevHdr.MaxTimestamp {
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:       "wal_hlc_regression",
					SegmentKey: obj.Key,
					LSN:        hdr.FirstLSN,
					Detail:     fmt.Sprintf("segment MaxTimestamp %d regressed below previous segment MaxTimestamp %d", hdr.MaxTimestamp, prevHdr.MaxTimestamp),
				})
			}
			if opts.MaxHLCGap > 0 && prevHdr.MaxTimestamp > 0 && hdr.MinTimestamp > prevHdr.MaxTimestamp {
				gap := time.Duration(hdr.MinTimestamp - prevHdr.MaxTimestamp)
				if gap > opts.MaxHLCGap {
					report.Findings = append(report.Findings, ScrubFinding{
						Kind:       "wal_hlc_gap",
						SegmentKey: obj.Key,
						LSN:        hdr.FirstLSN,
						Detail:     fmt.Sprintf("HLC gap %v between previous MaxTimestamp %d and MinTimestamp %d exceeds threshold %v", gap, prevHdr.MaxTimestamp, hdr.MinTimestamp, opts.MaxHLCGap),
					})
				}
			}
		} else if hdr.FirstLSN > 1 {
			if len(manifests) == 0 || manifests[0].manifest.BaseLSN < hdr.FirstLSN-1 {
				report.ChainVerified = false
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:       "wal_lsn_gap",
					SegmentKey: obj.Key,
					LSN:        hdr.FirstLSN,
					Detail:     fmt.Sprintf("first segment starts at LSN %d with no covering oldest base backup", hdr.FirstLSN),
				})
			}
		} else {
			var zeroSHA [32]byte
			if hdr.PrevSegmentSHA256 != zeroSHA {
				report.ChainVerified = false
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:       "wal_chain_broken",
					SegmentKey: obj.Key,
					LSN:        hdr.FirstLSN,
					Detail:     "genesis segment has non-zero PrevSegmentSHA256",
				})
			}
		}

		// Check against oldest covering base backup timestamp when present.
		if len(manifests) > 0 && hdr.FirstLSN > manifests[0].manifest.BaseLSN &&
			manifests[0].manifest.TimestampUnixNano > 0 && hdr.MaxTimestamp > 0 &&
			hdr.MaxTimestamp < manifests[0].manifest.TimestampUnixNano {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "wal_hlc_regression",
				SegmentKey: obj.Key,
				LSN:        hdr.FirstLSN,
				Detail:     fmt.Sprintf("segment MaxTimestamp %d precedes covering base backup %q timestamp %d", hdr.MaxTimestamp, manifests[0].manifest.BackupID, manifests[0].manifest.TimestampUnixNano),
			})
		}

		prevHdr = hdr
		prevSHA = sum
		hasPrev = true

		payloadErr := decoder.decodePayload(raw, hdr, func(rec WALRecord) error {
			if rec.TimestampUnixNano <= 0 {
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:       "wal_timestamp_invalid",
					SegmentKey: obj.Key,
					LSN:        rec.LSN,
					Detail:     fmt.Sprintf("non-positive WAL record timestamp %d", rec.TimestampUnixNano),
				})
			} else {
				if hasPrevRecTS {
					if opts.RequireMonotonicTimestamps && rec.TimestampUnixNano < prevRecordTS {
						report.Findings = append(report.Findings, ScrubFinding{
							Kind:       "wal_hlc_regression",
							SegmentKey: obj.Key,
							LSN:        rec.LSN,
							Detail:     fmt.Sprintf("record timestamp %d regressed below previous %d", rec.TimestampUnixNano, prevRecordTS),
						})
					}
					if opts.MaxHLCGap > 0 && rec.TimestampUnixNano > prevRecordTS {
						gap := time.Duration(rec.TimestampUnixNano - prevRecordTS)
						if gap > opts.MaxHLCGap {
							report.Findings = append(report.Findings, ScrubFinding{
								Kind:       "wal_hlc_gap",
								SegmentKey: obj.Key,
								LSN:        rec.LSN,
								Detail:     fmt.Sprintf("record HLC gap %v (lsn %d) exceeds threshold %v", gap, rec.LSN, opts.MaxHLCGap),
							})
						}
					}
				}
				prevRecordTS = rec.TimestampUnixNano
				hasPrevRecTS = true
			}
			gap, obsErr := tracker.observe(rec)
			if obsErr != nil {
				return obsErr
			}
			if gap != nil {
				report.Gaps = append(report.Gaps, *gap)
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:       "wal_raft_gap",
					SegmentKey: obj.Key,
					LSN:        gap.LSN,
					Detail:     fmt.Sprintf("group %q missing Raft indexes %d..%d (recorded=%t)", gap.Group, gap.FromIndex, gap.ToIndex, gap.Recorded),
				})
			}
			return nil
		})
		if payloadErr != nil {
			report.ChainVerified = false
			kind := "segment_payload_corrupt"
			if strings.Contains(payloadErr.Error(), "lz4") {
				kind = "segment_lz4_corrupt"
			}
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       kind,
				SegmentKey: obj.Key,
				LSN:        hdr.FirstLSN,
				Detail:     payloadErr.Error(),
			})
			continue
		}

		report.Segments = append(report.Segments, SegmentSummary{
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
		report.TotalRecords += uint64(hdr.RecordCount)
		report.TotalArchiveBytes += int64(len(raw))
		if report.EarliestLSN == 0 || hdr.FirstLSN < report.EarliestLSN {
			report.EarliestLSN = hdr.FirstLSN
		}
		if hdr.LastLSN > report.LatestLSN {
			report.LatestLSN = hdr.LastLSN
		}
		if report.EarliestTimestamp == 0 || (hdr.MinTimestamp > 0 && hdr.MinTimestamp < report.EarliestTimestamp) {
			report.EarliestTimestamp = hdr.MinTimestamp
		}
		if hdr.MaxTimestamp > report.LatestTimestamp {
			report.LatestTimestamp = hdr.MaxTimestamp
		}
	}

	report.SegmentCount = len(report.Segments)
	if report.EarliestLSN == 0 && len(manifests) > 0 {
		report.EarliestLSN = manifests[0].manifest.BaseLSN
	}
	report.Groups = tracker.ranges()
	report.Continuous = len(report.Gaps) == 0

	// 5. Discover orphan blobs and orphan temp files (read-only).
	if blobObjs, listErr := store.List(ctx, prefixBlobs); listErr == nil {
		for _, obj := range blobObjs {
			digest := strings.TrimPrefix(obj.Key, prefixBlobs)
			if !verifiedBlobIdx.HasString(digest) {
				report.OrphanBlobs = append(report.OrphanBlobs, obj.Key)
				if opts.FailOnOrphans {
					report.Findings = append(report.Findings, ScrubFinding{
						Kind:       "orphan_blob",
						BlobSHA256: digest,
						Detail:     fmt.Sprintf("blob %q is not referenced by any backup manifest", obj.Key),
					})
				}
			}
		}
	}
	if fsStore, ok := unwrapFileStore(store); ok {
		if temps, tErr := fsStore.ListTempFiles(ctx); tErr == nil {
			for _, tmp := range temps {
				report.OrphanTempFiles = append(report.OrphanTempFiles, tmp.Key)
				if opts.FailOnOrphans {
					report.Findings = append(report.Findings, ScrubFinding{
						Kind:   "orphan_temp_file",
						Detail: fmt.Sprintf("unfinished temporary upload file %q", tmp.Key),
					})
				}
			}
		}
	}

	report.OK = len(report.Findings) == 0
	return report, nil
}

func unwrapFileStore(store ObjectStore) (*FileStore, bool) {
	for store != nil {
		if fs, ok := store.(*FileStore); ok {
			return fs, true
		}
		if rs, ok := store.(*ResilientStore); ok {
			store = rs.inner
			continue
		}
		return nil, false
	}
	return nil, false
}

func checkManifestChainForScrub(m *BaseBackupManifest, idx *manifestIndex, visited *bytemap.Set, report *ScrubReport) error {
	visited.Reset()
	cur := m
	for {
		if !visited.AddString(cur.BackupID) {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:     "chain_cycle",
				BackupID: m.BackupID,
				Detail:   fmt.Sprintf("incremental backup %q parent chain cycles at %q", m.BackupID, cur.BackupID),
			})
			return ErrInvalidChain
		}
		if cur.ChainDepth == 0 {
			if cur.BackupID != m.BaseBackupID {
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:     "broken_chain",
					BackupID: m.BackupID,
					Detail:   fmt.Sprintf("backup %q base_backup_id=%q does not match root %q", m.BackupID, m.BaseBackupID, cur.BackupID),
				})
				return ErrInvalidChain
			}
			return nil
		}
		parent, ok := idx.get(cur.ParentBackupID)
		if !ok {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:     "missing_parent",
				BackupID: cur.BackupID,
				Detail:   fmt.Sprintf("incremental backup %q references missing parent %q", cur.BackupID, cur.ParentBackupID),
			})
			return ErrInvalidChain
		}
		if cur.ChainDepth != parent.ChainDepth+1 {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:     "broken_chain",
				BackupID: cur.BackupID,
				Detail:   fmt.Sprintf("backup %q chain_depth=%d != parent %q chain_depth+1 (%d)", cur.BackupID, cur.ChainDepth, parent.BackupID, parent.ChainDepth+1),
			})
			return ErrInvalidChain
		}
		if cur.BaseLSN < parent.BaseLSN {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:     "broken_chain",
				BackupID: cur.BackupID,
				LSN:      cur.BaseLSN,
				Detail:   fmt.Sprintf("backup %q base_lsn=%d precedes parent %q base_lsn=%d", cur.BackupID, cur.BaseLSN, parent.BackupID, parent.BaseLSN),
			})
			return ErrInvalidChain
		}
		cur = parent
	}
}

func scrubBlobStreaming(
	ctx context.Context,
	store ObjectStore,
	limiter *RateLimiter,
	backupID string,
	art BackupArtifact,
	readBuf []byte,
	snapPayloadBuf []byte,
) (int64, []ScrubFinding, []byte, error) {
	bKey := blobObjectKey(art.SHA256)
	var (
		rc  io.ReadCloser
		err error
	)
	if streaming, ok := store.(StreamingObjectStore); ok {
		rc, _, err = streaming.Open(ctx, bKey)
	} else {
		var data []byte
		data, err = store.Get(ctx, bKey)
		if err == nil {
			rc = io.NopCloser(bytes.NewReader(data))
		}
	}
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return 0, []ScrubFinding{{
				Kind:         "missing_blob",
				BackupID:     backupID,
				ArtifactPath: art.Path,
				BlobSHA256:   art.SHA256,
				Detail:       fmt.Sprintf("missing artifact blob %q for %q", art.SHA256, art.Path),
			}}, snapPayloadBuf, nil
		}
		if ctx.Err() != nil {
			return 0, nil, snapPayloadBuf, ctx.Err()
		}
		return 0, []ScrubFinding{{
			Kind:         "blob_unreadable",
			BackupID:     backupID,
			ArtifactPath: art.Path,
			BlobSHA256:   art.SHA256,
			Detail:       fmt.Sprintf("read blob %q: %v", bKey, err),
		}}, snapPayloadBuf, nil
	}

	h := sha256Pool.Get().(hash.Hash)
	h.Reset()
	defer sha256Pool.Put(h)
	var (
		totalSize int64
		magic     [8]byte
		magicLen  int
	)
	for {
		if err := ctx.Err(); err != nil {
			_ = rc.Close()
			return totalSize, nil, snapPayloadBuf, err
		}
		n, readErr := rc.Read(readBuf)
		if n > 0 {
			if err := limiter.WaitN(ctx, n); err != nil {
				_ = rc.Close()
				return totalSize, nil, snapPayloadBuf, err
			}
			if magicLen < len(magic) {
				copied := copy(magic[magicLen:], readBuf[:n])
				magicLen += copied
			}
			_, _ = h.Write(readBuf[:n])
			totalSize += int64(n)
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			_ = rc.Close()
			return totalSize, []ScrubFinding{{
				Kind:         "blob_unreadable",
				BackupID:     backupID,
				ArtifactPath: art.Path,
				BlobSHA256:   art.SHA256,
				Detail:       fmt.Sprintf("stream blob %q: %v", bKey, readErr),
			}}, snapPayloadBuf, nil
		}
	}
	closeErr := rc.Close()
	if closeErr != nil {
		return totalSize, []ScrubFinding{{
			Kind:         "blob_unreadable",
			BackupID:     backupID,
			ArtifactPath: art.Path,
			BlobSHA256:   art.SHA256,
			Detail:       fmt.Sprintf("close blob %q: %v", bKey, closeErr),
		}}, snapPayloadBuf, nil
	}

	var findings []ScrubFinding
	if totalSize != art.SizeBytes {
		findings = append(findings, ScrubFinding{
			Kind:         "blob_size_mismatch",
			BackupID:     backupID,
			ArtifactPath: art.Path,
			BlobSHA256:   art.SHA256,
			Detail:       fmt.Sprintf("artifact %q size mismatch: manifest=%d actual=%d", art.Path, art.SizeBytes, totalSize),
		})
	}
	var sum [32]byte
	h.Sum(sum[:0])
	actualSHA := hex.EncodeToString(sum[:])
	if actualSHA != art.SHA256 {
		findings = append(findings, ScrubFinding{
			Kind:         "blob_checksum_mismatch",
			BackupID:     backupID,
			ArtifactPath: art.Path,
			BlobSHA256:   art.SHA256,
			Detail:       fmt.Sprintf("artifact %q sha256 mismatch: manifest=%s actual=%s", art.Path, art.SHA256, actualSHA),
		})
	}

	// If this blob is a replicatedstate snapshot artifact (VDBSNAP\x00), verify
	// its internal framing, LZ4 chunks, and footer with bounded streaming RAM.
	if len(findings) == 0 && magicLen == len(magic) && magic == snapshotArtifactMagic {
		var snapRC io.ReadCloser
		var openErr error
		if streaming, ok := store.(StreamingObjectStore); ok {
			snapRC, _, openErr = streaming.Open(ctx, bKey)
		} else {
			data, getErr := store.Get(ctx, bKey)
			openErr = getErr
			if getErr == nil {
				snapRC = io.NopCloser(bytes.NewReader(data))
			}
		}
		if openErr != nil {
			findings = append(findings, ScrubFinding{
				Kind:         "blob_snapshot_corrupt",
				BackupID:     backupID,
				ArtifactPath: art.Path,
				BlobSHA256:   art.SHA256,
				Detail:       fmt.Sprintf("reopen snapshot blob %q: %v", bKey, openErr),
			})
		} else {
			if snapPayloadBuf == nil {
				snapPayloadBuf = make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes)
			}
			throttled := &throttledReadCloser{ctx: ctx, inner: snapRC, limiter: limiter}
			_, verifyErr := replicatedstate.VerifySnapshotArtifact(throttled, replicatedstate.SnapshotArtifactCallbacks{
				PayloadBuffer: snapPayloadBuf,
			})
			_ = snapRC.Close()
			if verifyErr != nil {
				if ctx.Err() != nil {
					return totalSize, nil, snapPayloadBuf, ctx.Err()
				}
				findings = append(findings, ScrubFinding{
					Kind:         "blob_snapshot_corrupt",
					BackupID:     backupID,
					ArtifactPath: art.Path,
					BlobSHA256:   art.SHA256,
					Detail:       fmt.Sprintf("snapshot artifact %q internal/LZ4 verification failed: %v", art.Path, verifyErr),
				})
			}
		}
	}

	return totalSize, findings, snapPayloadBuf, nil
}
