package pitr

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/ratelimit"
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
	if err := validateOutputOp(ctx, store, 0); err != nil {
		return ScrubReport{}, err
	}

	limiter := ratelimit.NewBandwidth(opts.BytesPerSecond, opts.BurstBytes)
	report := ScrubReport{
		Backups: make([]BackupSummary, 0), Segments: make([]SegmentSummary, 0),
		Groups: make([]GroupRange, 0), Gaps: make([]ArchiveGap, 0), Findings: make([]ScrubFinding, 0),
		ChainVerified: true, ParentChainsClosed: true,
	}

	addFinding := func(kind, segKey string, lsn uint64, detail string) {
		report.Findings = append(report.Findings, ScrubFinding{Kind: kind, SegmentKey: segKey, LSN: lsn, Detail: detail})
	}
	checkHLCGap := func(segKey string, lsn uint64, fromTS, toTS int64, label string) {
		if opts.MaxHLCGap > 0 && fromTS > 0 && toTS > fromTS {
			if gap := time.Duration(toTS - fromTS); gap > opts.MaxHLCGap {
				addFinding("wal_hlc_gap", segKey, lsn, fmt.Sprintf("%s %v (%d -> %d) exceeds threshold %v", label, gap, fromTS, toTS, opts.MaxHLCGap))
			}
		}
	}

	if owners, err := ArchiveOwners(ctx, store); err != nil {
		addFinding("owner_metadata_corrupt", "", 0, err.Error())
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
			addFinding("manifest_unreadable", "", 0, fmt.Sprintf("manifest %q: %v", obj.Key, getErr))
			continue
		}
		if !limiter.WaitBytes(ctx, len(raw)) {
			return ScrubReport{}, ctx.Err()
		}
		m, decErr := UnmarshalBaseBackupManifest(raw)
		if decErr != nil {
			addFinding("manifest_corrupt", "", 0, fmt.Sprintf("manifest %q: %v", obj.Key, decErr))
			continue
		}
		if expectedKey := backupManifestObjectKey(m.BaseLSN, m.BackupID); obj.Key != expectedKey {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind: "manifest_key_mismatch", BackupID: m.BackupID, LSN: m.BaseLSN,
				Detail: fmt.Sprintf("manifest key %q does not match expected %q", obj.Key, expectedKey),
			})
		}
		manifests = append(manifests, loadedManifest{key: obj.Key, manifest: m})
	}
	sortManifests(manifests)

	// 2. Verify incremental parent-chain closure across all valid manifests.
	idx := buildManifestIndexWithDup(manifests, func(backupID string) {
		report.ParentChainsClosed = false
		report.Findings = append(report.Findings, ScrubFinding{
			Kind: "duplicate_backup_id", BackupID: backupID,
			Detail: fmt.Sprintf("duplicate backup_id %q in archive", backupID),
		})
	})
	var visited bytemap.Set
	for _, m := range manifests {
		if m.manifest.ChainDepth == 0 {
			continue
		}
		if _, finding, err := walkManifestChain(m.manifest, &idx, &visited); err != nil {
			report.ParentChainsClosed = false
			report.Findings = append(report.Findings, finding)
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
	stats := archiveStats{
		backups:  make([]BackupSummary, 0, len(manifests)),
		segments: make([]SegmentSummary, 0),
	}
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
				stats.totalArchiveBytes += size
			}
			verifiedBlobIdx.PutString(art.SHA256, uint32(len(verifiedBlobs)))
			verifiedBlobs = append(verifiedBlobs, info)
			backupBytes += art.SizeBytes
		}
		stats.recordBackup(m.manifest, backupBytes)
	}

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
		chain        walChainValidator
		oldestBase   uint64
		prevRecordTS int64
		hasPrevRecTS bool
	)
	if len(manifests) > 0 {
		oldestBase = manifests[0].manifest.BaseLSN
	}

	for _, obj := range walObjs {
		if err := ctx.Err(); err != nil {
			return ScrubReport{}, err
		}
		raw, getErr := store.Get(ctx, obj.Key)
		if getErr != nil {
			report.ChainVerified = false
			addFinding("segment_unreadable", obj.Key, 0, getErr.Error())
			continue
		}
		if !limiter.WaitBytes(ctx, len(raw)) {
			return ScrubReport{}, ctx.Err()
		}

		hdr, sum, decErr := decoder.DecodeHeader(raw)
		if decErr != nil {
			report.ChainVerified = false
			kind := "segment_header_corrupt"
			if strings.Contains(decErr.Error(), "sha256") {
				kind = "segment_checksum_mismatch"
			}
			addFinding(kind, obj.Key, 0, decErr.Error())
			continue
		}

		keyFirst, keyLast, keySegID, keyOK := parseWALSegmentObjectKey(obj.Key)
		if keyErr := verifySegmentKeyMeta(obj.Key, hdr, keyFirst, keyLast, keySegID, keyOK); keyErr != nil {
			report.ChainVerified = false
			addFinding("segment_key_mismatch", obj.Key, hdr.FirstLSN, keyErr.Error())
		}

		if chain.hasPrev {
			if chain.prevHdr.MaxTimestamp > 0 && hdr.MaxTimestamp > 0 && hdr.MaxTimestamp < chain.prevHdr.MaxTimestamp {
				addFinding("wal_hlc_regression", obj.Key, hdr.FirstLSN,
					fmt.Sprintf("segment MaxTimestamp %d regressed below previous segment MaxTimestamp %d", hdr.MaxTimestamp, chain.prevHdr.MaxTimestamp))
			}
			checkHLCGap(obj.Key, hdr.FirstLSN, chain.prevHdr.MaxTimestamp, hdr.MinTimestamp, "HLC gap")
		}
		chain.verifyChain(obj.Key, hdr, true, len(manifests) > 0, oldestBase, func(kind string, err error) {
			report.ChainVerified = false
			addFinding(kind, obj.Key, hdr.FirstLSN, err.Error())
		})

		if len(manifests) > 0 && hdr.FirstLSN > oldestBase &&
			manifests[0].manifest.TimestampUnixNano > 0 && hdr.MaxTimestamp > 0 &&
			hdr.MaxTimestamp < manifests[0].manifest.TimestampUnixNano {
			addFinding("wal_hlc_regression", obj.Key, hdr.FirstLSN,
				fmt.Sprintf("segment MaxTimestamp %d precedes covering base backup %q timestamp %d", hdr.MaxTimestamp, manifests[0].manifest.BackupID, manifests[0].manifest.TimestampUnixNano))
		}
		chain.advance(hdr, sum)

		payloadErr := decoder.decodePayload(raw, hdr, func(rec WALRecord) error {
			if rec.TimestampUnixNano <= 0 {
				addFinding("wal_timestamp_invalid", obj.Key, rec.LSN, fmt.Sprintf("non-positive WAL record timestamp %d", rec.TimestampUnixNano))
			} else {
				if hasPrevRecTS {
					if opts.RequireMonotonicTimestamps && rec.TimestampUnixNano < prevRecordTS {
						addFinding("wal_hlc_regression", obj.Key, rec.LSN, fmt.Sprintf("record timestamp %d regressed below previous %d", rec.TimestampUnixNano, prevRecordTS))
					}
					checkHLCGap(obj.Key, rec.LSN, prevRecordTS, rec.TimestampUnixNano, "record HLC gap")
				}
				prevRecordTS, hasPrevRecTS = rec.TimestampUnixNano, true
			}
			gap, obsErr := tracker.observe(rec)
			if obsErr != nil {
				return obsErr
			}
			if gap != nil {
				report.Gaps = append(report.Gaps, *gap)
				addFinding("wal_raft_gap", obj.Key, gap.LSN, fmt.Sprintf("group %q missing Raft indexes %d..%d (recorded=%t)", gap.Group, gap.FromIndex, gap.ToIndex, gap.Recorded))
			}
			return nil
		})
		if payloadErr != nil {
			report.ChainVerified = false
			kind := "segment_payload_corrupt"
			if strings.Contains(payloadErr.Error(), "lz4") {
				kind = "segment_lz4_corrupt"
			}
			addFinding(kind, obj.Key, hdr.FirstLSN, payloadErr.Error())
			continue
		}
		stats.recordSegment(obj.Key, hdr, sum, int64(len(raw)))
	}

	stats.finalize(manifests)
	report.BackupCount, report.Backups = len(stats.backups), stats.backups
	report.SegmentCount, report.Segments = len(stats.segments), stats.segments
	report.EarliestLSN, report.LatestLSN = stats.earliestLSN, stats.latestLSN
	report.EarliestTimestamp, report.LatestTimestamp = stats.earliestTimestamp, stats.latestTimestamp
	report.TotalRecords, report.TotalArchiveBytes = stats.totalRecords, stats.totalArchiveBytes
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
						Kind: "orphan_blob", BlobSHA256: digest,
						Detail: fmt.Sprintf("blob %q is not referenced by any backup manifest", obj.Key),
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
					addFinding("orphan_temp_file", "", 0, fmt.Sprintf("unfinished temporary upload file %q", tmp.Key))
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

func scrubBlobStreaming(
	ctx context.Context,
	store ObjectStore,
	limiter *ratelimit.Bandwidth,
	backupID string,
	art BackupArtifact,
	readBuf []byte,
	snapPayloadBuf []byte,
) (int64, []ScrubFinding, []byte, error) {
	bKey := blobObjectKey(art.SHA256)
	makeFinding := func(kind, format string, args ...any) ScrubFinding {
		return ScrubFinding{Kind: kind, BackupID: backupID, ArtifactPath: art.Path, BlobSHA256: art.SHA256, Detail: fmt.Sprintf(format, args...)}
	}
	rc, _, err := openObjectStream(ctx, store, bKey)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return 0, []ScrubFinding{makeFinding("missing_blob", "missing artifact blob %q for %q", art.SHA256, art.Path)}, snapPayloadBuf, nil
		}
		if ctx.Err() != nil {
			return 0, nil, snapPayloadBuf, ctx.Err()
		}
		return 0, []ScrubFinding{makeFinding("blob_unreadable", "read blob %q: %v", bKey, err)}, snapPayloadBuf, nil
	}

	hs := sha256Pool.Get()
	hs.h.Reset()
	defer sha256Pool.Put(hs)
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
			if !limiter.WaitBytes(ctx, n) {
				_ = rc.Close()
				return totalSize, nil, snapPayloadBuf, ctx.Err()
			}
			if magicLen < len(magic) {
				magicLen += copy(magic[magicLen:], readBuf[:n])
			}
			_, _ = hs.h.Write(readBuf[:n])
			totalSize += int64(n)
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			_ = rc.Close()
			return totalSize, []ScrubFinding{makeFinding("blob_unreadable", "stream blob %q: %v", bKey, readErr)}, snapPayloadBuf, nil
		}
	}
	if closeErr := rc.Close(); closeErr != nil {
		return totalSize, []ScrubFinding{makeFinding("blob_unreadable", "close blob %q: %v", bKey, closeErr)}, snapPayloadBuf, nil
	}

	var findings []ScrubFinding
	if totalSize != art.SizeBytes {
		findings = append(findings, makeFinding("blob_size_mismatch", "artifact %q size mismatch: manifest=%d actual=%d", art.Path, art.SizeBytes, totalSize))
	}
	var sum [32]byte
	hs.h.Sum(sum[:0])
	if actualSHA := hex.EncodeToString(sum[:]); actualSHA != art.SHA256 {
		findings = append(findings, makeFinding("blob_checksum_mismatch", "artifact %q sha256 mismatch: manifest=%s actual=%s", art.Path, art.SHA256, actualSHA))
	}

	if len(findings) == 0 && magicLen == len(magic) && magic == snapshotArtifactMagic {
		snapRC, _, openErr := openObjectStream(ctx, store, bKey)
		if openErr != nil {
			findings = append(findings, makeFinding("blob_snapshot_corrupt", "reopen snapshot blob %q: %v", bKey, openErr))
		} else {
			if snapPayloadBuf == nil {
				snapPayloadBuf = make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes)
			}
			throttled := &throttledReader{ctx: ctx, inner: snapRC, limiter: limiter}
			_, verifyErr := replicatedstate.VerifySnapshotArtifact(throttled, replicatedstate.SnapshotArtifactCallbacks{PayloadBuffer: snapPayloadBuf})
			_ = snapRC.Close()
			if verifyErr != nil {
				if ctx.Err() != nil {
					return totalSize, nil, snapPayloadBuf, ctx.Err()
				}
				findings = append(findings, makeFinding("blob_snapshot_corrupt", "snapshot artifact %q internal/LZ4 verification failed: %v", art.Path, verifyErr))
			}
		}
	}
	return totalSize, findings, snapPayloadBuf, nil
}
