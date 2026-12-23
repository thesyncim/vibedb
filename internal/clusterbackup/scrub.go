package clusterbackup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/buildgate"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

var snapshotArtifactHeaderMagic = [8]byte{'V', 'D', 'B', 'S', 'N', 'A', 'P', 0}

// ScrubOptions configures read-only deep offline backup repository verification.
type ScrubOptions struct {
	// StrictSingleKeyspace requires all shard groups in a backup to form a
	// single non-overlapping partition of [0, Max), rejecting multiple full
	// distributions in the same certificate.
	StrictSingleKeyspace bool
	// AllowForeignBuild suppresses build_identity_mismatch findings when
	// inspecting backups written by another VibeDB build.
	AllowForeignBuild bool
	// FailOnOrphans converts orphaned temp/partial upload files and unreferenced
	// chunks into scrub findings.
	FailOnOrphans bool
	// BytesPerSecond and BurstBytes optionally throttle offline scrub disk reads.
	BytesPerSecond int64
	BurstBytes     int64
}

// ScrubFinding describes one exact verification failure in a backup repository.
type ScrubFinding struct {
	Kind       string `json:"kind"`
	Backup     string `json:"backup,omitempty"`
	File       string `json:"file,omitempty"`
	GroupIndex int    `json:"group_index,omitempty"`
	ChunkIndex int    `json:"chunk_index,omitempty"`
	ChunkHash  string `json:"chunk_hash,omitempty"`
	Detail     string `json:"detail"`
}

// ScrubBackupSummary summarizes one verified backup certificate in a ScrubReport.
type ScrubBackupSummary struct {
	Certificate       string `json:"certificate"`
	Operation         string `json:"operation"`
	CatalogGeneration uint64 `json:"catalog_generation"`
	PolicyGeneration  uint64 `json:"policy_generation"`
	WireGrammar       string `json:"wire_grammar"`
	DiskGrammar       string `json:"disk_grammar"`
	BuildCompatible   bool   `json:"build_compatible"`
	BaseBackupID      string `json:"base_backup_id,omitempty"`
	ParentBackupID    string `json:"parent_backup_id,omitempty"`
	ChainDepth        uint32 `json:"chain_depth"`
	ReusedChunkCount  uint64 `json:"reused_chunk_count"`
	NewChunkCount     uint64 `json:"new_chunk_count"`
	SavedBytes        uint64 `json:"saved_bytes"`
	Groups            int    `json:"groups"`
	LogicalBytes      uint64 `json:"logical_bytes"`
	ConsistentHLCWall int64  `json:"consistent_hlc_wall_ns,omitempty"`
	ConsistentHLCLog  int32  `json:"consistent_hlc_logical,omitempty"`
	RangeCoverageOK   bool   `json:"range_coverage_ok"`
	ParentChainOK     bool   `json:"parent_chain_ok"`
	ArtifactsOK       bool   `json:"artifacts_ok"`
}

// ScrubReport is the structured offline verification scorecard produced by
// ScrubRepository.
type ScrubReport struct {
	OK                 bool                 `json:"ok"`
	RepositoryPath     string               `json:"repository_path"`
	RunningWireGrammar string               `json:"running_wire_grammar"`
	RunningDiskGrammar string               `json:"running_disk_grammar"`
	BackupCount        int                  `json:"backup_count"`
	Backups            []ScrubBackupSummary `json:"backups"`
	ChunksVerified     int                  `json:"chunks_verified"`
	ChunkLZ4Verified   int                  `json:"chunks_lz4_verified"`
	ArtifactsVerified  int                  `json:"artifacts_verified"`
	LogicalBytes       uint64               `json:"logical_bytes"`
	OnDiskBytes        uint64               `json:"on_disk_bytes"`
	ParentChainsClosed bool                 `json:"parent_chains_closed"`
	RangeCoverageOK    bool                 `json:"range_coverage_ok"`
	UnreferencedChunks []string             `json:"unreferenced_chunks,omitempty"`
	OrphanFiles        []string             `json:"orphan_files,omitempty"`
	Findings           []ScrubFinding       `json:"findings"`
}

// RangeCoverageIssue describes a single gap, overlap, or invalid shard range
// discovered by VerifyRangeCoverage.
type RangeCoverageIssue struct {
	Kind   string
	Detail string
}

// VerifyRangeCoverage validates that groups' OwnedRange intervals cover the
// full [0, Max) keyspace without gaps or partial overlaps.
func VerifyRangeCoverage(groups []GroupCut, strictSingleKeyspace bool) []RangeCoverageIssue {
	if len(groups) == 0 {
		return []RangeCoverageIssue{{Kind: "range_coverage_gap", Detail: "backup has zero shard groups"}}
	}
	var issues []RangeCoverageIssue
	fullCount := 0
	partials := make([]distribution.KeyRange, 0, len(groups))
	all := make([]distribution.KeyRange, 0, len(groups))

	for i, cut := range groups {
		r := cut.OwnedRange
		if !r.Valid() {
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_invalid",
				Detail: fmt.Sprintf("group %d has invalid owned range %s", i, formatKeyRange(r)),
			})
			continue
		}
		all = append(all, r)
		if r.Start == (distribution.KeyspacePoint{}) && r.End.Max {
			fullCount++
		} else {
			partials = append(partials, r)
		}
	}
	if len(issues) > 0 {
		return issues
	}

	sortRanges := func(rs []distribution.KeyRange) {
		slices.SortFunc(rs, func(a, b distribution.KeyRange) int {
			if cmp := distribution.ComparePoints(a.Start, b.Start); cmp != 0 {
				return cmp
			}
			if a.End.Max != b.End.Max {
				if a.End.Max {
					return 1
				}
				return -1
			}
			return distribution.ComparePoints(a.End.Point, b.End.Point)
		})
	}

	if strictSingleKeyspace {
		sortRanges(all)
		var zero distribution.KeyspacePoint
		if all[0].Start != zero {
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_gap",
				Detail: fmt.Sprintf("missing leading keyspace [%x, %x)", zero[:], all[0].Start[:]),
			})
		}
		prev := all[0]
		for i := 1; i < len(all); i++ {
			cur := all[i]
			if prev.End.Max {
				issues = append(issues, RangeCoverageIssue{
					Kind:   "range_coverage_overlap",
					Detail: fmt.Sprintf("shard range %s overlaps prior full-tail range %s", formatKeyRange(cur), formatKeyRange(prev)),
				})
				continue
			}
			cmp := distribution.ComparePoints(cur.Start, prev.End.Point)
			if cmp < 0 {
				issues = append(issues, RangeCoverageIssue{
					Kind:   "range_coverage_overlap",
					Detail: fmt.Sprintf("overlapping shard ranges %s and %s", formatKeyRange(prev), formatKeyRange(cur)),
				})
				if cur.End.Max || (!prev.End.Max && distribution.ComparePoints(cur.End.Point, prev.End.Point) > 0) {
					prev = cur
				}
				continue
			}
			if cmp > 0 {
				issues = append(issues, RangeCoverageIssue{
					Kind:   "range_coverage_gap",
					Detail: fmt.Sprintf("keyspace coverage hole [%x, %x) between %s and %s", prev.End.Point[:], cur.Start[:], formatKeyRange(prev), formatKeyRange(cur)),
				})
			}
			prev = cur
		}
		if !prev.End.Max {
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_gap",
				Detail: fmt.Sprintf("missing trailing keyspace [%x, max)", prev.End.Point[:]),
			})
		}
		return issues
	}

	// Multi-distribution mode: each [0, Max) range is a complete 1-shard layer,
	// and any partial ranges must partition cleanly into complete contiguous
	// [0, Max) layers with zero holes and zero partial overlaps.
	if len(partials) == 0 {
		return nil
	}
	sortRanges(partials)
	var zero distribution.KeyspacePoint
	type openLayer struct {
		frontier distribution.KeyspacePoint
	}
	var open []openLayer
	for _, r := range partials {
		matched := -1
		for i, l := range open {
			if l.frontier == r.Start {
				matched = i
				break
			}
		}
		if matched >= 0 {
			if r.End.Max {
				open = slices.Delete(open, matched, matched+1)
			} else {
				open[matched].frontier = r.End.Point
			}
			continue
		}
		if r.Start == zero {
			if !r.End.Max {
				open = append(open, openLayer{frontier: r.End.Point})
			}
			continue
		}
		// Could not attach cleanly and does not start at 0: diagnose exact overlap or gap.
		overlapIdx := -1
		gapIdx := -1
		for i, l := range open {
			cmp := distribution.ComparePoints(r.Start, l.frontier)
			if cmp < 0 {
				overlapIdx = i
				break
			}
			if cmp > 0 && gapIdx < 0 {
				gapIdx = i
			}
		}
		if overlapIdx >= 0 {
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_overlap",
				Detail: fmt.Sprintf("shard range %s overlaps existing frontier %x", formatKeyRange(r), open[overlapIdx].frontier[:]),
			})
			if r.End.Max {
				open = slices.Delete(open, overlapIdx, overlapIdx+1)
			} else if distribution.ComparePoints(r.End.Point, open[overlapIdx].frontier) > 0 {
				open[overlapIdx].frontier = r.End.Point
			}
		} else if gapIdx >= 0 {
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_gap",
				Detail: fmt.Sprintf("keyspace coverage hole [%x, %x) before shard range %s", open[gapIdx].frontier[:], r.Start[:], formatKeyRange(r)),
			})
			if r.End.Max {
				open = slices.Delete(open, gapIdx, gapIdx+1)
			} else {
				open[gapIdx].frontier = r.End.Point
			}
		} else {
			issues = append(issues, RangeCoverageIssue{
				Kind:   "range_coverage_gap",
				Detail: fmt.Sprintf("missing leading keyspace [%x, %x) before shard range %s", zero[:], r.Start[:], formatKeyRange(r)),
			})
			if !r.End.Max {
				open = append(open, openLayer{frontier: r.End.Point})
			}
		}
	}
	for _, l := range open {
		issues = append(issues, RangeCoverageIssue{
			Kind:   "range_coverage_gap",
			Detail: fmt.Sprintf("missing trailing keyspace [%x, max)", l.frontier[:]),
		})
	}
	return issues
}

func formatKeyRange(r distribution.KeyRange) string {
	if r.End.Max {
		return fmt.Sprintf("[%x, max)", r.Start[:])
	}
	return fmt.Sprintf("[%x, %x)", r.Start[:], r.End.Point[:])
}

// ScrubRepository performs a read-only, streaming, bounded-memory deep scrub of
// a BackupRepository directory without acquiring repository.lock or mutating
// any file on disk.
func ScrubRepository(ctx context.Context, path string, opts ScrubOptions) (ScrubReport, error) {
	if ctx == nil {
		return ScrubReport{}, ErrRepository
	}
	if cause := context.Cause(ctx); cause != nil {
		return ScrubReport{}, cause
	}
	if path == "" {
		return ScrubReport{}, ErrRepository
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return ScrubReport{}, err
	}
	defer root.Close()

	profile := buildgate.CurrentProfile()
	limiter := NewRateLimiter(opts.BytesPerSecond, opts.BurstBytes)
	report := ScrubReport{
		RepositoryPath:     path,
		RunningWireGrammar: hex.EncodeToString(profile.WireGrammar[:]),
		RunningDiskGrammar: hex.EncodeToString(profile.DiskGrammar[:]),
		Backups:            make([]ScrubBackupSummary, 0),
		Findings:           make([]ScrubFinding, 0),
		ParentChainsClosed: true,
		RangeCoverageOK:    true,
	}

	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return ScrubReport{}, err
	}

	certFiles := make(map[[sha256.Size]byte]string)
	flatFiles := make(map[[sha256.Size]byte]map[int]string)
	recipeFiles := make(map[[sha256.Size]byte]map[int]string)
	chunkFiles := make(map[[sha256.Size]byte]string)
	consistentFiles := make(map[[sha256.Size]byte]string)

	for _, entry := range entries {
		if cause := context.Cause(ctx); cause != nil {
			return ScrubReport{}, cause
		}
		name := entry.Name()
		if name == "repository.lock" {
			continue
		}
		if entry.Type()&fs.ModeType != 0 {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:   "invalid_entry",
				File:   name,
				Detail: fmt.Sprintf("non-regular repository entry %q (type=%v)", name, entry.Type()),
			})
			continue
		}
		if info, statErr := entry.Info(); statErr == nil && info.Size() > 0 {
			report.OnDiskBytes += uint64(info.Size())
		}

		switch {
		case func() bool {
			d, ok := parseDigestName(name, "c-")
			if ok {
				certFiles[d] = name
			}
			return ok
		}():
		case func() bool {
			d, ok := parseDigestName(name, "d-")
			if ok {
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:   "pending_deletion",
					Backup: digestText(d),
					File:   name,
					Detail: fmt.Sprintf("unfinished deletion marker %q", name),
				})
			}
			return ok
		}():
		case func() bool {
			d, idx, ok := parseArtifactName(name, "a-")
			if ok {
				if flatFiles[d] == nil {
					flatFiles[d] = make(map[int]string)
				}
				flatFiles[d][idx] = name
			}
			return ok
		}():
		case func() bool {
			d, idx, ok := parseArtifactName(name, "m-")
			if ok {
				if recipeFiles[d] == nil {
					recipeFiles[d] = make(map[int]string)
				}
				recipeFiles[d][idx] = name
			}
			return ok
		}():
		case func() bool {
			h, ok := parseDigestName(name, "k-")
			if ok {
				chunkFiles[h] = name
			}
			return ok
		}():
		case func() bool {
			d, isTemp, ok := parseConsistentSidecarName(name)
			if ok {
				if isTemp {
					report.OrphanFiles = append(report.OrphanFiles, name)
				} else {
					consistentFiles[d] = name
				}
			}
			return ok
		}():
		case func() bool {
			_, _, ok := parseResumeName(name)
			if ok {
				report.OrphanFiles = append(report.OrphanFiles, name)
			}
			return ok
		}():
		case func() bool {
			_, ok := parseDigestName(name, "tc-")
			if ok {
				report.OrphanFiles = append(report.OrphanFiles, name)
			}
			return ok
		}():
		case func() bool {
			_, _, ok := parseArtifactName(name, "ta-")
			if ok {
				report.OrphanFiles = append(report.OrphanFiles, name)
			}
			return ok
		}():
		case func() bool {
			_, _, ok := parseArtifactName(name, "tm-")
			if ok {
				report.OrphanFiles = append(report.OrphanFiles, name)
			}
			return ok
		}():
		case func() bool {
			_, ok := parseChunkTempName(name)
			if ok {
				report.OrphanFiles = append(report.OrphanFiles, name)
			}
			return ok
		}():
		case func() bool {
			_, _, ok := parseArtifactName(name, "lb-")
			if ok {
				report.OrphanFiles = append(report.OrphanFiles, name)
			}
			return ok
		}():
		default:
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:   "unknown_entry",
				File:   name,
				Detail: fmt.Sprintf("unrecognized file %q in backup repository", name),
			})
		}
	}

	// 1. Parse and authenticate every certificate file.
	certs := make(map[[sha256.Size]byte]Certificate, len(certFiles))
	orderedDigests := make([][sha256.Size]byte, 0, len(certFiles))
	for d := range certFiles {
		orderedDigests = append(orderedDigests, d)
	}
	slices.SortFunc(orderedDigests, func(a, b [sha256.Size]byte) int {
		return bytes.Compare(a[:], b[:])
	})

	for _, digest := range orderedDigests {
		if cause := context.Cause(ctx); cause != nil {
			return ScrubReport{}, cause
		}
		name := certFiles[digest]
		file, openErr := openBackupRegular(root, name, os.O_RDONLY, 0)
		if openErr != nil {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:   "certificate_corrupt",
				Backup: digestText(digest),
				File:   name,
				Detail: fmt.Sprintf("open certificate: %v", openErr),
			})
			continue
		}
		info, statErr := file.Stat()
		if statErr != nil || info.Size() < HeaderBytes+GroupCutBytes+TrailerBytes || info.Size() > AbsoluteMaxCertificateBytes {
			_ = file.Close()
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:   "certificate_corrupt",
				Backup: digestText(digest),
				File:   name,
				Detail: fmt.Sprintf("invalid certificate size: err=%v", statErr),
			})
			continue
		}
		raw := make([]byte, info.Size())
		_, readErr := io.ReadFull(file, raw)
		closeErr := file.Close()
		if readErr != nil || closeErr != nil {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:   "certificate_corrupt",
				Backup: digestText(digest),
				File:   name,
				Detail: fmt.Sprintf("read certificate: %v", errors.Join(readErr, closeErr)),
			})
			continue
		}
		cert, decErr := OpenCertificate(raw)
		if decErr != nil || cert.Digest != digest {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:   "certificate_corrupt",
				Backup: digestText(digest),
				File:   name,
				Detail: fmt.Sprintf("certificate schema/digest verification failed: %v", decErr),
			})
			continue
		}
		certs[digest] = cert
	}

	// Detect orphaned flat/recipe/sidecar files belonging to non-existent certs.
	for d, m := range flatFiles {
		if _, ok := certs[d]; !ok {
			for _, name := range m {
				report.OrphanFiles = append(report.OrphanFiles, name)
			}
		}
	}
	for d, m := range recipeFiles {
		if _, ok := certs[d]; !ok {
			for _, name := range m {
				report.OrphanFiles = append(report.OrphanFiles, name)
			}
		}
	}
	for d, name := range consistentFiles {
		if _, ok := certs[d]; !ok {
			report.OrphanFiles = append(report.OrphanFiles, name)
		}
	}

	// Reusable bounded buffers shared across the entire repository scrub so
	// memory stays strictly O(chunkSize), never O(backupSize).
	flatBlock := imageblock.Borrow()
	defer flatBlock.Release()
	flatBuf := flatBlock[:]
	var chunkReadBuf []byte
	var chunkDecompBuf []byte
	var snapPayloadBuf []byte

	referencedChunks := make(map[[sha256.Size]byte]struct{})
	verifiedChunkCache := make(map[[sha256.Size]byte]cachedChunkStatus)

	// 2. Deep-verify each certificate: buildgate, range coverage, parent chain,
	// consistency sidecar, and every artifact/chunk stream.
	for _, digest := range orderedDigests {
		cert, ok := certs[digest]
		if !ok {
			continue
		}
		if cause := context.Cause(ctx); cause != nil {
			return ScrubReport{}, cause
		}
		digestHex := digestText(digest)
		summary := ScrubBackupSummary{
			Certificate:       digestHex,
			Operation:         digestText(cert.Operation),
			CatalogGeneration: cert.CatalogGeneration,
			PolicyGeneration:  cert.PolicyGeneration,
			WireGrammar:       hex.EncodeToString(cert.WireGrammar[:]),
			DiskGrammar:       hex.EncodeToString(cert.DiskGrammar[:]),
			ChainDepth:        cert.ChainDepth,
			ReusedChunkCount:  cert.ReusedChunkCount,
			NewChunkCount:     cert.NewChunkCount,
			SavedBytes:        cert.SavedBytes,
			Groups:            len(cert.Groups),
			RangeCoverageOK:   true,
			ParentChainOK:     true,
			ArtifactsOK:       true,
		}
		if cert.BaseBackupID != ([sha256.Size]byte{}) {
			summary.BaseBackupID = digestText(cert.BaseBackupID)
		}
		if cert.ParentBackupID != ([sha256.Size]byte{}) {
			summary.ParentBackupID = digestText(cert.ParentBackupID)
		}

		// Buildgate identity check.
		if err := CheckBuildIdentity(cert); err != nil {
			summary.BuildCompatible = false
			if !opts.AllowForeignBuild {
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:   "build_identity_mismatch",
					Backup: digestHex,
					File:   certFiles[digest],
					Detail: err.Error(),
				})
			}
		} else {
			summary.BuildCompatible = true
		}

		// Consistency HLC sidecar check (if present).
		if sidecarName, hasSidecar := consistentFiles[digest]; hasSidecar {
			f, openErr := openBackupRegular(root, sidecarName, os.O_RDONLY, 0)
			if openErr != nil {
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:   "consistent_sidecar_corrupt",
					Backup: digestHex,
					File:   sidecarName,
					Detail: openErr.Error(),
				})
			} else {
				rawSidecar, readErr := io.ReadAll(io.LimitReader(f, AbsoluteMaxCertificateBytes+1))
				closeErr := f.Close()
				if readErr != nil || closeErr != nil {
					report.Findings = append(report.Findings, ScrubFinding{
						Kind:   "consistent_sidecar_corrupt",
						Backup: digestHex,
						File:   sidecarName,
						Detail: fmt.Sprintf("read sidecar: %v", errors.Join(readErr, closeErr)),
					})
				} else if cc, ccErr := OpenConsistentCertificate(rawSidecar, cert); ccErr != nil {
					report.Findings = append(report.Findings, ScrubFinding{
						Kind:   "consistent_sidecar_corrupt",
						Backup: digestHex,
						File:   sidecarName,
						Detail: ccErr.Error(),
					})
				} else {
					summary.ConsistentHLCWall = cc.SnapshotTimestamp.WallTime
					summary.ConsistentHLCLog = cc.SnapshotTimestamp.Logical
				}
			}
		}

		// Range-key coverage check.
		if rangeIssues := VerifyRangeCoverage(cert.Groups, opts.StrictSingleKeyspace); len(rangeIssues) > 0 {
			summary.RangeCoverageOK = false
			report.RangeCoverageOK = false
			for _, issue := range rangeIssues {
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:   issue.Kind,
					Backup: digestHex,
					File:   certFiles[digest],
					Detail: issue.Detail,
				})
			}
		}

		// Incremental parent-chain closure check.
		if cert.ChainDepth > 0 {
			chainFindings := verifyCertParentChain(cert, certs)
			if len(chainFindings) > 0 {
				summary.ParentChainOK = false
				report.ParentChainsClosed = false
				report.Findings = append(report.Findings, chainFindings...)
			}
		}

		// Check out-of-range artifact/recipe files for this cert.
		for idx, name := range flatFiles[digest] {
			if idx >= len(cert.Groups) {
				report.OrphanFiles = append(report.OrphanFiles, name)
			}
		}
		for idx, name := range recipeFiles[digest] {
			if idx >= len(cert.Groups) {
				report.OrphanFiles = append(report.OrphanFiles, name)
			}
		}

		// Deep-verify every group's artifact or chunk recipe stream.
		for idx, cut := range cert.Groups {
			if cause := context.Cause(ctx); cause != nil {
				return ScrubReport{}, cause
			}
			summary.LogicalBytes += cut.ArtifactBytes
			report.LogicalBytes += cut.ArtifactBytes

			flatName, hasFlat := flatFiles[digest][idx]
			recName, hasRecipe := recipeFiles[digest][idx]
			if !hasFlat && !hasRecipe {
				summary.ArtifactsOK = false
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:       "missing_artifact",
					Backup:     digestHex,
					GroupIndex: idx,
					Detail:     fmt.Sprintf("group %d artifact missing (neither %s nor %s found)", idx, artifactName(digest, idx), recipeName(digest, idx)),
				})
				continue
			}
			if hasFlat && hasRecipe {
				summary.ArtifactsOK = false
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:       "ambiguous_artifact",
					Backup:     digestHex,
					File:       recName,
					GroupIndex: idx,
					Detail:     fmt.Sprintf("group %d has both flat artifact %s and chunk recipe %s", idx, flatName, recName),
				})
				continue
			}

			if hasFlat {
				artOK, snapBuf, scrubErr := scrubFlatArtifact(ctx, root, limiter, digestHex, idx, flatName, cut, flatBuf, snapPayloadBuf, &report)
				if scrubErr != nil {
					return ScrubReport{}, scrubErr
				}
				snapPayloadBuf = snapBuf
				if !artOK {
					summary.ArtifactsOK = false
				} else {
					report.ArtifactsVerified++
				}
				continue
			}

			// Chunked / incremental recipe verification.
			artOK, cReadBuf, cDecompBuf, sBuf, scrubErr := scrubChunkedArtifact(
				ctx, root, limiter, digestHex, idx, recName, cut, certs, flatFiles, chunkFiles,
				referencedChunks, verifiedChunkCache, flatBuf, chunkReadBuf, chunkDecompBuf, snapPayloadBuf, &report,
			)
			if scrubErr != nil {
				return ScrubReport{}, scrubErr
			}
			chunkReadBuf, chunkDecompBuf, snapPayloadBuf = cReadBuf, cDecompBuf, sBuf
			if !artOK {
				summary.ArtifactsOK = false
			} else {
				report.ArtifactsVerified++
			}
		}

		report.Backups = append(report.Backups, summary)
	}
	report.BackupCount = len(report.Backups)

	// 3. Report unreferenced content-addressed chunk files and orphan files.
	for h, name := range chunkFiles {
		if _, used := referencedChunks[h]; !used {
			report.UnreferencedChunks = append(report.UnreferencedChunks, name)
			if opts.FailOnOrphans {
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:      "orphan_chunk",
					File:      name,
					ChunkHash: digestText(h),
					Detail:    fmt.Sprintf("content-addressed chunk %q is not referenced by any live backup", name),
				})
			}
		}
	}
	slices.Sort(report.UnreferencedChunks)
	slices.Sort(report.OrphanFiles)
	if opts.FailOnOrphans {
		for _, name := range report.OrphanFiles {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:   "orphan_file",
				File:   name,
				Detail: fmt.Sprintf("orphaned/incomplete upload artifact %q", name),
			})
		}
	}

	report.OK = len(report.Findings) == 0
	return report, nil
}

func verifyCertParentChain(cert Certificate, certs map[[sha256.Size]byte]Certificate) []ScrubFinding {
	digestHex := digestText(cert.Digest)
	visited := make(map[[sha256.Size]byte]struct{}, cert.ChainDepth+1)
	cur := cert
	for {
		if _, cycle := visited[cur.Digest]; cycle {
			return []ScrubFinding{{
				Kind:   "chain_cycle",
				Backup: digestHex,
				Detail: fmt.Sprintf("incremental parent chain cycles at %s", digestText(cur.Digest)),
			}}
		}
		visited[cur.Digest] = struct{}{}
		if cur.ChainDepth == 0 {
			if cur.Digest != cert.BaseBackupID {
				return []ScrubFinding{{
					Kind:   "broken_chain",
					Backup: digestHex,
					Detail: fmt.Sprintf("base_backup_id %s does not match root full backup %s", digestText(cert.BaseBackupID), digestText(cur.Digest)),
				}}
			}
			return nil
		}
		parent, ok := certs[cur.ParentBackupID]
		if !ok {
			return []ScrubFinding{{
				Kind:   "missing_parent",
				Backup: digestText(cur.Digest),
				Detail: fmt.Sprintf("incremental backup %s references missing parent %s", digestText(cur.Digest), digestText(cur.ParentBackupID)),
			}}
		}
		if cur.ChainDepth != parent.ChainDepth+1 {
			return []ScrubFinding{{
				Kind:   "broken_chain",
				Backup: digestText(cur.Digest),
				Detail: fmt.Sprintf("chain_depth=%d != parent %s chain_depth+1 (%d)", cur.ChainDepth, digestText(parent.Digest), parent.ChainDepth+1),
			}}
		}
		if cur.CatalogGeneration < parent.CatalogGeneration {
			return []ScrubFinding{{
				Kind:   "chain_generation_regression",
				Backup: digestText(cur.Digest),
				Detail: fmt.Sprintf("catalog_generation=%d regressed below parent %s catalog_generation=%d", cur.CatalogGeneration, digestText(parent.Digest), parent.CatalogGeneration),
			}}
		}
		cur = parent
	}
}

func scrubFlatArtifact(
	ctx context.Context,
	root *os.Root,
	limiter *RateLimiter,
	backupHex string,
	groupIndex int,
	fileName string,
	cut GroupCut,
	readBuf []byte,
	snapPayloadBuf []byte,
	report *ScrubReport,
) (bool, []byte, error) {
	file, err := openBackupRegular(root, fileName, os.O_RDONLY, 0)
	if err != nil {
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "artifact_unreadable",
			Backup:     backupHex,
			File:       fileName,
			GroupIndex: groupIndex,
			Detail:     err.Error(),
		})
		return false, snapPayloadBuf, nil
	}
	defer file.Close()

	info, statErr := file.Stat()
	if statErr != nil || info.Size() < 0 {
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "artifact_unreadable",
			Backup:     backupHex,
			File:       fileName,
			GroupIndex: groupIndex,
			Detail:     fmt.Sprintf("stat artifact: %v", statErr),
		})
		return false, snapPayloadBuf, nil
	}
	ok := true
	if uint64(info.Size()) != cut.ArtifactBytes {
		ok = false
		kind := "artifact_size_mismatch"
		if uint64(info.Size()) < cut.ArtifactBytes {
			kind = "artifact_truncated"
		}
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       kind,
			Backup:     backupHex,
			File:       fileName,
			GroupIndex: groupIndex,
			Detail:     fmt.Sprintf("artifact size=%d expected=%d", info.Size(), cut.ArtifactBytes),
		})
	}

	h := sha256.New()
	var (
		total    uint64
		magic    [8]byte
		magicLen int
	)
	for {
		if cause := context.Cause(ctx); cause != nil {
			return false, snapPayloadBuf, cause
		}
		n, readErr := file.Read(readBuf)
		if n > 0 {
			if err := limiter.WaitN(ctx, n); err != nil {
				return false, snapPayloadBuf, err
			}
			if magicLen < len(magic) {
				magicLen += copy(magic[magicLen:], readBuf[:n])
			}
			_, _ = h.Write(readBuf[:n])
			total += uint64(n)
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "artifact_unreadable",
				Backup:     backupHex,
				File:       fileName,
				GroupIndex: groupIndex,
				Detail:     readErr.Error(),
			})
			return false, snapPayloadBuf, nil
		}
	}
	var gotHash [sha256.Size]byte
	copy(gotHash[:], h.Sum(nil))
	if gotHash != cut.ArtifactHash {
		ok = false
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "artifact_hash_mismatch",
			Backup:     backupHex,
			File:       fileName,
			GroupIndex: groupIndex,
			Detail:     fmt.Sprintf("sha256=%x expected=%x", gotHash[:8], cut.ArtifactHash[:8]),
		})
	}

	// If this flat artifact is a VDBSNAP snapshot artifact, verify its internal
	// LZ4 chunks, footer, and GroupCut binding with bounded memory.
	if ok && magicLen == len(magic) && magic == snapshotArtifactHeaderMagic {
		if _, seekErr := file.Seek(0, io.SeekStart); seekErr != nil {
			return false, snapPayloadBuf, seekErr
		}
		if snapPayloadBuf == nil {
			snapPayloadBuf = make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes)
		}
		manifest, verifyErr := replicatedstate.VerifySnapshotArtifact(
			ThrottleReader(ctx, file, limiter),
			replicatedstate.SnapshotArtifactCallbacks{PayloadBuffer: snapPayloadBuf},
		)
		if verifyErr != nil {
			if cause := context.Cause(ctx); cause != nil {
				return false, snapPayloadBuf, cause
			}
			ok = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "artifact_snapshot_corrupt",
				Backup:     backupHex,
				File:       fileName,
				GroupIndex: groupIndex,
				Detail:     fmt.Sprintf("snapshot artifact LZ4/chunk verification failed: %v", verifyErr),
			})
		} else {
			derivedCut, cutErr := GroupCutFromVerifiedArtifact(cut.SourceMember, manifest, gotHash, total)
			if cutErr != nil || derivedCut != cut {
				ok = false
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:       "artifact_snapshot_mismatch",
					Backup:     backupHex,
					File:       fileName,
					GroupIndex: groupIndex,
					Detail:     fmt.Sprintf("snapshot manifest cut mismatch: %v", cutErr),
				})
			}
		}
	}
	return ok, snapPayloadBuf, nil
}

type cachedChunkStatus struct {
	rawBytes    uint32
	storedBytes uint32
	compressed  bool
	ok          bool
}

func scrubChunkedArtifact(
	ctx context.Context,
	root *os.Root,
	limiter *RateLimiter,
	backupHex string,
	groupIndex int,
	recName string,
	cut GroupCut,
	certs map[[sha256.Size]byte]Certificate,
	flatFiles map[[sha256.Size]byte]map[int]string,
	chunkFiles map[[sha256.Size]byte]string,
	referencedChunks map[[sha256.Size]byte]struct{},
	verifiedChunkCache map[[sha256.Size]byte]cachedChunkStatus,
	flatBuf []byte,
	chunkReadBuf []byte,
	chunkDecompBuf []byte,
	snapPayloadBuf []byte,
	report *ScrubReport,
) (bool, []byte, []byte, []byte, error) {
	rf, err := openBackupRegular(root, recName, os.O_RDONLY, 0)
	if err != nil {
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "recipe_corrupt",
			Backup:     backupHex,
			File:       recName,
			GroupIndex: groupIndex,
			Detail:     err.Error(),
		})
		return false, chunkReadBuf, chunkDecompBuf, snapPayloadBuf, nil
	}
	rInfo, statErr := rf.Stat()
	if statErr != nil || rInfo.Size() <= 0 || rInfo.Size() > AbsoluteMaxChunkRecipeBytes {
		_ = rf.Close()
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "recipe_corrupt",
			Backup:     backupHex,
			File:       recName,
			GroupIndex: groupIndex,
			Detail:     fmt.Sprintf("invalid recipe size: err=%v", statErr),
		})
		return false, chunkReadBuf, chunkDecompBuf, snapPayloadBuf, nil
	}
	rawRecipe := make([]byte, rInfo.Size())
	_, readErr := io.ReadFull(rf, rawRecipe)
	closeErr := rf.Close()
	if readErr != nil || closeErr != nil {
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "recipe_corrupt",
			Backup:     backupHex,
			File:       recName,
			GroupIndex: groupIndex,
			Detail:     fmt.Sprintf("read recipe: %v", errors.Join(readErr, closeErr)),
		})
		return false, chunkReadBuf, chunkDecompBuf, snapPayloadBuf, nil
	}
	recipe, recErr := OpenChunkRecipe(rawRecipe)
	if recErr != nil {
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "recipe_corrupt",
			Backup:     backupHex,
			File:       recName,
			GroupIndex: groupIndex,
			Detail:     recErr.Error(),
		})
		return false, chunkReadBuf, chunkDecompBuf, snapPayloadBuf, nil
	}
	if recipe.ArtifactBytes != cut.ArtifactBytes || recipe.ArtifactHash != cut.ArtifactHash {
		report.Findings = append(report.Findings, ScrubFinding{
			Kind:       "recipe_mismatch",
			Backup:     backupHex,
			File:       recName,
			GroupIndex: groupIndex,
			Detail:     fmt.Sprintf("recipe bytes=%d/hash=%x != cut bytes=%d/hash=%x", recipe.ArtifactBytes, recipe.ArtifactHash[:8], cut.ArtifactBytes, cut.ArtifactHash[:8]),
		})
		return false, chunkReadBuf, chunkDecompBuf, snapPayloadBuf, nil
	}
	if recipe.HasParentRef {
		parentCert, exists := certs[recipe.ParentRefDigest]
		if !exists || int(recipe.ParentRefGroupIndex) >= len(parentCert.Groups) {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "missing_parent",
				Backup:     backupHex,
				File:       recName,
				GroupIndex: groupIndex,
				Detail:     fmt.Sprintf("recipe references missing parent %s group %d", digestText(recipe.ParentRefDigest), recipe.ParentRefGroupIndex),
			})
			return false, chunkReadBuf, chunkDecompBuf, snapPayloadBuf, nil
		}
		parentFlatName, hasParentFlat := flatFiles[recipe.ParentRefDigest][int(recipe.ParentRefGroupIndex)]
		if !hasParentFlat {
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "missing_artifact",
				Backup:     backupHex,
				File:       recName,
				GroupIndex: groupIndex,
				Detail:     fmt.Sprintf("parent flat artifact for %s group %d missing", digestText(recipe.ParentRefDigest), recipe.ParentRefGroupIndex),
			})
			return false, chunkReadBuf, chunkDecompBuf, snapPayloadBuf, nil
		}
		artOK, sBuf, scrubErr := scrubFlatArtifact(ctx, root, limiter, backupHex, groupIndex, parentFlatName, cut, flatBuf, snapPayloadBuf, report)
		return artOK, chunkReadBuf, chunkDecompBuf, sBuf, scrubErr
	}

	// Stream through every chunk in recipe order using bounded single-chunk
	// buffers, verifying chunk SHA-256 + LZ4 decompression + full artifact SHA-256.
	artHasher := sha256.New()
	var (
		totalRaw uint64
		magic    [8]byte
		magicLen int
		ok       = true
	)
	for chunkIdx, entry := range recipe.Chunks {
		if cause := context.Cause(ctx); cause != nil {
			return false, chunkReadBuf, chunkDecompBuf, snapPayloadBuf, cause
		}
		referencedChunks[entry.ChunkHash] = struct{}{}
		cName, exists := chunkFiles[entry.ChunkHash]
		if !exists {
			ok = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "missing_chunk",
				Backup:     backupHex,
				File:       chunkName(entry.ChunkHash),
				GroupIndex: groupIndex,
				ChunkIndex: chunkIdx,
				ChunkHash:  digestText(entry.ChunkHash),
				Detail:     fmt.Sprintf("missing chunk %s (group %d chunk %d)", digestText(entry.ChunkHash), groupIndex, chunkIdx),
			})
			continue
		}

		cf, openErr := openBackupRegular(root, cName, os.O_RDONLY, 0)
		if openErr != nil {
			ok = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "chunk_unreadable",
				Backup:     backupHex,
				File:       cName,
				GroupIndex: groupIndex,
				ChunkIndex: chunkIdx,
				ChunkHash:  digestText(entry.ChunkHash),
				Detail:     openErr.Error(),
			})
			continue
		}
		cInfo, cStatErr := cf.Stat()
		maxChunkFile := int64(chunkBlobHeaderBytes) + int64(MaxDedupChunkBytes) + int64(chunkBlobTrailerBytes)
		if cStatErr != nil || cInfo.Size() <= 0 || cInfo.Size() > maxChunkFile {
			_ = cf.Close()
			ok = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "chunk_truncated",
				Backup:     backupHex,
				File:       cName,
				GroupIndex: groupIndex,
				ChunkIndex: chunkIdx,
				ChunkHash:  digestText(entry.ChunkHash),
				Detail:     fmt.Sprintf("chunk file size invalid: err=%v", cStatErr),
			})
			continue
		}
		if uint64(cInfo.Size()) != uint64(entry.StoredBytes) {
			_ = cf.Close()
			ok = false
			kind := "chunk_size_mismatch"
			if uint64(cInfo.Size()) < uint64(entry.StoredBytes) {
				kind = "chunk_truncated"
			}
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       kind,
				Backup:     backupHex,
				File:       cName,
				GroupIndex: groupIndex,
				ChunkIndex: chunkIdx,
				ChunkHash:  digestText(entry.ChunkHash),
				Detail:     fmt.Sprintf("chunk %s size=%d expected=%d", digestText(entry.ChunkHash), cInfo.Size(), entry.StoredBytes),
			})
			continue
		}
		if cap(chunkReadBuf) < int(cInfo.Size()) {
			chunkReadBuf = make([]byte, int(cInfo.Size()))
		} else {
			chunkReadBuf = chunkReadBuf[:int(cInfo.Size())]
		}
		_, cReadErr := io.ReadFull(cf, chunkReadBuf)
		cCloseErr := cf.Close()
		if cReadErr != nil || cCloseErr != nil {
			ok = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "chunk_unreadable",
				Backup:     backupHex,
				File:       cName,
				GroupIndex: groupIndex,
				ChunkIndex: chunkIdx,
				ChunkHash:  digestText(entry.ChunkHash),
				Detail:     fmt.Sprintf("read chunk: %v", errors.Join(cReadErr, cCloseErr)),
			})
			continue
		}
		if err := limiter.WaitN(ctx, len(chunkReadBuf)); err != nil {
			return false, chunkReadBuf, chunkDecompBuf, snapPayloadBuf, err
		}

		rawChunk, hdr, decErr := decodeChunkBlob(chunkReadBuf, entry.ChunkHash, chunkDecompBuf)
		if decErr != nil {
			ok = false
			kind := "chunk_checksum_mismatch"
			msg := decErr.Error()
			switch {
			case strings.Contains(msg, "lz4"):
				kind = "chunk_lz4_corrupt"
			case strings.Contains(msg, "truncated") || strings.Contains(msg, "length mismatch"):
				kind = "chunk_truncated"
			case strings.Contains(msg, "raw payload sha256"):
				kind = "chunk_raw_hash_mismatch"
			}
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       kind,
				Backup:     backupHex,
				File:       cName,
				GroupIndex: groupIndex,
				ChunkIndex: chunkIdx,
				ChunkHash:  digestText(entry.ChunkHash),
				Detail:     decErr.Error(),
			})
			continue
		}
		if hdr.CompressedLZ4() {
			chunkDecompBuf = rawChunk
		}
		if hdr.RawBytes != entry.RawBytes {
			ok = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "chunk_size_mismatch",
				Backup:     backupHex,
				File:       cName,
				GroupIndex: groupIndex,
				ChunkIndex: chunkIdx,
				ChunkHash:  digestText(entry.ChunkHash),
				Detail:     fmt.Sprintf("chunk raw bytes=%d expected=%d", hdr.RawBytes, entry.RawBytes),
			})
			continue
		}
		if _, alreadyCounted := verifiedChunkCache[entry.ChunkHash]; !alreadyCounted {
			verifiedChunkCache[entry.ChunkHash] = cachedChunkStatus{
				rawBytes: hdr.RawBytes, storedBytes: entry.StoredBytes, compressed: hdr.CompressedLZ4(), ok: true,
			}
			report.ChunksVerified++
			if hdr.CompressedLZ4() {
				report.ChunkLZ4Verified++
			}
		}
		if magicLen < len(magic) {
			magicLen += copy(magic[magicLen:], rawChunk)
		}
		_, _ = artHasher.Write(rawChunk)
		totalRaw += uint64(len(rawChunk))
	}

	if ok {
		var gotArtHash [sha256.Size]byte
		copy(gotArtHash[:], artHasher.Sum(nil))
		if totalRaw != cut.ArtifactBytes {
			ok = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "artifact_size_mismatch",
				Backup:     backupHex,
				File:       recName,
				GroupIndex: groupIndex,
				Detail:     fmt.Sprintf("reconstructed artifact bytes=%d expected=%d", totalRaw, cut.ArtifactBytes),
			})
		} else if gotArtHash != cut.ArtifactHash {
			ok = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "artifact_hash_mismatch",
				Backup:     backupHex,
				File:       recName,
				GroupIndex: groupIndex,
				Detail:     fmt.Sprintf("reconstructed artifact sha256=%x expected=%x", gotArtHash[:8], cut.ArtifactHash[:8]),
			})
		}
	}

	// If the reconstructed artifact is a VDBSNAP snapshot artifact, stream it
	// chunk-by-chunk (O(chunkSize) memory!) through VerifySnapshotArtifact.
	if ok && magicLen == len(magic) && magic == snapshotArtifactHeaderMagic {
		if snapPayloadBuf == nil {
			snapPayloadBuf = make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes)
		}
		stream := &chunkedArtifactReader{
			root:      root,
			recipe:    recipe,
			readBuf:   chunkReadBuf,
			decompBuf: chunkDecompBuf,
			hasher:    sha256.New(),
		}
		manifest, verifyErr := replicatedstate.VerifySnapshotArtifact(
			ThrottleReader(ctx, stream, limiter),
			replicatedstate.SnapshotArtifactCallbacks{PayloadBuffer: snapPayloadBuf},
		)
		chunkReadBuf = stream.readBuf
		chunkDecompBuf = stream.decompBuf
		if verifyErr != nil {
			if cause := context.Cause(ctx); cause != nil {
				return false, chunkReadBuf, chunkDecompBuf, snapPayloadBuf, cause
			}
			ok = false
			report.Findings = append(report.Findings, ScrubFinding{
				Kind:       "artifact_snapshot_corrupt",
				Backup:     backupHex,
				File:       recName,
				GroupIndex: groupIndex,
				Detail:     fmt.Sprintf("reconstructed snapshot artifact LZ4/chunk verification failed: %v", verifyErr),
			})
		} else {
			derivedCut, cutErr := GroupCutFromVerifiedArtifact(cut.SourceMember, manifest, cut.ArtifactHash, cut.ArtifactBytes)
			if cutErr != nil || derivedCut != cut {
				ok = false
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:       "artifact_snapshot_mismatch",
					Backup:     backupHex,
					File:       recName,
					GroupIndex: groupIndex,
					Detail:     fmt.Sprintf("reconstructed snapshot manifest cut mismatch: %v", cutErr),
				})
			}
		}
	}

	return ok, chunkReadBuf, chunkDecompBuf, snapPayloadBuf, nil
}
