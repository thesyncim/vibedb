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

	"github.com/thesyncim/vibedb/internal/buildgate"
	"github.com/thesyncim/vibedb/internal/imageblock"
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
	scrub := artifactScrubber{
		root: root, limiter: limiter, report: &report,
		certs: certs, flatFiles: flatFiles, chunkFiles: chunkFiles,
		chunks: make(map[[sha256.Size]byte]bool),
		flat:   flatBlock[:],
	}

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

			var artOK bool
			var scrubErr error
			if hasFlat {
				artOK, scrubErr = scrub.flatArtifact(ctx, digestHex, idx, flatName, cut)
			} else {
				artOK, scrubErr = scrub.chunkedArtifact(ctx, digestHex, idx, recName, cut)
			}
			if scrubErr != nil {
				return ScrubReport{}, scrubErr
			}
			if artOK {
				report.ArtifactsVerified++
			} else {
				summary.ArtifactsOK = false
			}
		}

		report.Backups = append(report.Backups, summary)
	}
	report.BackupCount = len(report.Backups)

	// 3. Report unreferenced content-addressed chunk files and orphan files.
	for h, name := range chunkFiles {
		if _, used := scrub.chunks[h]; !used {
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
