package clusterbackup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"os"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/buildgate"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/imageblock"
)

type indexedFile struct {
	index int
	name  string
}

type indexedFileList []indexedFile

func (l indexedFileList) get(idx int) (string, bool) {
	pos, ok := slices.BinarySearchFunc(l, idx, func(e indexedFile, key int) int {
		return e.index - key
	})
	if !ok {
		return "", false
	}
	return l[pos].name, true
}

func (l *indexedFileList) set(idx int, name string) {
	cur := *l
	pos, ok := slices.BinarySearchFunc(cur, idx, func(e indexedFile, key int) int {
		return e.index - key
	})
	if ok {
		cur[pos].name = name
		return
	}
	*l = slices.Insert(cur, pos, indexedFile{index: idx, name: name})
}

func putDigestFile(tbl *bytemap.Table[int], lists *[]indexedFileList, key [sha256.Size]byte, idx int, name string) {
	slot, ok := tbl.Get(key[:])
	if !ok {
		slot = len(*lists)
		*lists = append(*lists, nil)
		tbl.Put(key[:], slot)
	}
	(*lists)[slot].set(idx, name)
}

func getDigestFiles(tbl *bytemap.Table[int], lists []indexedFileList, key [sha256.Size]byte) indexedFileList {
	slot, ok := tbl.Get(key[:])
	if !ok {
		return nil
	}
	return lists[slot]
}

func (r *ScrubReport) addFinding(kind, backup, file string, groupIdx int, detail string) {
	r.Findings = append(r.Findings, ScrubFinding{Kind: kind, Backup: backup, File: file, GroupIndex: groupIdx, Detail: detail})
}

func addOrphanIndexedFiles(dst *[]string, certIdx *bytemap.Table[int], fileIdx *bytemap.Table[int], lists []indexedFileList) {
	fileIdx.Iterate(func(key []byte, slot int) bool {
		if !certIdx.Has(key) {
			for _, f := range lists[slot] {
				*dst = append(*dst, f.name)
			}
		}
		return true
	})
}

func errText(err error) string {
	if err == nil {
		return "<nil>"
	}
	return err.Error()
}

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

	var certFileIdx, flatFileIdx, recipeFileIdx, chunkFileIdx, consistentFileIdx bytemap.Table[int]
	defer certFileIdx.Close()
	defer flatFileIdx.Close()
	defer recipeFileIdx.Close()
	defer chunkFileIdx.Close()
	defer consistentFileIdx.Close()
	var certFileNames, chunkFileNames, consistentFileNames []string
	var flatFileLists, recipeFileLists []indexedFileList

	for _, entry := range entries {
		if cause := context.Cause(ctx); cause != nil {
			return ScrubReport{}, cause
		}
		name := entry.Name()
		if name == "repository.lock" {
			continue
		}
		if entry.Type()&fs.ModeType != 0 {
			report.addFinding("invalid_entry", "", name, 0, "non-regular repository entry "+strconv.Quote(name)+" (type="+entry.Type().String()+")")
			continue
		}
		if info, statErr := entry.Info(); statErr == nil && info.Size() > 0 {
			report.OnDiskBytes += uint64(info.Size())
		}

		kind, d, idx, ok := classifyRepoEntry(name)
		if !ok {
			report.addFinding("unknown_entry", "", name, 0, "unrecognized file "+strconv.Quote(name)+" in backup repository")
			continue
		}
		switch kind {
		case repoEntryCert:
			slotPut(&certFileIdx, &certFileNames, nil, d, name)
		case repoEntryDeleting:
			report.addFinding("pending_deletion", digestText(d), name, 0, "unfinished deletion marker "+strconv.Quote(name))
		case repoEntryArtifact:
			putDigestFile(&flatFileIdx, &flatFileLists, d, idx, name)
		case repoEntryRecipe:
			putDigestFile(&recipeFileIdx, &recipeFileLists, d, idx, name)
		case repoEntryChunk:
			slotPut(&chunkFileIdx, &chunkFileNames, nil, d, name)
		case repoEntryConsistent:
			slotPut(&consistentFileIdx, &consistentFileNames, nil, d, name)
		case repoEntryConsistentTemp, repoEntryResume, repoEntryResumeTemp,
			repoEntryCertTemp, repoEntryArtifactTemp, repoEntryRecipeTemp,
			repoEntryChunkTemp, repoEntryLiveDraft:
			report.OrphanFiles = append(report.OrphanFiles, name)
		}
	}

	// 1. Parse and authenticate every certificate file.
	var certIdx bytemap.Table[int]
	certIdx.Reserve(certFileIdx.Len())
	defer certIdx.Close()
	certs := make([]Certificate, 0, certFileIdx.Len())
	orderedDigests := make([][sha256.Size]byte, 0, certFileIdx.Len())
	certFileIdx.Iterate(func(key []byte, _ int) bool {
		orderedDigests = append(orderedDigests, [sha256.Size]byte(key))
		return true
	})
	slices.SortFunc(orderedDigests, func(a, b [sha256.Size]byte) int {
		return bytes.Compare(a[:], b[:])
	})

	for _, digest := range orderedDigests {
		if cause := context.Cause(ctx); cause != nil {
			return ScrubReport{}, cause
		}
		name, _ := slotGet(&certFileIdx, certFileNames, digest)
		raw, readErr := readBackupFile(root, name, HeaderBytes+GroupCutBytes+TrailerBytes, AbsoluteMaxCertificateBytes, nil)
		if readErr != nil {
			report.addFinding("certificate_corrupt", digestText(digest), name, 0, "read certificate: "+errText(readErr))
			continue
		}
		cert, decErr := OpenCertificate(raw)
		if decErr != nil || cert.Digest != digest {
			report.addFinding("certificate_corrupt", digestText(digest), name, 0, "certificate schema/digest verification failed: "+errText(decErr))
			continue
		}
		certIdx.Put(digest[:], len(certs))
		certs = append(certs, cert)
	}

	// Detect orphaned flat/recipe/sidecar files belonging to non-existent certs.
	addOrphanIndexedFiles(&report.OrphanFiles, &certIdx, &flatFileIdx, flatFileLists)
	addOrphanIndexedFiles(&report.OrphanFiles, &certIdx, &recipeFileIdx, recipeFileLists)
	consistentFileIdx.Iterate(func(key []byte, slot int) bool {
		if !certIdx.Has(key) {
			report.OrphanFiles = append(report.OrphanFiles, consistentFileNames[slot])
		}
		return true
	})

	// Reusable bounded buffers shared across the entire repository scrub so
	// memory stays strictly O(chunkSize), never O(backupSize).
	flatBlock := imageblock.Borrow()
	defer flatBlock.Release()
	scrub := artifactScrubber{
		root: root, limiter: limiter, report: &report,
		certIdx: &certIdx, certs: certs,
		flatFileIdx: &flatFileIdx, flatFileLists: flatFileLists,
		chunkFileIdx: &chunkFileIdx, chunkFileNames: chunkFileNames,
		flat: flatBlock[:],
	}
	defer scrub.chunks.Close()

	// 2. Deep-verify each certificate: buildgate, range coverage, parent chain,
	// consistency sidecar, and every artifact/chunk stream.
	for _, digest := range orderedDigests {
		cSlot, ok := certIdx.Get(digest[:])
		if !ok {
			continue
		}
		cert := certs[cSlot]
		if cause := context.Cause(ctx); cause != nil {
			return ScrubReport{}, cause
		}
		certName, _ := slotGet(&certFileIdx, certFileNames, digest)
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
				report.addFinding("build_identity_mismatch", digestHex, certName, 0, err.Error())
			}
		} else {
			summary.BuildCompatible = true
		}

		// Consistency HLC sidecar check (if present).
		if sidecarName, hasSidecar := slotGet(&consistentFileIdx, consistentFileNames, digest); hasSidecar {
			rawSidecar, readErr := readBackupFile(root, sidecarName, 0, AbsoluteMaxCertificateBytes, nil)
			if readErr != nil {
				report.addFinding("consistent_sidecar_corrupt", digestHex, sidecarName, 0, "read sidecar: "+errText(readErr))
			} else if cc, ccErr := OpenConsistentCertificate(rawSidecar, cert); ccErr != nil {
				report.addFinding("consistent_sidecar_corrupt", digestHex, sidecarName, 0, ccErr.Error())
			} else {
				summary.ConsistentHLCWall = cc.SnapshotTimestamp.WallTime
				summary.ConsistentHLCLog = cc.SnapshotTimestamp.Logical
			}
		}

		// Range-key coverage check.
		if rangeIssues := VerifyRangeCoverage(cert.Groups, opts.StrictSingleKeyspace); len(rangeIssues) > 0 {
			summary.RangeCoverageOK = false
			report.RangeCoverageOK = false
			for _, issue := range rangeIssues {
				report.addFinding(issue.Kind, digestHex, certName, 0, issue.Detail)
			}
		}

		// Incremental parent-chain closure check.
		if cert.ChainDepth > 0 {
			chainFindings := verifyCertParentChain(cert, &certIdx, certs)
			if len(chainFindings) > 0 {
				summary.ParentChainOK = false
				report.ParentChainsClosed = false
				report.Findings = append(report.Findings, chainFindings...)
			}
		}

		// Check out-of-range artifact/recipe files for this cert.
		flatList := getDigestFiles(&flatFileIdx, flatFileLists, digest)
		recipeList := getDigestFiles(&recipeFileIdx, recipeFileLists, digest)
		for _, f := range flatList {
			if f.index >= len(cert.Groups) {
				report.OrphanFiles = append(report.OrphanFiles, f.name)
			}
		}
		for _, f := range recipeList {
			if f.index >= len(cert.Groups) {
				report.OrphanFiles = append(report.OrphanFiles, f.name)
			}
		}

		// Deep-verify every group's artifact or chunk recipe stream.
		for idx, cut := range cert.Groups {
			if cause := context.Cause(ctx); cause != nil {
				return ScrubReport{}, cause
			}
			summary.LogicalBytes += cut.ArtifactBytes
			report.LogicalBytes += cut.ArtifactBytes

			flatName, hasFlat := flatList.get(idx)
			recName, hasRecipe := recipeList.get(idx)
			if !hasFlat && !hasRecipe {
				summary.ArtifactsOK = false
				report.addFinding("missing_artifact", digestHex, "", idx, "group "+strconv.Itoa(idx)+" artifact missing (neither "+artifactName(digest, idx)+" nor "+recipeName(digest, idx)+" found)")
				continue
			}
			if hasFlat && hasRecipe {
				summary.ArtifactsOK = false
				report.addFinding("ambiguous_artifact", digestHex, recName, idx, "group "+strconv.Itoa(idx)+" has both flat artifact "+flatName+" and chunk recipe "+recName)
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
	chunkFileIdx.Iterate(func(key []byte, slot int) bool {
		if !scrub.chunks.Has(key) {
			name := chunkFileNames[slot]
			report.UnreferencedChunks = append(report.UnreferencedChunks, name)
			if opts.FailOnOrphans {
				report.Findings = append(report.Findings, ScrubFinding{
					Kind:      "orphan_chunk",
					File:      name,
					ChunkHash: digestText([sha256.Size]byte(key)),
					Detail:    "content-addressed chunk " + strconv.Quote(name) + " is not referenced by any live backup",
				})
			}
		}
		return true
	})
	slices.Sort(report.UnreferencedChunks)
	slices.Sort(report.OrphanFiles)
	if opts.FailOnOrphans {
		for _, name := range report.OrphanFiles {
			report.addFinding("orphan_file", "", name, 0, "orphaned/incomplete upload artifact "+strconv.Quote(name))
		}
	}

	report.OK = len(report.Findings) == 0
	return report, nil
}

func verifyCertParentChain(cert Certificate, certIdx *bytemap.Table[int], certs []Certificate) []ScrubFinding {
	digestHex := digestText(cert.Digest)
	fail := func(kind, backup, detail string) []ScrubFinding {
		return []ScrubFinding{{Kind: kind, Backup: backup, Detail: detail}}
	}
	var visited cycleDetector
	defer visited.close()
	cur := cert
	for {
		if !visited.add(cur.Digest, int(cert.ChainDepth)+1) {
			return fail("chain_cycle", digestHex, "incremental parent chain cycles at "+digestText(cur.Digest))
		}
		if cur.ChainDepth == 0 {
			if cur.Digest != cert.BaseBackupID {
				return fail("broken_chain", digestHex, "base_backup_id "+digestText(cert.BaseBackupID)+" does not match root full backup "+digestText(cur.Digest))
			}
			return nil
		}
		pSlot, ok := certIdx.Get(cur.ParentBackupID[:])
		if !ok {
			return fail("missing_parent", digestText(cur.Digest), "incremental backup "+digestText(cur.Digest)+" references missing parent "+digestText(cur.ParentBackupID))
		}
		parent := certs[pSlot]
		if cur.ChainDepth != parent.ChainDepth+1 {
			return fail("broken_chain", digestHex, "chain_depth="+strconv.FormatUint(uint64(cur.ChainDepth), 10)+
				" != parent "+digestText(parent.Digest)+" chain_depth+1 ("+strconv.FormatUint(uint64(parent.ChainDepth+1), 10)+")")
		}
		if cur.CatalogGeneration < parent.CatalogGeneration {
			return fail("chain_generation_regression", digestHex, "catalog_generation="+strconv.FormatUint(cur.CatalogGeneration, 10)+
				" regressed below parent "+digestText(parent.Digest)+" catalog_generation="+strconv.FormatUint(parent.CatalogGeneration, 10))
		}
		cur = parent
	}
}
