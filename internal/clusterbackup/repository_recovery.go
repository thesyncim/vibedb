package clusterbackup

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"io/fs"
	"os"
	"slices"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func (r *BackupRepository) recover() error {
	entries, err := fs.ReadDir(r.root.FS(), ".")
	if err != nil {
		return err
	}
	// Temporary files and artifacts without a published certificate are never
	// authoritative. Deletion markers are durable release commit points.
	deleting := make(map[[sha256.Size]byte]struct{})
	certificates := make(map[[sha256.Size]byte]struct{})
	diskChunks := make(map[[sha256.Size]byte]struct{})
	consistentSidecars := make(map[[sha256.Size]byte]struct{})
	resumeOps := make(map[[sha256.Size]byte]struct{})
	for _, entry := range entries {
		name := entry.Name()
		if name == "repository.lock" {
			continue
		}
		if entry.Type()&fs.ModeType != 0 {
			return ErrRepository
		}
		if digest, ok := parseDigestName(name, "c-"); ok {
			certificates[digest] = struct{}{}
			continue
		}
		if digest, ok := parseDigestName(name, "d-"); ok {
			deleting[digest] = struct{}{}
			continue
		}
		if _, ok := parseDigestName(name, "tc-"); ok {
			if err := r.root.Remove(name); err != nil {
				return err
			}
			continue
		}
		if _, _, ok := parseArtifactName(name, "ta-"); ok {
			if err := r.root.Remove(name); err != nil {
				return err
			}
			continue
		}
		if _, _, ok := parseArtifactName(name, "tm-"); ok {
			if err := r.root.Remove(name); err != nil {
				return err
			}
			continue
		}
		if _, ok := parseChunkTempName(name); ok {
			if err := r.root.Remove(name); err != nil {
				return err
			}
			continue
		}
		if _, _, ok := parseArtifactName(name, "lb-"); ok {
			if err := r.root.Remove(name); err != nil {
				return err
			}
			continue
		}
		if digest, isTemp, ok := parseConsistentSidecarName(name); ok {
			if isTemp {
				if err := r.root.Remove(name); err != nil {
					return err
				}
			} else {
				consistentSidecars[digest] = struct{}{}
			}
			continue
		}
		if op, isTemp, ok := parseResumeName(name); ok {
			if isTemp {
				if err := r.root.Remove(name); err != nil {
					return err
				}
			} else {
				resumeOps[op] = struct{}{}
			}
			continue
		}
		if hash, ok := parseDigestName(name, "k-"); ok {
			diskChunks[hash] = struct{}{}
			continue
		}
		if _, _, ok := parseArtifactName(name, "a-"); ok {
			continue
		}
		if _, _, ok := parseArtifactName(name, "m-"); ok {
			continue
		}
		return ErrRepository
	}
	for digest := range deleting {
		if err := r.finishDelete(digest); err != nil {
			return err
		}
		delete(certificates, digest)
		delete(consistentSidecars, digest)
	}
	// Orphan artifacts, recipes, and consistency sidecars without a live
	// certificate are incomplete publication state. For a live certificate,
	// retain the exact observed artifact/recipe index sets and sidecar presence
	// so loadCertificate can remove out-of-vector files and account the full
	// committed cut.
	liveArtifacts := make(map[[sha256.Size]byte]map[int]struct{}, len(certificates))
	liveRecipes := make(map[[sha256.Size]byte]map[int]struct{}, len(certificates))
	liveSidecars := make(map[[sha256.Size]byte]struct{}, len(certificates))
	entries, err = fs.ReadDir(r.root.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if digest, index, ok := parseArtifactName(name, "a-"); ok {
			if _, live := certificates[digest]; !live {
				if err := r.root.Remove(name); err != nil {
					return err
				}
			} else {
				indices := liveArtifacts[digest]
				if indices == nil {
					indices = make(map[int]struct{})
					liveArtifacts[digest] = indices
				}
				indices[index] = struct{}{}
			}
			continue
		}
		if digest, index, ok := parseArtifactName(name, "m-"); ok {
			if _, live := certificates[digest]; !live {
				if err := r.root.Remove(name); err != nil {
					return err
				}
			} else {
				indices := liveRecipes[digest]
				if indices == nil {
					indices = make(map[int]struct{})
					liveRecipes[digest] = indices
				}
				indices[index] = struct{}{}
			}
			continue
		}
		if digest, isTemp, ok := parseConsistentSidecarName(name); ok && !isTemp {
			if _, live := certificates[digest]; !live {
				if err := r.root.Remove(name); err != nil {
					return err
				}
				delete(consistentSidecars, digest)
			} else {
				liveSidecars[digest] = struct{}{}
			}
		}
	}
	if err := syncBackupRoot(r.root); err != nil {
		return err
	}

	// Read and authenticate all live certificates first, then load in ascending
	// ChainDepth order so parent backups are admitted before their incrementals.
	type parsedCert struct {
		digest [sha256.Size]byte
		cert   Certificate
		rawLen uint64
	}
	parsed := make([]parsedCert, 0, len(certificates))
	for digest := range certificates {
		file, err := openBackupRegular(r.root, certificateName(digest), os.O_RDONLY, 0)
		if err != nil {
			return err
		}
		info, statErr := file.Stat()
		if statErr != nil || info.Size() < HeaderBytes+GroupCutBytes+TrailerBytes || info.Size() > AbsoluteMaxCertificateBytes {
			_ = file.Close()
			return errors.Join(ErrRepository, statErr)
		}
		raw := make([]byte, info.Size())
		_, readErr := io.ReadFull(file, raw)
		closeErr := file.Close()
		certificate, openErr := OpenCertificate(raw)
		if readErr != nil || closeErr != nil || openErr != nil || certificate.Digest != digest ||
			len(certificate.Groups) > r.limits.MaxArtifacts {
			return errors.Join(ErrRepository, readErr, closeErr, openErr)
		}
		parsed = append(parsed, parsedCert{digest: digest, cert: certificate, rawLen: uint64(len(raw))})
	}
	if len(parsed) > r.limits.MaxBackups {
		return ErrRepository
	}
	slices.SortFunc(parsed, func(a, b parsedCert) int {
		if a.cert.ChainDepth != b.cert.ChainDepth {
			if a.cert.ChainDepth < b.cert.ChainDepth {
				return -1
			}
			return 1
		}
		return bytes.Compare(a.digest[:], b.digest[:])
	})

	verifiedChunks := make(map[[sha256.Size]byte]chunkMeta)
	for _, item := range parsed {
		_, hasSidecar := liveSidecars[item.digest]
		if err := r.loadCertificate(item.digest, item.cert, item.rawLen,
			liveArtifacts[item.digest], liveRecipes[item.digest], hasSidecar, diskChunks, verifiedChunks); err != nil {
			return err
		}
	}

	// Validate resumable operation checkpoints; retain valid checkpoints and
	// pin their chunks so interrupted resumable backups can resume across reopen.
	resumePinnedChunks := make(map[[sha256.Size]byte]struct{})
	for op := range resumeOps {
		cp, ok := r.loadAndValidateResumeCheckpointLocked(op, diskChunks, verifiedChunks)
		if !ok {
			_ = r.root.Remove(resumeName(op))
			continue
		}
		r.resumes[op] = cp
		for _, item := range cp.Completed {
			for _, entry := range item.Recipe.Chunks {
				resumePinnedChunks[entry.ChunkHash] = struct{}{}
			}
		}
	}

	// Remove orphan chunk files not referenced by any live certificate or valid
	// resume checkpoint.
	removedOrphan := false
	for hash := range diskChunks {
		if _, live := r.chunks[hash]; live {
			continue
		}
		if _, pinned := resumePinnedChunks[hash]; pinned {
			continue
		}
		if err := r.root.Remove(chunkName(hash)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		removedOrphan = true
	}
	if removedOrphan {
		if err := syncBackupRoot(r.root); err != nil {
			return err
		}
	}
	return nil
}

func (r *BackupRepository) loadCertificate(
	digest [sha256.Size]byte,
	certificate Certificate,
	certRawBytes uint64,
	observedFlat map[int]struct{},
	observedRecipes map[int]struct{},
	hasSidecar bool,
	diskChunks map[[sha256.Size]byte]struct{},
	verifiedChunks map[[sha256.Size]byte]chunkMeta,
) error {
	if certificate.ChainDepth > 0 {
		parentRec, ok := r.records[certificate.ParentBackupID]
		if !ok {
			return errors.Join(ErrRepository, ErrInvalidChain)
		}
		expectedBase := parentRec.certificate.Digest
		if parentRec.certificate.ChainDepth > 0 {
			expectedBase = parentRec.certificate.BaseBackupID
		}
		if certificate.ChainDepth != parentRec.certificate.ChainDepth+1 ||
			certificate.BaseBackupID != expectedBase {
			return errors.Join(ErrRepository, ErrInvalidChain)
		}
	}

	// Artifact and recipe names beyond the authenticated certificate vector are
	// never live. Reclaim and sync them before admitting/accounting this backup.
	removed := false
	for index := range observedFlat {
		if index < len(certificate.Groups) {
			continue
		}
		if err := r.root.Remove(artifactName(digest, index)); err != nil {
			return err
		}
		delete(observedFlat, index)
		removed = true
	}
	for index := range observedRecipes {
		if index < len(certificate.Groups) {
			continue
		}
		if err := r.root.Remove(recipeName(digest, index)); err != nil {
			return err
		}
		delete(observedRecipes, index)
		removed = true
	}
	if removed {
		if err := syncBackupRoot(r.root); err != nil {
			return err
		}
	}

	ownBytes := certRawBytes
	var recipes map[int]ChunkRecipe
	var newChunkBytes uint64
	newChunksForRecord := make(map[[sha256.Size]byte]chunkMeta)
	refIncrements := make(map[[sha256.Size]byte]int)

	for index, cut := range certificate.Groups {
		_, hasFlat := observedFlat[index]
		_, hasRecipe := observedRecipes[index]
		if hasFlat == hasRecipe {
			return ErrRepository
		}
		if cut.ArtifactBytes > r.limits.MaxArtifactBytes {
			return ErrBound
		}
		if hasFlat {
			artifact, err := openBackupRegular(r.root, artifactName(digest, index), os.O_RDONLY, 0)
			if err != nil {
				return errors.Join(ErrRepository, err)
			}
			actual, verifyErr := verifyArtifact(artifact, cut)
			closeErr := artifact.Close()
			if verifyErr != nil || closeErr != nil || actual != cut.ArtifactBytes {
				return errors.Join(ErrRepository, verifyErr, closeErr)
			}
			ownBytes += actual
			continue
		}
		// Chunked / incremental recipe artifact.
		rFile, err := openBackupRegular(r.root, recipeName(digest, index), os.O_RDONLY, 0)
		if err != nil {
			return errors.Join(ErrRepository, err)
		}
		rInfo, statErr := rFile.Stat()
		if statErr != nil || rInfo.Size() <= 0 || rInfo.Size() > AbsoluteMaxChunkRecipeBytes {
			_ = rFile.Close()
			return errors.Join(ErrRepository, statErr)
		}
		rawRecipe := make([]byte, rInfo.Size())
		_, readErr := io.ReadFull(rFile, rawRecipe)
		closeErr := rFile.Close()
		if readErr != nil || closeErr != nil {
			return errors.Join(ErrRepository, readErr, closeErr)
		}
		recipe, recErr := OpenChunkRecipe(rawRecipe)
		if recErr != nil || recipe.ArtifactBytes != cut.ArtifactBytes || recipe.ArtifactHash != cut.ArtifactHash {
			return errors.Join(ErrRepository, recErr)
		}
		if recipe.HasParentRef {
			parentRec, ok := r.records[recipe.ParentRefDigest]
			if !ok || int(recipe.ParentRefGroupIndex) >= len(parentRec.certificate.Groups) || parentRec.isChunked {
				return errors.Join(ErrRepository, ErrInvalidChain)
			}
			parentCut := parentRec.certificate.Groups[recipe.ParentRefGroupIndex]
			if parentCut.ArtifactBytes != cut.ArtifactBytes || parentCut.ArtifactHash != cut.ArtifactHash {
				return errors.Join(ErrRepository, ErrArtifactEvidence)
			}
		} else {
			for _, entry := range recipe.Chunks {
				if _, exists := diskChunks[entry.ChunkHash]; !exists {
					return errors.Join(ErrRepository, ErrChunkCorrupt)
				}
				meta, alreadyVerified := verifiedChunks[entry.ChunkHash]
				if !alreadyVerified {
					verifiedMeta, verifyErr := verifyChunkBlobFile(r.root, entry.ChunkHash, entry.RawBytes, entry.StoredBytes)
					if verifyErr != nil {
						return errors.Join(ErrRepository, verifyErr)
					}
					meta = verifiedMeta
					verifiedChunks[entry.ChunkHash] = meta
				} else if meta.rawBytes != entry.RawBytes || meta.storedBytes != uint64(entry.StoredBytes) {
					return errors.Join(ErrRepository, ErrChunkCorrupt)
				}
				if _, existing := r.chunks[entry.ChunkHash]; !existing {
					if _, queued := newChunksForRecord[entry.ChunkHash]; !queued {
						newChunksForRecord[entry.ChunkHash] = meta
						newChunkBytes += meta.storedBytes
					}
				}
				refIncrements[entry.ChunkHash]++
			}
		}
		if recipes == nil {
			recipes = make(map[int]ChunkRecipe, len(certificate.Groups))
		}
		recipes[index] = recipe
		ownBytes += uint64(len(rawRecipe))
	}
	var sidecarBytes uint64
	var consistent bool
	var snapshotTimestamp hlc.Timestamp
	if hasSidecar {
		sidecarFile, sidecarErr := openBackupRegular(r.root, consistentSidecarName(digest), os.O_RDONLY, 0)
		if sidecarErr != nil {
			return errors.Join(ErrRepository, sidecarErr)
		}
		sidecarInfo, sidecarStatErr := sidecarFile.Stat()
		if sidecarStatErr != nil || sidecarInfo.Size() < 0 || sidecarInfo.Size() > AbsoluteMaxCertificateBytes {
			_ = sidecarFile.Close()
			return errors.Join(ErrRepository, sidecarStatErr)
		}
		sidecarRaw := make([]byte, sidecarInfo.Size())
		_, sidecarReadErr := io.ReadFull(sidecarFile, sidecarRaw)
		sidecarCloseErr := sidecarFile.Close()
		cc, sidecarOpenErr := OpenConsistentCertificate(sidecarRaw, certificate)
		if sidecarReadErr != nil || sidecarCloseErr != nil || sidecarOpenErr != nil {
			return errors.Join(ErrRepository, sidecarReadErr, sidecarCloseErr, sidecarOpenErr)
		}
		sidecarBytes = uint64(len(sidecarRaw))
		ownBytes += sidecarBytes
		consistent = true
		snapshotTimestamp = cc.SnapshotTimestamp
	}

	totalAdded := ownBytes + newChunkBytes
	if r.artifacts > r.limits.MaxArtifacts-len(certificate.Groups) || totalAdded > r.limits.MaxDiskBytes-r.diskBytes {
		return ErrBound
	}
	for hash, meta := range newChunksForRecord {
		r.chunks[hash] = chunkMeta{storedBytes: meta.storedBytes, rawBytes: meta.rawBytes, refs: 0}
	}
	for hash, inc := range refIncrements {
		meta := r.chunks[hash]
		meta.refs += inc
		r.chunks[hash] = meta
	}
	r.records[digest] = backupRecord{
		certificate:       certificate,
		rawBytes:          ownBytes,
		sidecarBytes:      sidecarBytes,
		consistent:        consistent,
		snapshotTimestamp: snapshotTimestamp,
		recipes:           recipes,
		isChunked:         len(recipes) > 0,
	}
	r.artifacts += len(certificate.Groups)
	r.chunkBytes += newChunkBytes
	r.diskBytes += totalAdded
	return nil
}
