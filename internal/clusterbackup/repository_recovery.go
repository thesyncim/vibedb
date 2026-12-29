package clusterbackup

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io/fs"
	"os"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
)

type intSet []int

func (s intSet) has(v int) bool {
	_, ok := slices.BinarySearch(s, v)
	return ok
}

func (s *intSet) add(v int) {
	cur := *s
	i, ok := slices.BinarySearch(cur, v)
	if !ok {
		*s = slices.Insert(cur, i, v)
	}
}

func (r *BackupRepository) recover() error {
	entries, err := fs.ReadDir(r.root.FS(), ".")
	if err != nil {
		return err
	}
	// Temporary files and artifacts without a published certificate are never
	// authoritative. Deletion markers are durable release commit points.
	var deleting, certificates, diskChunks, consistentSidecars, resumeOps bytemap.Set
	defer deleting.Close()
	defer certificates.Close()
	defer diskChunks.Close()
	defer consistentSidecars.Close()
	defer resumeOps.Close()
	for _, entry := range entries {
		name := entry.Name()
		if name == "repository.lock" {
			continue
		}
		if entry.Type()&fs.ModeType != 0 {
			return ErrRepository
		}
		kind, digest, _, ok := classifyRepoEntry(name)
		if !ok {
			return ErrRepository
		}
		switch kind {
		case repoEntryCert:
			certificates.Add(digest[:])
		case repoEntryDeleting:
			deleting.Add(digest[:])
		case repoEntryCertTemp, repoEntryArtifactTemp, repoEntryRecipeTemp, repoEntryChunkTemp,
			repoEntryLiveDraft, repoEntryConsistentTemp, repoEntryResumeTemp:
			if err := r.root.Remove(name); err != nil {
				return err
			}
		case repoEntryConsistent:
			consistentSidecars.Add(digest[:])
		case repoEntryResume:
			resumeOps.Add(digest[:])
		case repoEntryChunk:
			diskChunks.Add(digest[:])
		case repoEntryArtifact, repoEntryRecipe:
		default:
			return ErrRepository
		}
	}
	var deleteErr error
	deleting.Iterate(func(key []byte) bool {
		digest := [sha256.Size]byte(key)
		if err := r.finishDelete(digest); err != nil {
			deleteErr = err
			return false
		}
		certificates.Delete(key)
		consistentSidecars.Delete(key)
		return true
	})
	if deleteErr != nil {
		return deleteErr
	}
	// Orphan artifacts, recipes, and consistency sidecars without a live
	// certificate are incomplete publication state. For a live certificate,
	// retain the exact observed artifact/recipe index sets and sidecar presence
	// so loadCertificate can remove out-of-vector files and account the full
	// committed cut.
	var liveArtifactIdx, liveRecipeIdx bytemap.Table[int]
	liveArtifactIdx.Reserve(certificates.Len())
	liveRecipeIdx.Reserve(certificates.Len())
	defer liveArtifactIdx.Close()
	defer liveRecipeIdx.Close()
	var liveArtifacts, liveRecipes []intSet
	var liveSidecars bytemap.Set
	liveSidecars.Reserve(certificates.Len())
	defer liveSidecars.Close()

	entries, err = fs.ReadDir(r.root.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		kind, digest, index, ok := classifyRepoEntry(name)
		if !ok {
			continue
		}
		switch kind {
		case repoEntryArtifact:
			if !certificates.Has(digest[:]) {
				if err := r.root.Remove(name); err != nil {
					return err
				}
			} else {
				addLiveIndexed(&liveArtifactIdx, &liveArtifacts, digest, index)
			}
		case repoEntryRecipe:
			if !certificates.Has(digest[:]) {
				if err := r.root.Remove(name); err != nil {
					return err
				}
			} else {
				addLiveIndexed(&liveRecipeIdx, &liveRecipes, digest, index)
			}
		case repoEntryConsistent:
			if !certificates.Has(digest[:]) {
				if err := r.root.Remove(name); err != nil {
					return err
				}
				consistentSidecars.Delete(digest[:])
			} else {
				liveSidecars.Add(digest[:])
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
	parsed := make([]parsedCert, 0, certificates.Len())
	var readCertErr error
	certificates.Iterate(func(key []byte) bool {
		digest := [sha256.Size]byte(key)
		raw, err := readBackupFile(r.root, certificateName(digest), HeaderBytes+GroupCutBytes+TrailerBytes, AbsoluteMaxCertificateBytes, nil)
		if err != nil {
			readCertErr = errors.Join(ErrRepository, err)
			return false
		}
		certificate, openErr := OpenCertificate(raw)
		if openErr != nil || certificate.Digest != digest || len(certificate.Groups) > r.limits.MaxArtifacts {
			readCertErr = errors.Join(ErrRepository, openErr)
			return false
		}
		parsed = append(parsed, parsedCert{digest: digest, cert: certificate, rawLen: uint64(len(raw))})
		return true
	})
	if readCertErr != nil {
		return readCertErr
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

	var verifiedChunks bytemap.Table[chunkMeta]
	defer verifiedChunks.Close()
	for _, item := range parsed {
		hasSidecar := liveSidecars.Has(item.digest[:])
		var obsFlat, obsRecipes intSet
		if slot, ok := liveArtifactIdx.Get(item.digest[:]); ok {
			obsFlat = liveArtifacts[slot]
		}
		if slot, ok := liveRecipeIdx.Get(item.digest[:]); ok {
			obsRecipes = liveRecipes[slot]
		}
		if err := r.loadCertificate(item.digest, item.cert, item.rawLen,
			obsFlat, obsRecipes, hasSidecar, &diskChunks, &verifiedChunks); err != nil {
			return err
		}
	}

	// Validate resumable operation checkpoints; retain valid checkpoints and
	// pin their chunks so interrupted resumable backups can resume across reopen.
	var resumePinnedChunks bytemap.Set
	defer resumePinnedChunks.Close()
	resumeOps.Iterate(func(key []byte) bool {
		op := [sha256.Size]byte(key)
		cp, ok := r.loadAndValidateResumeCheckpointLocked(op, &diskChunks, &verifiedChunks)
		if !ok {
			_ = r.root.Remove(resumeName(op))
			return true
		}
		r.resumePutLocked(op, cp)
		return true
	})
	r.collectResumePinnedChunksLocked(&resumePinnedChunks, true)

	// Remove orphan chunk files not referenced by any live certificate or valid
	// resume checkpoint.
	removedOrphan := false
	var removeErr error
	diskChunks.Iterate(func(key []byte) bool {
		if r.chunks.Has(key) || resumePinnedChunks.Has(key) {
			return true
		}
		hash := [sha256.Size]byte(key)
		if err := r.root.Remove(chunkName(hash)); err != nil && !errors.Is(err, os.ErrNotExist) {
			removeErr = err
			return false
		}
		removedOrphan = true
		return true
	})
	if removeErr != nil {
		return removeErr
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
	observedFlat intSet,
	observedRecipes intSet,
	hasSidecar bool,
	diskChunks *bytemap.Set,
	verifiedChunks *bytemap.Table[chunkMeta],
) error {
	if certificate.ChainDepth > 0 {
		parentRec, ok := r.recordGetLocked(certificate.ParentBackupID)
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
	var removedFlat, removedRecipes bool
	var pruneErr error
	observedFlat, removedFlat, pruneErr = pruneOutOfRangeIndices(r.root, digest, observedFlat, len(certificate.Groups), artifactName)
	if pruneErr != nil {
		return pruneErr
	}
	observedRecipes, removedRecipes, pruneErr = pruneOutOfRangeIndices(r.root, digest, observedRecipes, len(certificate.Groups), recipeName)
	if pruneErr != nil {
		return pruneErr
	}
	if removedFlat || removedRecipes {
		if err := syncBackupRoot(r.root); err != nil {
			return err
		}
	}

	ownBytes := certRawBytes
	var recipes []ChunkRecipe
	var newChunkBytes uint64
	var newChunksForRecord bytemap.Table[chunkMeta]
	defer newChunksForRecord.Close()
	var refIncrements bytemap.Table[int]
	defer refIncrements.Close()

	for index, cut := range certificate.Groups {
		hasFlat := observedFlat.has(index)
		hasRecipe := observedRecipes.has(index)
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
		rawRecipe, err := readBackupFile(r.root, recipeName(digest, index), 1, AbsoluteMaxChunkRecipeBytes, nil)
		if err != nil {
			return errors.Join(ErrRepository, err)
		}
		recipe, recErr := OpenChunkRecipe(rawRecipe)
		if recErr != nil || recipe.ArtifactBytes != cut.ArtifactBytes || recipe.ArtifactHash != cut.ArtifactHash {
			return errors.Join(ErrRepository, recErr)
		}
		if recipe.HasParentRef {
			parentRec, ok := r.recordGetLocked(recipe.ParentRefDigest)
			if !ok || int(recipe.ParentRefGroupIndex) >= len(parentRec.certificate.Groups) || parentRec.isChunked {
				return errors.Join(ErrRepository, ErrInvalidChain)
			}
			parentCut := parentRec.certificate.Groups[recipe.ParentRefGroupIndex]
			if parentCut.ArtifactBytes != cut.ArtifactBytes || parentCut.ArtifactHash != cut.ArtifactHash {
				return errors.Join(ErrRepository, ErrArtifactEvidence)
			}
		} else {
			if err := r.verifyRecipeChunksLocked(recipe, diskChunks, verifiedChunks, func(entry ChunkRecipeEntry, meta chunkMeta) {
				if !r.chunks.Has(entry.ChunkHash[:]) && !newChunksForRecord.Has(entry.ChunkHash[:]) {
					newChunksForRecord.Put(entry.ChunkHash[:], meta)
					newChunkBytes += meta.storedBytes
				}
				incChunkPin(&refIncrements, entry.ChunkHash)
			}); err != nil {
				return err
			}
		}
		if recipes == nil {
			recipes = make([]ChunkRecipe, len(certificate.Groups))
		}
		recipes[index] = recipe
		ownBytes += uint64(len(rawRecipe))
	}
	var sidecarBytes uint64
	var consistent bool
	var snapshotTimestamp hlc.Timestamp
	if hasSidecar {
		sidecarRaw, sidecarErr := readBackupFile(r.root, consistentSidecarName(digest), 0, AbsoluteMaxCertificateBytes, nil)
		if sidecarErr != nil {
			return errors.Join(ErrRepository, sidecarErr)
		}
		cc, sidecarOpenErr := OpenConsistentCertificate(sidecarRaw, certificate)
		if sidecarOpenErr != nil {
			return errors.Join(ErrRepository, sidecarOpenErr)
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
	r.applyNewChunksLocked(&newChunksForRecord, &refIncrements)
	r.recordPutLocked(digest, backupRecord{
		certificate:       certificate,
		rawBytes:          ownBytes,
		sidecarBytes:      sidecarBytes,
		consistent:        consistent,
		snapshotTimestamp: snapshotTimestamp,
		recipes:           recipes,
		isChunked:         len(recipes) > 0,
	})
	r.artifacts += len(certificate.Groups)
	r.chunkBytes += newChunkBytes
	r.diskBytes += totalAdded
	return nil
}

func addLiveIndexed(idx *bytemap.Table[int], lists *[]intSet, digest [sha256.Size]byte, index int) {
	slot, exists := idx.Get(digest[:])
	if !exists {
		slot = len(*lists)
		*lists = append(*lists, nil)
		idx.Put(digest[:], slot)
	}
	(*lists)[slot].add(index)
}

func pruneOutOfRangeIndices(root *os.Root, digest [sha256.Size]byte, indices intSet, limit int, nameFn func([sha256.Size]byte, int) string) (intSet, bool, error) {
	removed := false
	kept := 0
	for _, index := range indices {
		if index < limit {
			indices[kept] = index
			kept++
			continue
		}
		if err := root.Remove(nameFn(digest, index)); err != nil {
			return nil, false, err
		}
		removed = true
	}
	return indices[:kept], removed, nil
}
