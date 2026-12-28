package clusterbackup

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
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
		if digest, ok := parseDigestName(name, "c-"); ok {
			certificates.Add(digest[:])
			continue
		}
		if digest, ok := parseDigestName(name, "d-"); ok {
			deleting.Add(digest[:])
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
				consistentSidecars.Add(digest[:])
			}
			continue
		}
		if op, isTemp, ok := parseResumeName(name); ok {
			if isTemp {
				if err := r.root.Remove(name); err != nil {
					return err
				}
			} else {
				resumeOps.Add(op[:])
			}
			continue
		}
		if hash, ok := parseDigestName(name, "k-"); ok {
			diskChunks.Add(hash[:])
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
		if digest, index, ok := parseArtifactName(name, "a-"); ok {
			if !certificates.Has(digest[:]) {
				if err := r.root.Remove(name); err != nil {
					return err
				}
			} else {
				slot, exists := liveArtifactIdx.Get(digest[:])
				if !exists {
					slot = len(liveArtifacts)
					liveArtifacts = append(liveArtifacts, nil)
					liveArtifactIdx.Put(digest[:], slot)
				}
				liveArtifacts[slot].add(index)
			}
			continue
		}
		if digest, index, ok := parseArtifactName(name, "m-"); ok {
			if !certificates.Has(digest[:]) {
				if err := r.root.Remove(name); err != nil {
					return err
				}
			} else {
				slot, exists := liveRecipeIdx.Get(digest[:])
				if !exists {
					slot = len(liveRecipes)
					liveRecipes = append(liveRecipes, nil)
					liveRecipeIdx.Put(digest[:], slot)
				}
				liveRecipes[slot].add(index)
			}
			continue
		}
		if digest, isTemp, ok := parseConsistentSidecarName(name); ok && !isTemp {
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
		file, err := openBackupRegular(r.root, certificateName(digest), os.O_RDONLY, 0)
		if err != nil {
			readCertErr = err
			return false
		}
		info, statErr := file.Stat()
		if statErr != nil || info.Size() < HeaderBytes+GroupCutBytes+TrailerBytes || info.Size() > AbsoluteMaxCertificateBytes {
			_ = file.Close()
			readCertErr = errors.Join(ErrRepository, statErr)
			return false
		}
		raw := make([]byte, info.Size())
		_, readErr := io.ReadFull(file, raw)
		closeErr := file.Close()
		certificate, openErr := OpenCertificate(raw)
		if readErr != nil || closeErr != nil || openErr != nil || certificate.Digest != digest ||
			len(certificate.Groups) > r.limits.MaxArtifacts {
			readCertErr = errors.Join(ErrRepository, readErr, closeErr, openErr)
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
		for _, item := range cp.Completed {
			for _, entry := range item.Recipe.Chunks {
				resumePinnedChunks.Add(entry.ChunkHash[:])
			}
		}
		return true
	})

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
	removed := false
	kept := 0
	for _, index := range observedFlat {
		if index < len(certificate.Groups) {
			observedFlat[kept] = index
			kept++
			continue
		}
		if err := r.root.Remove(artifactName(digest, index)); err != nil {
			return err
		}
		removed = true
	}
	observedFlat = observedFlat[:kept]
	kept = 0
	for _, index := range observedRecipes {
		if index < len(certificate.Groups) {
			observedRecipes[kept] = index
			kept++
			continue
		}
		if err := r.root.Remove(recipeName(digest, index)); err != nil {
			return err
		}
		removed = true
	}
	observedRecipes = observedRecipes[:kept]
	if removed {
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
			parentRec, ok := r.recordGetLocked(recipe.ParentRefDigest)
			if !ok || int(recipe.ParentRefGroupIndex) >= len(parentRec.certificate.Groups) || parentRec.isChunked {
				return errors.Join(ErrRepository, ErrInvalidChain)
			}
			parentCut := parentRec.certificate.Groups[recipe.ParentRefGroupIndex]
			if parentCut.ArtifactBytes != cut.ArtifactBytes || parentCut.ArtifactHash != cut.ArtifactHash {
				return errors.Join(ErrRepository, ErrArtifactEvidence)
			}
		} else {
			for _, entry := range recipe.Chunks {
				if !diskChunks.Has(entry.ChunkHash[:]) {
					return errors.Join(ErrRepository, ErrChunkCorrupt)
				}
				meta, alreadyVerified := verifiedChunks.Get(entry.ChunkHash[:])
				if !alreadyVerified {
					verifiedMeta, verifyErr := verifyChunkBlobFile(r.root, entry.ChunkHash, entry.RawBytes, entry.StoredBytes)
					if verifyErr != nil {
						return errors.Join(ErrRepository, verifyErr)
					}
					meta = verifiedMeta
					verifiedChunks.Put(entry.ChunkHash[:], meta)
				} else if meta.rawBytes != entry.RawBytes || meta.storedBytes != uint64(entry.StoredBytes) {
					return errors.Join(ErrRepository, ErrChunkCorrupt)
				}
				if !r.chunks.Has(entry.ChunkHash[:]) {
					if !newChunksForRecord.Has(entry.ChunkHash[:]) {
						newChunksForRecord.Put(entry.ChunkHash[:], meta)
						newChunkBytes += meta.storedBytes
					}
				}
				incChunkPin(&refIncrements, entry.ChunkHash)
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
	newChunksForRecord.Iterate(func(key []byte, meta chunkMeta) bool {
		r.chunks.Put(key, chunkMeta{storedBytes: meta.storedBytes, rawBytes: meta.rawBytes, refs: 0})
		return true
	})
	refIncrements.Iterate(func(key []byte, inc int) bool {
		if metaPtr, ok := r.chunks.GetPtr(key); ok {
			metaPtr.refs += inc
		}
		return true
	})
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
