package manifest

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"math"
	"os"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

type verifiedArtifactKey struct {
	path      string
	sizeBytes int64
	sha256    string
}

type liveArtifactMeta struct {
	path      string
	gen       uint64
	sizeBytes int64
	sha256    string
	info      os.FileInfo
}

type liveArtifactIndex struct {
	byPath bytemap.Table[uint32]
	byFold bytemap.Table[uint32]
	metas  []liveArtifactMeta
}

func (idx *liveArtifactIndex) lookupPath(relPath string) (liveArtifactMeta, bool) {
	i, ok := idx.byPath.GetString(relPath)
	if !ok {
		return liveArtifactMeta{}, false
	}
	return idx.metas[i], true
}

func (idx *liveArtifactIndex) lookupFold(relPath string) (liveArtifactMeta, bool) {
	var buf [128]byte
	foldedBytes, foldedStr := foldPathKey(buf[:], relPath)
	var i uint32
	var ok bool
	if foldedStr != "" {
		i, ok = idx.byFold.GetString(foldedStr)
	} else {
		i, ok = idx.byFold.Get(foldedBytes)
	}
	if !ok {
		return liveArtifactMeta{}, false
	}
	return idx.metas[i], true
}

type verifiedArtifactCache struct {
	byPath  bytemap.Table[uint32]
	entries []verifiedArtifactEntry
}

type verifiedArtifactEntry struct {
	sizeBytes int64
	sha256    string
	info      os.FileInfo
}

func (c *verifiedArtifactCache) lookup(ref fileRef) (os.FileInfo, bool) {
	if c == nil {
		return nil, false
	}
	i, ok := c.byPath.GetString(ref.path)
	if !ok {
		return nil, false
	}
	e := c.entries[i]
	if e.sizeBytes != ref.sizeBytes || e.sha256 != ref.sha256 {
		return nil, false
	}
	return e.info, true
}

func (c *verifiedArtifactCache) store(ref fileRef, info os.FileInfo) {
	if c == nil {
		return
	}
	entry := verifiedArtifactEntry{
		sizeBytes: ref.sizeBytes,
		sha256:    ref.sha256,
		info:      info,
	}
	if i, ok := c.byPath.GetString(ref.path); ok {
		c.entries[i] = entry
		return
	}
	c.byPath.PutString(ref.path, uint32(len(c.entries)))
	c.entries = append(c.entries, entry)
}

// Publish validates in, enforces cross-generation immutability and case-fold
// path safety, verifies and fsyncs every newly staged relative artifact file
// and its parent directory chain (via O_NOFOLLOW, exact SizeBytes, and exact
// SHA-256), round-trip verifies canonical JSON encoding, writes
// MANIFEST-<gen>.json atomically, fsyncs the directory, and atomically
// updates CURRENT to point to <gen>.
//
// in.Gen must strictly equal CurrentGen()+1; once CURRENT durably names in.Gen,
// GEN_HWM is advanced to it so the number can never be published again. A
// manifest carrying RollbackMeta must reference the exact closure of the live
// generation it names. If in.SchemaVersion is 0, it
// defaults to SchemaVersion (1). If in.PublishedAtUnix is 0, it defaults to
// the Manager's clock Unix timestamp. If in.ManifestSHA256 is empty, it is
// computed canonically; if non-empty, it must match the computed digest.
//
// Any post-rename directory fsync failure poisons the Manager with
// ErrManagerPoisoned until Close and Open run crash recovery.
func (m *Manager) Publish(in GenerationManifest) (*GenerationManifest, error) {
	if m == nil {
		return nil, ErrClosed
	}
	m.pubMu.Lock()
	defer m.pubMu.Unlock()

	if m.closed.Load() {
		return nil, ErrClosed
	}
	if perr := m.checkPoisoned(); perr != nil {
		return nil, perr
	}

	cand := in.Clone()
	if cand.SchemaVersion == 0 {
		cand.SchemaVersion = SchemaVersion
	} else if cand.SchemaVersion != SchemaVersion {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrUnsupportedVersion, cand.SchemaVersion, SchemaVersion)
	}
	if cand.PublishedAtUnix < 0 {
		return nil, fmt.Errorf("%w: published_at_unix must be >= 0, got %d", ErrInvalidManifest, cand.PublishedAtUnix)
	}
	if cand.PublishedAtUnix == 0 {
		cand.PublishedAtUnix = max(m.clock().Unix(), 0)
	}

	if cand.Gen == 0 {
		return nil, fmt.Errorf("%w: gen must be >= 1", ErrInvalidManifest)
	}
	if m.currentGen == math.MaxUint64 {
		return nil, fmt.Errorf("%w: generation counter exhausted", ErrNonMonotonicGen)
	}
	if wantGen := m.currentGen + 1; cand.Gen != wantGen {
		return nil, fmt.Errorf("%w: got gen %d, want %d", ErrNonMonotonicGen, cand.Gen, wantGen)
	}

	if err := cand.validateBody(); err != nil {
		return nil, err
	}
	if err := m.checkRollbackTarget(cand); err != nil {
		return nil, err
	}
	cand.normalizeTables()
	computedSHA, err := cand.ComputeManifestSHA256()
	if err != nil {
		return nil, err
	}
	if cand.ManifestSHA256 != "" {
		if err := ValidateSHA256(cand.ManifestSHA256); err != nil {
			return nil, fmt.Errorf("%w: manifest_sha256: %w", ErrInvalidManifest, err)
		}
		if subtle.ConstantTimeCompare([]byte(cand.ManifestSHA256), []byte(computedSHA)) != 1 {
			return nil, fmt.Errorf("%w: manifest_sha256 mismatch: got %s, want %s",
				ErrChecksumMismatch, cand.ManifestSHA256, computedSHA)
		}
	} else {
		cand.ManifestSHA256 = computedSHA
	}

	// Snapshot live artifact immutability and case-folding index.
	liveIdx := m.snapshotLiveArtifacts()

	refs := cand.allFileRefs()
	for _, ref := range refs {
		if existing, ok := liveIdx.lookupPath(ref.path); ok {
			if existing.sizeBytes != ref.sizeBytes || existing.sha256 != ref.sha256 {
				return nil, fmt.Errorf("%w: path %q already pinned by generation %d with different size or sha256",
					ErrImmutableArtifactConflict, ref.path, existing.gen)
			}
		}
		if existing, ok := liveIdx.lookupFold(ref.path); ok && existing.path != ref.path {
			return nil, fmt.Errorf("%w: path %q collides case-insensitively with live path %q",
				ErrInvalidManifest, ref.path, existing.path)
		}
	}

	var syncHook func(string) error
	if m.hooks != nil {
		syncHook = m.hooks.onDirSync
	}

	// Verify every referenced artifact on disk and fsync any artifact not
	// already durable in a live generation.
	var pathInfos pathInfoSet
	pathInfos.reserve(len(refs))
	seenPaths := make([]string, 0, len(refs))
	var newlyDurablePaths []string
	var verifiedThisPublish bytemap.Set
	if len(refs) > 0 {
		verifiedThisPublish.Reserve(len(refs))
	}
	for _, ref := range refs {
		if !verifiedThisPublish.AddString(ref.path) {
			continue
		}
		existing, alreadyDurable := liveIdx.lookupPath(ref.path)
		needSync := !alreadyDurable
		info, err := verifyFileRefInRoot(m.root, m.dirFile, ref, needSync)
		if err != nil {
			return nil, err
		}
		// Guard against NFC/NFD or filesystem-level aliases to a differently
		// spelled live artifact path (for example on macOS APFS).
		for _, meta := range liveIdx.metas {
			if meta.path != ref.path && meta.info != nil && os.SameFile(info, meta.info) {
				return nil, fmt.Errorf("%w: path %q aliases live artifact %q",
					ErrInvalidManifest, ref.path, meta.path)
			}
		}
		for i, seenPath := range seenPaths {
			seenInfo := pathInfos.infos[i]
			if seenPath != ref.path && seenInfo != nil && os.SameFile(info, seenInfo) {
				return nil, fmt.Errorf("%w: path %q aliases artifact %q within generation %d",
					ErrInvalidManifest, ref.path, seenPath, cand.Gen)
			}
		}
		if alreadyDurable && existing.info != nil && !os.SameFile(info, existing.info) {
			// Same path replaced by a new inode with identical verified bytes:
			// fsync the new inode and its parent directory chain to be safe.
			if err := verifyAndSyncExisting(m.root, m.dirFile, ref); err != nil {
				return nil, err
			}
			newlyDurablePaths = append(newlyDurablePaths, ref.path)
		} else if needSync {
			newlyDurablePaths = append(newlyDurablePaths, ref.path)
		}
		pathInfos.set(ref.path, info)
		seenPaths = append(seenPaths, ref.path)
	}
	if len(newlyDurablePaths) > 0 {
		if err := syncSubdirChain(m.root, m.dirFile, newlyDurablePaths, syncHook); err != nil {
			return nil, err
		}
	}

	rawJSON, err := cand.MarshalCanonical()
	if err != nil {
		return nil, err
	}
	roundTripped, err := ParseManifestJSON(rawJSON)
	if err != nil || !manifestsEqual(roundTripped, cand) {
		if err != nil {
			return nil, fmt.Errorf("%w: canonical round-trip check failed: %w", ErrInvalidManifest, err)
		}
		return nil, fmt.Errorf("%w: canonical round-trip changed manifest content", ErrInvalidManifest)
	}

	manifestName := ManifestFilename(cand.Gen)
	if _, statErr := m.root.Lstat(manifestName); statErr == nil {
		return nil, fmt.Errorf("%w: target manifest %s already exists", ErrCorruptManifest, manifestName)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, fmt.Errorf("manifest: lstat %q: %w", manifestName, statErr)
	}

	var beforeManifestRename, beforeCurrentRename func(string) error
	if m.hooks != nil && m.hooks.beforeManifestRename != nil {
		gen, fn := cand.Gen, m.hooks.beforeManifestRename
		beforeManifestRename = func(tmp string) error { return fn(gen, tmp) }
	}
	if m.hooks != nil && m.hooks.beforeCurrentRename != nil {
		gen, fn := cand.Gen, m.hooks.beforeCurrentRename
		beforeCurrentRename = func(tmp string) error { return fn(gen, tmp) }
	}

	renamedManifest, err := writeFileAtomic(m.root, m.dirFile, manifestName, rawJSON, beforeManifestRename, syncHook)
	if err != nil {
		if renamedManifest {
			m.setPoison(err)
			return nil, fmt.Errorf("%w: %w", ErrManagerPoisoned, err)
		}
		return nil, err
	}
	if m.hooks != nil && m.hooks.afterManifestCommit != nil {
		if err := m.hooks.afterManifestCommit(cand.Gen); err != nil {
			return nil, err
		}
	}

	renamedCurrent, err := writeFileAtomic(m.root, m.dirFile, CurrentFilename, formatCurrentPointer(cand.Gen), beforeCurrentRename, syncHook)
	if err != nil {
		if renamedCurrent {
			// CURRENT was renamed on disk but dir fsync failed: poison the
			// manager instead of installing in memory or deleting manifestName.
			m.setPoison(err)
			return nil, fmt.Errorf("%w: %w", ErrManagerPoisoned, err)
		}
		if !errors.Is(err, errSimulatedCrash) {
			rmErr := m.root.Remove(manifestName)
			if rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				rbErr := fmt.Errorf("manifest: rollback remove %s: %w", manifestName, rmErr)
				m.setPoison(rbErr)
				return nil, errors.Join(err, fmt.Errorf("%w: %w", ErrManagerPoisoned, rbErr))
			}
			if syncErr := syncDirFile(m.dirFile, "rollback:"+manifestName, syncHook); syncErr != nil {
				rbErr := fmt.Errorf("manifest: rollback fsync after removing %s: %w", manifestName, syncErr)
				m.setPoison(rbErr)
				return nil, errors.Join(err, fmt.Errorf("%w: %w", ErrManagerPoisoned, rbErr))
			}
		}
		return nil, err
	}

	// CURRENT now durably names cand.Gen, so the number is consumed forever.
	// Failing to record that leaves the directory correct (Open repairs a mark
	// that is behind CURRENT) but this Manager can no longer vouch for it.
	var hwmErr error
	if m.hooks != nil && m.hooks.beforeHWMAdvance != nil {
		hwmErr = m.hooks.beforeHWMAdvance(cand.Gen)
	}
	if hwmErr == nil {
		hwmErr = writeGenHWM(m.root, m.dirFile, cand.Gen)
	}
	if hwmErr != nil {
		m.setPoison(hwmErr)
		return nil, fmt.Errorf("%w: %w", ErrManagerPoisoned, hwmErr)
	}
	m.genHWM.Store(cand.Gen)

	m.installPublished(cand, &pathInfos)
	return cand.Clone(), nil
}

func verifyAndSyncExisting(root *os.Root, dirFile *os.File, ref fileRef) error {
	_, err := verifyFileRefInRoot(root, dirFile, ref, true)
	return err
}

func (m *Manager) snapshotLiveArtifacts() liveArtifactIndex {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var idx liveArtifactIndex
	var foldBuf [128]byte
	m.gens.Range(func(gen uint64, slot *genSlot) bool {
		for _, ref := range slot.manifest.allFileRefs() {
			var metaIdx uint32
			if existingIdx, exists := idx.byPath.GetString(ref.path); !exists {
				fi, _ := slot.pathInfo(ref.path)
				metaIdx = uint32(len(idx.metas))
				idx.metas = append(idx.metas, liveArtifactMeta{
					path:      ref.path,
					gen:       gen,
					sizeBytes: ref.sizeBytes,
					sha256:    ref.sha256,
					info:      fi,
				})
				idx.byPath.PutString(ref.path, metaIdx)
			} else {
				metaIdx = existingIdx
			}
			foldedBytes, foldedStr := foldPathKey(foldBuf[:], ref.path)
			if foldedStr != "" {
				if !idx.byFold.HasString(foldedStr) {
					idx.byFold.PutString(foldedStr, metaIdx)
				}
			} else if !idx.byFold.Has(foldedBytes) {
				idx.byFold.Put(foldedBytes, metaIdx)
			}
		}
		return true
	})
	return idx
}

func (m *Manager) installPublished(cand *GenerationManifest, pathInfos *pathInfoSet) {
	slot := newGenSlot(cand, pathInfos)
	m.mu.Lock()
	m.gens.Put(cand.Gen, slot)
	m.currentGen = cand.Gen
	m.latestGen.Store(cand.Gen)
	for _, p := range slot.paths {
		m.pendingGCPaths.DeleteString(p)
	}
	m.mu.Unlock()
}
