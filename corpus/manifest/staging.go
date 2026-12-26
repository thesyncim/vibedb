package manifest

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

const (
	// DefaultStagingGracePeriod is how long a staged candidate manifest keeps
	// its referenced artifacts rooted against garbage collection.
	DefaultStagingGracePeriod = 48 * time.Hour

	stagedCandidateFilename = "candidate.json"
)

// StagedCandidate is a candidate generation manifest staged under
// staging/<ID>/ awaiting a promotion decision.
type StagedCandidate struct {
	// ID is the candidate's canonical ManifestSHA256. A promotion decision made
	// for an ID can only ever promote exactly that manifest content.
	ID string
	// Manifest is the fully validated candidate manifest.
	Manifest *GenerationManifest
	// StagedAt is the candidate file's modification time.
	StagedAt time.Time
}

func stagedDirPath(id string) string { return StagingDirname + "/" + id }

func stagedCandidatePath(id string) string {
	return StagingDirname + "/" + id + "/" + stagedCandidateFilename
}

// StageCandidate validates in exactly like Publish (including artifact size
// and SHA-256 verification, artifact fsync, immutability against live
// generations, and rollback closure checks), then durably writes it to
// staging/<manifest_sha256>/candidate.json WITHOUT touching CURRENT, GEN_HWM,
// or any MANIFEST-<gen>.json file.
//
// in.Gen must equal CurrentGen()+1 at staging time. PublishedAtUnix defaults to
// the Manager clock and is frozen into the candidate so its digest (the
// returned ID) is stable. Staging the same content twice is idempotent.
//
// Open-time crash recovery never inspects staging/, and CollectGarbage treats
// every artifact referenced by a candidate younger than the staging grace
// period as a root.
func (m *Manager) StageCandidate(in GenerationManifest) (*StagedCandidate, error) {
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
	}
	if cand.PublishedAtUnix == 0 {
		cand.PublishedAtUnix = max(m.clock().Unix(), 0)
	}
	if err := cand.validateBody(); err != nil {
		return nil, err
	}
	if m.currentGen == math.MaxUint64 {
		return nil, fmt.Errorf("%w: generation counter exhausted", ErrNonMonotonicGen)
	}
	if wantGen := m.currentGen + 1; cand.Gen != wantGen {
		return nil, fmt.Errorf("%w: staged candidate gen %d, want %d", ErrNonMonotonicGen, cand.Gen, wantGen)
	}
	if err := m.checkRollbackTarget(cand); err != nil {
		return nil, err
	}
	cand.normalizeTables()
	computedSHA, err := cand.ComputeManifestSHA256()
	if err != nil {
		return nil, err
	}
	if cand.ManifestSHA256 != "" &&
		subtle.ConstantTimeCompare([]byte(cand.ManifestSHA256), []byte(computedSHA)) != 1 {
		return nil, fmt.Errorf("%w: manifest_sha256 mismatch: got %s, want %s",
			ErrChecksumMismatch, cand.ManifestSHA256, computedSHA)
	}
	cand.ManifestSHA256 = computedSHA

	liveIdx := m.snapshotLiveArtifacts()
	var newlyDurable []string
	var seen bytemap.Set
	for _, ref := range cand.allFileRefs() {
		existing, live := liveIdx.lookupPath(ref.path)
		if live && (existing.sizeBytes != ref.sizeBytes || existing.sha256 != ref.sha256) {
			return nil, fmt.Errorf("%w: path %q already pinned by generation %d with different size or sha256",
				ErrImmutableArtifactConflict, ref.path, existing.gen)
		}
		if folded, ok := liveIdx.lookupFold(ref.path); ok && folded.path != ref.path {
			return nil, fmt.Errorf("%w: path %q collides case-insensitively with live path %q",
				ErrInvalidManifest, ref.path, folded.path)
		}
		if !seen.AddString(ref.path) {
			continue
		}
		if _, err := verifyFileRefInRoot(m.root, m.dirFile, ref, !live); err != nil {
			return nil, err
		}
		if !live {
			newlyDurable = append(newlyDurable, ref.path)
		}
	}
	if len(newlyDurable) > 0 {
		if err := syncSubdirChain(m.root, m.dirFile, newlyDurable, nil); err != nil {
			return nil, err
		}
	}

	raw, err := cand.MarshalCanonical()
	if err != nil {
		return nil, err
	}
	id := cand.ManifestSHA256
	if existing, lerr := m.loadStaged(id); lerr == nil {
		return existing, nil
	} else if !errors.Is(lerr, ErrStagedCandidateNotFound) {
		return nil, lerr
	}

	if err := m.root.MkdirAll(stagedDirPath(id), 0o750); err != nil {
		return nil, fmt.Errorf("manifest: create staging directory for %s: %w", id, err)
	}
	if err := m.requireRealDir(StagingDirname); err != nil {
		return nil, err
	}
	if err := m.requireRealDir(stagedDirPath(id)); err != nil {
		return nil, err
	}
	sub, err := m.root.OpenRoot(stagedDirPath(id))
	if err != nil {
		return nil, fmt.Errorf("manifest: open staging directory for %s: %w", id, err)
	}
	defer func() { _ = sub.Close() }()
	subDir, err := sub.Open(".")
	if err != nil {
		return nil, fmt.Errorf("manifest: open staging directory handle for %s: %w", id, err)
	}
	defer func() { _ = subDir.Close() }()
	if _, err := writeFileAtomic(sub, subDir, stagedCandidateFilename, raw, nil, nil); err != nil {
		return nil, err
	}
	// Make the staging/<id> and staging/ directory entries durable.
	if err := syncSubdirChain(m.root, m.dirFile, []string{stagedCandidatePath(id)}, nil); err != nil {
		return nil, err
	}
	return m.loadStaged(id)
}

func (m *Manager) requireRealDir(rel string) error {
	info, err := m.root.Lstat(rel)
	if err != nil {
		return fmt.Errorf("manifest: lstat %q: %w", rel, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: %q is not a real directory", ErrUnsafePath, rel)
	}
	return nil
}

// loadStaged reads and fully validates staging/<id>/candidate.json.
func (m *Manager) loadStaged(id string) (*StagedCandidate, error) {
	if err := ValidateSHA256(id); err != nil {
		return nil, fmt.Errorf("%w: staged candidate id: %w", ErrInvalidConfig, err)
	}
	rel := stagedCandidatePath(id)
	f, info, err := openRegularReadOnly(m.root, m.dirFile, rel)
	if err != nil {
		if errors.Is(err, ErrMissingArtifact) {
			return nil, fmt.Errorf("%w: %s", ErrStagedCandidateNotFound, id)
		}
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if info.Size() > m.maxManifestBytes {
		return nil, fmt.Errorf("%w: staged candidate %s size %d exceeds limit %d",
			ErrCorruptManifest, id, info.Size(), m.maxManifestBytes)
	}
	raw, err := io.ReadAll(io.LimitReader(f, m.maxManifestBytes+1))
	if err != nil {
		return nil, fmt.Errorf("manifest: read staged candidate %s: %w", id, err)
	}
	if int64(len(raw)) > m.maxManifestBytes {
		return nil, fmt.Errorf("%w: staged candidate %s exceeds limit %d",
			ErrCorruptManifest, id, m.maxManifestBytes)
	}
	parsed, err := ParseManifestJSON(raw)
	if err != nil {
		return nil, fmt.Errorf("staged candidate %s: %w", id, err)
	}
	if parsed.ManifestSHA256 != id {
		return nil, fmt.Errorf("%w: staged candidate %s declares digest %s",
			ErrCorruptManifest, id, parsed.ManifestSHA256)
	}
	return &StagedCandidate{ID: id, Manifest: parsed, StagedAt: info.ModTime()}, nil
}

// LoadStaged returns the staged candidate whose canonical digest is id.
func (m *Manager) LoadStaged(id string) (*StagedCandidate, error) {
	if m == nil || m.closed.Load() {
		return nil, ErrClosed
	}
	m.ioMu.RLock()
	defer m.ioMu.RUnlock()
	if m.closed.Load() {
		return nil, ErrClosed
	}
	return m.loadStaged(id)
}

// stagedIDs lists the well-formed candidate directory names under staging/.
func (m *Manager) stagedIDs() ([]string, error) {
	entries, err := fs.ReadDir(m.root.FS(), StagingDirname)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("manifest: list %s: %w", StagingDirname, err)
	}
	if err := m.requireRealDir(StagingDirname); err != nil {
		return nil, err
	}
	var ids []string
	for _, e := range entries {
		if ValidateSHA256(e.Name()) != nil {
			continue
		}
		ids = append(ids, e.Name())
	}
	slices.Sort(ids)
	return ids, nil
}

// ListStaged returns every readable staged candidate in ascending ID order.
// A candidate directory without a complete candidate file (a crash during
// StageCandidate) is skipped; a corrupt candidate fails the listing.
func (m *Manager) ListStaged() ([]StagedCandidate, error) {
	if m == nil || m.closed.Load() {
		return nil, ErrClosed
	}
	m.ioMu.RLock()
	defer m.ioMu.RUnlock()
	if m.closed.Load() {
		return nil, ErrClosed
	}
	ids, err := m.stagedIDs()
	if err != nil {
		return nil, err
	}
	out := make([]StagedCandidate, 0, len(ids))
	for _, id := range ids {
		c, err := m.loadStaged(id)
		if err != nil {
			if errors.Is(err, ErrStagedCandidateNotFound) {
				continue
			}
			return nil, err
		}
		out = append(out, *c)
	}
	return out, nil
}

// PublishStaged publishes exactly the staged candidate whose digest is id and
// then removes its staging directory. The candidate is published byte for
// byte: Publish re-verifies its digest, its generation number against
// CurrentGen()+1, and every referenced artifact.
func (m *Manager) PublishStaged(id string) (*GenerationManifest, error) {
	cand, err := m.LoadStaged(id)
	if err != nil {
		return nil, err
	}
	published, err := m.Publish(*cand.Manifest)
	if err != nil {
		return nil, err
	}
	// The generation is durable; a leftover staging directory only keeps its
	// (now live) artifacts rooted until the grace period expires.
	_ = m.DiscardStaged(id)
	return published, nil
}

// DiscardStaged durably removes the staged candidate whose digest is id. Its
// artifacts are not deleted here; unreferenced ones are reclaimed by
// CollectGarbage once no live generation or young candidate references them.
func (m *Manager) DiscardStaged(id string) error {
	if m == nil {
		return ErrClosed
	}
	m.pubMu.Lock()
	defer m.pubMu.Unlock()
	if m.closed.Load() {
		return ErrClosed
	}
	if perr := m.checkPoisoned(); perr != nil {
		return perr
	}
	if err := ValidateSHA256(id); err != nil {
		return fmt.Errorf("%w: staged candidate id: %w", ErrInvalidConfig, err)
	}
	if _, err := m.root.Lstat(stagedDirPath(id)); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %s", ErrStagedCandidateNotFound, id)
		}
		return fmt.Errorf("manifest: lstat staged candidate %s: %w", id, err)
	}
	return m.removeStagedDir(id)
}

func (m *Manager) removeStagedDir(id string) error {
	if err := m.requireRealDir(StagingDirname); err != nil {
		return err
	}
	if err := m.root.RemoveAll(stagedDirPath(id)); err != nil {
		return fmt.Errorf("manifest: remove staged candidate %s: %w", id, err)
	}
	return syncSubdirChain(m.root, m.dirFile, []string{stagedDirPath(id)}, nil)
}

// stagingScan is the garbage-collection view of staging/.
type stagingScan struct {
	// rootPaths are artifact paths referenced by candidates younger than the
	// grace period; rootInfos are their file identities when present.
	rootPaths bytemap.Set
	rootInfos []os.FileInfo
	// expiredIDs are candidates past the grace period; expiredPaths are the
	// artifact paths they referenced (reclaimable when nothing else roots them).
	expiredIDs   []string
	expiredPaths []string
}

// scanStaging classifies staged candidates by age against now. A candidate
// that is still inside the grace period but cannot be read fails the scan so
// garbage collection never deletes artifacts it cannot prove unreferenced.
func (m *Manager) scanStaging(now time.Time) (stagingScan, error) {
	var scan stagingScan
	ids, err := m.stagedIDs()
	if err != nil {
		return scan, err
	}
	for _, id := range ids {
		dirInfo, err := m.root.Lstat(stagedDirPath(id))
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return scan, fmt.Errorf("manifest: lstat staged candidate %s: %w", id, err)
		}
		if dirInfo.Mode()&os.ModeSymlink != 0 || !dirInfo.IsDir() {
			continue
		}
		cand, loadErr := m.loadStaged(id)
		stagedAt := dirInfo.ModTime()
		if loadErr == nil {
			stagedAt = cand.StagedAt
		}
		young := now.Sub(stagedAt) < m.stagingGracePeriod
		switch {
		case loadErr != nil && young:
			if errors.Is(loadErr, ErrStagedCandidateNotFound) {
				// An in-flight or interrupted StageCandidate: nothing to root yet.
				continue
			}
			return scan, fmt.Errorf("manifest: staged candidate %s inside the grace period is unreadable: %w", id, loadErr)
		case loadErr != nil:
			scan.expiredIDs = append(scan.expiredIDs, id)
		case young:
			for _, ref := range cand.Manifest.allFileRefs() {
				if !scan.rootPaths.AddString(ref.path) {
					continue
				}
				if fi, err := m.root.Lstat(ref.path); err == nil {
					scan.rootInfos = append(scan.rootInfos, fi)
				}
			}
		default:
			scan.expiredIDs = append(scan.expiredIDs, id)
			for _, ref := range cand.Manifest.allFileRefs() {
				scan.expiredPaths = append(scan.expiredPaths, ref.path)
			}
		}
	}
	return scan, nil
}
