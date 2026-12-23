package clusterbackup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"io/fs"
	"math"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/storeio"
)

var (
	ErrRepository = errors.New("clusterbackup: repository")
	ErrBound      = errors.New("clusterbackup: repository bound")
	ErrNotFound   = errors.New("clusterbackup: backup not found")
)

type RepositoryLimits struct {
	MaxBackups       int
	MaxArtifacts     int
	MaxArtifactBytes uint64
	MaxDiskBytes     uint64
}

type ArtifactInput struct {
	Reader io.Reader
	// ReuseUnchanged, when true during an incremental backup publish, allows
	// reusing the parent backup's verified artifact for the same group without
	// reading bytes from Reader when the cut's ArtifactHash and ArtifactBytes
	// match the parent's cut.
	ReuseUnchanged bool
}

type RepositoryStats struct {
	Backups          int
	Artifacts        int
	DiskBytes        uint64
	BackupCapacity   int
	ArtifactCapacity int
	DiskCapacity     uint64
	UniqueChunks     int
	ChunkDiskBytes   uint64
}

type chunkMeta struct {
	storedBytes uint64
	rawBytes    uint32
	refs        int
}

type backupRecord struct {
	certificate       Certificate
	rawBytes          uint64
	sidecarBytes      uint64
	consistent        bool
	snapshotTimestamp hlc.Timestamp
	recipes           map[int]ChunkRecipe
	isChunked         bool
}

type BackupRepository struct {
	mu              sync.RWMutex
	path            string
	root            *os.Root
	lock            *os.File
	limits          RepositoryLimits
	records         map[[sha256.Size]byte]backupRecord
	chunks          map[[sha256.Size]byte]chunkMeta
	resumes         map[[sha256.Size]byte]resumableCheckpoint
	activeChunkPins map[[sha256.Size]byte]int
	stagingChunks   map[[sha256.Size]byte]int
	inFlightOps     map[[sha256.Size]byte]struct{}
	artifacts       int
	diskBytes       uint64
	chunkBytes      uint64
	stagedDiskBytes uint64
	draftSeq        atomic.Uint64
	tempNonce       atomic.Uint64
	closed          bool
	failed          bool
	fault           func(repositoryFault) error
}

type repositoryFault uint8

const (
	faultAfterArtifactsSync repositoryFault = iota + 1
	faultAfterCertificateRename
	faultAfterReleaseRename
	faultBeforeSidecarWrite
	faultAfterSidecarBeforeCertificate
)

// PublishedArtifact is an independently opened exact artifact view. Closing
// the repository does not invalidate an already opened view. Bytes are
// streamed directly from the file descriptor and authenticated with SHA-256
// and exact length/EOF verification; any corruption, truncation, or trailing
// bytes fail closed before EOF is reported.
type PublishedArtifact struct {
	file          *os.File
	hash          hash.Hash
	expectedHash  [sha256.Size]byte
	expectedBytes uint64
	readBytes     uint64
	remaining     uint64
	digest        [sha256.Size]byte
	verified      bool
	verifyErr     error
	chunked       *chunkedArtifactReader
}

type backupHasher struct {
	h   hash.Hash
	buf [512]byte
	sum [sha256.Size]byte
}

var (
	backupSHA256Pool = sync.Pool{
		New: func() any { return sha256.New() },
	}
	backupHasherPool = sync.Pool{
		New: func() any { return &backupHasher{h: sha256.New()} },
	}
	backupCopyBufPool = sync.Pool{
		New: func() any { return new([32 * 1024]byte) },
	}
)

func acquireBackupSHA256() hash.Hash {
	h := backupSHA256Pool.Get().(hash.Hash)
	h.Reset()
	return h
}

func releaseBackupSHA256(h hash.Hash) {
	if h != nil {
		backupSHA256Pool.Put(h)
	}
}

func acquireBackupSHA256Hasher() *backupHasher {
	bh := backupHasherPool.Get().(*backupHasher)
	bh.h.Reset()
	return bh
}

func releaseBackupSHA256Hasher(bh *backupHasher) {
	if bh != nil {
		backupHasherPool.Put(bh)
	}
}

func newPublishedArtifact(file *os.File, cut GroupCut) *PublishedArtifact {
	return &PublishedArtifact{
		file:          file,
		hash:          acquireBackupSHA256(),
		expectedHash:  cut.ArtifactHash,
		expectedBytes: cut.ArtifactBytes,
		remaining:     cut.ArtifactBytes,
	}
}

func (a *PublishedArtifact) verifiedDigest() ([sha256.Size]byte, uint64, bool) {
	if a == nil {
		return [sha256.Size]byte{}, 0, false
	}
	if a.chunked != nil {
		return a.chunked.verifiedDigest()
	}
	if !a.verified || a.verifyErr != nil {
		return [sha256.Size]byte{}, 0, false
	}
	return a.digest, a.readBytes, true
}

func (a *PublishedArtifact) Read(dst []byte) (int, error) {
	if a == nil {
		return 0, io.EOF
	}
	if a.chunked != nil {
		return a.chunked.Read(dst)
	}
	if a.verifyErr != nil {
		return 0, a.verifyErr
	}
	if a.file == nil {
		return 0, io.EOF
	}
	if a.remaining == 0 {
		if a.verified {
			return 0, io.EOF
		}
		if err := a.finalizeVerification(false); err != nil {
			return 0, err
		}
		return 0, io.EOF
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if uint64(len(dst)) > a.remaining {
		dst = dst[:a.remaining]
	}
	n, err := a.file.Read(dst)
	if n > 0 {
		a.remaining -= uint64(n)
		a.readBytes += uint64(n)
		if a.hash != nil {
			_, _ = a.hash.Write(dst[:n])
		}
	}
	if err != nil && !errors.Is(err, io.EOF) {
		a.verifyErr = errors.Join(ErrRepository, ErrArtifactEvidence, err)
		return 0, a.verifyErr
	}
	if a.remaining > 0 {
		if errors.Is(err, io.EOF) {
			a.verifyErr = errors.Join(ErrRepository, ErrArtifactEvidence, io.ErrUnexpectedEOF)
			return 0, a.verifyErr
		}
		return n, nil
	}
	if verifyErr := a.finalizeVerification(errors.Is(err, io.EOF)); verifyErr != nil {
		return 0, verifyErr
	}
	return n, io.EOF
}

func (a *PublishedArtifact) finalizeVerification(sawEOF bool) error {
	if a.verifyErr != nil {
		return a.verifyErr
	}
	if a.verified {
		return nil
	}
	if a.hash == nil || a.readBytes != a.expectedBytes {
		a.verifyErr = errors.Join(ErrRepository, ErrArtifactEvidence)
		return a.verifyErr
	}
	if !sawEOF {
		var probe [1]byte
		extraN, extraErr := a.file.Read(probe[:])
		if extraN != 0 || !errors.Is(extraErr, io.EOF) {
			a.verifyErr = errors.Join(ErrRepository, ErrArtifactEvidence, extraErr)
			return a.verifyErr
		}
	}
	a.hash.Sum(a.digest[:0])
	if a.digest != a.expectedHash {
		a.verifyErr = errors.Join(ErrRepository, ErrArtifactEvidence)
		return a.verifyErr
	}
	a.verified = true
	return nil
}

func (a *PublishedArtifact) Close() error {
	if a == nil {
		return nil
	}
	if a.chunked != nil {
		if digest, n, ok := a.chunked.verifiedDigest(); ok {
			a.digest = digest
			a.readBytes = n
			a.verified = true
		}
		err := a.chunked.Close()
		a.chunked = nil
		return err
	}
	if a.file == nil {
		releaseBackupSHA256(a.hash)
		a.hash = nil
		return a.verifyErr
	}
	err := a.file.Close()
	a.file = nil
	releaseBackupSHA256(a.hash)
	a.hash = nil
	a.remaining = 0
	return errors.Join(err, a.verifyErr)
}

func cloneCertificate(certificate Certificate) Certificate {
	result := certificate
	result.Groups = append([]GroupCut(nil), result.Groups...)
	return result
}

func (r *BackupRepository) nextDraftID(operation [sha256.Size]byte) [sha256.Size]byte {
	seq := r.draftSeq.Add(1)
	var input [sha256.Size + 8]byte
	copy(input[:sha256.Size], operation[:])
	binary.BigEndian.PutUint64(input[sha256.Size:], seq)
	return sha256.Sum256(input[:])
}

func (r *BackupRepository) reserveStagedBytes(n uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.failed {
		return ErrRepository
	}
	used := r.diskBytes + r.stagedDiskBytes
	if used > r.limits.MaxDiskBytes || n > r.limits.MaxDiskBytes-used {
		return ErrBound
	}
	r.stagedDiskBytes += n
	return nil
}

func (r *BackupRepository) releaseStagedBytes(n uint64) {
	if n == 0 {
		return
	}
	r.mu.Lock()
	if n >= r.stagedDiskBytes {
		r.stagedDiskBytes = 0
	} else {
		r.stagedDiskBytes -= n
	}
	r.mu.Unlock()
}

func OpenBackupRepository(path string, limits RepositoryLimits) (*BackupRepository, error) {
	return openBackupRepository(path, limits, nil)
}

func openBackupRepository(path string, limits RepositoryLimits, fault func(repositoryFault) error) (*BackupRepository, error) {
	if path == "" || limits.MaxBackups <= 0 || limits.MaxBackups > 4096 ||
		limits.MaxArtifacts <= 0 || limits.MaxArtifacts > AbsoluteMaxGroupCuts ||
		limits.MaxArtifactBytes == 0 || limits.MaxArtifactBytes > math.MaxInt64 ||
		limits.MaxDiskBytes < limits.MaxArtifactBytes || limits.MaxDiskBytes > math.MaxInt64 {
		return nil, ErrBound
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	lock, err := openBackupRegular(root, "repository.lock", os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	if err = storeio.LockWriter(lock); err != nil {
		_ = lock.Close()
		_ = root.Close()
		return nil, errors.Join(ErrRepository, err)
	}
	r := &BackupRepository{
		path:            path,
		root:            root,
		lock:            lock,
		limits:          limits,
		records:         make(map[[sha256.Size]byte]backupRecord, limits.MaxBackups),
		chunks:          make(map[[sha256.Size]byte]chunkMeta),
		resumes:         make(map[[sha256.Size]byte]resumableCheckpoint),
		activeChunkPins: make(map[[sha256.Size]byte]int),
		stagingChunks:   make(map[[sha256.Size]byte]int),
		inFlightOps:     make(map[[sha256.Size]byte]struct{}),
		fault:           fault,
	}
	if err = r.recover(); err != nil {
		_ = r.Close()
		return nil, err
	}
	return r, nil
}

func digestText(digest [sha256.Size]byte) string {
	var raw [sha256.Size * 2]byte
	hex.Encode(raw[:], digest[:])
	return string(raw[:])
}

func fromLowerHexNibble(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	default:
		return 0, false
	}
}

func parseHexDigestLower(s string) (digest [sha256.Size]byte, ok bool) {
	if len(s) != sha256.Size*2 {
		return digest, false
	}
	for i := range sha256.Size {
		hi, ok1 := fromLowerHexNibble(s[2*i])
		lo, ok2 := fromLowerHexNibble(s[2*i+1])
		if !ok1 || !ok2 {
			return [sha256.Size]byte{}, false
		}
		digest[i] = (hi << 4) | lo
	}
	return digest, true
}

func certificateName(digest [sha256.Size]byte) string { return formatPrefixDigest("c-", digest) }
func deletingName(digest [sha256.Size]byte) string    { return formatPrefixDigest("d-", digest) }
func certificateTempName(digest [sha256.Size]byte) string {
	return formatPrefixDigest("tc-", digest)
}
func artifactName(digest [sha256.Size]byte, index int) string {
	return formatPrefixDigestIndex("a-", digest, uint64(index))
}
func artifactTempName(digest [sha256.Size]byte, index int) string {
	return formatPrefixDigestIndex("ta-", digest, uint64(index))
}
func liveDraftName(operation [sha256.Size]byte, index int) string {
	return formatPrefixDigestIndex("lb-", operation, uint64(index))
}

func parseDigestName(name string, prefix string) (digest [sha256.Size]byte, ok bool) {
	if len(name) != len(prefix)+sha256.Size*2 || name[:len(prefix)] != prefix {
		return digest, false
	}
	return parseHexDigestLower(name[len(prefix):])
}

func parseArtifactName(name string, prefix string) (digest [sha256.Size]byte, index int, ok bool) {
	base := len(prefix) + sha256.Size*2
	if len(name) <= base+1 || name[:len(prefix)] != prefix || name[base] != '-' {
		return digest, 0, false
	}
	digest, ok = parseHexDigestLower(name[len(prefix):base])
	if !ok || name[base+1] == '0' && len(name) != base+2 {
		return digest, 0, false
	}
	value, err := strconv.ParseUint(name[base+1:], 16, 31)
	if err != nil {
		return digest, 0, false
	}
	var numBuf [16]byte
	return digest, int(value), string(strconv.AppendUint(numBuf[:0], value, 16)) == name[base+1:]
}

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

func verifyArtifact(file *os.File, cut GroupCut) (uint64, error) {
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() < 0 || uint64(info.Size()) != cut.ArtifactBytes {
		return 0, errors.Join(ErrArtifactEvidence, err)
	}
	hash := acquireBackupSHA256()
	defer releaseBackupSHA256(hash)
	buf := backupCopyBufPool.Get().(*[32 * 1024]byte)
	defer backupCopyBufPool.Put(buf)
	n, err := io.CopyBuffer(hash, file, buf[:])
	if err != nil || uint64(n) != cut.ArtifactBytes {
		return uint64(n), errors.Join(ErrArtifactEvidence, err)
	}
	var digest [sha256.Size]byte
	hash.Sum(digest[:0])
	if digest != cut.ArtifactHash {
		return uint64(n), ErrArtifactEvidence
	}
	return uint64(n), nil
}

// Publish streams and authenticates every artifact before atomically making
// the certificate visible. Repeating an already committed publication is
// idempotent and performs no writes.
func (r *BackupRepository) Publish(certificate Certificate, artifacts ...ArtifactInput) error {
	if r == nil {
		return ErrRepository
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.failed {
		return ErrRepository
	}
	raw, err := AppendCertificate(nil, certificate)
	if err != nil || certificate.Digest == ([sha256.Size]byte{}) ||
		certificate.Digest != [sha256.Size]byte(raw[len(raw)-TrailerBytes:]) || len(artifacts) != len(certificate.Groups) {
		return errors.Join(ErrCertificate, err)
	}
	if _, exists := r.records[certificate.Digest]; exists {
		return nil
	}
	if len(r.records) >= r.limits.MaxBackups || len(artifacts) > r.limits.MaxArtifacts-r.artifacts {
		return ErrBound
	}
	need := uint64(len(raw))
	for _, cut := range certificate.Groups {
		if cut.ArtifactBytes > r.limits.MaxArtifactBytes || cut.ArtifactBytes > r.limits.MaxDiskBytes-need {
			return ErrBound
		}
		need += cut.ArtifactBytes
	}
	usedDisk := r.diskBytes + r.stagedDiskBytes
	if usedDisk > r.limits.MaxDiskBytes || need > r.limits.MaxDiskBytes-usedDisk {
		return ErrBound
	}
	cleanup := true
	defer func() {
		if cleanup {
			for index := range artifacts {
				_ = r.root.Remove(artifactTempName(certificate.Digest, index))
				_ = r.root.Remove(artifactName(certificate.Digest, index))
			}
			_ = r.root.Remove(certificateTempName(certificate.Digest))
		}
	}()
	for index, input := range artifacts {
		if input.Reader == nil {
			return ErrArtifactEvidence
		}
		name := artifactTempName(certificate.Digest, index)
		file, err := openBackupRegular(r.root, name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		hash := acquireBackupSHA256()
		written, copyErr := copyExact(io.MultiWriter(file, hash), input.Reader, certificate.Groups[index].ArtifactBytes)
		syncErr := file.Sync()
		closeErr := file.Close()
		var digest [sha256.Size]byte
		hash.Sum(digest[:0])
		releaseBackupSHA256(hash)
		if copyErr != nil || syncErr != nil || closeErr != nil || written != certificate.Groups[index].ArtifactBytes || digest != certificate.Groups[index].ArtifactHash {
			return errors.Join(ErrArtifactEvidence, copyErr, syncErr, closeErr)
		}
		if err = replaceBackupEntry(r.root, name, artifactName(certificate.Digest, index)); err != nil {
			return err
		}
	}
	if err = syncBackupRoot(r.root); err != nil {
		return err
	}
	if r.fault != nil {
		if err = r.fault(faultAfterArtifactsSync); err != nil {
			return err
		}
	}
	certificateTemp := certificateTempName(certificate.Digest)
	file, err := openBackupRegular(r.root, certificateTemp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	writeErr := writeBackupFull(file, raw)
	syncErr := file.Sync()
	closeErr := file.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil {
		return errors.Join(writeErr, syncErr, closeErr)
	}
	if err = replaceBackupEntry(r.root, certificateTemp, certificateName(certificate.Digest)); err != nil {
		return err
	}
	cleanup = false // The certificate is now the commit point; recovery owns it.
	if r.fault != nil {
		if err = r.fault(faultAfterCertificateRename); err != nil {
			r.failed = true
			return err
		}
	}
	if err = syncBackupRoot(r.root); err != nil {
		r.failed = true
		return err
	}
	r.records[certificate.Digest] = backupRecord{certificate: cloneCertificate(certificate), rawBytes: need}
	r.artifacts += len(artifacts)
	r.diskBytes += need
	return nil
}

func copyExact(dst io.Writer, src io.Reader, size uint64) (uint64, error) {
	n, err := io.CopyN(dst, src, int64(size))
	if err != nil {
		return uint64(n), err
	}
	var extra [1]byte
	extraN, extraErr := src.Read(extra[:])
	if extraN != 0 || extraErr == nil {
		return uint64(n), ErrArtifactEvidence
	}
	if !errors.Is(extraErr, io.EOF) {
		return uint64(n), extraErr
	}
	return uint64(n), nil
}

// PublishedDigest finds a committed certificate before the catalog has
// recorded its digest. Never choose between ambiguous publications.
func (r *BackupRepository) PublishedDigest(operation [sha256.Size]byte) ([sha256.Size]byte, bool, error) {
	var digest [sha256.Size]byte
	if r == nil || operation == ([sha256.Size]byte{}) {
		return digest, false, ErrRepository
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed || r.failed {
		return digest, false, ErrRepository
	}
	found := false
	for key, rec := range r.records {
		if rec.certificate.Operation != operation {
			continue
		}
		if found {
			return [sha256.Size]byte{}, false, ErrCertificate
		}
		digest, found = key, true
	}
	return digest, found, nil
}

func (r *BackupRepository) Certificate(digest [sha256.Size]byte) (Certificate, error) {
	if r == nil {
		return Certificate{}, ErrRepository
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	record, ok := r.records[digest]
	if r.closed || r.failed || !ok {
		return Certificate{}, ErrNotFound
	}
	return cloneCertificate(record.certificate), nil
}

func (r *BackupRepository) OpenArtifact(digest [sha256.Size]byte, index int) (*PublishedArtifact, error) {
	if r == nil {
		return nil, ErrRepository
	}
	r.mu.RLock()
	record, ok := r.records[digest]
	if r.closed || r.failed || !ok || index < 0 || index >= len(record.certificate.Groups) {
		r.mu.RUnlock()
		return nil, ErrNotFound
	}
	if _, hasRecipe := record.recipes[index]; hasRecipe {
		r.mu.RUnlock()
		r.mu.Lock()
		defer r.mu.Unlock()
		record, ok = r.records[digest]
		if r.closed || r.failed || !ok || index < 0 || index >= len(record.certificate.Groups) {
			return nil, ErrNotFound
		}
		return r.openArtifactLocked(digest, record, index)
	}
	cut := record.certificate.Groups[index]
	file, err := openBackupRegular(r.root, artifactName(digest, index), os.O_RDONLY, 0)
	r.mu.RUnlock()
	if err != nil {
		return nil, errors.Join(ErrRepository, err)
	}
	return openVerifiedFlatArtifact(file, cut)
}

func (r *BackupRepository) openArtifactLocked(digest [sha256.Size]byte, record backupRecord, index int) (*PublishedArtifact, error) {
	if recipe, ok := record.recipes[index]; ok {
		if recipe.HasParentRef {
			parentRec, exists := r.records[recipe.ParentRefDigest]
			if !exists || int(recipe.ParentRefGroupIndex) >= len(parentRec.certificate.Groups) {
				return nil, ErrRepository
			}
			return r.openArtifactLocked(recipe.ParentRefDigest, parentRec, int(recipe.ParentRefGroupIndex))
		}
		return r.openChunkedArtifactLocked(recipe)
	}
	cut := record.certificate.Groups[index]
	file, err := openBackupRegular(r.root, artifactName(digest, index), os.O_RDONLY, 0)
	if err != nil {
		return nil, errors.Join(ErrRepository, err)
	}
	return openVerifiedFlatArtifact(file, cut)
}

func openVerifiedFlatArtifact(file *os.File, cut GroupCut) (*PublishedArtifact, error) {
	info, statErr := file.Stat()
	if statErr != nil || !info.Mode().IsRegular() || info.Size() < 0 || uint64(info.Size()) != cut.ArtifactBytes {
		_ = file.Close()
		return nil, errors.Join(ErrRepository, ErrArtifactEvidence, statErr)
	}
	return newPublishedArtifact(file, cut), nil
}

// OpenBackupArtifact implements ArtifactSource without allowing a restore
// caller to select a path or a "latest" file. Operation and complete portable
// group identity must resolve to exactly one published certificate entry;
// ambiguity fails closed.
func (r *BackupRepository) OpenBackupArtifact(ctx context.Context, operation [sha256.Size]byte,
	group raftmember.GroupKey,
) (io.ReadCloser, error) {
	if r == nil || ctx == nil || operation == ([sha256.Size]byte{}) || !validGroup(group) {
		return nil, ErrRepository
	}
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	r.mu.RLock()
	if r.closed || r.failed {
		r.mu.RUnlock()
		return nil, ErrRepository
	}
	var digest [sha256.Size]byte
	index, matches := 0, 0
	for candidateDigest, record := range r.records {
		if record.certificate.Operation != operation {
			continue
		}
		for ordinal, cut := range record.certificate.Groups {
			if cut.Group == group {
				digest, index = candidateDigest, ordinal
				matches++
			}
		}
	}
	if matches != 1 {
		r.mu.RUnlock()
		return nil, ErrNotFound
	}
	record := r.records[digest]
	cut := record.certificate.Groups[index]
	_, hasRecipe := record.recipes[index]
	sidecarFile, sidecarMissing, sidecarOpenErr := openBackupSidecarOptional(r.root, consistentSidecarName(digest))
	var file *os.File
	var openErr error
	if !hasRecipe && sidecarOpenErr == nil {
		file, openErr = openBackupRegular(r.root, artifactName(digest, index), os.O_RDONLY, 0)
	}
	r.mu.RUnlock()
	if sidecarOpenErr != nil {
		return nil, errors.Join(ErrRepository, sidecarOpenErr)
	}
	if _, _, sidecarErr := verifyOpenedConsistentSidecar(sidecarFile, sidecarMissing, record); sidecarErr != nil {
		if file != nil {
			_ = file.Close()
		}
		return nil, errors.Join(ErrRepository, sidecarErr)
	}
	if hasRecipe {
		r.mu.Lock()
		defer r.mu.Unlock()
		rec, ok := r.records[digest]
		if r.closed || r.failed || !ok || index < 0 || index >= len(rec.certificate.Groups) {
			return nil, ErrNotFound
		}
		return r.openArtifactLocked(digest, rec, index)
	}
	if openErr != nil {
		return nil, errors.Join(ErrRepository, openErr)
	}
	return openVerifiedFlatArtifact(file, cut)
}

// BackupSummary describes one published backup without exposing a path.
type BackupSummary struct {
	Operation         [sha256.Size]byte
	Certificate       [sha256.Size]byte
	CatalogGeneration uint64
	Groups            int
	Bytes             uint64
	Consistent        bool
	SnapshotTimestamp hlc.Timestamp
	BaseBackupID      [sha256.Size]byte
	ParentBackupID    [sha256.Size]byte
	ChainDepth        uint32
	ReusedChunkCount  uint64
	NewChunkCount     uint64
	SavedBytes        uint64
}

// List returns every published backup ordered by operation then certificate.
func (r *BackupRepository) List() ([]BackupSummary, error) {
	if r == nil {
		return nil, ErrRepository
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed || r.failed {
		return nil, ErrRepository
	}
	summaries := make([]BackupSummary, 0, len(r.records))
	for digest, record := range r.records {
		c := record.certificate
		summaries = append(summaries, BackupSummary{
			Operation:         c.Operation,
			Certificate:       digest,
			CatalogGeneration: c.CatalogGeneration,
			Groups:            len(c.Groups),
			Bytes:             record.rawBytes,
			Consistent:        record.consistent,
			SnapshotTimestamp: record.snapshotTimestamp,
			BaseBackupID:      c.BaseBackupID,
			ParentBackupID:    c.ParentBackupID,
			ChainDepth:        c.ChainDepth,
			ReusedChunkCount:  c.ReusedChunkCount,
			NewChunkCount:     c.NewChunkCount,
			SavedBytes:        c.SavedBytes,
		})
	}
	slices.SortFunc(summaries, func(a, b BackupSummary) int {
		if order := bytes.Compare(a.Operation[:], b.Operation[:]); order != 0 {
			return order
		}
		return bytes.Compare(a.Certificate[:], b.Certificate[:])
	})
	return summaries, nil
}

// ReleaseOperation releases the one published backup of operation and returns
// its certificate digest. Artifact views opened before the release keep their
// exact bytes: release unlinks names and never truncates an open file.
func (r *BackupRepository) ReleaseOperation(operation [sha256.Size]byte) ([sha256.Size]byte, error) {
	if r == nil || operation == ([sha256.Size]byte{}) {
		return [sha256.Size]byte{}, ErrRepository
	}
	r.mu.RLock()
	var digest [sha256.Size]byte
	matches := 0
	for candidate, record := range r.records {
		if record.certificate.Operation == operation {
			digest = candidate
			matches++
		}
	}
	r.mu.RUnlock()
	if matches != 1 {
		return [sha256.Size]byte{}, ErrNotFound
	}
	return digest, r.Release(digest)
}

// Release durably removes publication authority before reclaiming bytes.
// It refuses to delete a backup that is still referenced by retained
// incremental backups (returning ErrBackupHasDependents).
func (r *BackupRepository) Release(digest [sha256.Size]byte) error {
	if r == nil {
		return ErrRepository
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.failed {
		return ErrRepository
	}
	return r.releaseLocked(digest)
}

func (r *BackupRepository) releaseLocked(digest [sha256.Size]byte) error {
	record, ok := r.records[digest]
	if !ok {
		return ErrNotFound
	}
	if r.hasDependentsLocked(digest) {
		return ErrBackupHasDependents
	}
	if err := replaceBackupEntry(r.root, certificateName(digest), deletingName(digest)); err != nil {
		return err
	}
	if err := syncBackupRoot(r.root); err != nil {
		r.failed = true
		return err
	}
	delete(r.records, digest)
	if r.fault != nil {
		if err := r.fault(faultAfterReleaseRename); err != nil {
			r.failed = true
			return err
		}
	}
	if err := r.finishDelete(digest); err != nil {
		r.failed = true
		return err
	}
	var reclaimedChunks uint64
	if len(record.recipes) > 0 {
		reclaimedChunks = r.releaseRecipeChunksLocked(record.recipes)
	}
	r.artifacts -= len(record.certificate.Groups)
	r.diskBytes -= record.rawBytes + reclaimedChunks
	r.chunkBytes -= reclaimedChunks
	return nil
}

func (r *BackupRepository) hasDependentsLocked(digest [sha256.Size]byte) bool {
	for candidateDigest, rec := range r.records {
		if candidateDigest == digest {
			continue
		}
		if rec.certificate.ParentBackupID == digest || rec.certificate.BaseBackupID == digest {
			return true
		}
		for _, recipe := range rec.recipes {
			if recipe.HasParentRef && recipe.ParentRefDigest == digest {
				return true
			}
		}
	}
	return false
}

func (r *BackupRepository) releaseRecipeChunksLocked(recipes map[int]ChunkRecipe) uint64 {
	var reclaimed uint64
	removedAny := false
	for _, recipe := range recipes {
		for _, entry := range recipe.Chunks {
			meta, ok := r.chunks[entry.ChunkHash]
			if !ok {
				continue
			}
			meta.refs--
			if meta.refs <= 0 {
				if r.activeChunkPins[entry.ChunkHash] == 0 &&
					r.stagingChunks[entry.ChunkHash] == 0 &&
					!r.isChunkPinnedByResumeLocked(entry.ChunkHash) {
					_ = r.root.Remove(chunkName(entry.ChunkHash))
					removedAny = true
				}
				delete(r.chunks, entry.ChunkHash)
				reclaimed += meta.storedBytes
			} else {
				r.chunks[entry.ChunkHash] = meta
			}
		}
	}
	if removedAny {
		_ = syncBackupRoot(r.root)
	}
	return reclaimed
}

func (r *BackupRepository) isChunkPinnedByResumeLocked(hash [sha256.Size]byte) bool {
	for _, cp := range r.resumes {
		for _, item := range cp.Completed {
			for _, entry := range item.Recipe.Chunks {
				if entry.ChunkHash == hash {
					return true
				}
			}
		}
	}
	return false
}

func (r *BackupRepository) finishDelete(digest [sha256.Size]byte) error {
	entries, err := fs.ReadDir(r.root.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if artifactDigest, _, ok := parseArtifactName(name, "a-"); ok && artifactDigest == digest {
			if err := r.root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			continue
		}
		if recipeDigest, _, ok := parseArtifactName(name, "m-"); ok && recipeDigest == digest {
			if err := r.root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			continue
		}
		if sidecarDigest, _, ok := parseConsistentSidecarName(name); ok && sidecarDigest == digest {
			if err := r.root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	if err := r.root.Remove(consistentSidecarName(digest)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := r.root.Remove(consistentSidecarName(digest) + ".tmp"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := r.root.Remove(deletingName(digest)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncBackupRoot(r.root)
}

func (r *BackupRepository) Stats() RepositoryStats {
	if r == nil {
		return RepositoryStats{}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return RepositoryStats{
		Backups:          len(r.records),
		Artifacts:        r.artifacts,
		DiskBytes:        r.diskBytes,
		BackupCapacity:   r.limits.MaxBackups,
		ArtifactCapacity: r.limits.MaxArtifacts,
		DiskCapacity:     r.limits.MaxDiskBytes,
		UniqueChunks:     len(r.chunks),
		ChunkDiskBytes:   r.chunkBytes,
	}
}

func (r *BackupRepository) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	err := errors.Join(storeio.UnlockWriter(r.lock), r.lock.Close(), r.root.Close())
	r.lock, r.root = nil, nil
	return err
}

func openBackupRegular(root *os.Root, name string, flags int, mode os.FileMode) (*os.File, error) {
	var before os.FileInfo
	var err error
	if flags&os.O_CREATE == 0 {
		before, err = root.Lstat(name)
		if err != nil || !before.Mode().IsRegular() {
			return nil, errors.Join(ErrRepository, err)
		}
	}
	file, err := root.OpenFile(name, flags, mode)
	if err != nil {
		return nil, err
	}
	opened, openErr := file.Stat()
	entry, entryErr := root.Lstat(name)
	stable := openErr == nil && entryErr == nil && opened.Mode().IsRegular() && entry.Mode().IsRegular() && os.SameFile(opened, entry)
	if before != nil {
		stable = stable && os.SameFile(before, entry)
	}
	if !stable {
		_ = file.Close()
		return nil, errors.Join(ErrRepository, openErr, entryErr)
	}
	return file, nil
}

func writeBackupFull(dst io.Writer, raw []byte) error {
	for len(raw) != 0 {
		n, err := dst.Write(raw)
		if n < 0 || n > len(raw) {
			return io.ErrShortWrite
		}
		raw = raw[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
