package clusterbackup

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"math"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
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
	live              bool
	certificate       Certificate
	rawBytes          uint64
	sidecarBytes      uint64
	consistent        bool
	snapshotTimestamp hlc.Timestamp
	recipes           []ChunkRecipe
	isChunked         bool
}

func (rec backupRecord) hasRecipe(index int) (ChunkRecipe, bool) {
	if index < 0 || index >= len(rec.recipes) || rec.recipes[index].ArtifactBytes == 0 {
		return ChunkRecipe{}, false
	}
	return rec.recipes[index], true
}

type BackupRepository struct {
	mu              sync.RWMutex
	path            string
	root            *os.Root
	lock            *os.File
	limits          RepositoryLimits
	recordIdx       bytemap.Table[int]
	records         []backupRecord
	recordFree      []int
	chunks          bytemap.Table[chunkMeta]
	resumeIdx       bytemap.Table[int]
	resumes         []resumableCheckpoint
	resumeFree      []int
	activeChunkPins bytemap.Table[int]
	stagingChunks   bytemap.Table[int]
	inFlightOps     bytemap.Set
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

func (r *BackupRepository) recordGetLocked(digest [sha256.Size]byte) (backupRecord, bool) {
	idx, ok := r.recordIdx.Get(digest[:])
	if !ok {
		return backupRecord{}, false
	}
	return r.records[idx], true
}

func (r *BackupRepository) recordSlotLocked(digest [sha256.Size]byte) (int, bool) {
	return r.recordIdx.Get(digest[:])
}

func (r *BackupRepository) recordPutLocked(digest [sha256.Size]byte, rec backupRecord) {
	rec.live = true
	if idx, ok := r.recordIdx.Get(digest[:]); ok {
		r.records[idx] = rec
		return
	}
	var idx int
	if n := len(r.recordFree); n > 0 {
		idx = r.recordFree[n-1]
		r.recordFree = r.recordFree[:n-1]
		r.records[idx] = rec
	} else {
		idx = len(r.records)
		r.records = append(r.records, rec)
	}
	r.recordIdx.Put(digest[:], idx)
}

func (r *BackupRepository) recordDeleteLocked(digest [sha256.Size]byte) {
	if idx, ok := r.recordIdx.Delete(digest[:]); ok {
		r.records[idx] = backupRecord{}
		r.recordFree = append(r.recordFree, idx)
	}
}

func (r *BackupRepository) recordCountLocked() int {
	return r.recordIdx.Len()
}

func (r *BackupRepository) resumeGetLocked(op [sha256.Size]byte) (resumableCheckpoint, bool) {
	idx, ok := r.resumeIdx.Get(op[:])
	if !ok {
		return resumableCheckpoint{}, false
	}
	return r.resumes[idx], true
}

func (r *BackupRepository) resumePutLocked(op [sha256.Size]byte, cp resumableCheckpoint) {
	if idx, ok := r.resumeIdx.Get(op[:]); ok {
		r.resumes[idx] = cp
		return
	}
	var idx int
	if n := len(r.resumeFree); n > 0 {
		idx = r.resumeFree[n-1]
		r.resumeFree = r.resumeFree[:n-1]
		r.resumes[idx] = cp
	} else {
		idx = len(r.resumes)
		r.resumes = append(r.resumes, cp)
	}
	r.resumeIdx.Put(op[:], idx)
}

func (r *BackupRepository) resumeDeleteLocked(op [sha256.Size]byte) {
	if idx, ok := r.resumeIdx.Delete(op[:]); ok {
		r.resumes[idx] = resumableCheckpoint{}
		r.resumeFree = append(r.resumeFree, idx)
	}
}

func incChunkPin(tbl *bytemap.Table[int], hash [sha256.Size]byte) {
	if p, ok := tbl.GetPtr(hash[:]); ok {
		*p++
		return
	}
	tbl.Put(hash[:], 1)
}

func decChunkPin(tbl *bytemap.Table[int], hash [sha256.Size]byte) {
	if p, ok := tbl.GetPtr(hash[:]); ok {
		if *p > 1 {
			*p--
			return
		}
		tbl.Delete(hash[:])
	}
}

func chunkPinCount(tbl *bytemap.Table[int], hash [sha256.Size]byte) int {
	n, _ := tbl.Get(hash[:])
	return n
}

type repositoryFault uint8

const (
	faultAfterArtifactsSync repositoryFault = iota + 1
	faultAfterCertificateRename
	faultAfterReleaseRename
	faultBeforeSidecarWrite
	faultAfterSidecarBeforeCertificate
)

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
		path:    path,
		root:    root,
		lock:    lock,
		limits:  limits,
		records: make([]backupRecord, 0, limits.MaxBackups),
		fault:   fault,
	}
	r.recordIdx.Reserve(limits.MaxBackups)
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
	if r.recordIdx.Has(certificate.Digest[:]) {
		return nil
	}
	if r.recordCountLocked() >= r.limits.MaxBackups || len(artifacts) > r.limits.MaxArtifacts-r.artifacts {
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
		written, copyErr := copyExact(io.MultiWriter(file, hash.h), input.Reader, certificate.Groups[index].ArtifactBytes)
		syncErr := file.Sync()
		closeErr := file.Close()
		var digest [sha256.Size]byte
		hash.h.Sum(digest[:0])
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
	r.recordPutLocked(certificate.Digest, backupRecord{certificate: cloneCertificate(certificate), rawBytes: need})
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
	for i := range r.records {
		rec := &r.records[i]
		if !rec.live || rec.certificate.Operation != operation {
			continue
		}
		if found {
			return [sha256.Size]byte{}, false, ErrCertificate
		}
		digest, found = rec.certificate.Digest, true
	}
	return digest, found, nil
}

func (r *BackupRepository) Certificate(digest [sha256.Size]byte) (Certificate, error) {
	if r == nil {
		return Certificate{}, ErrRepository
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	record, ok := r.recordGetLocked(digest)
	if r.closed || r.failed || !ok {
		return Certificate{}, ErrNotFound
	}
	return cloneCertificate(record.certificate), nil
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
	summaries := make([]BackupSummary, 0, r.recordCountLocked())
	for i := range r.records {
		record := &r.records[i]
		if !record.live {
			continue
		}
		c := record.certificate
		summaries = append(summaries, BackupSummary{
			Operation:         c.Operation,
			Certificate:       c.Digest,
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
	for i := range r.records {
		record := &r.records[i]
		if record.live && record.certificate.Operation == operation {
			digest = record.certificate.Digest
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
	record, ok := r.recordGetLocked(digest)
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
	r.recordDeleteLocked(digest)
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
	for i := range r.records {
		rec := &r.records[i]
		if !rec.live || rec.certificate.Digest == digest {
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

func (r *BackupRepository) releaseRecipeChunksLocked(recipes []ChunkRecipe) uint64 {
	var reclaimed uint64
	removedAny := false
	for _, recipe := range recipes {
		if recipe.ArtifactBytes == 0 {
			continue
		}
		for _, entry := range recipe.Chunks {
			metaPtr, ok := r.chunks.GetPtr(entry.ChunkHash[:])
			if !ok {
				continue
			}
			metaPtr.refs--
			if metaPtr.refs <= 0 {
				storedBytes := metaPtr.storedBytes
				if chunkPinCount(&r.activeChunkPins, entry.ChunkHash) == 0 &&
					chunkPinCount(&r.stagingChunks, entry.ChunkHash) == 0 &&
					!r.isChunkPinnedByResumeLocked(entry.ChunkHash) {
					_ = r.root.Remove(chunkName(entry.ChunkHash))
					removedAny = true
				}
				r.chunks.Delete(entry.ChunkHash[:])
				reclaimed += storedBytes
			}
		}
	}
	if removedAny {
		_ = syncBackupRoot(r.root)
	}
	return reclaimed
}

func (r *BackupRepository) isChunkPinnedByResumeLocked(hash [sha256.Size]byte) bool {
	for i := range r.resumes {
		cp := &r.resumes[i]
		if cp.Operation == ([sha256.Size]byte{}) {
			continue
		}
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
	if err := r.root.Remove(formatPrefixDigestSuffix("consistent-", digest, ".cert.tmp")); err != nil && !errors.Is(err, os.ErrNotExist) {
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
		Backups:          r.recordCountLocked(),
		Artifacts:        r.artifacts,
		DiskBytes:        r.diskBytes,
		BackupCapacity:   r.limits.MaxBackups,
		ArtifactCapacity: r.limits.MaxArtifacts,
		DiskCapacity:     r.limits.MaxDiskBytes,
		UniqueChunks:     r.chunks.Len(),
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
	_ = r.recordIdx.Close()
	_ = r.chunks.Close()
	_ = r.resumeIdx.Close()
	_ = r.activeChunkPins.Close()
	_ = r.stagingChunks.Close()
	_ = r.inFlightOps.Close()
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
