package clusterbackup

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

const (
	consistentSidecarHeaderBytes  = 8 + sha256.Size + 8 + 4 + 4
	consistentSidecarGroupBytes   = 12
	consistentSidecarTrailerBytes = sha256.Size
)

func consistentSidecarSize(groupCount int) uint64 {
	return uint64(consistentSidecarHeaderBytes + groupCount*consistentSidecarGroupBytes + consistentSidecarTrailerBytes)
}

var (
	// ErrConsistentTimestamp is returned when a group's exported cut does not
	// cover the coordinated HLC snapshot timestamp or when timestamp
	// coordination fails.
	ErrConsistentTimestamp = errors.New("clusterbackup: inconsistent HLC snapshot timestamp")

	// ErrBackupMode is returned when a backup ID already published in one
	// mode (consistent, or with partial transactions allowed) is retried in
	// the other. Neither publication is ever returned for the other mode.
	ErrBackupMode = errors.New("clusterbackup: backup ID was published in the other mode")

	consistentCertMagic = [8]byte{'V', 'B', 'C', 'O', 'N', 'S', 'B', 'K'}
)

// ConsistentLiveRequest extends LiveRequest with a cluster-wide coordinated
// HLC snapshot timestamp so every shard group exports its exact AS OF cut at
// one shared logical instant.
type ConsistentLiveRequest struct {
	LiveRequest
	SnapshotTimestamp hlc.Timestamp
}

// ConsistentGroupCut pairs a certified GroupCut with the coordinated HLC
// snapshot timestamp and the group's verified closed/cut timestamp proving the
// exported snapshot covers SnapshotTimestamp across all shards.
type ConsistentGroupCut struct {
	Cut               GroupCut
	SnapshotTimestamp hlc.Timestamp
	CutTimestamp      hlc.Timestamp
}

// ConsistentArtifactExporter exports one shard group's snapshot at a
// coordinated HLC timestamp.
type ConsistentArtifactExporter interface {
	ExportAt(context.Context, ConsistentLiveRequest, io.Writer) (ConsistentGroupCut, error)
}

// ConsistentArtifactSource binds one catalog group to its consistent exporter
// and its clock probe. Every consistent collection probes every group first:
// the probe arms the group's AS OF before-image window and reports its floor,
// so a coordinator-chosen timestamp is the cluster-wide max HLC and an
// explicit timestamp is checked against every group's retained history before
// any export starts.
type ConsistentArtifactSource struct {
	Group        raftmember.GroupKey
	SourceMember uint64
	Exporter     ConsistentArtifactExporter
	ProbeClock   func(context.Context) (ClockProbeResult, error)
}

// ConsistentCertificate cryptographically binds an ordinary certified backup
// Certificate to one cluster-wide HLC SnapshotTimestamp and every group's
// verified cut timestamp.
type ConsistentCertificate struct {
	Certificate       Certificate
	SnapshotTimestamp hlc.Timestamp
	GroupTimestamps   []hlc.Timestamp
	Digest            [sha256.Size]byte
}

// resolveConsistentTimestamp probes every source, arming each group's AS OF
// window. A zero snapshotTimestamp resolves to the maximum commit clock. An
// explicit one is returned unchanged once every group retains history at it:
// a group whose window floor is above it (or that holds no window and has
// committed past it) refuses with ErrConsistentHistoryUnavailable naming the
// lowest timestamp every group can still serve. The timestamp never moves.
func resolveConsistentTimestamp(ctx context.Context, sources []ConsistentArtifactSource, snapshotTimestamp hlc.Timestamp) (hlc.Timestamp, error) {
	if ctx == nil || len(sources) == 0 {
		return hlc.Timestamp{}, ErrConsistentTimestamp
	}
	var maxClock, maxFloor hlc.Timestamp
	below := -1
	var belowFloor hlc.Timestamp
	for i, src := range sources {
		if src.ProbeClock == nil {
			return hlc.Timestamp{}, fmt.Errorf("%w: group %d has no clock probe", ErrConsistentTimestamp, i)
		}
		var probe ClockProbeResult
		var err error
		for busy := 0; ; busy++ {
			probe, err = src.ProbeClock(ctx)
			if !errors.Is(err, ErrSourceBusy) {
				break
			}
			if err = waitSourceSlot(ctx, busy); err != nil {
				break
			}
		}
		if err != nil {
			return hlc.Timestamp{}, err
		}
		if probe.CommitClock.IsEmpty() {
			return hlc.Timestamp{}, fmt.Errorf("%w: zero HLC from shard group %d", ErrConsistentTimestamp, i)
		}
		if maxClock.Less(probe.CommitClock) {
			maxClock = probe.CommitClock
		}
		floor := probe.AsOfFloor
		if !probe.AsOfArmed {
			// No retained history: only the current state is servable.
			floor = probe.CommitClock
		}
		if maxFloor.Less(floor) {
			maxFloor = floor
		}
		if below < 0 && !snapshotTimestamp.IsEmpty() && snapshotTimestamp.Less(floor) {
			below, belowFloor = i, floor
		}
	}
	if snapshotTimestamp.IsEmpty() {
		return maxClock, nil
	}
	if below >= 0 {
		return hlc.Timestamp{}, fmt.Errorf("%w: snapshot timestamp %s is below group %d's retained history floor %s; the earliest timestamp every group retains is %s",
			ErrConsistentHistoryUnavailable, snapshotTimestamp, below, belowFloor, maxFloor)
	}
	return snapshotTimestamp, nil
}

func computeConsistentCertificateDigest(certDigest [sha256.Size]byte, snapTS hlc.Timestamp, groupTS []hlc.Timestamp) [sha256.Size]byte {
	const inlineGroups = 16
	if len(groupTS) <= inlineGroups {
		var buf [8 + sha256.Size + 16 + inlineGroups*12]byte
		cursor := copy(buf[:], consistentCertMagic[:])
		cursor += copy(buf[cursor:], certDigest[:])
		putHLC(buf[cursor:cursor+12], snapTS)
		binary.BigEndian.PutUint32(buf[cursor+12:cursor+16], uint32(len(groupTS)))
		cursor += 16
		for _, ts := range groupTS {
			putHLC(buf[cursor:cursor+12], ts)
			cursor += 12
		}
		return sha256.Sum256(buf[:cursor])
	}
	bh := acquireBackupSHA256Hasher()
	buf := &bh.buf
	cursor := copy(buf[:], consistentCertMagic[:])
	cursor += copy(buf[cursor:], certDigest[:])
	putHLC(buf[cursor:cursor+12], snapTS)
	binary.BigEndian.PutUint32(buf[cursor+12:cursor+16], uint32(len(groupTS)))
	cursor += 16
	for _, ts := range groupTS {
		if cursor+12 > len(buf) {
			_, _ = bh.h.Write(buf[:cursor])
			cursor = 0
		}
		putHLC(buf[cursor:cursor+12], ts)
		cursor += 12
	}
	if cursor > 0 {
		_, _ = bh.h.Write(buf[:cursor])
	}
	bh.h.Sum(bh.sum[:0])
	out := bh.sum
	releaseBackupSHA256Hasher(bh)
	return out
}

// VerifyConsistentCertificate verifies the cryptographic binding between the
// base backup Certificate, the coordinated SnapshotTimestamp, and every shard
// group's verified CutTimestamp (requiring CutTimestamp >= SnapshotTimestamp).
func VerifyConsistentCertificate(cc ConsistentCertificate) error {
	if cc.SnapshotTimestamp == (hlc.Timestamp{}) || !validHLC(cc.SnapshotTimestamp, false) {
		return fmt.Errorf("%w: invalid snapshot timestamp", ErrConsistentTimestamp)
	}
	if len(cc.GroupTimestamps) != len(cc.Certificate.Groups) || len(cc.GroupTimestamps) == 0 {
		return fmt.Errorf("%w: group timestamp count mismatch", ErrConsistentTimestamp)
	}
	for i, ts := range cc.GroupTimestamps {
		if ts == (hlc.Timestamp{}) || !validHLC(ts, false) || ts.Less(cc.SnapshotTimestamp) {
			return fmt.Errorf("%w: group %d cut timestamp %v precedes snapshot timestamp %v",
				ErrConsistentTimestamp, i, ts, cc.SnapshotTimestamp)
		}
	}
	want := computeConsistentCertificateDigest(cc.Certificate.Digest, cc.SnapshotTimestamp, cc.GroupTimestamps)
	if cc.Digest != want {
		return fmt.Errorf("%w: consistent certificate digest mismatch", ErrConsistentTimestamp)
	}
	return nil
}

// AppendConsistentCertificate encodes cc's HLC consistency sidecar (magic,
// base certificate digest, snapshot timestamp, per-group timestamps, digest).
func AppendConsistentCertificate(dst []byte, cc ConsistentCertificate) ([]byte, error) {
	if err := VerifyConsistentCertificate(cc); err != nil {
		return nil, err
	}
	need := consistentSidecarHeaderBytes + len(cc.GroupTimestamps)*consistentSidecarGroupBytes + consistentSidecarTrailerBytes
	dst = slices.Grow(dst, need)
	dst = append(dst, consistentCertMagic[:]...)
	dst = append(dst, cc.Certificate.Digest[:]...)
	dst = appendHLC(dst, cc.SnapshotTimestamp)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(cc.GroupTimestamps)))
	for _, ts := range cc.GroupTimestamps {
		dst = appendHLC(dst, ts)
	}
	dst = append(dst, cc.Digest[:]...)
	return dst, nil
}

// OpenConsistentCertificate decodes and verifies a persisted consistency sidecar
// against its base Certificate.
func OpenConsistentCertificate(raw []byte, base Certificate) (ConsistentCertificate, error) {
	const headerLen = 8 + sha256.Size + 8 + 4 + 4
	if len(raw) < headerLen+sha256.Size || [8]byte(raw[:8]) != consistentCertMagic {
		return ConsistentCertificate{}, ErrConsistentTimestamp
	}
	if [sha256.Size]byte(raw[8:8+sha256.Size]) != base.Digest {
		return ConsistentCertificate{}, ErrConsistentTimestamp
	}
	off := 8 + sha256.Size
	snapTS := getHLC(raw[off : off+12])
	count := int(binary.BigEndian.Uint32(raw[off+12 : off+16]))
	off += 16
	if count != len(base.Groups) || len(raw) != off+count*12+sha256.Size {
		return ConsistentCertificate{}, ErrConsistentTimestamp
	}
	groupTS := make([]hlc.Timestamp, count)
	for i := range count {
		groupTS[i] = getHLC(raw[off : off+12])
		off += 12
	}
	var digest [sha256.Size]byte
	copy(digest[:], raw[off:])
	cc := ConsistentCertificate{
		Certificate:       base,
		SnapshotTimestamp: snapTS,
		GroupTimestamps:   groupTS,
		Digest:            digest,
	}
	if err := VerifyConsistentCertificate(cc); err != nil {
		return ConsistentCertificate{}, err
	}
	return cc, nil
}

func consistentSidecarName(certDigest [sha256.Size]byte) string {
	return formatPrefixDigestSuffix("consistent-", certDigest, ".cert")
}

// CollectConsistentLive coordinates a cluster-wide consistent backup at one
// shared HLC timestamp across all shard groups. If snapshotTimestamp is zero,
// resolveConsistentTimestamp selects the maximum current HLC across sources.
// Every group must certify CutTimestamp >= snapshotTimestamp before the
// consistency sidecar and certificate are durably published. Sidecar disk
// budget is reserved upfront and consistent-<hex>.cert is written and fsynced
// BEFORE c-<hex> is renamed into place, so quota exhaustion or a crash before
// the certificate commit point never leaves an un-sidecared consistent backup.
func (r *BackupRepository) prepareConsistentLiveSources(
	ctx context.Context,
	operation [sha256.Size]byte,
	authority CatalogCut,
	snapshotTimestamp hlc.Timestamp,
	sources []ConsistentArtifactSource,
	certify CertifyCuts,
) (hlc.Timestamp, []hlc.Timestamp, []LiveArtifactSource, ConsistentCertificate, bool, error) {
	if r == nil || ctx == nil || certify == nil || operation == ([sha256.Size]byte{}) ||
		len(sources) == 0 || len(sources) != len(authority.Groups) || len(sources) > AbsoluteMaxGroupCuts {
		return hlc.Timestamp{}, nil, nil, ConsistentCertificate{}, false, ErrCatalogCut
	}
	if !validHLC(snapshotTimestamp, true) {
		return hlc.Timestamp{}, nil, nil, ConsistentCertificate{}, false, ErrConsistentTimestamp
	}
	explicitTimestamp := !snapshotTimestamp.IsEmpty()
	if existing, found, err := r.findPublishedConsistent(operation, authority, snapshotTimestamp, explicitTimestamp); err != nil {
		return hlc.Timestamp{}, nil, nil, ConsistentCertificate{}, false, err
	} else if found {
		return hlc.Timestamp{}, nil, nil, existing, true, nil
	}
	for i, src := range sources {
		if src.Exporter == nil || src.SourceMember == 0 || src.Group != authority.Groups[i] {
			return hlc.Timestamp{}, nil, nil, ConsistentCertificate{}, false, ErrCatalogCut
		}
	}
	snapshotTimestamp, err := resolveConsistentTimestamp(ctx, sources, snapshotTimestamp)
	if err != nil {
		return hlc.Timestamp{}, nil, nil, ConsistentCertificate{}, false, err
	}
	groupTimestamps := make([]hlc.Timestamp, len(sources))
	liveSources := make([]LiveArtifactSource, len(sources))
	for i, src := range sources {
		idx := i
		exporter := src.Exporter
		liveSources[i] = LiveArtifactSource{
			Group:        src.Group,
			SourceMember: src.SourceMember,
			Exporter: liveConsistentAdapter{fn: func(ctx context.Context, req LiveRequest, dst io.Writer) (GroupCut, error) {
				ccut, err := exporter.ExportAt(ctx, ConsistentLiveRequest{
					LiveRequest:       req,
					SnapshotTimestamp: snapshotTimestamp,
				}, dst)
				if err != nil {
					return GroupCut{}, err
				}
				if ccut.SnapshotTimestamp != snapshotTimestamp ||
					ccut.CutTimestamp == (hlc.Timestamp{}) || ccut.CutTimestamp.Less(snapshotTimestamp) {
					return GroupCut{}, fmt.Errorf("%w: group %d cut=%v snap=%v want=%v",
						ErrConsistentTimestamp, idx, ccut.CutTimestamp, ccut.SnapshotTimestamp, snapshotTimestamp)
				}
				// Disjoint index per worker; caller synchronizes all workers via
				// wg.Wait() before reading groupTimestamps.
				groupTimestamps[idx] = ccut.CutTimestamp
				return ccut.Cut, nil
			}},
		}
	}
	return snapshotTimestamp, groupTimestamps, liveSources, ConsistentCertificate{}, false, nil
}

func (r *BackupRepository) CollectConsistentLive(
	ctx context.Context,
	operation [sha256.Size]byte,
	authority CatalogCut,
	snapshotTimestamp hlc.Timestamp,
	sources []ConsistentArtifactSource,
	certify CertifyCuts,
) (ConsistentCertificate, error) {
	explicitTimestamp := !snapshotTimestamp.IsEmpty()
	snapshotTimestamp, groupTimestamps, liveSources, existing, found, err :=
		r.prepareConsistentLiveSources(ctx, operation, authority, snapshotTimestamp, sources, certify)
	if err != nil || found {
		return existing, err
	}
	var committedCC ConsistentCertificate
	opts := liveCollectCommitOptions{
		extraReservedBytes: consistentSidecarSize(len(sources)),
		checkExisting: func(record backupRecord) error {
			existing, err := r.checkExistingConsistentLocked(operation, record, snapshotTimestamp, explicitTimestamp)
			if err != nil {
				return err
			}
			committedCC = existing
			return nil
		},
		prepareSidecar: func(cert Certificate) ([]byte, hlc.Timestamp, error) {
			cc, encoded, err := buildConsistentCertificate(cert, snapshotTimestamp, append([]hlc.Timestamp(nil), groupTimestamps...))
			if err != nil {
				return nil, hlc.Timestamp{}, err
			}
			committedCC = cc
			return encoded, snapshotTimestamp, nil
		},
	}
	if _, err := r.collectLiveInternal(ctx, operation, authority, liveSources, certify, opts); err != nil {
		return ConsistentCertificate{}, err
	}
	return committedCC, nil
}

func buildConsistentCertificate(cert Certificate, snapshotTimestamp hlc.Timestamp, groupTimestamps []hlc.Timestamp) (ConsistentCertificate, []byte, error) {
	cc := ConsistentCertificate{
		Certificate:       cloneCertificate(cert),
		SnapshotTimestamp: snapshotTimestamp,
		GroupTimestamps:   groupTimestamps,
		Digest:            computeConsistentCertificateDigest(cert.Digest, snapshotTimestamp, groupTimestamps),
	}
	encoded, err := AppendConsistentCertificate(nil, cc)
	if err != nil {
		return ConsistentCertificate{}, nil, err
	}
	return cc, encoded, nil
}

func (r *BackupRepository) checkExistingConsistentLocked(
	operation [sha256.Size]byte,
	record backupRecord,
	snapshotTimestamp hlc.Timestamp,
	explicitTimestamp bool,
) (ConsistentCertificate, error) {
	existing, ok, err := r.verifyConsistentSidecarLocked(record)
	if err != nil {
		return ConsistentCertificate{}, err
	}
	if !ok {
		return ConsistentCertificate{}, PartialBackupModeError(operation)
	}
	if explicitTimestamp && existing.SnapshotTimestamp != snapshotTimestamp {
		return ConsistentCertificate{}, fmt.Errorf("%w: published snapshot timestamp %v differs from requested %v",
			ErrConsistentTimestamp, existing.SnapshotTimestamp, snapshotTimestamp)
	}
	return existing, nil
}

func (r *BackupRepository) findPublishedConsistent(
	operation [sha256.Size]byte,
	authority CatalogCut,
	snapshotTimestamp hlc.Timestamp,
	explicitTimestamp bool,
) (ConsistentCertificate, bool, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed || r.failed {
		return ConsistentCertificate{}, false, ErrRepository
	}
	slot, matches := r.findRecordByOperationLocked(operation)
	if matches == 0 {
		return ConsistentCertificate{}, false, nil
	}
	record := r.records[slot]
	if record.certificate.CatalogGeneration != authority.Generation ||
		record.certificate.CatalogDigest != authority.Digest ||
		record.certificate.PolicyGeneration != authority.PolicyGeneration {
		return ConsistentCertificate{}, false, ErrCatalogCut
	}
	cc, err := r.checkExistingConsistentLocked(operation, record, snapshotTimestamp, explicitTimestamp)
	if err != nil {
		return ConsistentCertificate{}, false, err
	}
	return cc, true, nil
}

// VerifyConsistentSidecarIfPresent verifies the persisted consistent-<hex>.cert
// sidecar for base whenever the backup is consistent or a sidecar file exists
// on disk. It returns (zero, false, nil) for an ordinary non-consistent backup
// with no sidecar, (cc, true, nil) for a verified consistent backup, and an
// error wrapping ErrConsistentTimestamp if the sidecar is missing, corrupted,
// or tampered with.
func (r *BackupRepository) VerifyConsistentSidecarIfPresent(base Certificate) (ConsistentCertificate, bool, error) {
	if r == nil {
		return ConsistentCertificate{}, false, ErrRepository
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed || r.failed {
		return ConsistentCertificate{}, false, ErrRepository
	}
	record, exists := r.recordGetLocked(base.Digest)
	if !exists {
		return ConsistentCertificate{}, false, ErrNotFound
	}
	return r.verifyConsistentSidecarLocked(record)
}

func (r *BackupRepository) verifyConsistentSidecarLocked(record backupRecord) (ConsistentCertificate, bool, error) {
	raw, err := readBackupFile(r.root, consistentSidecarName(record.certificate.Digest), 0, AbsoluteMaxCertificateBytes, nil)
	if errors.Is(err, os.ErrNotExist) {
		if record.consistent || record.sidecarBytes != 0 {
			return ConsistentCertificate{}, false, fmt.Errorf("%w: consistent sidecar missing", ErrConsistentTimestamp)
		}
		return ConsistentCertificate{}, false, nil
	}
	if err != nil {
		return ConsistentCertificate{}, false, errors.Join(ErrConsistentTimestamp, err)
	}
	cc, openErr := OpenConsistentCertificate(raw, record.certificate)
	if openErr != nil {
		return ConsistentCertificate{}, false, openErr
	}
	if record.consistent && cc.SnapshotTimestamp != record.snapshotTimestamp {
		return ConsistentCertificate{}, false, fmt.Errorf("%w: consistent sidecar snapshot timestamp mismatch", ErrConsistentTimestamp)
	}
	cc.Certificate = cloneCertificate(cc.Certificate)
	return cc, true, nil
}

// CollectConsistentIncrementalLive coordinates a cluster-wide HLC-consistent
// backup while also using content-addressed chunk deduplication, incremental
// parent chaining, bounded concurrency, bandwidth throttling, retries, and
// optional resumable checkpointing.
func (r *BackupRepository) CollectConsistentIncrementalLive(
	ctx context.Context,
	operation [sha256.Size]byte,
	authority CatalogCut,
	snapshotTimestamp hlc.Timestamp,
	sources []ConsistentArtifactSource,
	certify CertifyCuts,
	opts BackupPublishOptions,
) (ConsistentCertificate, error) {
	explicitTimestamp := !snapshotTimestamp.IsEmpty()
	snapshotTimestamp, groupTimestamps, liveSources, existing, found, err :=
		r.prepareConsistentLiveSources(ctx, operation, authority, snapshotTimestamp, sources, certify)
	if err != nil || found {
		return existing, err
	}
	cert, err := r.CollectIncrementalLive(ctx, operation, authority, liveSources, certify, opts)
	if err != nil {
		return ConsistentCertificate{}, err
	}
	// When resumed or idempotent, any group whose timestamp wasn't populated
	// in this attempt defaults to snapshotTimestamp (consistent bound).
	for i := range groupTimestamps {
		if groupTimestamps[i] == (hlc.Timestamp{}) {
			groupTimestamps[i] = snapshotTimestamp
		}
	}
	cc, encoded, err := buildConsistentCertificate(cert, snapshotTimestamp, groupTimestamps)
	if err != nil {
		return ConsistentCertificate{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.failed {
		return ConsistentCertificate{}, ErrRepository
	}
	rec, ok := r.recordGetLocked(cert.Digest)
	if !ok {
		return ConsistentCertificate{}, ErrRepository
	}
	if rec.consistent {
		existing, vErr := r.checkExistingConsistentLocked(operation, rec, snapshotTimestamp, explicitTimestamp)
		if vErr != nil {
			return ConsistentCertificate{}, vErr
		}
		return existing, nil
	}
	sidecarLen := uint64(len(encoded))
	usedDisk := r.diskBytes + r.stagedDiskBytes
	if usedDisk > r.limits.MaxDiskBytes || sidecarLen > r.limits.MaxDiskBytes-usedDisk {
		return ConsistentCertificate{}, ErrBound
	}
	sidecar := consistentSidecarName(cert.Digest)
	if err := publishAtomicFile(r.root, sidecar+".tmp", sidecar, encoded, false, true); err != nil {
		return ConsistentCertificate{}, err
	}
	rec.sidecarBytes = sidecarLen
	rec.rawBytes += sidecarLen
	rec.consistent = true
	rec.snapshotTimestamp = snapshotTimestamp
	r.recordPutLocked(cert.Digest, rec)
	r.diskBytes += sidecarLen
	return cc, nil
}

// ReadConsistentCertificate loads and verifies the persisted consistency
// sidecar for a certified backup.
func (r *BackupRepository) ReadConsistentCertificate(base Certificate) (ConsistentCertificate, error) {
	if r == nil {
		return ConsistentCertificate{}, ErrRepository
	}
	r.mu.RLock()
	if r.closed || r.failed {
		r.mu.RUnlock()
		return ConsistentCertificate{}, ErrRepository
	}
	raw, err := readBackupFile(r.root, consistentSidecarName(base.Digest), 0, AbsoluteMaxCertificateBytes, nil)
	r.mu.RUnlock()
	if err != nil {
		return ConsistentCertificate{}, errors.Join(ErrConsistentTimestamp, err)
	}
	return OpenConsistentCertificate(raw, base)
}

type liveConsistentAdapter struct {
	fn func(context.Context, LiveRequest, io.Writer) (GroupCut, error)
}

func (a liveConsistentAdapter) Export(ctx context.Context, req LiveRequest, dst io.Writer) (GroupCut, error) {
	return a.fn(ctx, req, dst)
}

// PartialBackupModeError refuses a consistent retry of a backup ID that was
// published with partial transactions allowed.
func PartialBackupModeError(operation [sha256.Size]byte) error {
	return fmt.Errorf("%w: backup %x was published with partial transactions allowed; retry it with --allow-partial-transactions or use a new backup_id",
		ErrBackupMode, operation[:])
}

// ConsistentBackupModeError refuses a partial-transaction retry of a backup
// ID that was published as a consistent backup.
func ConsistentBackupModeError(operation [sha256.Size]byte) error {
	return fmt.Errorf("%w: backup %x was published as a consistent backup; retry it without --allow-partial-transactions or use a new backup_id",
		ErrBackupMode, operation[:])
}
