package clusterbackup

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

var (
	// ErrConsistentTimestamp is returned when a group's exported cut does not
	// cover the coordinated HLC snapshot timestamp or when timestamp
	// coordination fails.
	ErrConsistentTimestamp = errors.New("clusterbackup: inconsistent HLC snapshot timestamp")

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
// and optional HLC clock reader (used to select a cluster-wide max HLC when
// the caller passes a zero SnapshotTimestamp).
type ConsistentArtifactSource struct {
	Group        raftmember.GroupKey
	SourceMember uint64
	Exporter     ConsistentArtifactExporter
	CurrentHLC   func(context.Context) (hlc.Timestamp, error)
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

// ChooseConsistentTimestamp queries every source's HLC clock and returns a
// timestamp strictly at or above every shard group's current HLC.
func ChooseConsistentTimestamp(ctx context.Context, sources []ConsistentArtifactSource) (hlc.Timestamp, error) {
	if ctx == nil || len(sources) == 0 {
		return hlc.Timestamp{}, ErrConsistentTimestamp
	}
	var maxTS hlc.Timestamp
	for _, src := range sources {
		if src.CurrentHLC == nil {
			return hlc.Timestamp{}, fmt.Errorf("%w: group missing clock reader", ErrConsistentTimestamp)
		}
		ts, err := src.CurrentHLC(ctx)
		if err != nil {
			return hlc.Timestamp{}, err
		}
		if ts == (hlc.Timestamp{}) {
			return hlc.Timestamp{}, fmt.Errorf("%w: zero HLC from shard group", ErrConsistentTimestamp)
		}
		if maxTS == (hlc.Timestamp{}) || maxTS.Less(ts) {
			maxTS = ts
		}
	}
	return maxTS, nil
}

func computeConsistentCertificateDigest(certDigest [sha256.Size]byte, snapTS hlc.Timestamp, groupTS []hlc.Timestamp) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(consistentCertMagic[:])
	_, _ = h.Write(certDigest[:])
	var buf [16]byte
	binary.BigEndian.PutUint64(buf[0:8], uint64(snapTS.WallTime))
	binary.BigEndian.PutUint32(buf[8:12], uint32(snapTS.Logical))
	binary.BigEndian.PutUint32(buf[12:16], uint32(len(groupTS)))
	_, _ = h.Write(buf[:])
	for _, ts := range groupTS {
		binary.BigEndian.PutUint64(buf[0:8], uint64(ts.WallTime))
		binary.BigEndian.PutUint32(buf[8:12], uint32(ts.Logical))
		_, _ = h.Write(buf[:12])
	}
	var out [sha256.Size]byte
	h.Sum(out[:0])
	return out
}

// VerifyConsistentCertificate verifies the cryptographic binding between the
// base backup Certificate, the coordinated SnapshotTimestamp, and every shard
// group's verified CutTimestamp (requiring CutTimestamp >= SnapshotTimestamp).
func VerifyConsistentCertificate(cc ConsistentCertificate) error {
	if cc.SnapshotTimestamp == (hlc.Timestamp{}) {
		return fmt.Errorf("%w: zero snapshot timestamp", ErrConsistentTimestamp)
	}
	if len(cc.GroupTimestamps) != len(cc.Certificate.Groups) || len(cc.GroupTimestamps) == 0 {
		return fmt.Errorf("%w: group timestamp count mismatch", ErrConsistentTimestamp)
	}
	for i, ts := range cc.GroupTimestamps {
		if ts == (hlc.Timestamp{}) || ts.Less(cc.SnapshotTimestamp) {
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
	dst = append(dst, consistentCertMagic[:]...)
	dst = append(dst, cc.Certificate.Digest[:]...)
	dst = binary.BigEndian.AppendUint64(dst, uint64(cc.SnapshotTimestamp.WallTime))
	dst = binary.BigEndian.AppendUint32(dst, uint32(cc.SnapshotTimestamp.Logical))
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(cc.GroupTimestamps)))
	for _, ts := range cc.GroupTimestamps {
		dst = binary.BigEndian.AppendUint64(dst, uint64(ts.WallTime))
		dst = binary.BigEndian.AppendUint32(dst, uint32(ts.Logical))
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
	snapTS := hlc.Timestamp{
		WallTime: int64(binary.BigEndian.Uint64(raw[off : off+8])),
		Logical:  int32(binary.BigEndian.Uint32(raw[off+8 : off+12])),
	}
	count := int(binary.BigEndian.Uint32(raw[off+12 : off+16]))
	off += 16
	if count != len(base.Groups) || len(raw) != off+count*12+sha256.Size {
		return ConsistentCertificate{}, ErrConsistentTimestamp
	}
	groupTS := make([]hlc.Timestamp, count)
	for i := range count {
		groupTS[i] = hlc.Timestamp{
			WallTime: int64(binary.BigEndian.Uint64(raw[off : off+8])),
			Logical:  int32(binary.BigEndian.Uint32(raw[off+8 : off+12])),
		}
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
	return "consistent-" + hex.EncodeToString(certDigest[:]) + ".cert"
}

// CollectConsistentLive coordinates a cluster-wide consistent backup at one
// shared HLC timestamp across all shard groups. If snapshotTimestamp is zero,
// ChooseConsistentTimestamp selects the maximum current HLC across sources.
// Every group must certify CutTimestamp >= snapshotTimestamp before the
// certificate and its cryptographically chained consistency sidecar are
// durably published.
func (r *BackupRepository) CollectConsistentLive(
	ctx context.Context,
	operation [sha256.Size]byte,
	authority CatalogCut,
	snapshotTimestamp hlc.Timestamp,
	sources []ConsistentArtifactSource,
	certify CertifyCuts,
) (ConsistentCertificate, error) {
	if r == nil || ctx == nil || certify == nil || len(sources) == 0 || len(sources) != len(authority.Groups) {
		return ConsistentCertificate{}, ErrCatalogCut
	}
	if snapshotTimestamp == (hlc.Timestamp{}) {
		var err error
		snapshotTimestamp, err = ChooseConsistentTimestamp(ctx, sources)
		if err != nil {
			return ConsistentCertificate{}, err
		}
	}
	var tsMu sync.Mutex
	groupTimestamps := make([]hlc.Timestamp, len(sources))
	liveSources := make([]LiveArtifactSource, len(sources))
	for i, src := range sources {
		if src.Exporter == nil {
			return ConsistentCertificate{}, ErrCatalogCut
		}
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
				tsMu.Lock()
				groupTimestamps[idx] = ccut.CutTimestamp
				tsMu.Unlock()
				return ccut.Cut, nil
			}},
		}
	}
	cert, err := r.CollectLive(ctx, operation, authority, liveSources, certify)
	if err != nil {
		return ConsistentCertificate{}, err
	}
	cc := ConsistentCertificate{
		Certificate:       cert,
		SnapshotTimestamp: snapshotTimestamp,
		GroupTimestamps:   groupTimestamps,
		Digest:            computeConsistentCertificateDigest(cert.Digest, snapshotTimestamp, groupTimestamps),
	}
	if err := VerifyConsistentCertificate(cc); err != nil {
		return ConsistentCertificate{}, err
	}
	encoded, err := AppendConsistentCertificate(nil, cc)
	if err != nil {
		return ConsistentCertificate{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.failed {
		return ConsistentCertificate{}, ErrRepository
	}
	sidecar := consistentSidecarName(cert.Digest)
	if err := writeBackupSidecarAtomic(r.root, sidecar, encoded); err != nil {
		return ConsistentCertificate{}, err
	}
	return cc, nil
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
	if r == nil || ctx == nil || certify == nil || len(sources) == 0 || len(sources) != len(authority.Groups) {
		return ConsistentCertificate{}, ErrCatalogCut
	}
	if snapshotTimestamp == (hlc.Timestamp{}) {
		var err error
		snapshotTimestamp, err = ChooseConsistentTimestamp(ctx, sources)
		if err != nil {
			return ConsistentCertificate{}, err
		}
	}
	var tsMu sync.Mutex
	groupTimestamps := make([]hlc.Timestamp, len(sources))
	liveSources := make([]LiveArtifactSource, len(sources))
	for i, src := range sources {
		if src.Exporter == nil {
			return ConsistentCertificate{}, ErrCatalogCut
		}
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
				tsMu.Lock()
				groupTimestamps[idx] = ccut.CutTimestamp
				tsMu.Unlock()
				return ccut.Cut, nil
			}},
		}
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
	cc := ConsistentCertificate{
		Certificate:       cert,
		SnapshotTimestamp: snapshotTimestamp,
		GroupTimestamps:   groupTimestamps,
		Digest:            computeConsistentCertificateDigest(cert.Digest, snapshotTimestamp, groupTimestamps),
	}
	if err := VerifyConsistentCertificate(cc); err != nil {
		return ConsistentCertificate{}, err
	}
	encoded, err := AppendConsistentCertificate(nil, cc)
	if err != nil {
		return ConsistentCertificate{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.failed {
		return ConsistentCertificate{}, ErrRepository
	}
	sidecar := consistentSidecarName(cert.Digest)
	if err := writeBackupSidecarAtomic(r.root, sidecar, encoded); err != nil {
		return ConsistentCertificate{}, err
	}
	return cc, nil
}

// ReadConsistentCertificate loads and verifies the persisted consistency
// sidecar for a certified backup.
func (r *BackupRepository) ReadConsistentCertificate(base Certificate) (ConsistentCertificate, error) {
	if r == nil {
		return ConsistentCertificate{}, ErrRepository
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed || r.failed {
		return ConsistentCertificate{}, ErrRepository
	}
	f, err := openBackupRegular(r.root, consistentSidecarName(base.Digest), os.O_RDONLY, 0)
	if err != nil {
		return ConsistentCertificate{}, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, AbsoluteMaxCertificateBytes))
	if err != nil {
		return ConsistentCertificate{}, err
	}
	return OpenConsistentCertificate(raw, base)
}

func writeBackupSidecarAtomic(root *os.Root, name string, data []byte) error {
	tmp := name + ".tmp"
	_ = root.Remove(tmp)
	f, err := openBackupRegular(root, tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = root.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = root.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = root.Remove(tmp)
		return err
	}
	if err := root.Rename(tmp, name); err != nil {
		_ = root.Remove(tmp)
		return err
	}
	return syncBackupRoot(root)
}

type liveConsistentAdapter struct {
	fn func(context.Context, LiveRequest, io.Writer) (GroupCut, error)
}

func (a liveConsistentAdapter) Export(ctx context.Context, req LiveRequest, dst io.Writer) (GroupCut, error) {
	return a.fn(ctx, req, dst)
}
