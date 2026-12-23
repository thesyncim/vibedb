package replication

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"time"

	"github.com/thesyncim/vibedb/internal/delta"
	"github.com/thesyncim/vibedb/internal/sim"
)

const (
	tagDeltaVDR1   uint32 = 1
	tagCatchupLeaf uint32 = 2

	// Delta patch payload header: [0:2] keyFP, [2:6] leafOff, [6:8] patchLen.
	deltaPatchHdrSize = 8
	// Catch-up leaf transfer overhead: leafID(4) + fingerprint(16).
	catchupLeafHdrSize = 20
)

var (
	// ErrCatchupOutOfOrder indicates a replica received a future LSN with a gap.
	ErrCatchupOutOfOrder = errors.New("replication: delta LSN gap requires catch-up")
	// ErrCatchupCorrupt indicates a malformed delta patch payload or leaf bounds.
	ErrCatchupCorrupt = errors.New("replication: corrupt delta catch-up payload")
	// ErrCatchupDiverged indicates replicas failed to converge to identical digests.
	ErrCatchupDiverged = errors.New("replication: RF3 replicas failed digest convergence")
)

type replicaDiskIO struct {
	d *sim.Disk
}

func (io *replicaDiskIO) WriteAt(p []byte, off int64) (int, error) { return io.d.WriteAt(p, off) }
func (io *replicaDiskIO) ReadAt(p []byte, off int64) (int, error)  { return io.d.ReadAt(p, off) }
func (io *replicaDiskIO) Sync() error                              { return io.d.Fsync() }
func (io *replicaDiskIO) Size() (int64, error)                     { return io.d.Size(), nil }
func (io *replicaDiskIO) Truncate(size int64) error                { return io.d.Truncate(size) }

// DeltaReplica holds one replica's VDR1 WAL disk, leaf slabs, and Merkle tree.
// Zero unsafe, zero CGO, zero background goroutines.
type DeltaReplica struct {
	id      uint16
	disk    *sim.Disk
	bio     *replicaDiskIO
	leaves  [][]byte
	tree    *VDSMerkleTree
	logTail int64
	lastLSN uint32
	hasGap  bool
}

// NewDeltaReplica allocates a replica initialized with leafCount zeroed leaves
// of leafBytes each.
func NewDeltaReplica(id uint16, leafCount, leafBytes, diskCap int) *DeltaReplica {
	leaves := make([][]byte, leafCount)
	for i := range leafCount {
		leaves[i] = make([]byte, leafBytes)
	}
	tree := NewVDSMerkleTree(leafCount)
	tree.Build(leaves)
	disk := sim.NewDisk(diskCap)
	return &DeltaReplica{
		id:     id,
		disk:   disk,
		bio:    &replicaDiskIO{d: disk},
		leaves: leaves,
		tree:   tree,
	}
}

// ID returns the replica identifier (0..2 in RF3).
func (r *DeltaReplica) ID() uint16 { return r.id }

// LastLSN returns the highest contiguous applied LSN.
func (r *DeltaReplica) LastLSN() uint32 { return r.lastLSN }

// HasGap reports whether an out-of-order LSN or dropped delta was observed.
func (r *DeltaReplica) HasGap() bool { return r.hasGap }

// MerkleRoot returns the replica's current 128-bit Merkle root.
func (r *DeltaReplica) MerkleRoot() VDSFingerprint { return r.tree.Root() }

// Digest returns the SHA-256 digest covering all active leaves on this replica.
func (r *DeltaReplica) Digest() [32]byte {
	h := sha256.New()
	var lenBuf [4]byte
	for i := range r.leaves {
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(r.leaves[i])))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(r.leaves[i])
	}
	var sum [32]byte
	h.Sum(sum[:0])
	return sum
}

// MerkleDiffInto computes the minimal leaf delta list from r (leader) to
// follower using the existing VDSMerkleTree. Allocates 0 B/op, 0 allocs/op warm.
func (r *DeltaReplica) MerkleDiffInto(
	follower *DeltaReplica,
	dst []VDSDeltaOp,
	sc *VDSDiffScratch,
) ([]VDSDeltaOp, VDSDiffStats) {
	return r.tree.DiffInto(follower.tree, dst, sc)
}

func encodeDeltaPatchInto(dst []byte, keyFP uint16, leafOff uint32, patch []byte) []byte {
	need := deltaPatchHdrSize + len(patch)
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	binary.LittleEndian.PutUint16(dst[0:2], keyFP)
	binary.LittleEndian.PutUint32(dst[2:6], leafOff)
	binary.LittleEndian.PutUint16(dst[6:8], uint16(len(patch)))
	copy(dst[deltaPatchHdrSize:], patch)
	return dst
}

func decodeDeltaPatch(payload []byte) (leafOff uint32, patch []byte, err error) {
	if len(payload) < deltaPatchHdrSize {
		return 0, nil, ErrCatchupCorrupt
	}
	leafOff = binary.LittleEndian.Uint32(payload[2:6])
	pLen := int(binary.LittleEndian.Uint16(payload[6:8]))
	if deltaPatchHdrSize+pLen != len(payload) {
		return 0, nil, ErrCatchupCorrupt
	}
	return leafOff, payload[deltaPatchHdrSize:], nil
}

// ApplyDeltaInto validates a raw VDR1 wire record, deduplicates replayed LSNs,
// patches the target leaf in place, updates the Merkle tree in O(log L), and
// appends the verbatim VDR1 bytes to disk (zero re-encoding, zero double-write).
//
// Allocates 0 B/op, 0 allocs/op warm when writing within pre-reserved disk cap.
func (r *DeltaReplica) ApplyDeltaInto(wire []byte, appendWAL bool) (applied bool, consumed int, err error) {
	rv, n, err := delta.DecodeRecordView(wire)
	if err != nil {
		return false, 0, err
	}
	if rv.Header.LSN <= r.lastLSN {
		return false, n, nil // idempotent duplicate
	}
	if rv.Header.LSN > r.lastLSN+1 {
		r.hasGap = true
		return false, n, ErrCatchupOutOfOrder
	}
	lid := int(rv.Header.LeafID)
	if lid < 0 || lid >= len(r.leaves) {
		return false, n, ErrCatchupCorrupt
	}
	leafOff, patch, err := decodeDeltaPatch(rv.Payload)
	if err != nil {
		return false, n, err
	}
	leaf := r.leaves[lid]
	end := uint64(leafOff) + uint64(len(patch))
	if end > uint64(len(leaf)) {
		return false, n, ErrCatchupCorrupt
	}
	copy(leaf[int(leafOff):int(end)], patch)
	r.tree.UpdateLeaf(lid, ComputeFingerprint(leaf))
	if appendWAL {
		if _, err := r.disk.WriteAt(wire[:n], r.logTail); err != nil {
			return false, n, err
		}
		r.logTail += int64(n)
	}
	r.lastLSN = rv.Header.LSN
	return true, n, nil
}

// RF3DeltaCluster coordinates a deterministic 3-replica cluster over sim.Clock,
// sim.Net, delta.VDR1 records, and VDSMerkleTree catch-up.
type RF3DeltaCluster struct {
	replicas [3]*DeltaReplica
	clock    *sim.Clock
	net      *sim.Net
	leader   uint16
	nextLSN  uint32
	leafSize int

	patchBuf []byte
	encBuf   []byte
	opsBuf   []VDSDeltaOp
	diffSC   VDSDiffScratch

	LeaderEncodedBytes  uint64
	FollowerWireBytes   uint64
	CatchupWireBytes    uint64
	CatchupRuns         uint64
	ReplayedDuplicates  uint64
	DeliveredDeltaCount uint64
	GapsObserved        uint64
}

// NewRF3DeltaCluster creates a deterministic 3-replica cluster with leafCount
// leaves of leafBytes each.
func NewRF3DeltaCluster(seed uint64, leafCount, leafBytes int, netCfg sim.NetFaultConfig) *RF3DeltaCluster {
	diskCap := max(leafCount*leafBytes*2, 1<<20)
	c := &RF3DeltaCluster{
		clock:    sim.NewClock(seed, 0),
		net:      sim.NewNet(seed^0x517cc1b7, 3, netCfg),
		leader:   0,
		nextLSN:  1,
		leafSize: leafBytes,
		patchBuf: make([]byte, 0, 256),
		encBuf:   make([]byte, 0, delta.HeaderSize+256+delta.TrailerSize),
		opsBuf:   make([]VDSDeltaOp, 0, leafCount),
	}
	for i := range 3 {
		c.replicas[i] = NewDeltaReplica(uint16(i), leafCount, leafBytes, diskCap)
	}
	return c
}

// Replica returns replica i (0, 1, or 2).
func (c *RF3DeltaCluster) Replica(i int) *DeltaReplica { return c.replicas[i] }

// Net returns the underlying deterministic simulated network.
func (c *RF3DeltaCluster) Net() *sim.Net { return c.net }

// FullSnapshotBytes returns the size of transferring every leaf in full.
func (c *RF3DeltaCluster) FullSnapshotBytes() uint64 {
	return uint64(len(c.replicas[c.leader].leaves) * c.leafSize)
}

// ProposePatch encodes ONE VDR1 record, applies it to the leader WAL, and
// replicates the exact same encoded bytes to both followers (zero re-encoding).
func (c *RF3DeltaCluster) ProposePatch(leafID, leafOff uint32, patch []byte) error {
	c.patchBuf = encodeDeltaPatchInto(c.patchBuf[:0], uint16(leafID^uint32(leafOff)), leafOff, patch)
	lsn := c.nextLSN
	c.nextLSN++
	var err error
	c.encBuf, err = delta.EncodeRecordInto(c.encBuf[:0], delta.Record{
		Header: delta.Header{
			LeafID:   leafID,
			LSN:      lsn,
			CommitTS: lsn,
			OpCount:  1,
			ColMask:  1,
		},
		Payload: c.patchBuf,
	})
	if err != nil {
		return err
	}
	encLen := uint64(len(c.encBuf))
	c.LeaderEncodedBytes += encLen

	if _, _, err := c.replicas[c.leader].ApplyDeltaInto(c.encBuf, true); err != nil {
		return err
	}
	nowNS := c.clock.NowNS()
	for f := uint16(0); f < 3; f++ {
		if f == c.leader {
			continue
		}
		if c.net.Send(c.leader, f, tagDeltaVDR1, c.encBuf, nowNS) {
			c.FollowerWireBytes += encLen
		}
	}
	return nil
}

// DeliverStep advances simulated time by advanceNS and delivers eligible packets.
func (c *RF3DeltaCluster) DeliverStep(advanceNS int64) int {
	if advanceNS > 0 {
		c.clock.Advance(time.Duration(advanceNS), nil)
	}
	return c.net.Step(c.clock.NowNS(), func(from, to uint16, tag uint32, payload []byte) {
		if tag != tagDeltaVDR1 || to >= 3 {
			return
		}
		applied, _, err := c.replicas[to].ApplyDeltaInto(payload, true)
		if errors.Is(err, ErrCatchupOutOfOrder) {
			c.GapsObserved++
			return
		}
		if err != nil {
			c.replicas[to].hasGap = true
			c.GapsObserved++
			return
		}
		if !applied {
			c.ReplayedDuplicates++
			return
		}
		c.DeliveredDeltaCount++
	})
}

// MerkleCatchup diffs leader against follower using VDSMerkleTree, transfers
// only mismatched leaves, and updates follower's Merkle tree and LSN.
func (c *RF3DeltaCluster) MerkleCatchup(followerID uint16) (VDSDiffStats, uint64, error) {
	if followerID >= 3 || followerID == c.leader {
		return VDSDiffStats{}, 0, errors.New("replication: invalid follower ID")
	}
	leader := c.replicas[c.leader]
	follower := c.replicas[followerID]
	var stats VDSDiffStats
	c.opsBuf, stats = leader.MerkleDiffInto(follower, c.opsBuf[:0], &c.diffSC)

	var wireBytes uint64
	wireBytes += uint64(stats.SummaryBytes)
	for _, op := range c.opsBuf {
		if op.Kind != VDSOpReplace {
			continue
		}
		lid := int(op.LeafIndex)
		src := leader.leaves[lid]
		if ComputeFingerprint(src) != op.Fingerprint {
			return stats, wireBytes, ErrCatchupCorrupt
		}
		copy(follower.leaves[lid], src)
		follower.tree.UpdateLeaf(lid, op.Fingerprint)
		wireBytes += catchupLeafHdrSize + uint64(len(src))
	}
	follower.lastLSN = leader.lastLSN
	follower.hasGap = false
	c.CatchupWireBytes += wireBytes
	c.CatchupRuns++
	return stats, wireBytes, nil
}

// RecoverFollowerFromDisk resets follower leaves to baseline, replays every
// valid CRC32C-checked VDR1 record from its simulated disk (stopping cleanly at
// any torn/corrupted tail), and truncates the invalid tail.
func (c *RF3DeltaCluster) RecoverFollowerFromDisk(id uint16, baseline [][]byte) (delta.ReplayResult, error) {
	if id >= 3 {
		return delta.ReplayResult{}, errors.New("replication: invalid replica ID")
	}
	r := c.replicas[id]
	for i := range r.leaves {
		copy(r.leaves[i], baseline[i])
	}
	r.tree.Build(r.leaves)
	r.lastLSN = 0
	r.hasGap = false

	res, err := delta.Replay(r.bio, 1, nil, func(rv delta.RecordView) error {
		lid := int(rv.Header.LeafID)
		if lid < 0 || lid >= len(r.leaves) {
			return ErrCatchupCorrupt
		}
		leafOff, patch, dErr := decodeDeltaPatch(rv.Payload)
		if dErr != nil {
			return dErr
		}
		end := uint64(leafOff) + uint64(len(patch))
		if end > uint64(len(r.leaves[lid])) {
			return ErrCatchupCorrupt
		}
		copy(r.leaves[lid][int(leafOff):int(end)], patch)
		r.tree.UpdateLeaf(lid, ComputeFingerprint(r.leaves[lid]))
		r.lastLSN = rv.Header.LSN
		return nil
	})
	if err != nil {
		return res, err
	}
	if err := delta.TruncateToValidTail(r.bio, res); err != nil {
		return res, err
	}
	r.logTail = res.LastValidOffset
	return res, nil
}

// VerifyConvergence checks that all 3 replicas hold identical SHA-256 digests
// and identical 128-bit Merkle roots.
func (c *RF3DeltaCluster) VerifyConvergence() error {
	baseDigest := c.replicas[0].Digest()
	baseRoot := c.replicas[0].MerkleRoot()
	for i := 1; i < 3; i++ {
		if c.replicas[i].Digest() != baseDigest || c.replicas[i].MerkleRoot() != baseRoot {
			return ErrCatchupDiverged
		}
	}
	return nil
}
