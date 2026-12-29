package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"math"

	"github.com/thesyncim/vibedb/internal/replication"
)

const (
	retainedPruneCursorFormat   = uint16(1)
	retainedPruneCursorHeader   = 476
	MaxRetainedPruneCursorBytes = retainedPruneCursorHeader +
		2*replication.MaxMutationKeyBytes + replication.MaxCommandBytes + sha256.Size
)

var (
	retainedPruneCursorMagic  = [8]byte{'V', 'D', 'B', 'S', 'P', 'R', 'N', 0}
	retainedPruneCursorDomain = []byte("vibedb/range-split/retained-prune-cursor\x00")
)

// RetainedPrunePhase identifies resumable retained-source cleanup progress.
type RetainedPrunePhase uint8

const (
	RetainedPruneScan RetainedPrunePhase = iota + 1
	RetainedPruneAwaitingApply
	RetainedPruneVerify
	RetainedPruneComplete
)

type RetainedPruneCursor struct {
	phase         RetainedPrunePhase
	retained      uint8
	relation      replication.RelationID
	relationCount uint16

	applied            uint64
	term               uint64
	ownershipEpoch     uint64
	routingVersion     uint64
	routeGeneration    uint64
	scannedRows        uint64
	scannedBytes       uint64
	deletedRows        uint64
	deletedKeyBytes    uint64
	pendingCount       uint64
	pendingKeyBytes    uint64
	pendingApplied     uint64
	remainingRows      uint64
	remainingBytes     uint64
	snapshotGeneration uint64

	plan           [sha256.Size]byte
	operation      [sha256.Size]byte
	placement      [sha256.Size]byte
	cutover        [sha256.Size]byte
	dataChain      [sha256.Size]byte
	base           [sha256.Size]byte
	entry          [sha256.Size]byte
	pending        [sha256.Size]byte
	pendingEntry   [sha256.Size]byte
	retainedDigest [sha256.Size]byte
	scanAfter      []byte
	resumeAfter    []byte
	pendingKeys    []byte
}

type RetainedPruneCursorWorkspace struct {
	hasher hash.Hash
	digest [sha256.Size]byte
}

func (c RetainedPruneCursor) Phase() RetainedPrunePhase      { return c.phase }
func (c RetainedPruneCursor) OperationID() [sha256.Size]byte { return c.operation }

func (c RetainedPruneCursor) SourceCut() ChildArtifactSourceCut {
	return ChildArtifactSourceCut{
		DataChainDigest: c.dataChain, BaseDigest: c.base, EntryDigest: c.entry,
		Applied: c.applied, Term: c.term, RouteGeneration: c.routeGeneration,
	}
}

func (c RetainedPruneCursor) SourceCoordinates() TailSourceCoordinates {
	return TailSourceCoordinates{
		OwnershipEpoch: c.ownershipEpoch, RoutingVersion: c.routingVersion,
		RouteGeneration: c.routeGeneration,
	}
}

func (c RetainedPruneCursor) Progress() (
	scannedRows, scannedBytes, deletedRows, deletedKeyBytes uint64,
) {
	return c.scannedRows, c.scannedBytes, c.deletedRows, c.deletedKeyBytes
}

func (c RetainedPruneCursor) RetainedProof() (
	rows, bytes, snapshotGeneration uint64,
	digest [sha256.Size]byte,
	ok bool,
) {
	if c.phase != RetainedPruneComplete {
		return 0, 0, 0, [sha256.Size]byte{}, false
	}
	return c.remainingRows, c.remainingBytes, c.snapshotGeneration,
		c.retainedDigest, true
}

func AppendRetainedPruneCursor(
	dst []byte,
	cursor *RetainedPruneCursor,
) ([]byte, error) {
	return AppendRetainedPruneCursorWithWorkspace(
		dst, cursor, &RetainedPruneCursorWorkspace{},
	)
}

func visitRetainedPruneCursor(c *frameCodec, cursor *RetainedPruneCursor) {
	c.at(16)
	phase := byte(cursor.phase)
	c.u8(&phase)
	if !c.encode {
		cursor.phase = RetainedPrunePhase(phase)
	}
	c.u8(&cursor.retained)
	rel := uint16(cursor.relation)
	c.u16(&rel)
	if !c.encode {
		cursor.relation = replication.RelationID(rel)
	}
	c.u16(&cursor.relationCount)
	c.zero(2)
	c.u64(&cursor.applied)
	c.u64(&cursor.term)
	c.u64(&cursor.ownershipEpoch)
	c.u64(&cursor.routingVersion)
	c.u64(&cursor.routeGeneration)
	c.u64(&cursor.scannedRows)
	c.u64(&cursor.scannedBytes)
	c.u64(&cursor.deletedRows)
	c.u64(&cursor.deletedKeyBytes)
	c.u64(&cursor.pendingCount)
	c.u64(&cursor.pendingKeyBytes)
	c.u64(&cursor.pendingApplied)
	c.u64(&cursor.remainingRows)
	c.u64(&cursor.remainingBytes)
	c.u64(&cursor.snapshotGeneration)
	c.digest(&cursor.plan)
	c.digest(&cursor.operation)
	c.digest(&cursor.placement)
	c.digest(&cursor.cutover)
	c.digest(&cursor.dataChain)
	c.digest(&cursor.base)
	c.digest(&cursor.entry)
	c.digest(&cursor.pending)
	c.digest(&cursor.pendingEntry)
	c.digest(&cursor.retainedDigest)
}

func AppendRetainedPruneCursorWithWorkspace(
	dst []byte,
	cursor *RetainedPruneCursor,
	workspace *RetainedPruneCursorWorkspace,
) ([]byte, error) {
	if workspace == nil || !cursor.valid() {
		return dst, ErrRetainedPrune
	}
	total := retainedPruneCursorHeader + len(cursor.scanAfter) +
		len(cursor.resumeAfter) + len(cursor.pendingKeys) + sha256.Size
	if total > MaxRetainedPruneCursorBytes {
		return dst, ErrRetainedPrune
	}
	dst, frame := allocFrame(dst, total)
	putFrameHeader(frame, retainedPruneCursorMagic, retainedPruneCursorFormat, retainedPruneCursorHeader, uint32(total))
	c := newEncoder(frame)
	visitRetainedPruneCursor(&c, cursor)
	binary.LittleEndian.PutUint32(frame[464:468], uint32(len(cursor.scanAfter)))
	binary.LittleEndian.PutUint32(frame[468:472], uint32(len(cursor.resumeAfter)))
	binary.LittleEndian.PutUint32(frame[472:476], uint32(len(cursor.pendingKeys)))
	at := retainedPruneCursorHeader
	at += copy(frame[at:], cursor.scanAfter)
	at += copy(frame[at:], cursor.resumeAfter)
	at += copy(frame[at:], cursor.pendingKeys)
	if at != total-sha256.Size {
		panic("rangesplit: retained prune cursor size diverged")
	}
	sealFrameDigest(&workspace.hasher, &workspace.digest, retainedPruneCursorDomain, frame[:at])
	copy(frame[at:], workspace.digest[:])
	return dst, nil
}

func OpenRetainedPruneCursor(raw []byte) (*RetainedPruneCursor, error) {
	if !validFrameHeader(raw, retainedPruneCursorMagic, retainedPruneCursorFormat, retainedPruneCursorHeader,
		retainedPruneCursorHeader+sha256.Size, MaxRetainedPruneCursorBytes) ||
		!allChildArtifactZero(raw[22:24]) {
		return nil, ErrRetainedPrune
	}
	scanSize := binary.LittleEndian.Uint32(raw[464:468])
	resumeSize := binary.LittleEndian.Uint32(raw[468:472])
	pendingSize := binary.LittleEndian.Uint32(raw[472:476])
	if scanSize > replication.MaxMutationKeyBytes || resumeSize > replication.MaxMutationKeyBytes ||
		pendingSize > replication.MaxCommandBytes {
		return nil, ErrRetainedPrune
	}
	scanBytes, resumeBytes, pendingBytes := int(scanSize), int(resumeSize), int(pendingSize)
	if retainedPruneCursorHeader+scanBytes+resumeBytes+pendingBytes+sha256.Size != len(raw) ||
		!verifyFrameDigestOneshot(retainedPruneCursorDomain, raw) {
		return nil, ErrRetainedPrune
	}
	cursor := &RetainedPruneCursor{}
	c := newDecoder(raw)
	visitRetainedPruneCursor(&c, cursor)
	at := retainedPruneCursorHeader
	cursor.scanAfter = bytes.Clone(raw[at : at+scanBytes])
	at += scanBytes
	cursor.resumeAfter = bytes.Clone(raw[at : at+resumeBytes])
	at += resumeBytes
	cursor.pendingKeys = bytes.Clone(raw[at : at+pendingBytes])
	if !cursor.valid() {
		return nil, ErrRetainedPrune
	}
	return cursor, nil
}

func (workspace *RetainedPruneCursorWorkspace) digestInto(frame []byte) {
	sealFrameDigest(&workspace.hasher, &workspace.digest, retainedPruneCursorDomain, frame)
}

func (cursor *RetainedPruneCursor) valid() bool {
	if cursor == nil || cursor.retained >= 3 || cursor.applied == 0 ||
		cursor.relation == 0 || cursor.relationCount == 0 ||
		cursor.relationCount > replication.MaxRelationsPerBundle || uint16(cursor.relation) > cursor.relationCount ||
		cursor.applied == math.MaxUint64 || cursor.term == 0 || cursor.term == math.MaxUint64 ||
		cursor.ownershipEpoch == 0 || cursor.routingVersion == 0 ||
		cursor.routeGeneration == 0 || cursor.plan == ([sha256.Size]byte{}) ||
		cursor.operation == ([sha256.Size]byte{}) ||
		cursor.placement == ([sha256.Size]byte{}) || cursor.cutover == ([sha256.Size]byte{}) ||
		cursor.dataChain == ([sha256.Size]byte{}) || cursor.base == ([sha256.Size]byte{}) ||
		cursor.entry == ([sha256.Size]byte{}) ||
		len(cursor.scanAfter) > replication.MaxMutationKeyBytes ||
		len(cursor.resumeAfter) > replication.MaxMutationKeyBytes ||
		len(cursor.pendingKeys) > replication.MaxCommandBytes {
		return false
	}
	if cursor.phase == RetainedPruneAwaitingApply {
		return cursor.pendingKeyBytes != 0 && cursor.pendingApplied != 0 &&
			cursor.pendingApplied <= cursor.applied && cursor.pending != ([sha256.Size]byte{}) &&
			cursor.pendingEntry != ([sha256.Size]byte{}) && len(cursor.resumeAfter) != 0 &&
			cursor.remainingRows == 0 && cursor.remainingBytes == 0 &&
			cursor.snapshotGeneration == 0 && cursor.retainedDigest == ([sha256.Size]byte{}) &&
			cursor.validPendingPruneKeys()
	}
	// A pending delete and its resume position belong exclusively to the
	// awaiting-apply phase, even when a scan spans several relations.
	if cursor.pendingCount != 0 || cursor.pendingKeyBytes != 0 ||
		cursor.pendingApplied != 0 || cursor.pending != ([sha256.Size]byte{}) ||
		cursor.pendingEntry != ([sha256.Size]byte{}) || len(cursor.resumeAfter) != 0 ||
		len(cursor.pendingKeys) != 0 {
		return false
	}
	switch cursor.phase {
	case RetainedPruneScan:
		return cursor.remainingRows == 0 && cursor.remainingBytes == 0 &&
			cursor.snapshotGeneration == 0 && cursor.retainedDigest == ([sha256.Size]byte{})
	case RetainedPruneVerify, RetainedPruneComplete:
		return (cursor.phase != RetainedPruneComplete || uint16(cursor.relation) == cursor.relationCount) &&
			cursor.snapshotGeneration != 0 && cursor.retainedDigest != ([sha256.Size]byte{})
	default:
		return false
	}
}

var errRetainedPruneScanStop = errors.New("rangesplit: retained prune scan stop")
