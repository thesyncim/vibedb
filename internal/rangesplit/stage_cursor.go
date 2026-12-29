package rangesplit

import (
	"crypto/sha256"
	"fmt"
	"hash"
	"math"

	"github.com/thesyncim/vibedb/autosplit"
)

const (
	childStageCursorFormat = uint16(1)
	childStageCursorBytes  = 480
	// ChildStageCursorEncodedBytes is the exact canonical persisted/wire size.
	ChildStageCursorEncodedBytes = childStageCursorBytes
)

var (
	childStageCursorMagic  = [8]byte{'V', 'D', 'B', 'S', 'P', 'S', 'T', 0}
	childStageCursorDomain = []byte("vibedb/range-split/child-stage-cursor\x00")
)

// ChildStagePhase identifies the durable progress represented by a cursor.
type ChildStagePhase uint8

const (
	// ChildStageArtifact means that a verified artifact prefix is durable.
	ChildStageArtifact ChildStagePhase = iota + 1
	// ChildStageTail means that the complete artifact is validated and the
	// cursor can advance through translated source entries.
	ChildStageTail
	// ChildStageSealed means that the terminal ownership-fence entry is durable.
	// No later tail entry is accepted.
	ChildStageSealed
)

// ChildStageCursor is a constant-size authenticated destination progress
// record. Its fields are private so progress can only come from verified stage
// work or strict decoding.
type ChildStageCursor struct {
	phase ChildStagePhase
	child uint8

	artifactChunks  uint64
	artifactRows    uint64
	artifactPayload uint64
	artifactOffset  uint64
	applied         uint64
	term            uint64
	routeGeneration uint64
	// These carry the incremental image accumulator through artifact and tail
	// phases. At seal imageDigest becomes the context-bound terminal proof.
	// Cursor durability is the accumulator's crash-consistency boundary.
	imageRows  uint64
	imageBytes uint64

	planDigest      [sha256.Size]byte
	placementDigest [sha256.Size]byte
	artifactDigest  [sha256.Size]byte
	headerDigest    [sha256.Size]byte
	lastChunkDigest [sha256.Size]byte
	dataChainDigest [sha256.Size]byte
	baseDigest      [sha256.Size]byte
	entryDigest     [sha256.Size]byte
	lastBatchDigest [sha256.Size]byte
	imageDigest     [sha256.Size]byte
	// pendingBatchDigest authenticates a verified preimage before any tail
	// writes. All other fields still describe the preceding completed entry.
	pendingBatchDigest [sha256.Size]byte
}

// ChildStageCursorWorkspace retains one SHA-256 state for allocation-free
// warmed cursor encoding. Reuse it serially.
type ChildStageCursorWorkspace struct {
	hasher hash.Hash
	digest [sha256.Size]byte
}

// Phase returns the durable destination phase.
func (c ChildStageCursor) Phase() ChildStagePhase { return c.phase }

// Child returns the split child ordinal.
func (c ChildStageCursor) Child() uint8 { return c.child }

// PlanDigest returns the exact split plan bound to this durable cursor.
func (c ChildStageCursor) PlanDigest() [sha256.Size]byte { return c.planDigest }

// PlacementDigest returns the exact compiled placement program bound to this
// durable cursor.
func (c ChildStageCursor) PlacementDigest() [sha256.Size]byte {
	return c.placementDigest
}

// SourceCut returns the exact translated source prefix.
func (c ChildStageCursor) SourceCut() ChildArtifactSourceCut {
	return ChildArtifactSourceCut{
		DataChainDigest: c.dataChainDigest, BaseDigest: c.baseDigest,
		EntryDigest: c.entryDigest, Applied: c.applied, Term: c.term,
		RouteGeneration: c.routeGeneration,
	}
}

// ArtifactDigest returns the complete expected child artifact identity.
func (c ChildStageCursor) ArtifactDigest() [sha256.Size]byte {
	return c.artifactDigest
}

// ArtifactProgress returns the verified durable artifact prefix. nextSequence
// is the first chunk that is not present in that prefix.
func (c ChildStageCursor) ArtifactProgress() (
	nextSequence, rows, payloadBytes, endOffset uint64,
	lastDigest [sha256.Size]byte,
) {
	return c.artifactChunks, c.artifactRows, c.artifactPayload,
		c.artifactOffset, c.lastChunkDigest
}

// LastBatchDigest returns the latest durable tail batch identity. It is zero
// before the first tail entry.
func (c ChildStageCursor) LastBatchDigest() [sha256.Size]byte {
	return c.lastBatchDigest
}

// CanApplyTailBatch permits only the next authenticated entry, including an
// exact pending receipt after a crash. It never permits a gap or another batch
// to replace a durable receipt. The caller must verify the batch itself first.
func (c ChildStageCursor) CanApplyTailBatch(batch TailBatch) bool {
	return batch.Digest != ([sha256.Size]byte{}) &&
		(c.pendingBatchDigest == ([sha256.Size]byte{}) || c.pendingBatchDigest == batch.Digest) &&
		c.child == batch.Child && c.planDigest == batch.PlanDigest &&
		c.placementDigest == batch.PlacementDigest && c.artifactDigest == batch.ChildBaseDigest &&
		c.SourceCut().BaseDigest == batch.SourceBaseDigest && cursorImmediatelyPrecedesBatch(c, batch)
}

// TailReplayFloor combines authenticated observations of the same staged
// artifact. One batch may be partially acknowledged across replicas; select
// its predecessor only to schedule replay. This is not apply or cutover
// authority: each receiver must verify the source batch against its own cursor.
func (c ChildStageCursor) TailReplayFloor(other ChildStageCursor) (ChildStageCursor, bool) {
	if c == other {
		return c, true
	}
	if c.phase < ChildStageTail || other.phase < ChildStageTail ||
		c.child != other.child || c.planDigest != other.planDigest ||
		c.placementDigest != other.placementDigest || c.artifactDigest != other.artifactDigest ||
		c.headerDigest != other.headerDigest || c.lastChunkDigest != other.lastChunkDigest ||
		c.artifactChunks != other.artifactChunks || c.artifactRows != other.artifactRows ||
		c.artifactPayload != other.artifactPayload || c.artifactOffset != other.artifactOffset ||
		c.baseDigest != other.baseDigest {
		return ChildStageCursor{}, false
	}
	if c.applied == other.applied {
		left, right := c, other
		left.pendingBatchDigest, right.pendingBatchDigest = [sha256.Size]byte{}, [sha256.Size]byte{}
		if left != right || (c.pendingBatchDigest != ([sha256.Size]byte{}) && other.pendingBatchDigest != ([sha256.Size]byte{})) {
			return ChildStageCursor{}, false
		}
		if c.pendingBatchDigest != ([sha256.Size]byte{}) {
			return c, true
		}
		return other, true
	}
	if c.applied > other.applied {
		c, other = other, c
	}
	if other.applied-c.applied != 1 || c.phase != ChildStageTail || c.term > other.term ||
		c.routeGeneration > other.routeGeneration || other.lastBatchDigest == ([sha256.Size]byte{}) ||
		(c.pendingBatchDigest != ([sha256.Size]byte{}) && c.pendingBatchDigest != other.lastBatchDigest) {
		return ChildStageCursor{}, false
	}
	return c, true
}

// ResumesTailBatch reports whether c is the exact durable preimage receipt for
// batch and before. It grants no authority to replay a different entry.
func (c ChildStageCursor) ResumesTailBatch(before ChildStageCursor, batch TailBatch) bool {
	if c.phase != ChildStageTail || before.pendingBatchDigest != ([sha256.Size]byte{}) ||
		c.pendingBatchDigest != batch.Digest || batch.Digest == ([sha256.Size]byte{}) {
		return false
	}
	c.pendingBatchDigest = [sha256.Size]byte{}
	return c == before && cursorImmediatelyPrecedesBatch(before, batch)
}

// ImageProof returns the exact order-independent final child image commitment
// recorded at seal.
func (c ChildStageCursor) ImageProof() (
	rows, bytes uint64,
	digest [sha256.Size]byte,
	ok bool,
) {
	if c.phase != ChildStageSealed {
		return 0, 0, [sha256.Size]byte{}, false
	}
	return c.imageRows, c.imageBytes, c.imageDigest, true
}

// AppendChildStageCursor appends one strict, constant-size cursor. On error,
// dst is unchanged.
func AppendChildStageCursor(dst []byte, cursor *ChildStageCursor) ([]byte, error) {
	return AppendChildStageCursorWithWorkspace(dst, cursor, &ChildStageCursorWorkspace{})
}

func visitChildStageCursor(c *frameCodec, cursor *ChildStageCursor) {
	c.at(16)
	phase := byte(cursor.phase)
	c.u8(&phase)
	if !c.encode {
		cursor.phase = ChildStagePhase(phase)
	}
	c.u8(&cursor.child)
	c.zero(6)
	c.u64(&cursor.artifactChunks)
	c.u64(&cursor.artifactRows)
	c.u64(&cursor.artifactPayload)
	c.u64(&cursor.artifactOffset)
	c.u64(&cursor.applied)
	c.u64(&cursor.term)
	c.u64(&cursor.routeGeneration)
	c.u64(&cursor.imageRows)
	c.u64(&cursor.imageBytes)
	c.digest(&cursor.planDigest)
	c.digest(&cursor.placementDigest)
	c.digest(&cursor.artifactDigest)
	c.digest(&cursor.headerDigest)
	c.digest(&cursor.lastChunkDigest)
	c.digest(&cursor.dataChainDigest)
	c.digest(&cursor.baseDigest)
	c.digest(&cursor.entryDigest)
	c.digest(&cursor.lastBatchDigest)
	c.digest(&cursor.imageDigest)
	c.digest(&cursor.pendingBatchDigest)
}

// AppendChildStageCursorWithWorkspace is AppendChildStageCursor with reusable
// hash state.
func AppendChildStageCursorWithWorkspace(
	dst []byte,
	cursor *ChildStageCursor,
	workspace *ChildStageCursorWorkspace,
) ([]byte, error) {
	if err := cursor.validate(); err != nil {
		return dst, err
	}
	if workspace == nil {
		return dst, fmt.Errorf("%w: nil cursor workspace", ErrChildStage)
	}
	dst, frame := allocFrame(dst, childStageCursorBytes)
	putFrameHeader(frame, childStageCursorMagic, childStageCursorFormat, childStageCursorBytes, childStageCursorBytes)
	c := newEncoder(frame)
	visitChildStageCursor(&c, cursor)
	sealFrameDigest(&workspace.hasher, &workspace.digest, childStageCursorDomain, frame[:448])
	copy(frame[448:480], workspace.digest[:])
	return dst, nil
}

// OpenChildStageCursor strictly decodes one complete cursor.
func OpenChildStageCursor(src []byte) (*ChildStageCursor, error) {
	var workspace ChildStageCursorWorkspace
	cursor, err := decodeChildStageCursor(src, &workspace)
	if err != nil {
		return nil, err
	}
	return &cursor, nil
}

func decodeChildStageCursor(
	src []byte,
	workspace *ChildStageCursorWorkspace,
) (ChildStageCursor, error) {
	if !validFrameHeader(src, childStageCursorMagic, childStageCursorFormat, childStageCursorBytes, childStageCursorBytes, childStageCursorBytes) ||
		!allChildArtifactZero(src[18:24]) {
		return ChildStageCursor{}, fmt.Errorf("%w: stage cursor header", ErrChildStage)
	}
	if workspace == nil {
		return ChildStageCursor{}, fmt.Errorf("%w: nil cursor workspace", ErrChildStage)
	}
	if !verifyFrameDigest(&workspace.hasher, &workspace.digest, childStageCursorDomain, src) {
		return ChildStageCursor{}, fmt.Errorf("%w: stage cursor digest", ErrChildStage)
	}
	var cursor ChildStageCursor
	c := newDecoder(src)
	visitChildStageCursor(&c, &cursor)
	if err := cursor.validate(); err != nil {
		return ChildStageCursor{}, err
	}
	return cursor, nil
}

func (cursor *ChildStageCursor) validate() error {
	if cursor == nil || cursor.child >= autosplit.MaxSplitChildren ||
		cursor.applied == 0 || cursor.applied == math.MaxUint64 ||
		cursor.term == 0 || cursor.term == math.MaxUint64 ||
		cursor.routeGeneration == 0 ||
		cursor.planDigest == ([sha256.Size]byte{}) ||
		cursor.placementDigest == ([sha256.Size]byte{}) ||
		cursor.artifactDigest == ([sha256.Size]byte{}) ||
		cursor.headerDigest == ([sha256.Size]byte{}) ||
		cursor.lastChunkDigest == ([sha256.Size]byte{}) ||
		cursor.dataChainDigest == ([sha256.Size]byte{}) ||
		cursor.baseDigest == ([sha256.Size]byte{}) ||
		cursor.entryDigest == ([sha256.Size]byte{}) ||
		cursor.phase != ChildStageTail && cursor.pendingBatchDigest != ([sha256.Size]byte{}) {
		return fmt.Errorf("%w: invalid stage cursor", ErrChildStage)
	}
	switch cursor.phase {
	case ChildStageArtifact:
		if cursor.artifactChunks == 0 || cursor.artifactRows == 0 ||
			cursor.artifactPayload == 0 || cursor.artifactOffset == 0 ||
			cursor.lastBatchDigest != ([sha256.Size]byte{}) ||
			cursor.imageRows != cursor.artifactRows || cursor.imageBytes == 0 ||
			cursor.imageDigest == ([sha256.Size]byte{}) {
			return fmt.Errorf("%w: artifact cursor", ErrChildStage)
		}
	case ChildStageTail, ChildStageSealed:
		if cursor.artifactOffset == 0 {
			return fmt.Errorf("%w: tail cursor", ErrChildStage)
		}
		if cursor.phase == ChildStageTail &&
			((cursor.imageRows == 0) != (cursor.imageBytes == 0) ||
				cursor.imageRows != 0 && cursor.imageDigest == ([sha256.Size]byte{})) {
			return fmt.Errorf("%w: tail image accumulator", ErrChildStage)
		}
		if cursor.phase == ChildStageSealed &&
			(cursor.lastBatchDigest == ([sha256.Size]byte{}) ||
				cursor.imageDigest == ([sha256.Size]byte{}) ||
				(cursor.imageRows == 0) != (cursor.imageBytes == 0)) {
			return fmt.Errorf("%w: sealed cursor", ErrChildStage)
		}
	default:
		return fmt.Errorf("%w: stage cursor phase", ErrChildStage)
	}
	return nil
}
