package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
	"hash"
	"io"
)

const (
	snapshotArtifactFormat             = uint16(1)
	snapshotArtifactChunkFlagLZ4       = uint8(1)
	snapshotArtifactHeaderFixedBytes   = 64
	snapshotArtifactChunkHeaderBytes   = 96
	snapshotArtifactRelationBytes      = 128
	snapshotArtifactRelationFixedBytes = 8
	snapshotArtifactFooterBytes        = 240
	snapshotArtifactChecksumBytes      = sha256.Size
	snapshotArtifactRowHeaderBytes     = 8

	// DefaultSnapshotArtifactChunkBytes bounds the ordinary retained transfer
	// buffer. A single larger row is emitted alone from borrowed row segments,
	// up to the fixed row bound.
	DefaultSnapshotArtifactChunkBytes = 4 << 20
	// MinSnapshotArtifactChunkBytes prevents pathological framing overhead.
	MinSnapshotArtifactChunkBytes = 4 << 10
	// MaxSnapshotArtifactChunkBytes is one maximum-sized raw row frame. The
	// verifier refuses larger declared payloads before allocating its buffer.
	MaxSnapshotArtifactChunkBytes = replication.MaxMutationKeyBytes +
		MaxTransitionCaptureRecordBytes + snapshotArtifactRowHeaderBytes
	// SnapshotArtifactFooterBytes is the fixed final certificate frame. Cursor
	// persistence intentionally stops immediately before this frame: the footer
	// authenticates completion but carries no mutable receive progress.
	SnapshotArtifactFooterBytes    = snapshotArtifactFooterBytes
	maxSnapshotArtifactHeaderBytes = snapshotArtifactHeaderFixedBytes +
		MaxStateEnvelopeBytes + replication.MaxTableBytes + snapshotArtifactChecksumBytes +
		sha256.Size + replication.MaxRelationsPerBundle*(snapshotArtifactRelationFixedBytes+replication.MaxIdentityBytes)
)

// MaxTransitionCaptureRecordBytes covers the split log and the all-relation
// schema log for the largest relation bundle. A changed row costs at most a
// 56-byte split transition header (the schema log's witness is 48 bytes) and a
// record envelope at most 296 bytes. Table-specific limits remain
// enforced by their durable target; this is the hostile snapshot-transfer
// ceiling.
const MaxTransitionCaptureRecordBytes = replication.MaxCommandBytes +
	replication.MaxRelationsPerBundle*MaxDistinctMutations*56 + 296

// This bound is embedded in historical artifact headers and cursor hashes.
// Expanding the supported capture ceiling must not rewrite those identities.
const legacySnapshotArtifactChunkBytes = replication.MaxMutationKeyBytes +
	replication.MaxCommandBytes + MaxDistinctMutations*56 + 248 + snapshotArtifactRowHeaderBytes

func validSnapshotArtifactChunkLimit(limit uint32) bool {
	return limit == legacySnapshotArtifactChunkBytes || limit == MaxSnapshotArtifactChunkBytes
}

const (
	// SnapshotArtifactSystem identifies raw hidden system rows.
	SnapshotArtifactSystem SnapshotArtifactTable = 1
	// SnapshotArtifactUser identifies raw user-table rows.
	SnapshotArtifactUser SnapshotArtifactTable = 2
	// SnapshotArtifactCapture identifies raw private transition-capture rows.
	SnapshotArtifactCapture SnapshotArtifactTable = 3
)

var (
	snapshotArtifactHeaderMagic   = [8]byte{'V', 'D', 'B', 'S', 'N', 'A', 'P', 0}
	snapshotArtifactChunkMagic    = [8]byte{'V', 'D', 'B', 'S', 'C', 'H', 'K', 0}
	snapshotArtifactRelationMagic = [8]byte{'V', 'D', 'B', 'S', 'R', 'E', 'L', 0}
	snapshotArtifactFooterMagic   = [8]byte{'V', 'D', 'B', 'S', 'E', 'N', 'D', 0}
	snapshotArtifactHeaderDomain  = []byte(
		"vibedb/replicated-state/snapshot-artifact-header\x00",
	)
	snapshotArtifactChunkDomain = []byte(
		"vibedb/replicated-state/snapshot-artifact-chunk\x00",
	)
	snapshotArtifactRelationDomain = []byte(
		"vibedb/replicated-state/snapshot-artifact-relation\x00",
	)
	snapshotArtifactFooterDomain = []byte(
		"vibedb/replicated-state/snapshot-artifact-footer\x00",
	)
	snapshotArtifactCaptureImageDomain = []byte(
		"vibedb/replicated-state/snapshot-artifact-capture-image\x00",
	)
)

// SnapshotArtifactTable identifies one table without putting its
// name in every row frame. Zero and unknown values are invalid.
type SnapshotArtifactTable uint8

// SnapshotArtifactOptions controls deterministic chunk packing and optional
// caller-owned workspace. Zero TargetChunkBytes selects the default. Rows are
// never split across logical chunks. When PayloadBuffer is non-nil, its
// capacity must cover the target and its contents are borrowed and overwritten
// for the call. A larger exceptional row is hashed and written directly from
// its borrowed key and value without entering this buffer.
type SnapshotArtifactOptions struct {
	TargetChunkBytes int
	PayloadBuffer    []byte
	// CompressLZ4 compresses each chunk's row payload with deterministic LZ4
	// block compression whenever it reduces wire size. Readers decompress
	// flagged chunks transparently.
	CompressLZ4 bool
	// CompressUCT1 encodes each chunk's (key, value) rows with the UCT1
	// MDL-racing columnar container whenever it is strictly smaller than raw
	// (and strictly smaller than LZ4 if both are enabled). Readers decode
	// legacy raw, LZ4, and UCT1 chunks transparently.
	CompressUCT1 bool
	// AsOf, when set, rewinds every user relation to the cut's timestamp
	// with its pinned before-images. The cut must cover the snapshot: same
	// binding and relation manifest, applied at or after it. System and
	// capture rows and the state envelope still describe the snapshot.
	AsOf *AsOfReadCut
}

// ValidateSnapshotArtifactOptions validates deterministic artifact framing
// bounds without opening a snapshot or writing output.
func ValidateSnapshotArtifactOptions(options SnapshotArtifactOptions) error {
	target, err := normalizeSnapshotArtifactOptions(options)
	if err != nil {
		return err
	}
	if options.PayloadBuffer != nil && cap(options.PayloadBuffer) < target {
		return fmt.Errorf(
			"%w: payload-buffer capacity %d below target %d",
			ErrSnapshotArtifactBound,
			cap(options.PayloadBuffer),
			target,
		)
	}
	return nil
}

// RequiredSnapshotArtifactPayloadCapacity validates one table's frozen
// key and document bounds and returns the fixed aggregate payload capacity.
// Exceptional rows above that target are streamed directly and cannot grow the
// aggregate. Zero targetChunkBytes selects the default artifact target.
func RequiredSnapshotArtifactPayloadCapacity(
	targetChunkBytes int,
	maxKeyBytes int,
	maxDocumentBytes int,
) (int, error) {
	return requiredSnapshotArtifactPayloadCapacity(targetChunkBytes, maxKeyBytes, maxDocumentBytes,
		replication.MaxMutationValueBytes)
}

// RequiredSnapshotArtifactSystemPayloadCapacity keeps opaque transaction and
// request-ledger rows on the same bounded streaming path without applying the
// narrower user-document ceiling to the hidden table.
func RequiredSnapshotArtifactSystemPayloadCapacity(
	targetChunkBytes, maxKeyBytes, maxDocumentBytes int,
) (int, error) {
	return requiredSnapshotArtifactPayloadCapacity(targetChunkBytes, maxKeyBytes, maxDocumentBytes,
		replication.MaxCommandBytes)
}

func requiredSnapshotArtifactPayloadCapacity(
	targetChunkBytes, maxKeyBytes, maxDocumentBytes, documentCeiling int,
) (int, error) {
	target, err := normalizeSnapshotArtifactOptions(SnapshotArtifactOptions{
		TargetChunkBytes: targetChunkBytes,
	})
	if err != nil {
		return 0, err
	}
	if maxKeyBytes <= 0 || maxKeyBytes > replication.MaxMutationKeyBytes ||
		maxDocumentBytes <= 0 || maxDocumentBytes > documentCeiling {
		return 0, fmt.Errorf(
			"%w: collection row bounds %d/%d",
			ErrSnapshotArtifactBound,
			maxKeyBytes,
			maxDocumentBytes,
		)
	}
	return target, nil
}

// SnapshotArtifactCheckpoint is emitted after one complete chunk has passed
// its hash-chain and row-frame checks. EndOffset is the exact byte position at
// the end of the chunk, suitable for a durable receiver checkpoint.
type SnapshotArtifactCheckpoint struct {
	Sequence     uint64
	Table        SnapshotArtifactTable
	Relation     replication.RelationID
	Rows         uint64
	PayloadBytes uint64
	EndOffset    uint64
	Digest       [sha256.Size]byte
}

// SnapshotArtifactCallbacks consume verified, borrowed rows and durable chunk
// boundaries. BeginChunk is called after the entire chunk passes its digest but
// before any row is exposed. Row bytes remain valid only until Row returns.
// Chunk is called after every row has been accepted and receives the next
// immutable resume cursor; it must return only after the corresponding row
// effects and cursor are durably ordered. PayloadBuffer is optional caller-owned
// workspace and is overwritten for the call. Borrowed key/value/payload bytes
// are read-only. Row and Rows are mutually exclusive. Capacity through
// MaxSnapshotArtifactChunkBytes prevents verifier growth for every valid
// artifact.
type SnapshotArtifactCallbacks struct {
	BeginChunk    func(checkpoint SnapshotArtifactCheckpoint) error
	Row           func(collection SnapshotArtifactTable, key, value []byte) error
	Rows          func(checkpoint SnapshotArtifactCheckpoint, rows SnapshotArtifactRows) error
	Chunk         func(checkpoint SnapshotArtifactCheckpoint, next *SnapshotArtifactCursor) error
	PayloadBuffer []byte
}

// SnapshotArtifactRows is one complete structurally verified chunk. Iterator
// borrows its payload only for the Rows callback that receives it.
type SnapshotArtifactRows struct {
	collection SnapshotArtifactTable
	relation   replication.RelationID
	payload    []byte
	rows       uint64
}

// Table returns the table shared by every row in the chunk.
func (r SnapshotArtifactRows) Table() SnapshotArtifactTable { return r.collection }

// Relation returns the dense relation ID for user chunks and zero for hidden
// system or transition-capture chunks.
func (r SnapshotArtifactRows) Relation() replication.RelationID { return r.relation }

// Len returns the exact row count in the chunk.
func (r SnapshotArtifactRows) Len() uint64 { return r.rows }

// Iterator returns a zero-allocation forward iterator over borrowed rows.
func (r SnapshotArtifactRows) Iterator() SnapshotArtifactRowIterator {
	return SnapshotArtifactRowIterator{payload: r.payload, remaining: r.rows}
}

// SnapshotArtifactRowIterator walks one already verified chunk. The zero value
// is empty. Returned key/value bytes are borrowed until the Rows callback ends.
type SnapshotArtifactRowIterator struct {
	payload   []byte
	cursor    int
	remaining uint64
}

// Next returns the next borrowed row. ok is false after the declared count.
func (i *SnapshotArtifactRowIterator) Next() (key, value []byte, ok bool) {
	if i == nil || i.remaining == 0 {
		return nil, nil, false
	}
	keyBytes := int(binary.LittleEndian.Uint32(i.payload[i.cursor : i.cursor+4]))
	valueBytes := int(binary.LittleEndian.Uint32(i.payload[i.cursor+4 : i.cursor+8]))
	i.cursor += snapshotArtifactRowHeaderBytes
	keyEnd := i.cursor + keyBytes
	valueEnd := keyEnd + valueBytes
	key, value = i.payload[i.cursor:keyEnd], i.payload[keyEnd:valueEnd]
	i.cursor = valueEnd
	i.remaining--
	return key, value, true
}

// SnapshotArtifactCursor is the exact verified prefix from which a receiver
// may request the next artifact range. Its representation is opaque so callers
// cannot accidentally advance past durable row effects. Use
// AppendSnapshotArtifactCursor and OpenSnapshotArtifactCursor for persistence.
type SnapshotArtifactCursor struct {
	manifest              SnapshotArtifactManifest
	expectedStateDocument []byte
	nextSequence          uint64
	encodedBytes          uint64
	previousDigest        [sha256.Size]byte
	previousKey           [replication.MaxMutationKeyBytes]byte
	previousKeyBytes      uint16
	currentTable          SnapshotArtifactTable
	nextRelation          replication.RelationID
	stateRowSeen          bool
	uncountedSystemRows   uint64
	captureImageDigest    [sha256.Size]byte
}

// Offset returns the exact byte offset at which the next range begins.
func (c *SnapshotArtifactCursor) Offset() uint64 {
	if c == nil {
		return 0
	}
	return c.encodedBytes
}

// NextSequence returns the next required chunk sequence.
func (c *SnapshotArtifactCursor) NextSequence() uint64 {
	if c == nil {
		return 0
	}
	return c.nextSequence
}

// PreviousDigest returns the hash-chain predecessor required by the next
// chunk. For a header-only cursor this is the header digest.
func (c *SnapshotArtifactCursor) PreviousDigest() [sha256.Size]byte {
	if c == nil {
		return [sha256.Size]byte{}
	}
	return c.previousDigest
}

// PrefixManifest returns a detached manifest for the verified prefix. Digest
// and EncodedBytes remain zero until the artifact footer is verified.
func (c *SnapshotArtifactCursor) PrefixManifest() SnapshotArtifactManifest {
	if c == nil {
		return SnapshotArtifactManifest{}
	}
	return cloneSnapshotArtifactManifest(c.manifest)
}

// SnapshotArtifactManifest certifies one coherent system/user/capture image. The
// table name is detached raw bytes; State is the canonical publication
// embedded in both the header and hidden system row.
type SnapshotArtifactManifest struct {
	State     State
	UserTable []byte
	// Bundle identifies one coherent fixed relation set. A zero chunk target is a
	// compact no-copy certificate; a nonzero target is one streamed bundle.
	Bundle                 bool
	RelationManifestDigest [sha256.Size]byte
	Relations              []SnapshotArtifactRelation
	// Seeded distinguishes a compact no-copy snapshot-base manifest from a
	// streamed artifact manifest. Seeded manifests carry no artifact geometry;
	// they bind the already durable user image directly.
	Seeded           bool
	TargetChunkBytes uint32
	Chunks           uint64
	SystemRows       uint64
	UserRows         uint64
	CaptureRows      uint64
	PayloadBytes     uint64
	EncodedBytes     uint64
	HeaderDigest     [sha256.Size]byte
	LastChunkDigest  [sha256.Size]byte
	// ImageDigest is the canonical validated user image computed while the
	// artifact's user rows are already being streamed.
	ImageDigest [sha256.Size]byte
	// CaptureImageDigest authenticates the exact opaque capture key/value image.
	CaptureImageDigest [sha256.Size]byte
	Digest             [sha256.Size]byte
}

// SnapshotArtifactRelation is one dense relation image committed by a compact
// bundle certificate. Table is detached cold metadata. Apply never
// resolves it; Relation addresses the already-opened handle.
type SnapshotArtifactRelation struct {
	Relation    replication.RelationID
	Kind        RelationKind
	Table       []byte
	Rows        uint64
	ImageDigest [sha256.Size]byte
}

// Clone returns an independently owned manifest suitable for retention across
// caller mutation, asynchronous transfer, or activation recovery.
func (m SnapshotArtifactManifest) Clone() SnapshotArtifactManifest {
	return cloneSnapshotArtifactManifest(m)
}

type snapshotSHA256Scratch struct {
	h         hash.Hash
	imageHash hash.Hash
	image     canonicalImageHasher
	writer    snapshotArtifactWriter
	sum       [sha256.Size]byte
	lenBuf    [8]byte
	stateBuf  [256]byte
	headerBuf [1024]byte
}

var snapshotSHA256Pool = memlife.NewPool(func() *snapshotSHA256Scratch {
	return &snapshotSHA256Scratch{h: sha256.New(), imageHash: sha256.New()}
}, func(s *snapshotSHA256Scratch) bool {
	s.image.validator = nil
	s.image.h = nil
	s.writer = snapshotArtifactWriter{rowFn: s.writer.rowFn}
	return true
})

func (s *snapshotSHA256Scratch) digest(domain, body []byte) [sha256.Size]byte {
	s.h.Reset()
	_, _ = s.h.Write(domain)
	_, _ = s.h.Write(body)
	s.h.Sum(s.sum[:0])
	return s.sum
}

func (s *snapshotSHA256Scratch) digestParts(domain, first, second []byte) [sha256.Size]byte {
	s.h.Reset()
	_, _ = s.h.Write(domain)
	_, _ = s.h.Write(first)
	_, _ = s.h.Write(second)
	s.h.Sum(s.sum[:0])
	return s.sum
}

func (s *snapshotSHA256Scratch) captureNext(previous [sha256.Size]byte, key, value []byte) [sha256.Size]byte {
	s.sum = previous
	s.h.Reset()
	_, _ = s.h.Write(snapshotArtifactCaptureImageDomain)
	_, _ = s.h.Write(s.sum[:])
	binary.LittleEndian.PutUint64(s.lenBuf[:], uint64(len(key)))
	_, _ = s.h.Write(s.lenBuf[:])
	_, _ = s.h.Write(key)
	binary.LittleEndian.PutUint64(s.lenBuf[:], uint64(len(value)))
	_, _ = s.h.Write(s.lenBuf[:])
	_, _ = s.h.Write(value)
	s.h.Sum(s.sum[:0])
	return s.sum
}

type snapshotLZ4Scratch struct {
	compressor lz4.Compressor
	compressed []byte
}

const snapshotMaxPooledBytes = 1 << 20

var snapshotLZ4Pool = memlife.NewPool(nil, func(s *snapshotLZ4Scratch) bool {
	s.compressed = memlife.ReuseBytes(s.compressed, snapshotMaxPooledBytes)
	return true
})

var snapshotDecompressPool = memlife.NewBytePool(0, snapshotMaxPooledBytes)

type snapshotArtifactWriter struct {
	w              io.Writer
	target         int
	payload        []byte
	lz4Scratch     *snapshotLZ4Scratch
	uct1Scratch    *SnapshotUCT1Scratch
	hashScratch    *snapshotSHA256Scratch
	collection     SnapshotArtifactTable
	relation       replication.RelationID
	relationKind   RelationKind
	locatorCount   uint8
	bundle         bool
	chunkRows      uint32
	chunks         uint64
	systemRows     uint64
	userRows       uint64
	captureRows    uint64
	payloadBytes   uint64
	encodedBytes   uint64
	previousDigest [sha256.Size]byte
	chunkHeader    [snapshotArtifactChunkHeaderBytes]byte
	rowHeader      [snapshotArtifactRowHeaderBytes]byte
	chunkDigest    [sha256.Size]byte
	relationRecord [snapshotArtifactRelationBytes]byte
	image          *canonicalImageHasher
	captureImage   [sha256.Size]byte
	rowFn          func(key, value []byte) error
}

func cloneSnapshotArtifactManifest(manifest SnapshotArtifactManifest) SnapshotArtifactManifest {
	manifest.State = cloneState(manifest.State)
	manifest.UserTable = bytes.Clone(manifest.UserTable)
	manifest.Relations = append([]SnapshotArtifactRelation(nil), manifest.Relations...)
	for i := range manifest.Relations {
		manifest.Relations[i].Table = bytes.Clone(manifest.Relations[i].Table)
	}
	return manifest
}

func snapshotArtifactMaxValueBytes(collection SnapshotArtifactTable) uint64 {
	if collection == SnapshotArtifactCapture {
		return MaxTransitionCaptureRecordBytes
	}
	if collection == SnapshotArtifactSystem {
		return max(uint64(replication.MaxMutationValueBytes),
			uint64(MaxTransactionRelationPayloadRecordBytes),
			uint64(requestledger.MaxCommandBytes))
	}
	return replication.MaxMutationValueBytes
}

func snapshotArtifactDigest(domain, body []byte) [sha256.Size]byte {
	s := snapshotSHA256Pool.Get()
	digest := s.digest(domain, body)
	snapshotSHA256Pool.Put(s)
	return digest
}

func snapshotArtifactDigestParts(domain, first, second []byte) [sha256.Size]byte {
	s := snapshotSHA256Pool.Get()
	digest := s.digestParts(domain, first, second)
	snapshotSHA256Pool.Put(s)
	return digest
}

func snapshotArtifactOpaqueImageDigest(snapshot *durable.Snapshot) ([sha256.Size]byte, error) {
	if snapshot == nil {
		return [sha256.Size]byte{}, ErrInconsistentSnapshot
	}
	s := snapshotSHA256Pool.Get()
	defer snapshotSHA256Pool.Put(s)
	digest := snapshotArtifactEmptyCaptureImageDigest()
	err := snapshot.RangeRaw(func(key, value []byte) error {
		digest = s.captureNext(digest, key, value)
		return nil
	})
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return digest, nil
}

// EmptyCaptureImageDigest returns the canonical domain-separated SHA-256
// digest for an empty transition-capture image (also used in streamed snapshot
// artifacts when no capture table is materialized).
func EmptyCaptureImageDigest() [sha256.Size]byte {
	return snapshotArtifactEmptyCaptureImageDigest()
}

func snapshotArtifactEmptyCaptureImageDigest() [sha256.Size]byte {
	return sha256.Sum256(snapshotArtifactCaptureImageDomain)
}

func snapshotArtifactCaptureImageNext(
	previous [sha256.Size]byte, key, value []byte,
) [sha256.Size]byte {
	s := snapshotSHA256Pool.Get()
	digest := s.captureNext(previous, key, value)
	snapshotSHA256Pool.Put(s)
	return digest
}

func writeSnapshotArtifactParts(w io.Writer, parts ...[]byte) error {
	for _, p := range parts {
		if err := writeSnapshotArtifactBytes(w, p); err != nil {
			return err
		}
	}
	return nil
}

func writeSnapshotArtifactBytes(w io.Writer, src []byte) error {
	for len(src) != 0 {
		n, err := w.Write(src)
		if n < 0 || n > len(src) {
			return io.ErrShortWrite
		}
		src = src[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func readSnapshotArtifactBytes(r io.Reader, dst []byte, field string) error {
	if _, err := io.ReadFull(r, dst); err != nil {
		return fmt.Errorf("%w: truncated %s: %w", ErrSnapshotArtifact, field, err)
	}
	return nil
}

// snapshotSystemRowsWithinState reports whether a verified system-row prefix
// of systemRows rows, uncounted of them of the kinds the state document does
// not count (route-gate and split-capture rows), is consistent with state:
// the counted rows seen never exceed the state's total. Counted and uncounted
// rows interleave in key order (route-gate rows sort between session rows
// and the ledger and pin rows), so no prefix is assumed complete; the footer
// requires the exact total.
func snapshotSystemRowsWithinState(state State, systemRows, uncounted uint64) bool {
	baseRows, ok := stateSystemRowCount(state)
	return ok && uncounted <= systemRows && systemRows-uncounted <= baseRows
}
