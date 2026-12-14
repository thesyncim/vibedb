package vgraph

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
)

// DefaultHashSeed is the default fixed seed used by Builder when no custom
// seed is configured.
const DefaultHashSeed uint64 = 0x9e3779b97f4a7c15

// Builder constructs and seals an immutable, 64 KB-aligned VGRAPH01 binary image.
type Builder struct {
	generation     uint64
	hashSeed       uint64
	normalizerHash [32]byte

	nodes      []NodeMeta
	keySeen    map[uint64]uint32
	outEdges   [][]CSREdge
	inDegrees  []uint64
	spans      []ProvenanceSpan
	hypers     [][]HyperTuple
	cold       [][]byte
	hasCold    bool
	docSpans   []uint32
	edgeCount  uint64
	hyperCount uint64

	// Per-EdgeType fixed-width opaque edge payload configuration and storage.
	// outPayloads is lazily allocated only when a payload-bearing edge is added.
	payloadWidths    [256]uint8
	hasPayloadWidths bool
	edgeTypeSeen     [256]bool
	outPayloads      [][][]byte
	payloadEdgeCount uint64
	payloadBlobLen   uint64

	sealed bool
}

// NewBuilder returns a new VGRAPH01 Builder for the given graph generation.
func NewBuilder(generation uint64) *Builder {
	return &Builder{
		generation: generation,
		hashSeed:   DefaultHashSeed,
		keySeen:    make(map[uint64]uint32),
	}
}

// SetHashSeed configures the fixed 64-bit hash seed persisted in FileHeader.
func (b *Builder) SetHashSeed(seed uint64) error {
	if b.sealed {
		return ErrAlreadySealed
	}
	b.hashSeed = seed
	return nil
}

// SetNormalizerHash records the 32-byte text/span normalizer fingerprint in FileHeader.
func (b *Builder) SetNormalizerHash(h [32]byte) error {
	if b.sealed {
		return ErrAlreadySealed
	}
	b.normalizerHash = h
	return nil
}

// SetEdgePayloadWidth configures the fixed opaque payload byte width [0, MaxEdgePayloadWidth]
// for edgeType. Width 0 disables payloads for edgeType (0 bytes stored).
// Changing the width after edges of edgeType have already been added fails
// closed with ErrInvalidPayloadWidth.
func (b *Builder) SetEdgePayloadWidth(edgeType uint8, width uint8) error {
	if b.sealed {
		return ErrAlreadySealed
	}
	if width > MaxEdgePayloadWidth {
		return fmt.Errorf("%w: edge type %d width %d > %d",
			ErrInvalidPayloadWidth, edgeType, width, MaxEdgePayloadWidth)
	}
	if b.payloadWidths[edgeType] == width {
		return nil
	}
	if b.edgeTypeSeen[edgeType] {
		return fmt.Errorf("%w: edge type %d already has edges with width %d",
			ErrInvalidPayloadWidth, edgeType, b.payloadWidths[edgeType])
	}
	b.payloadWidths[edgeType] = width
	hasAny := false
	for _, w := range b.payloadWidths {
		if w > 0 {
			hasAny = true
			break
		}
	}
	b.hasPayloadWidths = hasAny
	return nil
}

// AddNode appends a node and returns its assigned dense NodeID.
// An all-zero TreeLink is normalized to a standalone root leaf
// {Parent: InvalidNodeID, SubtreeEnd: id}.
func (b *Builder) AddNode(meta NodeMeta) (uint32, error) {
	if b.sealed {
		return InvalidNodeID, ErrAlreadySealed
	}
	if uint64(len(b.nodes)) >= uint64(InvalidNodeID) {
		return InvalidNodeID, fmt.Errorf("%w: node capacity exhausted", ErrInvalidNodeID)
	}
	id := uint32(len(b.nodes))
	if meta.KeyHash != 0 {
		if _, exists := b.keySeen[meta.KeyHash]; exists {
			return InvalidNodeID, fmt.Errorf("%w: 0x%x", ErrDuplicateKeyHash, meta.KeyHash)
		}
		b.keySeen[meta.KeyHash] = id
	}
	meta.ID = id
	if meta.Tree == (TreeLink{}) {
		meta.Tree = TreeLink{
			Parent:     InvalidNodeID,
			SubtreeEnd: id,
		}
	}
	b.nodes = append(b.nodes, meta)
	b.outEdges = append(b.outEdges, nil)
	b.inDegrees = append(b.inDegrees, 0)
	b.hypers = append(b.hypers, nil)
	b.cold = append(b.cold, nil)
	if b.outPayloads != nil {
		b.outPayloads = append(b.outPayloads, nil)
	}
	return id, nil
}

// SetColdRecord attaches an optional variable-length opaque payload to node id.
func (b *Builder) SetColdRecord(id uint32, payload []byte) error {
	if b.sealed {
		return ErrAlreadySealed
	}
	if uint64(id) >= uint64(len(b.nodes)) {
		return fmt.Errorf("%w: node=%d count=%d", ErrInvalidNodeID, id, len(b.nodes))
	}
	if len(payload) == 0 {
		b.cold[id] = nil
		return nil
	}
	cp := make([]byte, len(payload))
	copy(cp, payload)
	b.cold[id] = cp
	b.hasCold = true
	return nil
}

// AddEdge appends a directed edge from src to e.Target. At Seal time, incoming
// CSR adjacency is emitted in canonical order (source NodeID ascending, then
// outgoing edge index ascending) so Out and In CSRs are exact 1-to-1 mirrors.
// Fails closed with ErrInvalidPayloadWidth if e.Type has a non-zero configured
// payload width; use AddEdgeWithPayload for payload-bearing edge types.
func (b *Builder) AddEdge(src uint32, e CSREdge) error {
	return b.AddEdgeWithPayload(src, e, nil)
}

// AddEdgeWithPayload appends a directed edge from src to e.Target along with
// its fixed-width opaque payload. len(payload) must strictly match the width
// configured for e.Type via SetEdgePayloadWidth (0 by default); mismatches fail
// closed with ErrInvalidPayloadWidth.
func (b *Builder) AddEdgeWithPayload(src uint32, e CSREdge, payload []byte) error {
	if b.sealed {
		return ErrAlreadySealed
	}
	n := uint32(len(b.nodes))
	if src >= n || e.Target >= n {
		return fmt.Errorf("%w: src=%d target=%d nodes=%d", ErrInvalidNodeID, src, e.Target, n)
	}
	want := int(b.payloadWidths[e.Type])
	if len(payload) != want {
		return fmt.Errorf("%w: edge type %d payload length %d != configured width %d",
			ErrInvalidPayloadWidth, e.Type, len(payload), want)
	}
	if want > 0 {
		if b.payloadEdgeCount >= uint64(math.MaxUint32) {
			return ErrTooLarge
		}
		nextBlobLen, ok := addUint64(b.payloadBlobLen, uint64(want))
		if !ok {
			return ErrTooLarge
		}
		cp := make([]byte, want)
		copy(cp, payload)
		if b.outPayloads == nil {
			b.outPayloads = make([][][]byte, len(b.nodes))
		}
		if curLen, needLen := len(b.outPayloads[src]), len(b.outEdges[src]); curLen < needLen {
			padded := make([][]byte, needLen, needLen+1)
			copy(padded, b.outPayloads[src])
			b.outPayloads[src] = padded
		}
		b.outPayloads[src] = append(b.outPayloads[src], cp)
		b.payloadEdgeCount++
		b.payloadBlobLen = nextBlobLen
	} else if b.outPayloads != nil && b.outPayloads[src] != nil {
		b.outPayloads[src] = append(b.outPayloads[src], nil)
	}
	b.edgeTypeSeen[e.Type] = true
	b.outEdges[src] = append(b.outEdges[src], e)
	b.inDegrees[e.Target]++
	b.edgeCount++
	return nil
}

// AddSpan appends a provenance span (requiring StartByte <= EndByte) and
// returns its dense SpanID.
func (b *Builder) AddSpan(sp ProvenanceSpan) (uint32, error) {
	if b.sealed {
		return InvalidSpanID, ErrAlreadySealed
	}
	if sp.StartByte > sp.EndByte {
		return InvalidSpanID, fmt.Errorf("%w: span start %d > end %d", ErrCorrupt, sp.StartByte, sp.EndByte)
	}
	if uint64(len(b.spans)) >= uint64(InvalidSpanID) {
		return InvalidSpanID, fmt.Errorf("%w: span capacity exhausted", ErrInvalidSpanID)
	}
	id := uint32(len(b.spans))
	b.spans = append(b.spans, sp)
	return id, nil
}

// AddHyper records a 3-ary contextual relation indexed by h.Context.
func (b *Builder) AddHyper(h HyperTuple) error {
	if b.sealed {
		return ErrAlreadySealed
	}
	n := uint32(len(b.nodes))
	if h.Context >= n || h.Subject >= n || h.Object >= n {
		return fmt.Errorf("%w: hyper (%d,%d,%d) nodes=%d",
			ErrInvalidNodeID, h.Context, h.Subject, h.Object, n)
	}
	if b.hyperCount >= uint64(math.MaxUint32) {
		return fmt.Errorf("%w: hyper tuple capacity exhausted", ErrCorrupt)
	}
	b.hypers[h.Context] = append(b.hypers[h.Context], h)
	b.hyperCount++
	return nil
}

// SetDocSpans sets the optional dense document-ordinal table referenced by
// TreeLink.DocSpanStart and TreeLink.DocSpanCount.
func (b *Builder) SetDocSpans(docOrds []uint32) error {
	if b.sealed {
		return ErrAlreadySealed
	}
	if uint64(len(docOrds)) > uint64(math.MaxUint32) {
		return fmt.Errorf("%w: too many doc spans", ErrTooLarge)
	}
	if len(docOrds) == 0 {
		b.docSpans = nil
		return nil
	}
	cp := make([]uint32, len(docOrds))
	copy(cp, docOrds)
	b.docSpans = cp
	return nil
}

type treeStackEntry struct {
	id         uint32
	subtreeEnd uint32
}

// validateTreeDocSpan checks DocSpanStart / DocSpanCount bounds for one node.
func validateTreeDocSpan(id uint32, tr TreeLink, docSpanTotal uint64) error {
	if tr.DocSpanCount == 0 {
		return nil
	}
	if uint64(tr.DocSpanStart)+uint64(tr.DocSpanCount) > uint64(math.MaxUint32) {
		return fmt.Errorf("%w: node %d doc span [%d,+%d) overflows uint32",
			ErrInvalidTree, id, tr.DocSpanStart, tr.DocSpanCount)
	}
	if docSpanTotal > 0 {
		if uint64(tr.DocSpanStart)+uint64(tr.DocSpanCount) > docSpanTotal {
			return fmt.Errorf("%w: node %d doc span [%d,+%d) exceeds doc span table %d",
				ErrInvalidTree, id, tr.DocSpanStart, tr.DocSpanCount, docSpanTotal)
		}
	} else if tr.DocSpanCount > MaxImplicitDocSpanCount {
		return fmt.Errorf("%w: node %d implicit doc span count %d exceeds limit %d",
			ErrInvalidTree, id, tr.DocSpanCount, MaxImplicitDocSpanCount)
	}
	return nil
}

// validatePreOrderRange performs strict O(n) stack validation of pre-order
// forest invariants over dense node ordinals [startID, endID).
//
// For every i in [startID, endID):
//   - i <= tr.SubtreeEnd < endID
//   - Pop stack while top.subtreeEnd < i
//   - If stack is empty: tr.Parent MUST equal InvalidNodeID (root)
//   - If stack is non-empty: tr.Parent MUST equal stack[top].id and
//     tr.SubtreeEnd <= stack[top].subtreeEnd
//   - DocSpanStart / DocSpanCount satisfy bounds checks
func validatePreOrderRange(startID, endID uint32, treeAt func(uint32) TreeLink, docSpanTotal uint64) error {
	var stack []treeStackEntry
	for i := startID; i < endID; i++ {
		tr := treeAt(i)
		if tr.SubtreeEnd < i || tr.SubtreeEnd >= endID {
			return fmt.Errorf("%w: node %d subtree_end %d out of [%d, %d)",
				ErrInvalidTree, i, tr.SubtreeEnd, i, endID)
		}
		for len(stack) > 0 && stack[len(stack)-1].subtreeEnd < i {
			stack = stack[:len(stack)-1]
		}
		if len(stack) == 0 {
			if tr.Parent != InvalidNodeID {
				return fmt.Errorf("%w: root node %d has parent %d, want InvalidNodeID",
					ErrInvalidTree, i, tr.Parent)
			}
		} else {
			top := stack[len(stack)-1]
			if tr.Parent != top.id {
				return fmt.Errorf("%w: node %d has parent %d, want enclosing ancestor %d",
					ErrInvalidTree, i, tr.Parent, top.id)
			}
			if tr.SubtreeEnd > top.subtreeEnd {
				return fmt.Errorf("%w: node %d subtree_end %d exceeds parent %d subtree_end %d",
					ErrInvalidTree, i, tr.SubtreeEnd, top.id, top.subtreeEnd)
			}
		}
		if err := validateTreeDocSpan(i, tr, docSpanTotal); err != nil {
			return err
		}
		stack = append(stack, treeStackEntry{id: i, subtreeEnd: tr.SubtreeEnd})
	}
	return nil
}

// ValidateTreeLinks applies the TreeLink rules Builder enforces at seal time to
// nodeCount nodes whose links treeAt returns: a strict pre-order forest (each
// Parent is the nearest enclosing ancestor or InvalidNodeID for a root, and
// each SubtreeEnd nests within its parent's) plus DocSpanStart/DocSpanCount
// bounds against a document-ordinal table of docSpanTotal entries (0 means no
// table, so spans are implicit ordinals capped at MaxImplicitDocSpanCount).
// Errors wrap ErrInvalidTree. Runs in O(nodeCount) time.
func ValidateTreeLinks(nodeCount uint32, treeAt func(uint32) TreeLink, docSpanTotal uint64) error {
	return validatePreOrderRange(0, nodeCount, treeAt, docSpanTotal)
}

// MaxKeyedNodes is the largest number of nodes with a non-zero KeyHash that one
// sealed image can index; sealing more fails with ErrTooLarge.
const MaxKeyedNodes = 1 << 29

func (b *Builder) validate() error {
	n := uint32(len(b.nodes))
	docSpanTotal := uint64(len(b.docSpans))
	if err := validatePreOrderRange(0, n, func(i uint32) TreeLink {
		return b.nodes[i].Tree
	}, docSpanTotal); err != nil {
		return err
	}

	nSpans := uint32(len(b.spans))
	for i, sp := range b.spans {
		if sp.StartByte > sp.EndByte {
			return fmt.Errorf("%w: span %d start %d > end %d", ErrCorrupt, i, sp.StartByte, sp.EndByte)
		}
	}
	for src, edges := range b.outEdges {
		for _, e := range edges {
			if e.Span != InvalidSpanID && e.Span >= nSpans {
				return fmt.Errorf("%w: edge from %d references span %d (spans=%d)",
					ErrInvalidSpanID, src, e.Span, nSpans)
			}
		}
	}
	for ctx, tuples := range b.hypers {
		for _, h := range tuples {
			if h.Span != InvalidSpanID && h.Span >= nSpans {
				return fmt.Errorf("%w: hyper tuple context %d references span %d (spans=%d)",
					ErrInvalidSpanID, ctx, h.Span, nSpans)
			}
		}
	}
	return nil
}

func computeHashCap(numKeys int) (uint32, error) {
	if numKeys <= 0 {
		return 0, nil
	}
	need := uint64(numKeys) * 2
	if need < 16 {
		need = 16
	}
	shift := bits.Len64(need - 1)
	if shift >= 31 {
		return 0, ErrTooLarge
	}
	return uint32(1) << shift, nil
}

// SealBytes validates the graph and serializes a deterministic, 64 KB-aligned
// VGRAPH01 image into a newly allocated byte slice.
func (b *Builder) SealBytes() ([]byte, error) {
	data, err := b.buildImage()
	if err != nil {
		return nil, err
	}
	b.sealed = true
	return data, nil
}

func (b *Builder) buildImage() ([]byte, error) {
	if b.sealed {
		return nil, ErrAlreadySealed
	}
	if err := b.validate(); err != nil {
		return nil, err
	}

	nodeCount := uint64(len(b.nodes))
	spanCount := uint64(len(b.spans))
	hyperCount := b.hyperCount
	docSpanCount := uint64(len(b.docSpans))

	nonZeroKeys := len(b.keySeen)
	hashCap, err := computeHashCap(nonZeroKeys)
	if err != nil {
		return nil, err
	}

	var coldBlobLen uint64
	if b.hasCold {
		for _, c := range b.cold {
			coldBlobLen += uint64(len(c))
		}
	}
	hasColdData := coldBlobLen > 0

	// Compute section byte lengths.
	var secLens [SectionCount]uint64
	secLens[SecHashTable] = uint64(hashCap) * 16
	secLens[SecKinds] = nodeCount * 2
	secLens[SecScopeMasks] = nodeCount * 4
	secLens[SecFromDays] = nodeCount * 4
	secLens[SecToDays] = nodeCount * 4
	secLens[SecFlags] = nodeCount * 4
	secLens[SecKeyHashes] = nodeCount * 8
	secLens[SecTreeLinks] = nodeCount * 16

	if nodeCount > 0 {
		secLens[SecOutOffsets] = (nodeCount + 1) * 8
		secLens[SecInOffsets] = (nodeCount + 1) * 8
	}
	secLens[SecOutEdges] = b.edgeCount * 16
	secLens[SecInEdges] = b.edgeCount * 16
	secLens[SecSpans] = spanCount * 16
	if hyperCount > 0 {
		secLens[SecHyperOffsets] = (nodeCount + 1) * 8
		secLens[SecHyperTuples] = hyperCount * 24
	}
	secLens[SecDocSpans] = docSpanCount * 4
	if hasColdData {
		secLens[SecColdOffsets] = (nodeCount + 1) * 8
		secLens[SecColdBlob] = coldBlobLen
	}

	// Compute FormatVersion2 payload section lengths when any EdgeType has width > 0.
	var payloadSecLens [PayloadSectionCount]uint64
	var payHdr PayloadHeader
	if b.hasPayloadWidths {
		if err := checkPayloadLayoutLimits(b.edgeCount, b.payloadEdgeCount, b.payloadBlobLen, uint64(math.MaxInt)); err != nil {
			return nil, err
		}
		payHdr.PayloadEdgeCount = b.payloadEdgeCount
		payHdr.Widths = b.payloadWidths
		if b.payloadEdgeCount > 0 {
			rb := rankBlockCount(b.edgeCount)
			payloadSecLens[PayloadSecOutRank] = rb * 16
			payloadSecLens[PayloadSecInRank] = rb * 16
			payloadSecLens[PayloadSecOffsets] = (b.payloadEdgeCount + 1) * 8
			payloadSecLens[PayloadSecInMap] = b.payloadEdgeCount * 4
			payloadSecLens[PayloadSecBlob] = b.payloadBlobLen
		}
	}

	var hdr FileHeader
	copy(hdr.Magic[:], Magic)
	if b.hasPayloadWidths {
		hdr.Version = FormatVersion2
		hdr.HeaderFlags = HeaderFlagEdgePayloads
	} else {
		hdr.Version = FormatVersion
	}
	hdr.Generation = b.generation
	hdr.HashSeed = b.hashSeed
	hdr.OutEdgeCount = b.edgeCount
	hdr.InEdgeCount = b.edgeCount
	hdr.NodeCount = uint32(nodeCount)
	hdr.SpanCount = uint32(spanCount)
	hdr.HyperCount = uint32(hyperCount)
	hdr.HashCap = hashCap
	hdr.DocSpanCount = uint32(docSpanCount)
	hdr.NormalizerHash = b.normalizerHash

	// Lay out Random region [SecHashTable..SecTreeLinks] contiguously from FileAlign.
	cursor := FileAlign
	randomStart := cursor
	randomHasData := false
	for i := SecHashTable; i <= SecTreeLinks; i++ {
		if secLens[i] == 0 {
			continue
		}
		randomHasData = true
		var ok bool
		if cursor, ok = alignUpChecked(cursor, ArrayAlign); !ok {
			return nil, ErrTooLarge
		}
		hdr.Sections[i].Offset = cursor
		hdr.Sections[i].Length = secLens[i]
		if cursor, ok = addUint64(cursor, secLens[i]); !ok {
			return nil, ErrTooLarge
		}
	}
	if randomHasData {
		var ok bool
		if cursor, ok = alignUpChecked(cursor, FileAlign); !ok {
			return nil, ErrTooLarge
		}
		hdr.RandomRegionOff = randomStart
		hdr.RandomRegionLen = cursor - randomStart
	}

	// Lay out Sequential/CSR region [SecOutOffsets..SecColdBlob] plus optional
	// FormatVersion2 payload sections [PayloadSecOutRank..PayloadSecBlob].
	seqStart := cursor
	seqHasData := false
	for i := SecOutOffsets; i <= SecColdBlob; i++ {
		if secLens[i] == 0 {
			continue
		}
		seqHasData = true
		var ok bool
		if cursor, ok = alignUpChecked(cursor, ArrayAlign); !ok {
			return nil, ErrTooLarge
		}
		hdr.Sections[i].Offset = cursor
		hdr.Sections[i].Length = secLens[i]
		if cursor, ok = addUint64(cursor, secLens[i]); !ok {
			return nil, ErrTooLarge
		}
	}
	if b.hasPayloadWidths && b.payloadEdgeCount > 0 {
		for i := range PayloadSectionCount {
			if payloadSecLens[i] == 0 {
				continue
			}
			seqHasData = true
			var ok bool
			if cursor, ok = alignUpChecked(cursor, ArrayAlign); !ok {
				return nil, ErrTooLarge
			}
			payHdr.Sections[i].Offset = cursor
			payHdr.Sections[i].Length = payloadSecLens[i]
			if cursor, ok = addUint64(cursor, payloadSecLens[i]); !ok {
				return nil, ErrTooLarge
			}
		}
	}
	if seqHasData {
		var ok bool
		if cursor, ok = alignUpChecked(cursor, FileAlign); !ok {
			return nil, ErrTooLarge
		}
		hdr.SeqRegionOff = seqStart
		hdr.SeqRegionLen = cursor - seqStart
	}

	hdr.FileSize = cursor
	if hdr.FileSize > uint64(math.MaxInt) {
		return nil, ErrTooLarge
	}

	buf := make([]byte, int(hdr.FileSize))

	// Populate HashTable deterministically in ascending NodeID order.
	if hashCap > 0 {
		slots := make([]HashSlot, hashCap)
		mask := uint64(hashCap - 1)
		for id := uint32(0); id < uint32(nodeCount); id++ {
			kh := b.nodes[id].KeyHash
			if kh == 0 {
				continue
			}
			idx := hashSlotStart(b.hashSeed, kh, mask)
			for slots[idx].KeyHash != 0 {
				idx = (idx + 1) & mask
			}
			slots[idx] = HashSlot{KeyHash: kh, NodeID: id}
		}
		dst := buf[hdr.Sections[SecHashTable].Offset : hdr.Sections[SecHashTable].Offset+hdr.Sections[SecHashTable].Length]
		for i, sl := range slots {
			off := i * 16
			binary.LittleEndian.PutUint64(dst[off:off+8], sl.KeyHash)
			binary.LittleEndian.PutUint32(dst[off+8:off+12], sl.NodeID)
			binary.LittleEndian.PutUint32(dst[off+12:off+16], 0)
		}
	}

	// Populate Hot SoA node tables + TreeLinks.
	if nodeCount > 0 {
		kindsDst := buf[hdr.Sections[SecKinds].Offset:]
		scopeDst := buf[hdr.Sections[SecScopeMasks].Offset:]
		fromDst := buf[hdr.Sections[SecFromDays].Offset:]
		toDst := buf[hdr.Sections[SecToDays].Offset:]
		flagsDst := buf[hdr.Sections[SecFlags].Offset:]
		keyDst := buf[hdr.Sections[SecKeyHashes].Offset:]
		treeDst := buf[hdr.Sections[SecTreeLinks].Offset:]

		for i, nd := range b.nodes {
			binary.LittleEndian.PutUint16(kindsDst[i*2:i*2+2], nd.Kind)
			binary.LittleEndian.PutUint32(scopeDst[i*4:i*4+4], nd.ScopeMask)
			binary.LittleEndian.PutUint32(fromDst[i*4:i*4+4], uint32(nd.FromDay))
			binary.LittleEndian.PutUint32(toDst[i*4:i*4+4], uint32(nd.ToDay))
			binary.LittleEndian.PutUint32(flagsDst[i*4:i*4+4], nd.Flags)
			binary.LittleEndian.PutUint64(keyDst[i*8:i*8+8], nd.KeyHash)

			to := i * 16
			binary.LittleEndian.PutUint32(treeDst[to:to+4], nd.Tree.Parent)
			binary.LittleEndian.PutUint32(treeDst[to+4:to+8], nd.Tree.SubtreeEnd)
			binary.LittleEndian.PutUint32(treeDst[to+8:to+12], nd.Tree.DocSpanStart)
			binary.LittleEndian.PutUint32(treeDst[to+12:to+16], nd.Tree.DocSpanCount)
		}
	}

	// Populate Out CSR and canonical mirror In CSR (source ascending, then
	// outgoing edge index ascending).
	if nodeCount > 0 {
		outOffDst := buf[hdr.Sections[SecOutOffsets].Offset:]
		inOffDst := buf[hdr.Sections[SecInOffsets].Offset:]

		inCursor := make([]uint64, nodeCount)
		var inPos uint64
		for i := range b.nodes {
			inCursor[i] = inPos
			binary.LittleEndian.PutUint64(inOffDst[i*8:i*8+8], inPos)
			inPos += b.inDegrees[i]
		}
		binary.LittleEndian.PutUint64(inOffDst[nodeCount*8:nodeCount*8+8], inPos)

		var outEdgeDst, inEdgeDst []byte
		if b.edgeCount > 0 {
			outEdgeDst = buf[hdr.Sections[SecOutEdges].Offset:]
			inEdgeDst = buf[hdr.Sections[SecInEdges].Offset:]
		}

		type inPayloadRef struct {
			inPos  uint64
			outOrd uint32
		}
		emitPayloads := b.hasPayloadWidths && b.payloadEdgeCount > 0
		var (
			outRank    []PayloadRankBlock
			inRank     []PayloadRankBlock
			inRefs     []inPayloadRef
			payOffDst  []byte
			payMapDst  []byte
			payBlobDst []byte
			outPayOrd  uint64
			payBlobPos uint64
		)
		if emitPayloads {
			rb := int(rankBlockCount(b.edgeCount))
			outRank = make([]PayloadRankBlock, rb)
			inRank = make([]PayloadRankBlock, rb)
			inRefs = make([]inPayloadRef, 0, int(b.payloadEdgeCount))
			payOffDst = buf[payHdr.Sections[PayloadSecOffsets].Offset:]
			payMapDst = buf[payHdr.Sections[PayloadSecInMap].Offset:]
			payBlobDst = buf[payHdr.Sections[PayloadSecBlob].Offset:]
		}

		var outPos uint64
		for src := uint32(0); src < uint32(nodeCount); src++ {
			binary.LittleEndian.PutUint64(outOffDst[uint64(src)*8:uint64(src)*8+8], outPos)
			for edgeIdx, e := range b.outEdges[src] {
				encodeCSREdge(outEdgeDst[outPos*16:outPos*16+16], e)

				rev := e
				rev.Target = src
				c := inCursor[e.Target]
				encodeCSREdge(inEdgeDst[c*16:c*16+16], rev)
				inCursor[e.Target] = c + 1

				if emitPayloads {
					if w := b.payloadWidths[e.Type]; w > 0 {
						outRank[outPos>>6].Mask |= uint64(1) << (outPos & 63)
						inRank[c>>6].Mask |= uint64(1) << (c & 63)
						binary.LittleEndian.PutUint64(payOffDst[outPayOrd*8:outPayOrd*8+8], payBlobPos)
						p := b.outPayloads[src][edgeIdx]
						copy(payBlobDst[payBlobPos:payBlobPos+uint64(w)], p)
						payBlobPos += uint64(w)
						inRefs = append(inRefs, inPayloadRef{inPos: c, outOrd: uint32(outPayOrd)})
						outPayOrd++
					}
				}
				outPos++
			}
		}
		binary.LittleEndian.PutUint64(outOffDst[nodeCount*8:nodeCount*8+8], outPos)

		if emitPayloads {
			binary.LittleEndian.PutUint64(payOffDst[outPayOrd*8:outPayOrd*8+8], payBlobPos)

			var outPrefix, inPrefix uint64
			outRankDst := buf[payHdr.Sections[PayloadSecOutRank].Offset:]
			inRankDst := buf[payHdr.Sections[PayloadSecInRank].Offset:]
			for i := range outRank {
				outRank[i].Base = outPrefix
				outPrefix += uint64(bits.OnesCount64(outRank[i].Mask))
				o := i * 16
				binary.LittleEndian.PutUint64(outRankDst[o:o+8], outRank[i].Mask)
				binary.LittleEndian.PutUint64(outRankDst[o+8:o+16], outRank[i].Base)

				inRank[i].Base = inPrefix
				inPrefix += uint64(bits.OnesCount64(inRank[i].Mask))
				binary.LittleEndian.PutUint64(inRankDst[o:o+8], inRank[i].Mask)
				binary.LittleEndian.PutUint64(inRankDst[o+8:o+16], inRank[i].Base)
			}
			for _, ref := range inRefs {
				blk := inRank[ref.inPos>>6]
				inOrd := blk.Base + uint64(bits.OnesCount64(blk.Mask&((uint64(1)<<(ref.inPos&63))-1)))
				binary.LittleEndian.PutUint32(payMapDst[inOrd*4:inOrd*4+4], ref.outOrd)
			}
		}
	}

	// Populate ProvenanceSpans.
	if spanCount > 0 {
		spDst := buf[hdr.Sections[SecSpans].Offset:]
		for i, sp := range b.spans {
			off := i * 16
			binary.LittleEndian.PutUint32(spDst[off:off+4], sp.DocOrd)
			binary.LittleEndian.PutUint32(spDst[off+4:off+8], sp.StartByte)
			binary.LittleEndian.PutUint32(spDst[off+8:off+12], sp.EndByte)
			binary.LittleEndian.PutUint32(spDst[off+12:off+16], sp.Flags)
		}
	}

	// Populate HyperTuples Context CSR.
	if hyperCount > 0 {
		offDst := buf[hdr.Sections[SecHyperOffsets].Offset:]
		hDst := buf[hdr.Sections[SecHyperTuples].Offset:]
		var pos uint64
		for i := range b.nodes {
			binary.LittleEndian.PutUint64(offDst[i*8:i*8+8], pos)
			for _, h := range b.hypers[i] {
				off := pos * 24
				binary.LittleEndian.PutUint32(hDst[off:off+4], h.Context)
				binary.LittleEndian.PutUint32(hDst[off+4:off+8], h.Subject)
				binary.LittleEndian.PutUint32(hDst[off+8:off+12], h.Object)
				binary.LittleEndian.PutUint32(hDst[off+12:off+16], h.Span)
				binary.LittleEndian.PutUint32(hDst[off+16:off+20], uint32(h.FromDay))
				hDst[off+20] = h.Type
				hDst[off+21] = h.Role
				binary.LittleEndian.PutUint16(hDst[off+22:off+24], h.Flags)
				pos++
			}
		}
		binary.LittleEndian.PutUint64(offDst[nodeCount*8:nodeCount*8+8], pos)
	}

	// Populate DocSpans.
	if docSpanCount > 0 {
		dDst := buf[hdr.Sections[SecDocSpans].Offset:]
		for i, ord := range b.docSpans {
			binary.LittleEndian.PutUint32(dDst[i*4:i*4+4], ord)
		}
	}

	// Populate Cold records.
	if hasColdData {
		offDst := buf[hdr.Sections[SecColdOffsets].Offset:]
		blobDst := buf[hdr.Sections[SecColdBlob].Offset:]
		var pos uint64
		for i := range b.nodes {
			binary.LittleEndian.PutUint64(offDst[i*8:i*8+8], pos)
			c := b.cold[i]
			if len(c) > 0 {
				copy(blobDst[pos:pos+uint64(len(c))], c)
				pos += uint64(len(c))
			}
		}
		binary.LittleEndian.PutUint64(offDst[nodeCount*8:nodeCount*8+8], pos)
	}

	// Compute per-section CRC32C and XXH64 checksums.
	for i := range SectionCount {
		s := &hdr.Sections[i]
		if s.Length == 0 {
			continue
		}
		secBytes := buf[s.Offset : s.Offset+s.Length]
		s.CRC32C, s.XXH64 = sectionChecksums(secBytes)
	}

	// Finalize FormatVersion2 PayloadHeader checksums and serialize at HeaderSize
	// BEFORE computing BaseContentSHA256 so the full-file digest covers it.
	if b.hasPayloadWidths {
		for i := range PayloadSectionCount {
			s := &payHdr.Sections[i]
			if s.Length == 0 {
				continue
			}
			secBytes := buf[s.Offset : s.Offset+s.Length]
			s.CRC32C, s.XXH64 = sectionChecksums(secBytes)
		}
		payBuf := buf[HeaderSize : HeaderSize+PayloadHeaderSize]
		encodePayloadHeader(payBuf, &payHdr)
		payHdr.PayloadHeaderCRC32C = crc32.Checksum(payBuf[:payloadHeaderCRC32COff], crc32cTable)
		binary.LittleEndian.PutUint32(payBuf[payloadHeaderCRC32COff:PayloadHeaderSize], payHdr.PayloadHeaderCRC32C)
	}

	// Encode header with zero BaseContentSHA256 & HeaderCRC32C, compute full SHA-256
	// covering header + [HeaderSize, FileSize), then finalize HeaderCRC32C.
	encodeHeader(buf[:HeaderSize], &hdr)
	hdr.BaseContentSHA256 = computeBaseContentSHA256(buf)
	copy(buf[headerBaseSHAOff:headerBaseSHAEnd], hdr.BaseContentSHA256[:])
	hdr.HeaderCRC32C = crc32.Checksum(buf[:headerCRC32COff], crc32cTable)
	binary.LittleEndian.PutUint32(buf[headerCRC32COff:HeaderSize], hdr.HeaderCRC32C)

	return buf[:len(buf):len(buf)], nil
}

// SealToFile atomically writes the sealed VGRAPH01 image to path (0o644),
// fsyncs the file and (on non-Windows platforms) its parent directory, marks b
// sealed on success, and returns its BaseContentSHA256 digest. If writing or
// renaming fails, b remains unsealed so the caller may retry. Note that on
// non-Windows platforms, a parent-directory open/fsync error is returned after
// the rename has already atomically replaced path.
func (b *Builder) SealToFile(path string) ([32]byte, error) {
	data, err := b.buildImage()
	if err != nil {
		return [32]byte{}, err
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".vgraph-seal-*")
	if err != nil {
		return [32]byte{}, err
	}
	tmpPath := tmp.Name()
	success := false
	defer func() {
		if !success {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		return [32]byte{}, err
	}
	if err := tmp.Chmod(0o644); err != nil {
		return [32]byte{}, err
	}
	if err := tmp.Sync(); err != nil {
		return [32]byte{}, err
	}
	if err := tmp.Close(); err != nil {
		return [32]byte{}, err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return [32]byte{}, err
	}
	success = true
	if runtime.GOOS != "windows" {
		df, err := os.Open(dir)
		if err != nil {
			return [32]byte{}, err
		}
		syncErr := df.Sync()
		closeErr := df.Close()
		if syncErr != nil && !isBenignDirSyncErr(syncErr) {
			return [32]byte{}, syncErr
		}
		if closeErr != nil {
			return [32]byte{}, closeErr
		}
	}
	b.sealed = true

	var sha [32]byte
	copy(sha[:], data[headerBaseSHAOff:headerBaseSHAEnd])
	return sha, nil
}

func isBenignDirSyncErr(err error) bool {
	return errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.EBADF) || errors.Is(err, syscall.ENOSYS)
}

func encodeCSREdge(dst []byte, e CSREdge) {
	binary.LittleEndian.PutUint32(dst[0:4], e.Target)
	binary.LittleEndian.PutUint32(dst[4:8], e.Span)
	binary.LittleEndian.PutUint32(dst[8:12], uint32(e.FromDay))
	dst[12] = e.Type
	dst[13] = e.Conf
	binary.LittleEndian.PutUint16(dst[14:16], e.Cond)
}
