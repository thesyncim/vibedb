package vgraph

import (
	"fmt"
	"math"
	"math/bits"
	"slices"
)

// DeltaBuilder constructs an immutable DeltaOverlay on top of a sealed base
// Reader or derives a new generation CoW overlay from a parent DeltaOverlay.
//
// A DeltaBuilder holds an active pin on its base Reader from construction until
// Build succeeds (transferring ownership of that pin to the returned
// DeltaOverlay), Build fails (releasing the pin), or Discard is called.
// Callers that abandon a DeltaBuilder without calling Build must call Discard
// to release the base pin.
type DeltaBuilder struct {
	base       *Reader
	baseSHA256 [32]byte
	generation uint64
	onClose    func() error
	built      bool
	basePinned bool

	outTombstones *Tombstones
	inTombstones  *Tombstones
	tombOutCount  u32U64Map

	addedNodes        []NodeMeta
	amendedNodes      u32NodeMetaMap
	addedBaseAnc      u32U32Map
	hashEntries       u64U32Map // KeyHash -> NodeID (or InvalidNodeID for tombstone)
	addedOut          u32SliceMap[CSREdge]
	addedIn           u32SliceMap[CSREdge]
	addedEdgeCnt      uint64
	payloadWidths     [256]uint8
	addedEdgeTypeSeen [256]bool
	addedOutPayloads  u32SliceMap[[]byte]
	addedInPayloads   u32SliceMap[[]byte]
	addedSpans        []ProvenanceSpan
	addedHypers       u32SliceMap[HyperTuple]
	extraDocSpans     u32SliceMap[DocSpanRange]
	overlayOrds       []uint32
	coldOverrides     u32SliceMap[byte]
	deltaNodes        u32Set
}

// NewDeltaBuilder pins base, ensures base's full BaseContentSHA256 digest is
// verified, and returns a new DeltaBuilder layered over base.
func NewDeltaBuilder(base *Reader, generation uint64) (*DeltaBuilder, error) {
	if !base.Pin() {
		return nil, ErrClosed
	}
	if err := base.ensureFullSHA256VerifiedPinned(); err != nil {
		base.Unpin()
		return nil, err
	}
	return base.newDeltaBuilderPinned(base.BaseContentSHA256(), generation), nil
}

// NewDeltaBuilderWithExpectedBase pins base, verifies its full content SHA-256
// matches expectedBaseSHA256, and returns a new DeltaBuilder.
func NewDeltaBuilderWithExpectedBase(base *Reader, expectedBaseSHA256 [32]byte, generation uint64) (*DeltaBuilder, error) {
	if !base.Pin() {
		return nil, ErrClosed
	}
	if err := base.ensureFullSHA256VerifiedPinned(); err != nil {
		base.Unpin()
		return nil, err
	}
	if base.BaseContentSHA256() != expectedBaseSHA256 {
		base.Unpin()
		return nil, ErrBaseMismatch
	}
	return base.newDeltaBuilderPinned(expectedBaseSHA256, generation), nil
}

func (base *Reader) newDeltaBuilderPinned(sha [32]byte, generation uint64) *DeltaBuilder {
	return &DeltaBuilder{
		base:          base,
		baseSHA256:    sha,
		generation:    generation,
		basePinned:    true,
		outTombstones: (&Tombstones{}).Derive(),
		inTombstones:  (&Tombstones{}).Derive(),
		payloadWidths: base.payloadWidths,
	}
}

// DeriveBuilder starts a new DeltaBuilder derived copy-on-write from an
// immutable parent DeltaOverlay, retaining an independent base pin via
// RetainPinned so chained derivations work cleanly even after base.Close().
//
// Unchanged 4096-bit tombstone chunks are shared with parent without copying;
// overlay metadata maps and delta bitsets are cloned (bounded O(delta + N/64)
// allocations, outside the hot-path 0 B/op contract).
func (parent *DeltaOverlay) DeriveBuilder(generation uint64) (*DeltaBuilder, error) {
	if !parent.Pin() {
		return nil, ErrClosed
	}
	defer parent.Unpin()

	if parent.base == nil || !parent.base.RetainPinned() {
		return nil, ErrClosed
	}
	if err := parent.base.ensureFullSHA256VerifiedPinned(); err != nil {
		parent.base.Unpin()
		return nil, err
	}
	if parent.base.BaseContentSHA256() != parent.baseSHA256 {
		parent.base.Unpin()
		return nil, ErrBaseMismatch
	}

	b := &DeltaBuilder{
		base:          parent.base,
		baseSHA256:    parent.baseSHA256,
		generation:    generation,
		basePinned:    true,
		outTombstones: parent.outTombstones.Derive(),
		inTombstones:  parent.inTombstones.Derive(),
		tombOutCount:  newU32U64Map(parent.tombOutCount.len()),
		addedNodes:    append([]NodeMeta(nil), parent.addedNodes...),
		amendedNodes:  newU32NodeMetaMap(parent.amendedNodes.len()),
		addedBaseAnc:  newU32U32Map(parent.addedBaseAncExplicit.len()),
		hashEntries:   newU64U32Map(len(parent.hashDelta)),
		addedOut:      newU32SliceMap[CSREdge](parent.addedOutIdx.len()),
		addedIn:       newU32SliceMap[CSREdge](parent.addedInIdx.len()),
		payloadWidths: parent.payloadWidths,
		addedSpans:    append([]ProvenanceSpan(nil), parent.addedSpans...),
		addedHypers:   newU32SliceMap[HyperTuple](parent.addedHypersIdx.len()),
		extraDocSpans: newU32SliceMap[DocSpanRange](parent.extraDocSpansIdx.len()),
		overlayOrds:   append([]uint32(nil), parent.overlayDocOrds...),
		coldOverrides: newU32SliceMap[byte](parent.coldOverridesIdx.len()),
	}

	parent.tombOutCount.forEach(func(id uint32, cnt uint64) {
		b.tombOutCount.set(id, cnt)
	})
	parent.amendedNodes.forEach(func(id uint32, m NodeMeta) {
		b.amendedNodes.set(id, m)
		b.deltaNodes.add(id)
	})
	for i := range parent.addedNodes {
		b.deltaNodes.add(parent.baseNodeCount + uint32(i))
	}
	parent.addedBaseAncExplicit.forEach(func(id, anc uint32) {
		b.addedBaseAnc.set(id, anc)
	})
	for _, sl := range parent.hashDelta {
		if sl.KeyHash != 0 {
			b.hashEntries.set(sl.KeyHash, sl.NodeID)
		}
	}
	parent.addedOutIdx.forEach(func(id uint32, off uint64, ln uint32) {
		edges := append([]CSREdge(nil), parent.addedOutData[off:off+uint64(ln)]...)
		b.addedOut.set(id, edges)
		b.addedEdgeCnt += uint64(len(edges))
		b.deltaNodes.add(id)
		for _, e := range edges {
			b.addedEdgeTypeSeen[e.Type] = true
		}
	})
	parent.addedInIdx.forEach(func(id uint32, off uint64, ln uint32) {
		edges := append([]CSREdge(nil), parent.addedInData[off:off+uint64(ln)]...)
		b.addedIn.set(id, edges)
		b.deltaNodes.add(id)
	})
	if parent.addedOutPayloadsIdx.len() > 0 {
		b.addedOutPayloads = newU32SliceMap[[]byte](parent.addedOutPayloadsIdx.len())
		parent.addedOutPayloadsIdx.forEach(func(id uint32, off uint64, ln uint32) {
			b.addedOutPayloads.set(id, append([][]byte(nil), parent.addedOutPayloadsData[off:off+uint64(ln)]...))
		})
	}
	if parent.addedInPayloadsIdx.len() > 0 {
		b.addedInPayloads = newU32SliceMap[[]byte](parent.addedInPayloadsIdx.len())
		parent.addedInPayloadsIdx.forEach(func(id uint32, off uint64, ln uint32) {
			b.addedInPayloads.set(id, append([][]byte(nil), parent.addedInPayloadsData[off:off+uint64(ln)]...))
		})
	}
	parent.addedHypersIdx.forEach(func(id uint32, off uint64, ln uint32) {
		b.addedHypers.set(id, append([]HyperTuple(nil), parent.addedHypersData[off:off+uint64(ln)]...))
		b.deltaNodes.add(id)
	})
	parent.extraDocSpansIdx.forEach(func(id uint32, off uint64, ln uint32) {
		b.extraDocSpans.set(id, append([]DocSpanRange(nil), parent.extraDocSpansData[off:off+uint64(ln)]...))
		b.deltaNodes.add(id)
	})
	parent.coldOverridesIdx.forEach(func(id uint32, off uint64, ln uint32) {
		var blob []byte
		if ln > 0 {
			end := off + uint64(ln)
			blob = parent.coldOverridesData[off:end:end]
		}
		b.coldOverrides.set(id, blob)
		b.deltaNodes.add(id)
	})
	for w, word := range parent.hasDelta {
		for word != 0 {
			bit := uint32(bits.TrailingZeros64(word))
			b.deltaNodes.add(uint32(w)<<6 | bit)
			word &= word - 1
		}
	}
	return b, nil
}

// Discard abandons an unbuilt DeltaBuilder and releases its held pin on the
// base Reader. Subsequent calls to Discard are safe no-ops; mutations or Build
// after Discard return ErrAlreadySealed. Calling Discard after a successful
// Build is a safe no-op.
func (b *DeltaBuilder) Discard() {
	if b == nil {
		return
	}
	b.built = true
	if b.basePinned && b.base != nil {
		b.basePinned = false
		b.base.Unpin()
	}
}

func (b *DeltaBuilder) active() bool {
	return b != nil && !b.built && b.basePinned && b.base != nil
}

func (b *DeltaBuilder) totalNodes() uint32 {
	return b.base.header.NodeCount + uint32(len(b.addedNodes))
}

func (b *DeltaBuilder) totalSpans() uint32 {
	return b.base.header.SpanCount + uint32(len(b.addedSpans))
}

func (b *DeltaBuilder) currentNodeMeta(id uint32) (NodeMeta, bool) {
	baseN := b.base.header.NodeCount
	if id >= b.totalNodes() {
		return NodeMeta{}, false
	}
	if id >= baseN {
		return b.addedNodes[id-baseN], true
	}
	if m, ok := b.amendedNodes.get(id); ok {
		return m, true
	}
	// b owns a live pin on b.base while active.
	return NodeMeta{
		KeyHash:   b.base.keyHashes[id],
		ID:        id,
		ScopeMask: b.base.scopeMasks[id],
		FromDay:   b.base.fromDays[id],
		ToDay:     b.base.toDays[id],
		Flags:     b.base.flags[id],
		Kind:      b.base.kinds[id],
		Tree:      b.base.treeLinks[id],
	}, true
}

func (b *DeltaBuilder) activeHashOwner(keyHash uint64) (uint32, bool) {
	if keyHash == 0 {
		return InvalidNodeID, false
	}
	if id, ok := b.hashEntries.get(keyHash); ok {
		if id == InvalidNodeID {
			return InvalidNodeID, false
		}
		return id, true
	}
	return b.base.lookupByHashUnpinned(keyHash)
}

// SetOnClose attaches an optional teardown hook invoked once when Close runs.
func (b *DeltaBuilder) SetOnClose(fn func() error) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	b.onClose = fn
	return nil
}

// AddNode appends a new node to the overlay generation and assigns its dense NodeID.
func (b *DeltaBuilder) AddNode(meta NodeMeta) (uint32, error) {
	if !b.active() {
		return InvalidNodeID, ErrAlreadySealed
	}
	total := uint64(b.base.header.NodeCount) + uint64(len(b.addedNodes))
	if total >= uint64(InvalidNodeID) {
		return InvalidNodeID, fmt.Errorf("%w: node capacity exhausted", ErrInvalidNodeID)
	}
	id := uint32(total)
	if meta.KeyHash != 0 {
		if owner, exists := b.activeHashOwner(meta.KeyHash); exists {
			return InvalidNodeID, fmt.Errorf("%w: 0x%x already owned by node %d", ErrDuplicateKeyHash, meta.KeyHash, owner)
		}
		b.hashEntries.set(meta.KeyHash, id)
	}
	meta.ID = id
	if meta.Tree == (TreeLink{}) {
		meta.Tree = TreeLink{Parent: InvalidNodeID, SubtreeEnd: id}
	}
	b.addedNodes = append(b.addedNodes, meta)
	b.deltaNodes.add(id)
	return id, nil
}

// SetAddedNodeBaseAncestor logically attaches an overlay-added node (addedID >=
// base.NodeCount()) under ancestorID without renumbering the sealed base tree.
// ancestorID may be either a sealed base node (< base.NodeCount()) or another
// overlay-added node whose logical parent chain resolves to a base node at
// Build time.
//
// At Build time, every overlay-added node's parent chain (explicit
// SetAddedNodeBaseAncestor taking precedence over TreeLink.Parent) is resolved
// uniformly regardless of whether unrelated nodes have explicit attachments.
// DeriveBuilder preserves all explicit attachments across copy-on-write
// generations. Because DeltaOverlay has no standalone binary wire format,
// callers compacting a DeltaOverlay into a fresh Builder should reconstruct
// pre-order TreeLink hierarchies using NodeMeta(id).Tree.Parent for base nodes
// and AddedNodeParent(id) / AddedNodeBaseAncestor(id) for overlay-added nodes.
//
// Passing ancestorID == InvalidNodeID clears any explicit attachment on addedID.
func (b *DeltaBuilder) SetAddedNodeBaseAncestor(addedID, ancestorID uint32) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	baseN := b.base.header.NodeCount
	totalN := b.totalNodes()
	if addedID < baseN || addedID >= totalN {
		return fmt.Errorf("%w: added node %d outside overlay range [%d, %d)",
			ErrInvalidNodeID, addedID, baseN, totalN)
	}
	if ancestorID == InvalidNodeID {
		b.addedBaseAnc.del(addedID)
		return nil
	}
	if ancestorID >= totalN {
		return fmt.Errorf("%w: ancestor %d outside node range [0, %d)",
			ErrInvalidNodeID, ancestorID, totalN)
	}
	if ancestorID == addedID {
		return fmt.Errorf("%w: added node %d cannot be its own ancestor", ErrInvalidTree, addedID)
	}
	b.addedBaseAnc.set(addedID, ancestorID)
	b.deltaNodes.add(addedID)
	return nil
}

// AmendNode replaces hot metadata and TreeLink for an existing base or overlay
// node, automatically maintaining the hash-index delta when KeyHash changes.
func (b *DeltaBuilder) AmendNode(id uint32, meta NodeMeta) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	old, ok := b.currentNodeMeta(id)
	if !ok {
		return fmt.Errorf("%w: node %d out of range [0, %d)", ErrInvalidNodeID, id, b.totalNodes())
	}
	if meta.KeyHash != 0 && meta.KeyHash != old.KeyHash {
		if owner, exists := b.activeHashOwner(meta.KeyHash); exists && owner != id {
			return fmt.Errorf("%w: 0x%x already owned by node %d", ErrDuplicateKeyHash, meta.KeyHash, owner)
		}
	}
	if old.KeyHash != 0 && old.KeyHash != meta.KeyHash {
		b.hashEntries.set(old.KeyHash, InvalidNodeID)
	}
	if meta.KeyHash != 0 {
		b.hashEntries.set(meta.KeyHash, id)
	}
	meta.ID = id
	if meta.Tree == (TreeLink{}) {
		meta.Tree = old.Tree
	}
	baseN := b.base.header.NodeCount
	if id >= baseN {
		b.addedNodes[id-baseN] = meta
	} else {
		b.amendedNodes.set(id, meta)
	}
	b.deltaNodes.add(id)
	return nil
}

// SetColdRecord overrides the cold payload bytes for node id.
func (b *DeltaBuilder) SetColdRecord(id uint32, payload []byte) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	if id >= b.totalNodes() {
		return fmt.Errorf("%w: node %d out of range", ErrInvalidNodeID, id)
	}
	var cp []byte
	if len(payload) > 0 {
		cp = make([]byte, len(payload))
		copy(cp, payload)
		cp = cp[:len(cp):len(cp)]
	}
	b.coldOverrides.set(id, cp)
	b.deltaNodes.add(id)
	return nil
}

func (b *DeltaBuilder) validateDocSpanRange(id uint32, span DocSpanRange) error {
	if span.Count == 0 {
		return nil
	}
	if uint64(span.Start)+uint64(span.Count) > uint64(math.MaxUint32) {
		return fmt.Errorf("%w: node %d doc span [%d,+%d) overflows uint32",
			ErrInvalidTree, id, span.Start, span.Count)
	}
	baseDocLen := uint64(b.base.header.DocSpanCount)
	switch span.Source {
	case DocSpanSourceBaseTable:
		if baseDocLen == 0 || uint64(span.Start)+uint64(span.Count) > baseDocLen {
			return fmt.Errorf("%w: node %d base-table doc span [%d,+%d) out of bounds (table=%d)",
				ErrInvalidTree, id, span.Start, span.Count, baseDocLen)
		}
	case DocSpanSourceOverlayTable:
		ovLen := uint64(len(b.overlayOrds))
		if uint64(span.Start)+uint64(span.Count) > ovLen {
			return fmt.Errorf("%w: node %d overlay-table doc span [%d,+%d) out of bounds (table=%d)",
				ErrInvalidTree, id, span.Start, span.Count, ovLen)
		}
	case DocSpanSourceImplicit:
		if baseDocLen > 0 {
			return fmt.Errorf("%w: node %d cannot mix implicit doc span with base doc-span table", ErrInvalidTree, id)
		}
		if span.Count > MaxImplicitDocSpanCount {
			return fmt.Errorf("%w: node %d implicit doc span count %d exceeds limit %d",
				ErrInvalidTree, id, span.Count, MaxImplicitDocSpanCount)
		}
	default:
		return fmt.Errorf("%w: node %d unknown doc span source %d", ErrInvalidTree, id, span.Source)
	}
	return nil
}

// AppendDocSpan attaches an explicitly tagged non-contiguous DocSpanRange to
// an amended or added node, validating bounds against its declared Source.
func (b *DeltaBuilder) AppendDocSpan(id uint32, span DocSpanRange) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	if id >= b.totalNodes() {
		return fmt.Errorf("%w: node %d out of range", ErrInvalidNodeID, id)
	}
	if span.Count == 0 {
		return nil
	}
	if err := b.validateDocSpanRange(id, span); err != nil {
		return err
	}
	b.extraDocSpans.set(id, append(b.extraDocSpans.get(id), span))
	b.deltaNodes.add(id)
	return nil
}

// AppendDocOrds appends explicit dense document ordinals to the overlay's own
// DocSpanSourceOverlayTable table and attaches the resulting DocSpanRange to id.
func (b *DeltaBuilder) AppendDocOrds(id uint32, docOrds []uint32) error {
	if !b.active() {
		return ErrAlreadySealed
	}
	if id >= b.totalNodes() {
		return fmt.Errorf("%w: node %d out of range", ErrInvalidNodeID, id)
	}
	if len(docOrds) == 0 {
		return nil
	}
	start := uint64(len(b.overlayOrds))
	if start+uint64(len(docOrds)) > uint64(math.MaxUint32) {
		return ErrTooLarge
	}
	b.overlayOrds = append(b.overlayOrds, docOrds...)
	b.extraDocSpans.set(id, append(b.extraDocSpans.get(id), DocSpanRange{
		Start:  uint32(start),
		Count:  uint32(len(docOrds)),
		Source: DocSpanSourceOverlayTable,
	}))
	b.deltaNodes.add(id)
	return nil
}

// AddSpan appends a provenance span (StartByte <= EndByte) in the overlay
// generation and returns its SpanID.
func (b *DeltaBuilder) AddSpan(sp ProvenanceSpan) (uint32, error) {
	if !b.active() {
		return InvalidSpanID, ErrAlreadySealed
	}
	if sp.StartByte > sp.EndByte {
		return InvalidSpanID, fmt.Errorf("%w: span start %d > end %d", ErrCorrupt, sp.StartByte, sp.EndByte)
	}
	total := uint64(b.base.header.SpanCount) + uint64(len(b.addedSpans))
	if total >= uint64(InvalidSpanID) {
		return InvalidSpanID, fmt.Errorf("%w: span capacity exhausted", ErrInvalidSpanID)
	}
	id := uint32(total)
	b.addedSpans = append(b.addedSpans, sp)
	return id, nil
}

func (b *DeltaBuilder) validateOverlayTreesAndDocSpans() error {
	baseN := b.base.header.NodeCount
	totalN := b.totalNodes()
	baseDocLen := uint64(b.base.header.DocSpanCount)

	baseHierarchyChanged := false
	var valErr error
	b.amendedNodes.forEach(func(id uint32, m NodeMeta) {
		if valErr != nil {
			return
		}
		if id >= baseN {
			valErr = fmt.Errorf("%w: amended node %d >= base %d", ErrInvalidNodeID, id, baseN)
			return
		}
		orig := b.base.treeLinks[id]
		if m.Tree.Parent != orig.Parent || m.Tree.SubtreeEnd != orig.SubtreeEnd {
			baseHierarchyChanged = true
		}
		if err := validateTreeDocSpan(id, m.Tree, baseDocLen); err != nil {
			valErr = err
		}
	})
	if valErr != nil {
		return valErr
	}

	if baseHierarchyChanged {
		if err := validatePreOrderRange(0, totalN, func(i uint32) TreeLink {
			if i >= baseN {
				return b.addedNodes[i-baseN].Tree
			}
			if m, ok := b.amendedNodes.get(i); ok {
				return m.Tree
			}
			return b.base.treeLinks[i]
		}, baseDocLen); err != nil {
			return err
		}
	} else if len(b.addedNodes) > 0 {
		if err := validatePreOrderRange(baseN, totalN, func(i uint32) TreeLink {
			return b.addedNodes[i-baseN].Tree
		}, baseDocLen); err != nil {
			return err
		}
	}

	b.extraDocSpans.forEach(func(id uint32, spans []DocSpanRange) {
		if valErr != nil {
			return
		}
		if id >= totalN {
			valErr = fmt.Errorf("%w: doc spans on invalid node %d", ErrInvalidNodeID, id)
			return
		}
		for _, sp := range spans {
			if err := b.validateDocSpanRange(id, sp); err != nil {
				valErr = err
				return
			}
		}
	})
	if valErr != nil {
		return valErr
	}
	b.addedBaseAnc.forEach(func(addedID, ancID uint32) {
		if valErr != nil {
			return
		}
		if addedID < baseN || addedID >= totalN {
			valErr = fmt.Errorf("%w: added node %d outside overlay range [%d, %d)",
				ErrInvalidNodeID, addedID, baseN, totalN)
			return
		}
		if ancID >= totalN {
			valErr = fmt.Errorf("%w: ancestor %d outside node range [0, %d)",
				ErrInvalidNodeID, ancID, totalN)
			return
		}
		if ancID == addedID {
			valErr = fmt.Errorf("%w: added node %d cannot be its own ancestor", ErrInvalidTree, addedID)
		}
	})
	if valErr != nil {
		return valErr
	}
	return nil
}

// resolveAddedAncestors uniformly resolves every overlay-added node's logical
// parent chain (explicit SetAddedNodeBaseAncestor taking precedence over
// TreeLink.Parent) up to its nearest sealed base ancestor (< baseN), rejecting
// cycles and dangling explicit attachments in O(len(addedNodes)) time.
//
// Resolution runs unconditionally whenever overlay-added nodes exist so
// attaching an unrelated node never changes the resolved ancestor of any other
// added node.
func (b *DeltaBuilder) resolveAddedAncestors() (baseAnc []uint32, parentArr []uint32, hasBaseAnc bool, err error) {
	baseN := b.base.header.NodeCount
	totalN := b.totalNodes()
	numAdded := len(b.addedNodes)
	if numAdded == 0 {
		return nil, nil, false, nil
	}
	resolvedArr := make([]uint32, numAdded)
	for i := range resolvedArr {
		resolvedArr[i] = InvalidNodeID
	}
	if b.addedBaseAnc.len() > 0 {
		parentArr = make([]uint32, numAdded)
		for i := range numAdded {
			id := baseN + uint32(i)
			if p, ok := b.addedBaseAnc.get(id); ok {
				parentArr[i] = p
			} else {
				parentArr[i] = b.addedNodes[i].Tree.Parent
			}
		}
	}
	state := make([]uint8, numAdded) // 0=unvisited, 1=visiting, 2=resolved
	chain := make([]uint32, 0, 16)

	for i := range numAdded {
		if state[i] == 2 {
			continue
		}
		chain = chain[:0]
		cur := baseN + uint32(i)
		resolved := InvalidNodeID
		mustReachBase := false
		for {
			idx := cur - baseN
			if state[idx] == 2 {
				resolved = resolvedArr[idx]
				break
			}
			if state[idx] == 1 {
				return nil, nil, false, fmt.Errorf("%w: cycle in added node ancestor chain at node %d", ErrInvalidTree, cur)
			}
			state[idx] = 1
			chain = append(chain, idx)

			parent, hasExplicit := b.addedBaseAnc.get(cur)
			if hasExplicit {
				mustReachBase = true
			} else {
				parent = b.addedNodes[idx].Tree.Parent
			}
			if parent == InvalidNodeID {
				resolved = InvalidNodeID
				break
			}
			if parent < baseN {
				resolved = parent
				break
			}
			if parent >= totalN {
				return nil, nil, false, fmt.Errorf("%w: added node %d ancestor %d out of range [0, %d)",
					ErrInvalidNodeID, cur, parent, totalN)
			}
			cur = parent
		}
		if mustReachBase && resolved == InvalidNodeID {
			return nil, nil, false, fmt.Errorf("%w: added node %d ancestor chain does not reach a base node",
				ErrInvalidTree, baseN+uint32(i))
		}
		if resolved != InvalidNodeID {
			hasBaseAnc = true
		}
		for _, idx := range chain {
			resolvedArr[idx] = resolved
			state[idx] = 2
		}
	}
	if !hasBaseAnc {
		return nil, nil, false, nil
	}
	return resolvedArr, parentArr, true, nil
}

// Build validates BaseContentSHA256 binding, overlay TreeLinks, ancestor
// attachments, and DocSpans, transfers ownership of b's base Reader pin to the
// returned immutable DeltaOverlay, and marks b sealed. If validation fails, b
// is discarded and its base pin is released immediately.
func (b *DeltaBuilder) Build() (*DeltaOverlay, error) {
	if !b.active() {
		return nil, ErrAlreadySealed
	}
	// Release base pin automatically on any error path.
	committed := false
	defer func() {
		if !committed {
			b.Discard()
		}
	}()

	if err := b.base.ensureFullSHA256VerifiedPinned(); err != nil {
		return nil, err
	}
	if b.base.BaseContentSHA256() != b.baseSHA256 {
		return nil, ErrBaseMismatch
	}
	if err := b.validateOverlayTreesAndDocSpans(); err != nil {
		return nil, err
	}
	// Resolve and validate all added-node ancestor chains before allocating
	// hash and degree tables so invalid ancestor graphs fail fast.
	addedNodeBaseAnc, addedNodeParent, hasBaseAnc, err := b.resolveAddedAncestors()
	if err != nil {
		return nil, err
	}

	baseN := b.base.header.NodeCount
	totalN := b.totalNodes()
	var hasDelta []uint64
	var liveOutDeg u32U64Map
	if b.deltaNodes.len() > 0 && totalN > 0 {
		words := (uint64(totalN) + 63) >> 6
		hasDelta = make([]uint64, words)
		liveOutDeg = newU32U64Map(b.deltaNodes.len())
		b.deltaNodes.forEach(func(id uint32) {
			if id >= totalN {
				return
			}
			hasDelta[id>>6] |= uint64(1) << (id & 63)
			var deg uint64
			if id < baseN && len(b.base.outOffsets) > 0 {
				baseDeg := b.base.outOffsets[id+1] - b.base.outOffsets[id]
				dead := b.tombOutCount.get(id)
				if baseDeg >= dead {
					deg = baseDeg - dead
				}
			}
			deg += uint64(len(b.addedOut.get(id)))
			liveOutDeg.set(id, deg)
		})
	}

	var hashDelta []HashSlot
	var hashDeltaMask uint64
	if b.hashEntries.len() > 0 {
		capU32, err := computeHashCap(b.hashEntries.len())
		if err != nil {
			return nil, err
		}
		hashDelta = make([]HashSlot, capU32)
		hashDeltaMask = uint64(capU32 - 1)
		keys := make([]uint64, 0, b.hashEntries.len())
		b.hashEntries.forEach(func(k uint64, _ uint32) {
			keys = append(keys, k)
		})
		slices.Sort(keys)
		seed := b.base.HashSeed()
		for _, k := range keys {
			v, _ := b.hashEntries.get(k)
			idx := hashSlotStart(seed, k, hashDeltaMask)
			for hashDelta[idx].KeyHash != 0 {
				idx = (idx + 1) & hashDeltaMask
			}
			hashDelta[idx] = HashSlot{
				KeyHash: k,
				NodeID:  v,
			}
		}
	}

	baseEdges := b.base.header.OutEdgeCount
	deadOut := b.outTombstones.Count()
	var liveEdges uint64
	if baseEdges >= deadOut {
		liveEdges = baseEdges - deadOut + b.addedEdgeCnt
	} else {
		liveEdges = b.addedEdgeCnt
	}

	var (
		addedByBaseAnc       []addedAncestorEntry
		addedBaseAncExplicit u32U32Map
	)
	if hasBaseAnc {
		for i, anc := range addedNodeBaseAnc {
			if anc == InvalidNodeID {
				continue
			}
			addedByBaseAnc = append(addedByBaseAnc, addedAncestorEntry{
				baseAncestor: anc,
				nodeID:       baseN + uint32(i),
			})
		}
		if len(addedByBaseAnc) == 0 {
			addedNodeBaseAnc = nil
		} else {
			slices.SortFunc(addedByBaseAnc, func(a, b addedAncestorEntry) int {
				if a.baseAncestor != b.baseAncestor {
					if a.baseAncestor < b.baseAncestor {
						return -1
					}
					return 1
				}
				if a.nodeID < b.nodeID {
					return -1
				}
				if a.nodeID > b.nodeID {
					return 1
				}
				return 0
			})
		}
	}
	if b.addedBaseAnc.len() > 0 {
		addedBaseAncExplicit = b.addedBaseAnc
	}

	addedOutIdx, addedOutData := flattenSliceMap(&b.addedOut)
	addedInIdx, addedInData := flattenSliceMap(&b.addedIn)
	addedOutPayloadsIdx, addedOutPayloadsData := flattenSliceMap(&b.addedOutPayloads)
	addedInPayloadsIdx, addedInPayloadsData := flattenSliceMap(&b.addedInPayloads)
	addedHypersIdx, addedHypersData := flattenSliceMap(&b.addedHypers)
	extraDocSpansIdx, extraDocSpansData := flattenSliceMap(&b.extraDocSpans)
	coldOverridesIdx, coldOverridesData := flattenSliceMap(&b.coldOverrides)

	// Atomically transfer ownership of b's base pin to the returned DeltaOverlay.
	committed = true
	b.built = true
	b.basePinned = false
	return &DeltaOverlay{
		base:                 b.base,
		baseSHA256:           b.baseSHA256,
		generation:           b.generation,
		baseNodeCount:        baseN,
		totalNodeCount:       totalN,
		edgeCount:            liveEdges,
		onClose:              b.onClose,
		hasDelta:             hasDelta,
		outTombstones:        b.outTombstones,
		inTombstones:         b.inTombstones,
		liveOutDeg:           liveOutDeg,
		tombOutCount:         b.tombOutCount,
		hashDelta:            hashDelta,
		hashDeltaMask:        hashDeltaMask,
		addedNodes:           b.addedNodes,
		amendedNodes:         b.amendedNodes,
		addedNodeBaseAnc:     addedNodeBaseAnc,
		addedNodeParent:      addedNodeParent,
		addedByBaseAnc:       addedByBaseAnc,
		addedBaseAncExplicit: addedBaseAncExplicit,
		addedOutIdx:          addedOutIdx,
		addedOutData:         addedOutData,
		addedInIdx:           addedInIdx,
		addedInData:          addedInData,
		payloadWidths:        b.payloadWidths,
		addedOutPayloadsIdx:  addedOutPayloadsIdx,
		addedOutPayloadsData: addedOutPayloadsData,
		addedInPayloadsIdx:   addedInPayloadsIdx,
		addedInPayloadsData:  addedInPayloadsData,
		addedSpans:           b.addedSpans,
		addedHypersIdx:       addedHypersIdx,
		addedHypersData:      addedHypersData,
		extraDocSpansIdx:     extraDocSpansIdx,
		extraDocSpansData:    extraDocSpansData,
		overlayDocOrds:       b.overlayOrds,
		coldOverridesIdx:     coldOverridesIdx,
		coldOverridesData:    coldOverridesData,
	}, nil
}
