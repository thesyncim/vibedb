package vgraph

// LookupByHash resolves keyHash against the overlay hash delta first, then
// falls through to the sealed base hash index. Zero allocations.
func (d *DeltaOverlay) LookupByHash(keyHash uint64) (uint32, bool) {
	if keyHash == 0 || !d.Pin() {
		return InvalidNodeID, false
	}
	if len(d.hashDelta) > 0 {
		mask := d.hashDeltaMask
		idx := hashSlotStart(d.base.header.HashSeed, keyHash, mask)
		for step := uint64(0); step <= mask; step++ {
			sl := d.hashDelta[idx]
			if sl.KeyHash == keyHash {
				d.Unpin()
				if sl.NodeID == InvalidNodeID {
					return InvalidNodeID, false
				}
				return sl.NodeID, true
			}
			if sl.KeyHash == 0 {
				break
			}
			idx = (idx + 1) & mask
		}
	}
	id, ok := d.base.lookupByHashUnpinned(keyHash)
	d.Unpin()
	return id, ok
}

// NodeMeta returns the effective NodeMeta for id. Unmodified nodes stay on the
// sealed base fast path via the hasDelta bitset gate with zero allocations.
func (d *DeltaOverlay) NodeMeta(id uint32) (NodeMeta, bool) {
	if !d.Pin() {
		return NodeMeta{}, false
	}
	if id >= d.totalNodeCount {
		d.Unpin()
		return NodeMeta{}, false
	}
	if d.nodeHasDelta(id) {
		if id >= d.baseNodeCount {
			m := d.addedNodes[id-d.baseNodeCount]
			d.Unpin()
			return m, true
		}
		if m, ok := d.amendedNodes.get(id); ok {
			d.Unpin()
			return m, true
		}
	}
	m := NodeMeta{
		KeyHash:   d.base.keyHashes[id],
		ID:        id,
		ScopeMask: d.base.scopeMasks[id],
		FromDay:   d.base.fromDays[id],
		ToDay:     d.base.toDays[id],
		Flags:     d.base.flags[id],
		Kind:      d.base.kinds[id],
		Tree:      d.base.treeLinks[id],
	}
	d.Unpin()
	return m, true
}

// NodeTreeLink returns the effective TreeLink for id with zero allocations.
func (d *DeltaOverlay) NodeTreeLink(id uint32) (TreeLink, bool) {
	if !d.Pin() {
		return TreeLink{}, false
	}
	tr, ok := d.nodeTreeLinkUnpinned(id)
	d.Unpin()
	return tr, ok
}

// AddedNodeBaseAncestor returns the effective base-tree ancestor ordinal
// attached to an overlay-added node id, or (InvalidNodeID, false) if id is not
// an overlay-added node or has no base ancestor attachment. Zero allocations.
//
// Callers compacting a DeltaOverlay into a fresh Builder should preserve both
// immediate parent links (via AddedNodeParent) and base ancestor attachments
// when reconstructing pre-order TreeLinks.
func (d *DeltaOverlay) AddedNodeBaseAncestor(id uint32) (uint32, bool) {
	if !d.Pin() {
		return InvalidNodeID, false
	}
	anc := d.addedNodeBaseAncestorUnpinned(id)
	d.Unpin()
	if anc == InvalidNodeID {
		return InvalidNodeID, false
	}
	return anc, true
}

func (d *DeltaOverlay) addedNodeBaseAncestorUnpinned(id uint32) uint32 {
	if d == nil || id < d.baseNodeCount || id >= d.totalNodeCount {
		return InvalidNodeID
	}
	idx := id - d.baseNodeCount
	if idx >= uint32(len(d.addedNodeBaseAnc)) {
		return InvalidNodeID
	}
	return d.addedNodeBaseAnc[idx]
}

// AddedNodeParent returns the immediate logical parent of an overlay-added node
// id (explicit SetAddedNodeBaseAncestor taking precedence over TreeLink.Parent),
// which may be a sealed base node or another overlay-added node. Returns
// (InvalidNodeID, false) if id is not an overlay-added node or has no parent.
// Zero allocations.
func (d *DeltaOverlay) AddedNodeParent(id uint32) (uint32, bool) {
	if !d.Pin() {
		return InvalidNodeID, false
	}
	p := d.addedNodeParentUnpinned(id)
	d.Unpin()
	if p == InvalidNodeID {
		return InvalidNodeID, false
	}
	return p, true
}

func (d *DeltaOverlay) addedNodeParentUnpinned(id uint32) uint32 {
	if d == nil || id < d.baseNodeCount || id >= d.totalNodeCount {
		return InvalidNodeID
	}
	idx := id - d.baseNodeCount
	if idx < uint32(len(d.addedNodeParent)) {
		return d.addedNodeParent[idx]
	}
	return d.addedNodes[idx].Tree.Parent
}

// attachedAddedInRange returns the sorted slice of overlay-added nodes whose
// effective base ancestor lies within the inclusive base pre-order range [lo, hi].
// Runs in O(log K) time with zero allocations.
func (d *DeltaOverlay) attachedAddedInRange(lo, hi uint32) []addedAncestorEntry {
	if d == nil || len(d.addedByBaseAnc) == 0 || lo > hi || lo >= d.baseNodeCount {
		return nil
	}
	entries := d.addedByBaseAnc
	l, r := 0, len(entries)
	for l < r {
		m := int(uint(l+r) >> 1)
		if entries[m].baseAncestor < lo {
			l = m + 1
		} else {
			r = m
		}
	}
	start := l
	if start >= len(entries) || entries[start].baseAncestor > hi {
		return nil
	}
	l, r = start, len(entries)
	for l < r {
		m := int(uint(l+r) >> 1)
		if entries[m].baseAncestor <= hi {
			l = m + 1
		} else {
			r = m
		}
	}
	return entries[start:l]
}

// SubtreeContains reports whether node lies in ancestor's subtree, including
// overlay-added nodes logically attached under either a base ancestor (O(1))
// or an overlay-added ancestor (walking the acyclic overlay parent chain).
// Zero allocations.
func (d *DeltaOverlay) SubtreeContains(ancestor, node uint32) bool {
	if !d.Pin() {
		return false
	}
	ok := false
	if ancestor < d.totalNodeCount && node < d.totalNodeCount {
		if tr, found := d.nodeTreeLinkUnpinned(ancestor); found {
			ok = d.nodeInSubtree(ancestor, tr.SubtreeEnd, node)
		}
	}
	d.Unpin()
	return ok
}

// RawColdRecord returns a zero-copy, 3-index (cap == len) read-only slice of
// cold payload bytes for node id, applying any overlay override. Caller MUST
// hold d.Pin() for the entire lifetime of the returned slice.
func (d *DeltaOverlay) RawColdRecord(id uint32) ([]byte, bool) {
	if d == nil || id >= d.totalNodeCount {
		return nil, false
	}
	if d.nodeHasDelta(id) {
		if off, ln, ok := d.coldOverridesIdx.get(id); ok {
			if ln == 0 {
				return nil, false
			}
			end := off + uint64(ln)
			return d.coldOverridesData[off:end:end], true
		}
		if id >= d.baseNodeCount {
			return nil, false
		}
	}
	return d.base.RawColdRecord(id)
}

// ColdRecordInto appends cold payload bytes for node id into dst while holding
// d.Pin(). Zero allocations when dst has sufficient capacity; returned bytes
// remain safely valid after Close.
func (d *DeltaOverlay) ColdRecordInto(id uint32, dst []byte) ([]byte, bool) {
	if !d.Pin() {
		return dst, false
	}
	defer d.Unpin()
	blob, ok := d.RawColdRecord(id)
	if !ok {
		return dst, false
	}
	return append(dst, blob...), true
}

// ColdRecord returns an owned copy of cold payload bytes for node id (safe
// after Close). Callers on allocation-sensitive paths should use ColdRecordInto.
func (d *DeltaOverlay) ColdRecord(id uint32) ([]byte, bool) {
	out, ok := d.ColdRecordInto(id, nil)
	if !ok {
		return nil, false
	}
	return out[:len(out):len(out)], true
}

func (d *DeltaOverlay) primaryDocSpanSource() DocSpanSource {
	if len(d.base.docSpans) > 0 {
		return DocSpanSourceBaseTable
	}
	return DocSpanSourceImplicit
}

// DocSpansInto appends node id's primary TreeLink doc span (tagged with its
// exact DocSpanSource) plus any non-contiguous overlay DocSpanRanges to dst
// with zero allocations.
func (d *DeltaOverlay) DocSpansInto(id uint32, dst []DocSpanRange) []DocSpanRange {
	if !d.Pin() {
		return dst
	}
	defer d.Unpin()
	if id >= d.totalNodeCount {
		return dst
	}
	tr, ok := d.nodeTreeLinkUnpinned(id)
	if ok && tr.DocSpanCount > 0 {
		dst = append(dst, DocSpanRange{
			Start:  tr.DocSpanStart,
			Count:  tr.DocSpanCount,
			Source: d.primaryDocSpanSource(),
		})
	}
	if d.nodeHasDelta(id) {
		if extra := d.extraDocSpanSlice(id); len(extra) > 0 {
			dst = append(dst, extra...)
		}
	}
	return dst
}

// DocOrdsInto expands all primary and explicitly-tagged non-contiguous overlay
// document ordinals owned by node id into dst with zero allocations.
func (d *DeltaOverlay) DocOrdsInto(id uint32, dst []uint32) []uint32 {
	if !d.Pin() {
		return dst
	}
	defer d.Unpin()
	if id >= d.totalNodeCount {
		return dst
	}
	tr, ok := d.nodeTreeLinkUnpinned(id)
	if ok && tr.DocSpanCount > 0 {
		dst = d.appendDocRangeOrds(DocSpanRange{
			Start:  tr.DocSpanStart,
			Count:  tr.DocSpanCount,
			Source: d.primaryDocSpanSource(),
		}, dst)
	}
	if d.nodeHasDelta(id) {
		for _, sp := range d.extraDocSpanSlice(id) {
			dst = d.appendDocRangeOrds(sp, dst)
		}
	}
	return dst
}

func (d *DeltaOverlay) appendDocRangeOrds(sp DocSpanRange, dst []uint32) []uint32 {
	if sp.Count == 0 {
		return dst
	}
	switch sp.Source {
	case DocSpanSourceBaseTable:
		start := uint64(sp.Start)
		end := start + uint64(sp.Count)
		if end <= uint64(len(d.base.docSpans)) {
			return append(dst, d.base.docSpans[start:end]...)
		}
		return dst
	case DocSpanSourceOverlayTable:
		start := uint64(sp.Start)
		end := start + uint64(sp.Count)
		if end <= uint64(len(d.overlayDocOrds)) {
			return append(dst, d.overlayDocOrds[start:end]...)
		}
		return dst
	case DocSpanSourceImplicit:
		for i := uint32(0); i < sp.Count; i++ {
			dst = append(dst, sp.Start+i)
		}
		return dst
	default:
		return dst
	}
}

// OutEdgesInto appends live outgoing edges from id matching filter to dst.
// Unmodified nodes stay on the sealed base fast path via a single hasDelta bit probe.
func (d *DeltaOverlay) OutEdgesInto(id uint32, filter EdgeFilter, dst []CSREdge) []CSREdge {
	if !d.Pin() {
		return dst
	}
	dst = d.outEdgesIntoUnpinned(id, filter, dst)
	d.Unpin()
	return dst
}

// InEdgesInto appends live incoming edges targeting id matching filter to dst.
// Unmodified nodes stay on the sealed base fast path via a single hasDelta bit probe.
func (d *DeltaOverlay) InEdgesInto(id uint32, filter EdgeFilter, dst []CSREdge) []CSREdge {
	if !d.Pin() {
		return dst
	}
	dst = d.inEdgesIntoUnpinned(id, filter, dst)
	d.Unpin()
	return dst
}

// Span returns the provenance span for spanID across base and overlay additions.
func (d *DeltaOverlay) Span(spanID uint32) (ProvenanceSpan, bool) {
	if spanID == InvalidSpanID || !d.Pin() {
		return ProvenanceSpan{}, false
	}
	baseSpans := d.base.header.SpanCount
	if spanID < baseSpans {
		sp := d.base.spans[spanID]
		d.Unpin()
		return sp, true
	}
	idx := spanID - baseSpans
	if uint64(idx) >= uint64(len(d.addedSpans)) {
		d.Unpin()
		return ProvenanceSpan{}, false
	}
	sp := d.addedSpans[idx]
	d.Unpin()
	return sp, true
}

// HyperByContextInto appends 3-ary hyperedges attached to contextID matching
// filter to dst. Unmodified contexts stay on the sealed base fast path.
func (d *DeltaOverlay) HyperByContextInto(contextID uint32, filter HyperFilter, dst []HyperTuple) []HyperTuple {
	if !d.Pin() {
		return dst
	}
	defer d.Unpin()
	if contextID >= d.totalNodeCount {
		return dst
	}
	filterZero := filter.IsZero()
	if contextID < d.baseNodeCount && len(d.base.hyperOffsets) > 0 {
		start := d.base.hyperOffsets[contextID]
		end := d.base.hyperOffsets[contextID+1]
		tuples := d.base.hyperTuples[start:end:end]
		if filterZero {
			dst = append(dst, tuples...)
		} else {
			for i := range tuples {
				if filter.Matches(tuples[i]) {
					dst = append(dst, tuples[i])
				}
			}
		}
	}
	if !d.nodeHasDelta(contextID) {
		return dst
	}
	if added := d.addedHyperSlice(contextID); len(added) > 0 {
		if filterZero {
			dst = append(dst, added...)
		} else {
			for i := range added {
				if filter.Matches(added[i]) {
					dst = append(dst, added[i])
				}
			}
		}
	}
	return dst
}
