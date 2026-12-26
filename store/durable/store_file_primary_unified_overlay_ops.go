package durable

import (
	"bytes"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// canonicalPrimaryMutationValue returns the one logical representation exposed
// by compact VCS1 reads. It is shared by the overlay and exceptional structural
// lanes so an overflow row, reader-forced COW, or async mutation cannot retain
// a different byte spelling from the ordinary inline fast path.
func (c *Table) canonicalPrimaryMutationValue(src []byte) ([]byte, error) {
	if c != nil && c.options.OpaqueValues {
		return src, nil
	}
	if c != nil && IsTypedTuple(src) {
		if schema := c.TypedTupleSchema(); schema != nil {
			if err := ValidateTypedTuple(schema, src); err != nil {
				return nil, err
			}
			return src, nil
		}
	}
	if c != nil && len(src) > 0 && src[0] == '{' {
		maxDepth := c.options.Table.IndexOptions.MaxDepth
		if maxDepth <= 0 {
			maxDepth = asciiCanonMaxDepth
		} else if maxDepth > asciiCanonMaxDepth {
			maxDepth = asciiCanonMaxDepth
		}
		if cap(c.primaryUnifiedCanonical) < len(src) {
			c.primaryUnifiedCanonical = make([]byte, 0, len(src))
		}
		out, isCanon, ok := tryCanonicalizeASCIIObject(
			c.primaryUnifiedCanonical[:0], src, maxDepth,
		)
		if ok {
			if isCanon {
				return src, nil
			}
			c.primaryUnifiedCanonical = out
			return out, nil
		}
	}
	return c.canonicalPrimaryMutationValueSlow(src)
}

func (c *Table) canonicalPrimaryMutationValueSlow(src []byte) ([]byte, error) {
	estimate := max(64, len(src)/8+8)
	for cap(c.primaryUnifiedIndexScratch) < estimate {
		c.primaryUnifiedIndexScratch = make([]vibejson.IndexEntry, 0, estimate)
	}
	var index vibejson.Index
	for {
		var err error
		index, err = vibejson.BuildIndexOptions(
			src, c.primaryUnifiedIndexScratch[:cap(c.primaryUnifiedIndexScratch)],
			c.options.Table.IndexOptions,
		)
		if !errors.Is(err, document.ErrIndexFull) {
			if err != nil {
				return nil, err
			}
			break
		}
		estimate = 2 * cap(c.primaryUnifiedIndexScratch)
		c.primaryUnifiedIndexScratch = make([]vibejson.IndexEntry, 0, estimate)
	}
	c.primaryUnifiedIndexScratch = index.Entries
	if storeio.IndexIsCanonical(index, &c.primaryUnifiedCanonicalWS) {
		return src, nil
	}
	if cap(c.primaryUnifiedCanonical) < len(src) {
		c.primaryUnifiedCanonical = make([]byte, 0, len(src))
	}
	canonicalScratch := c.primaryUnifiedCanonical[:0]
	out, err := storeio.AppendCanonicalIndexed(
		canonicalScratch, index,
		&c.primaryUnifiedCanonicalWS,
	)
	if err != nil {
		return nil, err
	}
	c.primaryUnifiedCanonical = out
	return out, nil
}

// canonicalPrimaryUnifiedOverlayValue applies the overlay's bounded inline
// admission. canonicalReady is the schemaless Put fast path's proof that src
// already came from canonicalPrimaryMutationValue; schema tables retain
// the old late-canonicalization path. Tape-dense or overflow values decline to
// the structural lane without repeating a parse for canonical-ready input.
func (c *Table) canonicalPrimaryUnifiedOverlayValue(
	src []byte, canonicalReady bool,
) ([]byte, bool, error) {
	if c == nil || c.overlay() == nil ||
		len(src) > c.options.InlineValueBytes {
		return nil, false, nil
	}
	if canonicalReady {
		return src, true, nil
	}
	canonical, err := c.canonicalPrimaryMutationValue(src)
	if err != nil {
		return nil, false, err
	}
	if len(canonical) > c.options.InlineValueBytes {
		return nil, false, nil
	}
	return canonical, true, nil
}

// tryPrimaryUnifiedOverlayPut publishes one inline compact-stripe insert or
// replacement as a bounded delta record.
//
// pressure asks the caller to checkpoint and retry; handled means the logical
// mutation is already published.
func (c *Table) tryPrimaryUnifiedOverlayPut(
	state *fileStoreState,
	route storeio.ResidentPrimaryRoute,
	lease *storeio.PageLease,
	key, src []byte,
	canonicalReady bool,
) (handled, created, pressure bool, err error) {
	overlay := c.overlay()
	if overlay == nil ||
		storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return false, false, false, nil
	}
	c.primaryUnifiedSeen = true
	c.recyclePrimaryUnifiedOverlayIfSafe()
	run := c.canHoldRunLocked(state)
	overlay.inParts = c.waitsInPartsLocked(state)
	stripe, ok := lease.CompactPrimaryStripe(c.storeID, route.Bucket)
	if !ok {
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	baseRank, baseFound := stripe.FindKey(key)
	largeUnindexed := stripe.Len() > storeio.CommonPrimaryLeafWideSlots ||
		!baseFound && stripe.Len() == storeio.CommonPrimaryLeafWideSlots &&
			!primarySlotGeometryMaintained(state.root)
	if largeUnindexed && primarySlotGeometryMaintained(state.root) {
		return false, false, false, nil
	}
	baseSlot, slotOK := uint8(0), largeUnindexed
	if !largeUnindexed {
		baseSlot, slotOK = stripe.PostingSlot(baseRank)
	}
	if baseFound && !slotOK {
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	current, disposition, overlaySlot, previousWide := overlay.lookupPendingDirectWithWide(
		route.Bucket, route.Hash, key,
	)
	bInfo := overlay.pendingBucketInfo(route.Bucket)
	found := baseFound
	stableSlot := baseSlot
	oldLen := 0
	var oldRaw []byte
	switch disposition {
	case primaryUnifiedOverlayValue:
		found = true
		stableSlot = overlaySlot
		oldLen = len(current)
		oldRaw = current
	case primaryUnifiedOverlayDeleted:
		found = false
		stableSlot = overlaySlot
	case primaryUnifiedOverlayMissing:
		if baseFound {
			if !largeUnindexed &&
				stripe.Len() == storeio.CommonPrimaryLeafWideSlots &&
				bInfo.active &&
				bInfo.insertSlots[baseSlot>>6]&(uint64(1)<<uint(baseSlot&63)) != 0 {
				return false, false, true, nil
			}
			if _, overflow := stripe.OverflowRef(baseRank); overflow {
				return false, false, false, nil
			}
			if c.primaryEpoch != nil ||
				route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes {
				var decoded bool
				c.overflowValueScratch, decoded = stripe.AppendValue(
					c.overflowValueScratch[:0], baseRank,
				)
				if !decoded {
					return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
				}
				oldLen = len(c.overflowValueScratch)
				oldRaw = c.overflowValueScratch
			} else {
				var lenOK bool
				oldLen, lenOK = stripe.ValueLength(baseRank)
				if !lenOK {
					return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
				}
			}
		}
	default:
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if largeUnindexed && disposition == primaryUnifiedOverlayMissing {
		stableSlot, slotOK = overlay.chooseLargeUnindexedSlot(
			route.Bucket, route.Hash,
		)
		if !slotOK {
			return false, false, true, nil
		}
	}
	// The leaf header carries its exact no-compression envelope. Accumulating
	// each pending mutation's exact delta lets growing values and inserts stay
	// on the O(document) lane whenever an all-trivial fold remains bounded.
	canonical, eligible, err :=
		c.canonicalPrimaryUnifiedOverlayValue(src, canonicalReady)
	if err != nil || !eligible {
		return false, false, false, err
	}
	// The maximum physical extent cannot absorb an adverse change in compact
	// stream or dictionary encoding. Only a byte-identical immutable-base Put is
	// provably safe there. Every other Put makes the leaf a run, which the next
	// fold may cut, or goes through the exact COW encoder while this bucket has
	// no pending delta; that can return the structural split signal immediately
	// instead of leaving Flush with an unsplittable overlay.
	full := route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes &&
		(!baseFound || disposition != primaryUnifiedOverlayMissing ||
			!bytes.Equal(canonical, oldRaw))
	if full && !run {
		return false, false, false, nil
	}
	pendingRaw, pendingRows := bInfo.rawBytes, bInfo.rows
	leafWasEmpty := stripe.Len()+pendingRows == 0
	countDelta := 0
	rawDelta := len(canonical) - oldLen
	if !found {
		countDelta = 1
		rawDelta = storeio.CommonPrimaryUnifiedInsertedTrivialBytes(
			key, len(canonical),
		)
		if rawDelta == 0 {
			return false, false, false, storeio.ErrInvalidWrite
		}
		if disposition == primaryUnifiedOverlayMissing && !largeUnindexed {
			var slotOK bool
			stableSlot, slotOK = stripe.ChooseInsertSlotHashed(
				route.Hash, bInfo.insertSlots,
			)
			if !slotOK {
				return false, false, false, nil
			}
		}
	}
	rowLimit := storeio.CommonPrimaryLeafWideSlots
	if largeUnindexed {
		rowLimit = storeio.CompactPrimaryStripeMaxRows
	}
	rows, payload := stripe.Len()+pendingRows+countDelta, stripe.EncodedPayloadBytes()+pendingRaw+rawDelta
	if rows > rowLimit && !(run && largeUnindexed) {
		return false, false, false, nil
	}
	if full || rows > rowLimit || payload > runPayload {
		if !run || len(key)+len(canonical) > runPayload/2 {
			return false, false, false, nil
		}
		// A leaf listed without the row of a failed write costs the fold a look.
		if !c.admitRunLocked(&overlay.runs, c.primaryRouter.Load(), route.Bucket, &stripe,
			payload, pendingRows+countDelta, len(key)) {
			return false, false, overlay.hasPending(), nil
		}
	}
	if state.root.Generation >= fileLogicalCutGenerationMask {
		return false, false, false, storeio.ErrGenerationOrder
	}
	if err := c.validatePrimaryUniquePut(
		canonical, found, route, stableSlot,
	); err != nil {
		return false, false, false, err
	}
	generation := state.root.Generation + 1
	if !c.primaryOverlayFoldFitsLocked(1) {
		return false, false, overlay.hasPending(), nil
	}
	prepared, err := overlay.prepareWithResolvedBucket(
		route.Bucket, route.Hash, generation, key, canonical,
		rawDelta, countDelta, primaryUnifiedOverlayPut, stableSlot,
		overlay.foldedLeafBytes(
			stripe.EncodedPayloadBytes(), bInfo.waiting+int64(len(key)+len(canonical)),
		), false,
		storeio.CommonPrimaryUnifiedScalarPatch{},
		true, previousWide,
		true, bInfo.slot, bInfo.found,
	)
	if err != nil {
		if !overlay.hasPending() {
			// Folded records may still be pinned by an old epoch reader. The
			// generation-aware lookup above makes them irrelevant to the current
			// base, so use the structural mutation lane rather than spinning on
			// an arena that cannot yet recycle.
			return false, false, false, nil
		}
		return false, false, true, nil
	}
	preparedExact, exactPressure, err :=
		c.preparePrimaryExactUnifiedMutation(
			route, oldRaw, canonical, false, found,
			stableSlot, stableSlot, generation,
		)
	if err != nil {
		return false, false, false, err
	}
	if exactPressure {
		return false, false, true, nil
	}
	// The journal-backed synchronous lane must make the canonical spelling
	// durable before the record becomes reader-visible. Buffered-visible adds
	// its grouped journal record after this function returns, exactly like the
	// existing COW publication.
	nextRoot := state.root
	nextRoot.Generation = generation
	if !found {
		nextRoot.DocumentCount++
	}
	held, err := c.journalOverlayMutationLocked(false, key, canonical, nextRoot)
	if err != nil {
		c.unwindPrimaryExactPrepared(&preparedExact)
		return false, false, false, err
	}

	c.snapshotGate.Lock()
	c.beginReaderFence()
	overlay.publish(prepared)
	overlay.stampDirectSlot(prepared.index)
	c.installPrimaryExactInRAMLocked(preparedExact)
	router := c.primaryRouter.Load()
	if !found && leafWasEmpty && router.ClearEmpty(route) {
		c.removePrimaryEmptyLeaf()
	}
	c.publishOverlayMutationLocked(held, 1, state, nextRoot)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	return true, !found, false, nil
}

// tryPrimaryUnifiedOverlayDelete publishes a compact-stripe tombstone as one
// bounded delta record.
func (c *Table) tryPrimaryUnifiedOverlayDelete(
	state *fileStoreState,
	route storeio.ResidentPrimaryRoute,
	lease *storeio.PageLease,
	key []byte,
) (handled, deleted, pressure bool, err error) {
	overlay := c.overlay()
	if overlay == nil ||
		storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return false, false, false, nil
	}
	c.primaryUnifiedSeen = true
	c.recyclePrimaryUnifiedOverlayIfSafe()
	overlay.inParts = c.waitsInPartsLocked(state)
	stripe, ok := lease.CompactPrimaryStripe(c.storeID, route.Bucket)
	if !ok {
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	largeUnindexed := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
	if largeUnindexed && primarySlotGeometryMaintained(state.root) {
		return false, false, false, nil
	}
	baseRank, baseFound := stripe.FindKey(key)
	baseSlot, slotOK := uint8(0), largeUnindexed
	if !largeUnindexed {
		baseSlot, slotOK = stripe.PostingSlot(baseRank)
	}
	if baseFound && !slotOK {
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	current, disposition, overlaySlot, previousWide := overlay.lookupPendingDirectWithWide(
		route.Bucket, route.Hash, key,
	)
	bInfo := overlay.pendingBucketInfo(route.Bucket)
	stableSlot := baseSlot
	oldLen := 0
	var oldRaw []byte
	switch disposition {
	case primaryUnifiedOverlayValue:
		stableSlot = overlaySlot
		oldLen = len(current)
		oldRaw = current
	case primaryUnifiedOverlayDeleted:
		return true, false, false, nil
	case primaryUnifiedOverlayMissing:
		if !baseFound {
			return true, false, false, nil
		}
		if !largeUnindexed &&
			stripe.Len() == storeio.CommonPrimaryLeafWideSlots &&
			bInfo.active &&
			bInfo.insertSlots[baseSlot>>6]&(uint64(1)<<uint(baseSlot&63)) != 0 {
			return false, false, true, nil
		}
		if _, overflow := stripe.OverflowRef(baseRank); overflow {
			return false, false, false, nil
		}
		if c.primaryEpoch != nil {
			var decoded bool
			c.overflowValueScratch, decoded = stripe.AppendValue(
				c.overflowValueScratch[:0], baseRank,
			)
			if !decoded {
				return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			oldLen = len(c.overflowValueScratch)
			oldRaw = c.overflowValueScratch
		} else {
			var lenOK bool
			oldLen, lenOK = stripe.ValueLength(baseRank)
			if !lenOK {
				return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
			}
		}
	default:
		return false, false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if largeUnindexed && disposition == primaryUnifiedOverlayMissing {
		stableSlot, slotOK = overlay.chooseLargeUnindexedSlot(
			route.Bucket, route.Hash,
		)
		if !slotOK {
			return false, false, true, nil
		}
	}
	pendingRaw, pendingRows := bInfo.rawBytes, bInfo.rows
	rawDelta := -storeio.CommonPrimaryUnifiedInsertedTrivialBytes(key, oldLen)
	if rawDelta == 0 ||
		stripe.Len()+pendingRows-1 < 0 ||
		stripe.EncodedPayloadBytes()+pendingRaw+rawDelta < 0 {
		return false, false, false, nil
	}
	becomesEmpty := stripe.Len()+pendingRows-1 == 0
	if state.root.Generation >= fileLogicalCutGenerationMask {
		return false, false, false, storeio.ErrGenerationOrder
	}
	generation := state.root.Generation + 1
	if !c.primaryOverlayFoldFitsLocked(1) {
		return false, false, overlay.hasPending(), nil
	}
	prepared, err := overlay.prepareWithResolvedBucket(
		route.Bucket, route.Hash, generation, key, nil,
		rawDelta, -1, primaryUnifiedOverlayDelete, stableSlot,
		overlay.foldedLeafBytes(
			stripe.EncodedPayloadBytes(), bInfo.waiting+int64(len(key)),
		), false,
		storeio.CommonPrimaryUnifiedScalarPatch{},
		true, previousWide,
		true, bInfo.slot, bInfo.found,
	)
	if err != nil {
		if !overlay.hasPending() {
			return false, false, false, nil
		}
		return false, false, true, nil
	}
	preparedExact, exactPressure, err :=
		c.preparePrimaryExactUnifiedMutation(
			route, oldRaw, nil, true, true,
			stableSlot, stableSlot, generation,
		)
	if err != nil {
		return false, false, false, err
	}
	if exactPressure {
		return false, false, true, nil
	}
	if state.root.DocumentCount == 0 {
		c.unwindPrimaryExactPrepared(&preparedExact)
		return false, false, false, storeio.ErrInvalidWrite
	}
	nextRoot := state.root
	nextRoot.Generation = generation
	nextRoot.DocumentCount--
	held, err := c.journalOverlayMutationLocked(true, key, nil, nextRoot)
	if err != nil {
		c.unwindPrimaryExactPrepared(&preparedExact)
		return false, false, false, err
	}

	c.snapshotGate.Lock()
	c.beginReaderFence()
	overlay.publish(prepared)
	overlay.stampDirectSlot(prepared.index)
	c.installPrimaryExactInRAMLocked(preparedExact)
	router := c.primaryRouter.Load()
	if becomesEmpty && router.MarkEmpty(route) {
		c.primaryEmptyLeaves.Add(1)
	}
	c.publishOverlayMutationLocked(held, 1, state, nextRoot)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	return true, true, false, nil
}

// preparePrimaryUnifiedOverlayParentsLocked converts the overlay's dirty
// bucket set into the parent-route descriptors the existing checkpoint
// materializer already knows how to rewrite. The leaf handle remains the
// durable base; the materializer detects the dirty bucket and encodes its
// merged compact VCS1 image directly into the transaction.
//
// A limit other than 0 stops at the bucket whose reserved bytes reach it.
func (c *Table) preparePrimaryUnifiedOverlayParentsLocked(
	state *fileStoreState, limit uint64,
) error {
	overlay := c.overlay()
	if overlay == nil || !overlay.hasPending() {
		return nil
	}
	if overlay.runs.count != 0 {
		return c.flushWaitingRunsLocked()
	}
	leaves, err := overlay.appendWaitingLeaves(c.waitingLeaves[:0])
	c.waitingLeaves = leaves
	if err != nil {
		return err
	}
	router := c.primaryRouter.Load()
	if router == nil || router.Generation() != state.root.Generation {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	// With no previously staged parents the distinct bucket count is the
	// exact reservation. Mixed batches can overlap and still admit per key.
	if limit != 0 {
		leaves = overlay.firstLeaves(leaves, limit)
	}
	if len(c.primaryPendingParents) == 0 && !c.reservePrimaryParents(len(leaves)) {
		return storeio.ErrCheckpointRequired
	}
	for _, leaf := range leaves {
		if c.primaryPendingParentIndex(leaf.bucket) >= 0 {
			continue
		}
		if !c.reservePrimaryParents(len(c.primaryPendingParents) + 1) {
			return storeio.ErrCheckpointRequired
		}
		resident, ok := router.Route(leaf.key)
		if !ok || resident.Bucket != leaf.bucket {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		var path filePrimaryMutationPath
		if err := c.acquirePrimaryRoutingPath(
			&path, state, leaf.key, resident,
		); err != nil {
			return err
		}
		pending := filePrimaryPendingParentFromPath(resident, &path)
		pending.volatileRef = resident.Ref
		path.Release()
		c.primaryPendingParents = append(c.primaryPendingParents, pending)
		c.primaryPendingParentsNonEmpty.Store(true)
	}
	return nil
}

// A journal sync protects the overlay before publication. Keep the physical
// base immutable and pack the cumulative count difference with the generation.
// When either field overflows, publish the complete logical root instead.
func (c *Table) prepareOverlayPublication(state *fileStoreState, root storeio.StateRoot) (*fileStoreState, uint64) {
	if c.useSyncPointCut() {
		base := c.state.Load().root.DocumentCount
		delta := int(root.DocumentCount - base)
		if count, ok := fileLogicalDocumentCount(base, delta); ok && count == root.DocumentCount {
			if cut, ok := packFileLogicalCut(root.Generation, delta); ok {
				return nil, cut
			}
		}
	}
	return c.nextFileState(root, state.fileEnd, state.freeHead), 0
}

// Called under snapshotGate and the reader fence after the router and indexes agree.
func (c *Table) publishOverlayState(state *fileStoreState, cut, generation uint64) {
	if state == nil {
		c.checkRowChanges(generation)
		c.pageValidator.advanceGeneration(generation)
		c.writerCut.Store(cut)
		c.logicalCut.Store(cut)
		return
	}
	c.pageValidator.update(state)
	c.publishFileState(state)
}

const (
	asciiCanonMaxDepth   = 4
	asciiCanonMaxMembers = 16
	asciiCanonMaxNodes   = 32
	asciiCanonMaxBytes   = 65535
)

type asciiCanonMember struct {
	keyStart uint16
	keyEnd   uint16
	valStart uint16
	valEnd   uint16
	childIdx int16 // >= 0: index into objs[] for nested object; -1: primitive/array
	kind     uint8 // 0: primitive/array, 1: object
}

type asciiCanonNode struct {
	first uint8
	count uint8
}

type asciiCanonState struct {
	members [asciiCanonMaxNodes]asciiCanonMember
	objs    [8]asciiCanonNode
	nMem    int
	nObj    int
}

// tryCanonicalizeASCIIObject validates and canonicalizes a compact (no
// whitespace) printable-ASCII JSON object in a single byte scan with 8-byte
// SWAR string scanning and zero heap allocations.
//
// If ok && isCanon, src is already strictly canonical and callers may return src
// without copying. If ok && !isCanon, dst holds the exact canonical bytes
// matching storeio.IndexIsCanonical / AppendCanonicalIndexed (stable key sort
// preserving duplicate-key order). Any escape, non-ASCII byte, whitespace,
// control byte, syntax error, or structural limit returns ok=false for exact
// fallback to vibejson.
func tryCanonicalizeASCIIObject(dst, src []byte, maxDepth int) (out []byte, isCanon, ok bool) {
	if len(src) < 2 || len(src) > asciiCanonMaxBytes || src[0] != '{' || src[len(src)-1] != '}' || maxDepth < 1 {
		return dst, false, false
	}
	var st asciiCanonState
	rootIdx, end, allSorted, valid := st.parseObject(src, 0, 1, maxDepth)
	if !valid || end != len(src) {
		return dst, false, false
	}
	if allSorted {
		return src, true, true
	}
	if cap(dst) < len(src) {
		dst = make([]byte, 0, len(src))
	}
	dst = st.emitObject(dst[:0], src, rootIdx)
	return dst, false, true
}

func scanPlainASCIIStringSWAR(src []byte, pos int) (end int, ok bool) {
	i := pos + 1 // skip opening '"'
	for i+8 <= len(src) {
		w := binary.LittleEndian.Uint64(src[i : i+8])
		// Reject any non-ASCII byte (>= 0x80) or control byte (< 0x20).
		if (w & 0x8080808080808080) != 0 {
			return 0, false
		}
		if ((w - 0x2020202020202020) & ^w & 0x8080808080808080) != 0 {
			return 0, false
		}
		// Detect '"' (0x22) or '\\' (0x5c) in any of the 8 lanes.
		xq := w ^ 0x2222222222222222
		hasQ := (xq - 0x0101010101010101) & ^xq & 0x8080808080808080
		xb := w ^ 0x5c5c5c5c5c5c5c5c
		hasB := (xb - 0x0101010101010101) & ^xb & 0x8080808080808080
		if (hasQ | hasB) != 0 {
			break
		}
		i += 8
	}
	for i < len(src) {
		b := src[i]
		if b == '"' {
			return i + 1, true
		}
		if b < 0x20 || b >= 0x80 || b == '\\' {
			return 0, false
		}
		i++
	}
	return 0, false
}

func validateASCIINumber(src []byte, pos int) (end int, ok bool) {
	i := pos
	if i < len(src) && src[i] == '-' {
		i++
	}
	if i >= len(src) {
		return 0, false
	}
	if src[i] == '0' {
		i++
	} else if src[i] >= '1' && src[i] <= '9' {
		i++
		for i < len(src) && src[i] >= '0' && src[i] <= '9' {
			i++
		}
	} else {
		return 0, false
	}
	if i < len(src) && src[i] == '.' {
		i++
		if i >= len(src) || src[i] < '0' || src[i] > '9' {
			return 0, false
		}
		for i < len(src) && src[i] >= '0' && src[i] <= '9' {
			i++
		}
	}
	if i < len(src) && (src[i] == 'e' || src[i] == 'E') {
		i++
		if i < len(src) && (src[i] == '+' || src[i] == '-') {
			i++
		}
		if i >= len(src) || src[i] < '0' || src[i] > '9' {
			return 0, false
		}
		for i < len(src) && src[i] >= '0' && src[i] <= '9' {
			i++
		}
	}
	return i, true
}

func (st *asciiCanonState) parseObject(src []byte, pos, depth, maxDepth int) (objIdx int, end int, allSorted bool, ok bool) {
	if pos >= len(src) || src[pos] != '{' || st.nObj >= len(st.objs) {
		return 0, 0, false, false
	}
	objIdx = st.nObj
	st.nObj++
	first := st.nMem
	i := pos + 1
	if i < len(src) && src[i] == '}' {
		st.objs[objIdx] = asciiCanonNode{first: uint8(first), count: 0}
		return objIdx, i + 1, true, true
	}
	// Reserve contiguous member slots for this object; nested objects allocate
	// after this object finishes parsing? No: to keep members contiguous per
	// object without shifting, store nested objects only via childIdx and keep
	// a small local buffer copied to st.members on close!
	var local [asciiCanonMaxMembers]asciiCanonMember
	count := 0
	allSorted = true
	var prevKey []byte
	for {
		if count >= asciiCanonMaxMembers || i >= len(src) || src[i] != '"' {
			return 0, 0, false, false
		}
		kStart := i + 1
		kEnd, strOK := scanPlainASCIIStringSWAR(src, i)
		if !strOK || kEnd >= len(src) || src[kEnd] != ':' {
			return 0, 0, false, false
		}
		curKey := src[kStart : kEnd-1]
		if count > 0 && bytes.Compare(prevKey, curKey) > 0 {
			allSorted = false
		}
		prevKey = curKey
		vStart := kEnd + 1
		var vEnd int
		var childIdx int16 = -1
		var kind uint8
		var vSorted, vOK bool
		if vStart >= len(src) {
			return 0, 0, false, false
		}
		switch src[vStart] {
		case '"':
			vEnd, vOK = scanPlainASCIIStringSWAR(src, vStart)
			vSorted = true
		case '{':
			if depth >= maxDepth {
				return 0, 0, false, false
			}
			var ci int
			ci, vEnd, vSorted, vOK = st.parseObject(src, vStart, depth+1, maxDepth)
			childIdx = int16(ci)
			kind = 1
		case '[':
			if depth >= maxDepth {
				return 0, 0, false, false
			}
			vEnd, vSorted, vOK = st.parseFlatArray(src, vStart, depth+1, maxDepth)
			kind = 2
		case 't':
			if vStart+4 <= len(src) && string(src[vStart:vStart+4]) == "true" {
				vEnd, vSorted, vOK = vStart+4, true, true
			}
		case 'f':
			if vStart+5 <= len(src) && string(src[vStart:vStart+5]) == "false" {
				vEnd, vSorted, vOK = vStart+5, true, true
			}
		case 'n':
			if vStart+4 <= len(src) && string(src[vStart:vStart+4]) == "null" {
				vEnd, vSorted, vOK = vStart+4, true, true
			}
		case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
			vEnd, vOK = validateASCIINumber(src, vStart)
			vSorted = true
		}
		if !vOK || vEnd >= len(src) {
			return 0, 0, false, false
		}
		if !vSorted {
			allSorted = false
		}
		local[count] = asciiCanonMember{
			keyStart: uint16(kStart),
			keyEnd:   uint16(kEnd - 1),
			valStart: uint16(vStart),
			valEnd:   uint16(vEnd),
			childIdx: childIdx,
			kind:     kind,
		}
		count++
		i = vEnd
		if src[i] == ',' {
			i++
			continue
		}
		if src[i] == '}' {
			i++
			break
		}
		return 0, 0, false, false
	}
	if st.nMem+count > len(st.members) {
		return 0, 0, false, false
	}
	base := st.nMem
	st.nMem += count
	copy(st.members[base:base+count], local[:count])
	st.objs[objIdx] = asciiCanonNode{first: uint8(base), count: uint8(count)}
	return objIdx, i, allSorted, true
}

// parseFlatArray validates an array of plain ASCII primitives (strings,
// numbers, booleans, null) with zero whitespace or escapes. Any nested object
// or array returns ok=false so vibejson handles it.
func (st *asciiCanonState) parseFlatArray(src []byte, pos, depth, maxDepth int) (end int, sorted bool, ok bool) {
	i := pos + 1
	if i < len(src) && src[i] == ']' {
		return i + 1, true, true
	}
	for {
		if i >= len(src) {
			return 0, false, false
		}
		switch src[i] {
		case '"':
			i, ok = scanPlainASCIIStringSWAR(src, i)
		case 't':
			if i+4 <= len(src) && string(src[i:i+4]) == "true" {
				i += 4
				ok = true
			} else {
				return 0, false, false
			}
		case 'f':
			if i+5 <= len(src) && string(src[i:i+5]) == "false" {
				i += 5
				ok = true
			} else {
				return 0, false, false
			}
		case 'n':
			if i+4 <= len(src) && string(src[i:i+4]) == "null" {
				i += 4
				ok = true
			} else {
				return 0, false, false
			}
		case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
			i, ok = validateASCIINumber(src, i)
		default:
			return 0, false, false
		}
		if !ok || i >= len(src) {
			return 0, false, false
		}
		if src[i] == ',' {
			i++
			continue
		}
		if src[i] == ']' {
			return i + 1, true, true
		}
		return 0, false, false
	}
}

func (st *asciiCanonState) emitObject(dst, src []byte, objIdx int) []byte {
	node := st.objs[objIdx]
	count := int(node.count)
	if count == 0 {
		return append(dst, '{', '}')
	}
	members := st.members[int(node.first) : int(node.first)+count]
	// Stable insertion sort (preserves duplicate-key sequence order).
	for a := 1; a < count; a++ {
		cur := members[a]
		curKey := src[cur.keyStart:cur.keyEnd]
		b := a - 1
		for b >= 0 {
			pk := src[members[b].keyStart:members[b].keyEnd]
			if len(pk) > 0 && len(curKey) > 0 && pk[0] != curKey[0] {
				if pk[0] < curKey[0] {
					break
				}
			} else if bytes.Compare(pk, curKey) <= 0 {
				break
			}
			members[b+1] = members[b]
			b--
		}
		members[b+1] = cur
	}
	dst = append(dst, '{')
	for m := range count {
		if m > 0 {
			dst = append(dst, ',')
		}
		mem := members[m]
		dst = append(dst, '"')
		dst = append(dst, src[mem.keyStart:mem.keyEnd]...)
		dst = append(dst, '"', ':')
		if mem.kind == 1 {
			dst = st.emitObject(dst, src, int(mem.childIdx))
		} else {
			dst = append(dst, src[mem.valStart:mem.valEnd]...)
		}
	}
	return append(dst, '}')
}
