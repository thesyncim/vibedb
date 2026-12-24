package durable

import (
	"bytes"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// FieldDeltaOp selects a direct top-level integer field mutation.
type FieldDeltaOp uint8

const (
	// FieldDeltaAddInt64 adds operand to the existing integer field using
	// checked int64 arithmetic. Overflow returns handled=false so callers fall
	// back to the general SQL path and report range error 22003.
	FieldDeltaAddInt64 FieldDeltaOp = iota
	// FieldDeltaSetInt64 replaces the existing integer field with operand.
	FieldDeltaSetInt64
)

// UpdateJSONIntFieldDirect applies a single-key top-level canonical integer
// field mutation directly on an ordered-primary overlay table when the caller
// has proved the mutated column is not indexed, not part of the primary key,
// and not read by any generated column, check constraint, foreign key, EXCLUDE
// constraint, or trigger.
//
// It splices the decimal literal directly inside reusable table scratch with
// zero JSON AST construction and skips secondary-index posting diffs because
// key, stable posting slot, and every indexed column remain byte-identical.
// Durability matches ordinary Put: on the sync-journal lane it appends the
// standard canonical redo record to the RecoveryJournal and syncs using the
// table's configured WAL sync method (fsync or fsync_writethrough) before
// publishing the next immutable generation under the reader fence.
//
// Returns handled=false with zero side effects whenever any precondition is
// not met, letting the caller fall back cleanly to the general SQL path.
func (c *Table) UpdateJSONIntFieldDirect(
	key []byte,
	fieldKey []byte,
	op FieldDeltaOp,
	operand int64,
) (handled bool, updated bool, err error) {
	if c == nil || len(key) == 0 || len(fieldKey) < 3 ||
		fieldKey[0] != '"' || fieldKey[len(fieldKey)-1] != ':' ||
		c.options.OpaqueValues || c.isColumnar() || c.onlineIndexBuild.Load() {
		return false, false, nil
	}
	if len(key) > c.options.MaxKeyBytes || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return false, false, nil
	}
	if !c.syncJournalLane() || c.journal == nil || c.journalReplaying || c.journalBypass {
		return false, false, nil
	}

	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed || c.PersistenceError() != nil || c.onlineIndexBuild.Load() ||
		!c.syncJournalLane() || c.journal == nil || c.journalReplaying || c.journalBypass ||
		c.primaryUnifiedOverlay == nil || len(c.primaryPendingParents) != 0 {
		return false, false, nil
	}
	view, vok := c.writerLogicalView()
	if !vok || view.state == nil {
		return false, false, nil
	}
	planningState := view.planningState()
	state := &planningState
	router := c.primaryRouter.Load()
	if router == nil || state.root.PrimaryRoot == (storeio.PageRef{}) ||
		state.root.Generation >= fileLogicalCutGenerationMask {
		return false, false, nil
	}
	route, routeErr := c.currentPrimaryResidentRoute(state, key)
	if routeErr != nil {
		return false, false, nil
	}
	if route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes {
		return false, false, nil
	}
	lease, acquireErr := router.AcquireLeaf(c.cache, route)
	if acquireErr != nil {
		return false, false, acquireErr
	}
	defer lease.Release()

	overlay := c.primaryUnifiedOverlay
	if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return false, false, nil
	}
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), c.storeID, route.Bucket,
	)
	if !ok {
		return false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	largeUnindexed := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
	if largeUnindexed && primarySlotGeometryMaintained(state.root) {
		return false, false, nil
	}

	c.primaryUnifiedSeen = true
	c.recyclePrimaryUnifiedOverlayIfSafe()

	baseRank, baseFound := stripe.FindKey(key)
	baseSlot, slotOK := uint8(0), largeUnindexed
	if !largeUnindexed && baseFound {
		baseSlot, slotOK = stripe.PostingSlot(baseRank)
		if !slotOK {
			return false, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
	}
	current, disposition, overlaySlot, previousWide := overlay.lookupPendingWithWide(
		route.Bucket, route.Hash, key,
	)
	var oldRaw []byte
	stableSlot := baseSlot
	switch disposition {
	case primaryUnifiedOverlayValue:
		oldRaw = current
		stableSlot = overlaySlot
	case primaryUnifiedOverlayDeleted:
		return true, false, nil
	case primaryUnifiedOverlayMissing:
		if !baseFound {
			return true, false, nil
		}
		if _, overflow := stripe.OverflowRef(baseRank); overflow {
			return false, false, nil
		}
		var decoded bool
		c.overflowValueScratch, decoded = stripe.AppendValue(
			c.overflowValueScratch[:0], baseRank,
		)
		if !decoded {
			return false, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		oldRaw = c.overflowValueScratch
	default:
		return false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}

	if cap(c.primaryUnifiedCanonical) < len(oldRaw)+24 {
		c.primaryUnifiedCanonical = make([]byte, 0, len(oldRaw)+24)
	}
	newDoc, unchanged, spliced := spliceCanonicalJSONIntField(
		c.primaryUnifiedCanonical[:0], oldRaw, fieldKey, op, operand,
	)
	if !spliced {
		return false, false, nil
	}
	c.primaryUnifiedCanonical = newDoc
	if unchanged {
		return true, true, nil
	}
	if len(newDoc) > c.options.InlineValueBytes {
		return false, false, nil
	}

	bInfo := overlay.pendingBucketInfo(route.Bucket)
	rawDelta := len(newDoc) - len(oldRaw)
	if stripe.EncodedPayloadBytes()+bInfo.rawBytes+rawDelta >
		storeio.CommonPrimaryLeafMaxExtentBytes-storeio.PageHeaderSize-storeio.PageTrailerSize {
		return false, false, nil
	}
	if !c.primaryOverlayFoldFitsLocked(1) {
		return false, false, nil
	}
	hdr := c.journal.Header()
	maxCap := c.journal.MaxCapacity()
	padded := storeio.RecoveryRecordPaddedSize(hdr.SectorSize, len(key), len(newDoc))
	cursor := c.journal.Cursor()
	if padded <= 0 || cursor > maxCap || uint64(padded) > maxCap-cursor {
		return false, false, nil
	}

	generation := state.root.Generation + 1
	prepared, prepErr := overlay.prepareWithResolvedBucket(
		route.Bucket, route.Hash, generation, key, newDoc,
		rawDelta, 0, primaryUnifiedOverlayPut, stableSlot,
		overlay.maxLeafBytes, true,
		storeio.CommonPrimaryUnifiedScalarPatch{},
		true, previousWide,
		true, bInfo.slot, bInfo.found,
	)
	if prepErr != nil {
		return false, false, nil
	}
	if err := c.journalBeforePublishLocked(
		false, generation, key, newDoc,
	); err != nil {
		return false, false, err
	}
	nextRoot := state.root
	nextRoot.Generation = generation
	nextState, cut := c.prepareOverlayPublication(state, nextRoot)

	c.snapshotGate.Lock()
	c.beginReaderFence()
	overlay.publish(prepared)
	router.AdvanceGeneration(generation)
	c.publishOverlayState(nextState, cut, generation)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	return true, true, nil
}

// spliceCanonicalJSONIntField locates top-level fieldKey (formatted `"name":`)
// inside a canonical JSON object, applies op to its base-10 signed int64 token,
// and appends the updated canonical object into dst with zero allocations.
// Returns spliced=false for any non-object, nested key collision, non-integer
// literal, malformed escape, or checked int64 overflow.
func spliceCanonicalJSONIntField(
	dst, doc, fieldKey []byte,
	op FieldDeltaOp,
	operand int64,
) (out []byte, unchanged bool, spliced bool) {
	n := len(doc)
	if n < 2 || doc[0] != '{' || doc[n-1] != '}' {
		return dst, false, false
	}
	i := 1
	for i < n-1 {
		if doc[i] != '"' {
			return dst, false, false
		}
		keyStart := i
		i++
		for i < n && doc[i] != '"' {
			if doc[i] == '\\' {
				i += 2
				continue
			}
			i++
		}
		if i+1 >= n || doc[i] != '"' || doc[i+1] != ':' {
			return dst, false, false
		}
		keyEnd := i + 2
		valStart := keyEnd
		matched := bytes.Equal(doc[keyStart:keyEnd], fieldKey)
		if matched {
			valEnd := valStart
			if valEnd >= n {
				return dst, false, false
			}
			if doc[valEnd] == '-' {
				valEnd++
			}
			digitsStart := valEnd
			for valEnd < n && doc[valEnd] >= '0' && doc[valEnd] <= '9' {
				valEnd++
			}
			if valEnd == digitsStart || valEnd >= n {
				return dst, false, false
			}
			// Reject floats, exponents, strings, booleans, nulls, or trailing tokens.
			if doc[valEnd] != ',' && doc[valEnd] != '}' {
				return dst, false, false
			}
			// Reject leading zeros (e.g. 00, -01).
			if valEnd-digitsStart > 1 && doc[digitsStart] == '0' {
				return dst, false, false
			}
			oldVal, ok := parseStrictInt64ASCII(doc[valStart:valEnd])
			if !ok {
				return dst, false, false
			}
			var newVal int64
			switch op {
			case FieldDeltaAddInt64:
				if (operand > 0 && oldVal > math.MaxInt64-operand) ||
					(operand < 0 && oldVal < math.MinInt64-operand) {
					return dst, false, false
				}
				newVal = oldVal + operand
			case FieldDeltaSetInt64:
				newVal = operand
			default:
				return dst, false, false
			}
			if newVal == oldVal {
				return dst, true, true
			}
			dst = append(dst, doc[:valStart]...)
			dst = strconv.AppendInt(dst, newVal, 10)
			dst = append(dst, doc[valEnd:]...)
			return dst, false, true
		}

		// Skip non-matching value cleanly (strings with escapes, nested objects/arrays, scalars).
		next, ok := skipCanonicalJSONValue(doc, valStart)
		if !ok || next >= n {
			return dst, false, false
		}
		if doc[next] == ',' {
			i = next + 1
			continue
		}
		if doc[next] == '}' && next == n-1 {
			return dst, false, false
		}
		return dst, false, false
	}
	return dst, false, false
}

func parseStrictInt64ASCII(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if len(b) == 1 {
			return 0, false
		}
	}
	var u uint64
	const maxPos = uint64(math.MaxInt64)
	const maxNeg = uint64(math.MaxInt64) + 1
	for ; i < len(b); i++ {
		d := b[i] - '0'
		if d > 9 {
			return 0, false
		}
		if u > (maxNeg-uint64(d))/10 {
			return 0, false
		}
		u = u*10 + uint64(d)
	}
	if neg {
		if u > maxNeg {
			return 0, false
		}
		if u == maxNeg {
			return math.MinInt64, true
		}
		return -int64(u), true
	}
	if u > maxPos {
		return 0, false
	}
	return int64(u), true
}

func skipCanonicalJSONValue(doc []byte, i int) (int, bool) {
	n := len(doc)
	if i >= n {
		return 0, false
	}
	switch doc[i] {
	case '"':
		i++
		for i < n {
			c := doc[i]
			if c == '"' {
				return i + 1, true
			}
			if c == '\\' {
				i += 2
				continue
			}
			i++
		}
		return 0, false
	case '{', '[':
		depth := 1
		i++
		for i < n && depth > 0 {
			c := doc[i]
			switch c {
			case '"':
				i++
				for i < n {
					sc := doc[i]
					if sc == '"' {
						i++
						break
					}
					if sc == '\\' {
						i += 2
						continue
					}
					i++
				}
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
			i++
		}
		if depth != 0 {
			return 0, false
		}
		return i, true
	default:
		for i < n && doc[i] != ',' && doc[i] != '}' && doc[i] != ']' {
			i++
		}
		return i, true
	}
}
