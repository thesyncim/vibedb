package durable

import (
	"bytes"
	"fmt"
	mathbits "math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

// appendPrimaryUniqueDocumentTerm extracts the full-arity canonical unique term
// for constraint enforcement. Any container at any indexed column is rejected
// with store.ErrIndexScalar; any missing or NULL column exempts the row from
// uniqueness enforcement (returning present=false), while the physical exact
// index still indexes its longest leading scalar prefix for prefix scans.
func appendPrimaryUniqueDocumentTerm(
	dst []byte,
	components []storeio.IndexTermComponent,
	exact *store.ExactIndex,
	vrtSchema *TypedTupleSchema,
	raw []byte,
) ([]byte, bool, error) {
	if vrtSchema != nil && IsTypedTuple(raw) {
		return appendVRT1ExactTermWithMode(dst, components, exact, vrtSchema, raw, true)
	}
	present := true
	hasNull := false
	for i := 0; i < int(exact.N); i++ {
		value, found, err := exact.Paths[i].GetRawTrusted(raw)
		if err != nil {
			return dst, false, err
		}
		if !found {
			present = false
			continue
		}
		component, ok := primaryExactComponent(value)
		if !ok {
			return dst, false, fmt.Errorf(
				"%w: unique index path %q resolves to a container",
				store.ErrIndexScalar, exact.Specs[i],
			)
		}
		if component.Kind == storeio.IndexTermNull {
			hasNull = true
		}
		components[i] = component
	}
	if !present || hasNull {
		return dst, false, nil
	}
	key, ok := storeio.AppendIndexTermKey(dst, components[:exact.N])
	if !ok {
		return dst, false, fmt.Errorf(
			"%w: exact term exceeds ordered-primary bound",
			ErrPrimaryCutoverUnsupported,
		)
	}
	return key, true, nil
}

type primaryUniqueTermSpan struct {
	offset int
	length int
}

// uniqueReplayed reports whether Open replays rows that were checked when they
// were written. Over leaves of an interrupted checkpoint, which can be newer
// than the row, a check would find values that another row got only later.
func (c *Table) uniqueReplayed() bool {
	return c.journalReplaying && (c.primaryUniqueReplayValidated || c.replayingPartialFold)
}

// validatePrimaryUniquePutCurrent performs unique admission before a Put opens
// or expands the routed compact leaf. A highly compressed leaf can be larger
// than the bounded raw mutation workspace; a conflicting value must still be
// rejected as a constraint violation rather than first failing an unnecessary
// structural split. The current posting lookup supplies the existing row's
// stable slot so a replacement may retain its own terms.
func (c *Table) validatePrimaryUniquePutCurrent(
	key, src []byte,
	resident storeio.ResidentPrimaryRoute,
) error {
	if len(c.options.uniqueIndexIDs) == 0 ||
		c.uniqueReplayed() {
		return nil
	}
	tileID, postingBits, found, err := c.primaryUniqueCurrentPosting(key)
	if err != nil {
		return err
	}
	oldSlot := uint8(0)
	if found {
		if postingBits == 0 || postingBits&(postingBits-1) != 0 ||
			storeio.BucketID(tileID>>2) != resident.Bucket {
			return storeio.ErrPrimaryExactIndexCorrupt
		}
		oldSlot = uint8((tileID&3)<<6) |
			uint8(mathbits.TrailingZeros64(postingBits))
	}
	return c.validatePrimaryUniquePut(src, found, resident, oldSlot)
}

// validatePrimaryUniquePut checks one canonical final document against the
// current exact-index epoch while the table writer is held. A replacement
// may retain its own current posting; every other live bit is a conflict.
func (c *Table) validatePrimaryUniquePut(
	src []byte,
	found bool,
	resident storeio.ResidentPrimaryRoute,
	oldSlot uint8,
) error {
	if c.uniqueReplayed() {
		return nil
	}
	indexIDs := c.options.uniqueIndexIDs
	if len(indexIDs) == 0 {
		return nil
	}
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	vrtSchema := c.TypedTupleSchema()
	for _, indexID := range indexIDs {
		exact := c.options.indexes[indexID]
		term, present, termErr := appendPrimaryUniqueDocumentTerm(
			canonical[:0], components[:], exact, vrtSchema, src,
		)
		if termErr != nil {
			return termErr
		}
		if !present {
			continue
		}
		ignoredTile := ^uint32(0)
		ignoredBits := uint64(0)
		if found {
			ignoredTile = uint32(resident.Bucket)<<2 | uint32(oldSlot>>6)
			ignoredBits = uint64(1) << uint(oldSlot&63)
		}
		if err := c.rejectPrimaryUniqueTermConflict(
			indexID, term, ignoredTile, ignoredBits, nil,
		); err != nil {
			return err
		}
	}
	return nil
}

// validatePrimaryUniqueRecoveryBatch validates one oversized atomic journal
// record as a final image before its entries are replayed one at a time. Every
// current posting owned by an affected primary key is subtracted, so swaps and
// cycles are admitted; duplicate final terms and conflicts with untouched rows
// remain violations. Open recomputes this certificate on every replay attempt.
func (c *Table) validatePrimaryUniqueRecoveryBatch(
	entries []storeio.RecoveryBatchEntry,
) error {
	indexIDs := c.options.uniqueIndexIDs
	if len(indexIDs) == 0 {
		return nil
	}
	var (
		ignored   uniqueIgnoredSet
		spansBuf  [16]primaryUniqueTermSpan
		arenaBuf  [512]byte
		workspace IndexWorkspace
		maskBuf   [2]store.Mask
	)
	defer workspace.Release()
	for i := range entries {
		kind := entries[i].Kind
		if kind != storeio.RecoveryRecordKindPut &&
			kind != storeio.RecoveryRecordKindDelete &&
			kind != storeio.RecoveryRecordKindFieldDelta {
			return fmt.Errorf(
				"%w: unknown replay kind %d",
				storeio.ErrRecoveryJournalRecord, kind,
			)
		}
		if kind == storeio.RecoveryRecordKindFieldDelta {
			continue
		}
		tileID, bits, found, err := c.primaryUniqueCurrentPosting(
			entries[i].Key,
		)
		if err != nil {
			return err
		}
		if found {
			ignored.add(tileID, bits)
		}
	}

	state := c.writerUniqueState()
	if state == nil {
		return storeio.ErrPrimaryExactIndexCorrupt
	}
	snapshot := Snapshot{
		collection: c,
		state:      state,
		epoch:      c.primaryEpoch,
		indexes:    c.options.indexes,
	}
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	for _, indexID := range indexIDs {
		exact := c.options.indexes[indexID]
		if int(indexID) >= len(c.options.indexes) {
			return storeio.ErrPrimaryExactIndexCorrupt
		}
		terms := spansBuf[:0]
		arena := arenaBuf[:0]
		if len(entries) > len(spansBuf) {
			terms = make([]primaryUniqueTermSpan, 0, len(entries))
			arena = make([]byte, 0, len(entries)*32)
		}
		for i := range entries {
			entry := &entries[i]
			if entry.Kind == storeio.RecoveryRecordKindDelete ||
				entry.Kind == storeio.RecoveryRecordKindFieldDelta {
				continue
			}
			term, present, termErr := appendPrimaryUniqueDocumentTerm(
				canonical[:0], components[:], exact, c.TypedTupleSchema(), entry.Value,
			)
			if termErr != nil {
				return termErr
			}
			if !present {
				continue
			}
			start := len(arena)
			arena = append(arena, term...)
			terms = append(terms, primaryUniqueTermSpan{
				offset: start, length: len(term),
			})
		}
		slices.SortFunc(terms, func(a, b primaryUniqueTermSpan) int {
			return bytes.Compare(
				arena[a.offset:a.offset+a.length],
				arena[b.offset:b.offset+b.length],
			)
		})
		for i := 1; i < len(terms); i++ {
			previous, current := terms[i-1], terms[i]
			if bytes.Equal(
				arena[previous.offset:previous.offset+previous.length],
				arena[current.offset:current.offset+current.length],
			) {
				return fmt.Errorf(
					"%w: duplicate recovery final term",
					store.ErrUniqueIndexViolation,
				)
			}
		}
		for _, span := range terms {
			term := arena[span.offset : span.offset+span.length]
			if err := rejectPrimaryUniqueTermConflictWith(
				&snapshot, &workspace, maskBuf[:0], indexID, term, ^uint32(0), 0, &ignored,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Table) primaryUniqueCurrentPosting(
	key []byte,
) (tileID uint32, bits uint64, found bool, err error) {
	state := c.writerUniqueState()
	if state == nil {
		return 0, 0, false, storeio.ErrPrimaryExactIndexCorrupt
	}
	if state.root.PrimaryRoot == (storeio.PageRef{}) {
		return 0, 0, false, nil
	}
	route, err := c.currentPrimaryResidentRoute(state, key)
	if err != nil {
		return 0, 0, false, err
	}
	router := c.primaryRouter.Load()
	if router == nil {
		return 0, 0, false, storeio.ErrPrimaryExactIndexCorrupt
	}
	lease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return 0, 0, false, err
	}
	defer lease.Release()
	stripe, ok := lease.CompactPrimaryStripe(c.storeID, route.Bucket)
	if !ok {
		return 0, 0, false, storeio.ErrPrimaryExactIndexCorrupt
	}
	baseRank, baseFound := stripe.FindKey(key)
	baseSlot := uint8(0)
	if baseFound {
		var slotOK bool
		baseSlot, slotOK = stripe.PostingSlot(baseRank)
		if !slotOK {
			return 0, 0, false, storeio.ErrPrimaryExactIndexCorrupt
		}
	}
	_, disposition, overlaySlot := c.overlay().lookupPending(
		route.Bucket, route.Hash, key,
	)
	slot := baseSlot
	switch disposition {
	case primaryUnifiedOverlayValue:
		found = true
		slot = overlaySlot
	case primaryUnifiedOverlayDeleted:
		return 0, 0, false, nil
	case primaryUnifiedOverlayMissing:
		found = baseFound
	default:
		return 0, 0, false, storeio.ErrPrimaryExactIndexCorrupt
	}
	if !found {
		return 0, 0, false, nil
	}
	tileID = uint32(route.Bucket)<<2 | uint32(slot>>6)
	bits = uint64(1) << uint(slot&63)
	return tileID, bits, true, nil
}

// validatePrimaryUniqueBatch checks final batch values, not statement order.
// Every current posting owned by a key in the batch is subtracted before the
// probe result is judged, allowing swaps and delete-then-reuse atomically.
func (c *Table) validatePrimaryUniqueBatch() error {
	if c.uniqueReplayed() {
		return nil
	}
	indexIDs := c.options.uniqueIndexIDs
	if len(indexIDs) == 0 {
		return nil
	}
	var (
		ignored   uniqueIgnoredSet
		spansBuf  [16]primaryUniqueTermSpan
		arenaBuf  [512]byte
		workspace IndexWorkspace
		maskBuf   [2]store.Mask
	)
	defer workspace.Release()
	for i := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[i]
		if !mutation.found {
			continue
		}
		tileID := uint32(mutation.resident.Bucket)<<2 |
			uint32(mutation.oldSlot>>6)
		ignored.add(tileID, uint64(1)<<uint(mutation.oldSlot&63))
	}

	state := c.writerUniqueState()
	if state == nil {
		return storeio.ErrPrimaryExactIndexCorrupt
	}
	snapshot := Snapshot{
		collection: c,
		state:      state,
		epoch:      c.primaryEpoch,
		indexes:    c.options.indexes,
	}
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	for _, indexID := range indexIDs {
		if int(indexID) >= len(c.options.indexes) {
			return storeio.ErrPrimaryExactIndexCorrupt
		}
		exact := c.options.indexes[indexID]
		terms := spansBuf[:0]
		arena := arenaBuf[:0]
		if len(c.batchPrimaryMutations) > len(spansBuf) {
			terms = make([]primaryUniqueTermSpan, 0, len(c.batchPrimaryMutations))
			arena = make([]byte, 0, len(c.batchPrimaryMutations)*32)
		}
		for i := range c.batchPrimaryMutations {
			mutation := &c.batchPrimaryMutations[i]
			if mutation.remove {
				continue
			}
			term, present, termErr := appendPrimaryUniqueDocumentTerm(
				canonical[:0], components[:], exact, c.TypedTupleSchema(), mutation.value,
			)
			if termErr != nil {
				return termErr
			}
			if !present {
				continue
			}
			start := len(arena)
			arena = append(arena, term...)
			terms = append(terms, primaryUniqueTermSpan{
				offset: start, length: len(term),
			})
		}
		slices.SortFunc(terms, func(a, b primaryUniqueTermSpan) int {
			return bytes.Compare(
				arena[a.offset:a.offset+a.length],
				arena[b.offset:b.offset+b.length],
			)
		})
		for i := 1; i < len(terms); i++ {
			previous, current := terms[i-1], terms[i]
			if bytes.Equal(
				arena[previous.offset:previous.offset+previous.length],
				arena[current.offset:current.offset+current.length],
			) {
				return fmt.Errorf(
					"%w: duplicate final batch term",
					store.ErrUniqueIndexViolation,
				)
			}
		}
		for _, span := range terms {
			term := arena[span.offset : span.offset+span.length]
			if err := rejectPrimaryUniqueTermConflictWith(
				&snapshot, &workspace, maskBuf[:0], indexID, term, ^uint32(0), 0, &ignored,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

type uniqueIgnoredEntry struct {
	tileID uint32
	bits   uint64
}

// uniqueIgnoredSet tracks subtracted posting masks per tile without heap
// allocation for small batches (<= 16 distinct tiles) and without Go map
// pointers when overflowing to an open-addressed table.
type uniqueIgnoredSet struct {
	inline [16]uniqueIgnoredEntry
	count  int
	slots  []uniqueIgnoredEntry
	mask   uint32
	used   []bool
}

func uniqueHashTile(tileID uint32) uint32 {
	x := tileID
	x ^= x >> 16
	x *= 0x7feb352d
	x ^= x >> 15
	x *= 0x846ca68b
	x ^= x >> 16
	return x
}

func (s *uniqueIgnoredSet) add(tileID uint32, bits uint64) {
	if s.slots == nil {
		for i := range s.count {
			if s.inline[i].tileID == tileID {
				s.inline[i].bits |= bits
				return
			}
		}
		if s.count < len(s.inline) {
			s.inline[s.count] = uniqueIgnoredEntry{tileID: tileID, bits: bits}
			s.count++
			return
		}
		s.spill(64)
	}
	if (s.count+1)*2 > len(s.slots) {
		s.spill(len(s.slots) * 2)
	}
	idx := uniqueHashTile(tileID) & s.mask
	for s.used[idx] {
		if s.slots[idx].tileID == tileID {
			s.slots[idx].bits |= bits
			return
		}
		idx = (idx + 1) & s.mask
	}
	s.used[idx] = true
	s.slots[idx] = uniqueIgnoredEntry{tileID: tileID, bits: bits}
	s.count++
}

func (s *uniqueIgnoredSet) spill(size int) {
	oldSlots := s.slots
	oldUsed := s.used
	newSlots := make([]uniqueIgnoredEntry, size)
	newUsed := make([]bool, size)
	mask := uint32(size - 1)
	if oldSlots == nil {
		for i := range s.count {
			e := s.inline[i]
			idx := uniqueHashTile(e.tileID) & mask
			for newUsed[idx] {
				idx = (idx + 1) & mask
			}
			newUsed[idx] = true
			newSlots[idx] = e
		}
	} else {
		for i := range oldSlots {
			if !oldUsed[i] {
				continue
			}
			e := oldSlots[i]
			idx := uniqueHashTile(e.tileID) & mask
			for newUsed[idx] {
				idx = (idx + 1) & mask
			}
			newUsed[idx] = true
			newSlots[idx] = e
		}
	}
	s.slots = newSlots
	s.used = newUsed
	s.mask = mask
}

func (s *uniqueIgnoredSet) lookup(tileID uint32) uint64 {
	if s.count == 0 {
		return 0
	}
	if s.slots == nil {
		for i := range s.count {
			if s.inline[i].tileID == tileID {
				return s.inline[i].bits
			}
		}
		return 0
	}
	idx := uniqueHashTile(tileID) & s.mask
	for s.used[idx] {
		if s.slots[idx].tileID == tileID {
			return s.slots[idx].bits
		}
		idx = (idx + 1) & s.mask
	}
	return 0
}

// writerUniqueState returns the table as the writer sees it, with the rows that
// wait in the overlay. It is valid until the next call; the caller holds writer.
func (c *Table) writerUniqueState() *fileStoreState {
	view, ok := c.writerLogicalView()
	if !ok || view.state == nil || view.generation == view.state.root.Generation {
		return view.state
	}
	if c.uniqueState == nil {
		c.uniqueState = new(fileStoreState)
	}
	*c.uniqueState = view.planningState()
	return c.uniqueState
}

func (c *Table) rejectPrimaryUniqueTermConflict(
	indexID uint32,
	term []byte,
	ignoredTile uint32,
	ignoredBits uint64,
	ignored *uniqueIgnoredSet,
) error {
	state := c.writerUniqueState()
	if state == nil || int(indexID) >= len(c.options.indexes) {
		return storeio.ErrPrimaryExactIndexCorrupt
	}
	snapshot := Snapshot{
		collection: c,
		state:      state,
		epoch:      c.primaryEpoch,
		indexes:    c.options.indexes,
	}
	var workspace IndexWorkspace
	var maskStorage [2]store.Mask
	defer workspace.Release()
	return rejectPrimaryUniqueTermConflictWith(
		&snapshot, &workspace, maskStorage[:0],
		indexID, term, ignoredTile, ignoredBits, ignored,
	)
}

func rejectPrimaryUniqueTermConflictWith(
	snapshot *Snapshot,
	workspace *IndexWorkspace,
	maskStorage []store.Mask,
	indexID uint32,
	term []byte,
	ignoredTile uint32,
	ignoredBits uint64,
	ignored *uniqueIgnoredSet,
) error {
	masks, err := snapshot.appendPrimaryExactMasksKey(
		maskStorage, workspace, indexID, term,
	)
	if err != nil {
		return err
	}
	for _, mask := range masks {
		bits := mask.Bits
		if mask.Chunk == ignoredTile {
			bits &^= ignoredBits
		}
		if ignored != nil {
			bits &^= ignored.lookup(mask.Chunk)
		}
		if bits != 0 {
			return fmt.Errorf(
				"%w: duplicate canonical term",
				store.ErrUniqueIndexViolation,
			)
		}
	}
	return nil
}

func hashUniqueTermFNV(b []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	return h
}

func validatePrimaryBulkUnique(
	records []storeio.PrimaryGraphRecord,
	options normalizedFileStoreOptions,
) error {
	indexIDs := options.uniqueIndexIDs
	if len(indexIDs) == 0 || len(records) == 0 {
		return nil
	}
	slotCount := 16
	for slotCount < len(records)*2 {
		slotCount <<= 1
	}
	mask := uint64(slotCount - 1)
	slots := make([]uint32, slotCount)
	spans := make([]primaryUniqueTermSpan, 0, len(records))
	termArena := make([]byte, 0, len(records)*24)
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	for idxPos, indexID := range indexIDs {
		exact := options.indexes[indexID]
		if idxPos > 0 {
			clear(slots)
			spans = spans[:0]
			termArena = termArena[:0]
		}
		for i := range records {
			term, present, termErr := appendPrimaryUniqueDocumentTerm(
				canonical[:0], components[:], exact, nil,
				byteview.Bytes(records[i].Value),
			)
			if termErr != nil {
				return termErr
			}
			if !present {
				continue
			}
			h := hashUniqueTermFNV(term)
			pos := h & mask
			for {
				entry := slots[pos]
				if entry == 0 {
					break
				}
				sp := spans[entry-1]
				if sp.length == len(term) && bytes.Equal(termArena[sp.offset:sp.offset+sp.length], term) {
					return fmt.Errorf(
						"%w: duplicate bulk term",
						store.ErrUniqueIndexViolation,
					)
				}
				pos = (pos + 1) & mask
			}
			start := len(termArena)
			termArena = append(termArena, term...)
			spans = append(spans, primaryUniqueTermSpan{offset: start, length: len(term)})
			slots[pos] = uint32(len(spans))
		}
	}
	return nil
}
