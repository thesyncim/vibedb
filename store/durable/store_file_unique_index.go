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
	raw []byte,
) ([]byte, bool, error) {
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
		c.journalReplaying && c.primaryUniqueReplayValidated {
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
	if c.journalReplaying && c.primaryUniqueReplayValidated {
		return nil
	}
	indexIDs := c.options.uniqueIndexIDs
	if len(indexIDs) == 0 {
		return nil
	}
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	for _, indexID := range indexIDs {
		exact := c.options.indexes[indexID]
		term, present, termErr := appendPrimaryUniqueDocumentTerm(
			canonical[:0], components[:], exact, src,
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
	ignored := make(map[uint32]uint64, len(entries))
	for i := range entries {
		kind := entries[i].Kind
		if kind != storeio.RecoveryRecordKindPut &&
			kind != storeio.RecoveryRecordKindDelete &&
			kind != storeio.RecoveryRecordKindStampedPut {
			return fmt.Errorf(
				"%w: unknown replay kind %d",
				storeio.ErrRecoveryJournalRecord, kind,
			)
		}
		tileID, bits, found, err := c.primaryUniqueCurrentPosting(
			entries[i].Key,
		)
		if err != nil {
			return err
		}
		if found {
			ignored[tileID] |= bits
		}
	}

	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	for _, indexID := range indexIDs {
		exact := c.options.indexes[indexID]
		terms := make([]primaryUniqueTermSpan, 0, len(entries))
		arena := make([]byte, 0, len(entries)*32)
		for i := range entries {
			entry := &entries[i]
			if entry.Kind == storeio.RecoveryRecordKindDelete {
				continue
			}
			value := entry.Value
			if entry.Kind == storeio.RecoveryRecordKindStampedPut {
				var ok bool
				if _, value, ok = entry.StampedValue(); !ok {
					return fmt.Errorf("%w: stamped batch entry", storeio.ErrRecoveryJournalRecord)
				}
			}
			term, present, termErr := appendPrimaryUniqueDocumentTerm(
				canonical[:0], components[:], exact, value,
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
			if err := c.rejectPrimaryUniqueTermConflict(
				indexID, term, ^uint32(0), 0, ignored,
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
	state := c.state.Load()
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
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), c.storeID, route.Bucket,
	)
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
	_, disposition, overlaySlot := c.primaryUnifiedOverlay.lookup(
		route.Bucket, route.Hash, key, state.root.Generation,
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
	if c.journalReplaying && c.primaryUniqueReplayValidated {
		return nil
	}
	indexIDs := c.options.uniqueIndexIDs
	if len(indexIDs) == 0 {
		return nil
	}
	ignored := make(map[uint32]uint64, len(c.batchPrimaryMutations))
	for i := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[i]
		if !mutation.found {
			continue
		}
		tileID := uint32(mutation.resident.Bucket)<<2 |
			uint32(mutation.oldSlot>>6)
		ignored[tileID] |= uint64(1) << uint(mutation.oldSlot&63)
	}

	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	for _, indexID := range indexIDs {
		exact := c.options.indexes[indexID]
		terms := make([]primaryUniqueTermSpan, 0, len(c.batchPrimaryMutations))
		arena := make([]byte, 0, len(c.batchPrimaryMutations)*32)
		for i := range c.batchPrimaryMutations {
			mutation := &c.batchPrimaryMutations[i]
			if mutation.remove {
				continue
			}
			term, present, termErr := appendPrimaryUniqueDocumentTerm(
				canonical[:0], components[:], exact, mutation.value,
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
			if err := c.rejectPrimaryUniqueTermConflict(
				indexID, term, ^uint32(0), 0, ignored,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Table) rejectPrimaryUniqueTermConflict(
	indexID uint32,
	term []byte,
	ignoredTile uint32,
	ignoredBits uint64,
	ignored map[uint32]uint64,
) error {
	state := c.state.Load()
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
	masks, err := snapshot.appendPrimaryExactMasksKey(
		maskStorage[:0], &workspace, indexID, term,
	)
	workspace.Release()
	if err != nil {
		return err
	}
	for _, mask := range masks {
		bits := mask.Bits
		if mask.Chunk == ignoredTile {
			bits &^= ignoredBits
		}
		if ignored != nil {
			bits &^= ignored[mask.Chunk]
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

func validatePrimaryBulkUnique(
	records []storeio.PrimaryGraphRecord,
	options normalizedFileStoreOptions,
) error {
	indexIDs := options.uniqueIndexIDs
	if len(indexIDs) == 0 {
		return nil
	}
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	var termArena []byte
	for _, indexID := range indexIDs {
		exact := options.indexes[indexID]
		termArena = termArena[:0]
		seen := make(map[string]struct{}, len(records))
		for i := range records {
			term, present, termErr := appendPrimaryUniqueDocumentTerm(
				canonical[:0], components[:], exact,
				byteview.Bytes(records[i].Value),
			)
			if termErr != nil {
				return termErr
			}
			if !present {
				continue
			}
			if _, exists := seen[string(term)]; exists {
				return fmt.Errorf(
					"%w: duplicate bulk term",
					store.ErrUniqueIndexViolation,
				)
			}
			start := len(termArena)
			termArena = append(termArena, term...)
			seen[byteview.String(termArena[start:len(termArena):len(termArena)])] = struct{}{}
		}
	}
	return nil
}
