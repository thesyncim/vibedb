package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/jsoncmp"
	"math"
	"slices"
)

func (m *Machine) planMutations(
	relation *relationTable,
	batch replication.RelationBatchView,
	snapshot pointSnapshot,
	scratch *commandPlanScratch,
	retainedPrune bool,
) ([]finalMutation, int64, uint32, error) {
	if relation == nil || relation.target.Table == nil {
		return nil, 0, 0, ErrInvalidTable
	}
	target := relation.target
	if cap(m.mutationPlan) == 0 {
		m.mutationPlan = m.mutationInline[:0]
	}
	clear(m.mutationPlan)
	ordered := m.mutationPlan[:0]
	refusal := &m.lastRefusal
	if scratch != nil {
		refusal = &scratch.refusal
		scratch.hasRefusal = false
	} else {
		m.hasLastRefusal = false
	}
	refusal.Reset()
	recordRefusal := func(row uint32, code uint32) (uint32, bool) {
		refusal.Relation = uint16(batch.Relation)
		refusal.RowIndex = row
		refusal.Code = code
		if refusal.SQLState == ([5]byte{}) {
			refusal.SQLState = DefaultSQLState(code)
		}
		if scratch != nil {
			scratch.hasRefusal = true
		} else {
			m.hasLastRefusal = true
		}
		return code, true
	}
	// times is parallel to ordered as far as the last row that carries its
	// statement's times, and empty for a batch without any.
	times := m.mutationTimes[:0]
	defer func() {
		m.mutationPlan = ordered
		clear(times)
		m.mutationTimes = times[:0]
	}()
	isCompact := batch.IsCompact()
	var (
		iterator   replication.MutationIterator
		compactCur *replication.CompactBatchCursor
	)
	if isCompact {
		if m.rmbCursor == nil {
			m.rmbCursor = new(replication.CompactBatchCursor)
		}
		compactCur = m.rmbCursor
		tail, openErr := compactCur.Open(batch.MutationBytes())
		if openErr != nil || len(tail) != 0 || compactCur.Rows() != batch.MutationCount() {
			return nil, 0, 0, replication.ErrCompactBatchCorrupt
		}
		if need := len(m.rmbTimesArena) + batch.MutationCount(); cap(m.rmbTimesArena) < need {
			grown := make([]hlc.StatementTimes, len(m.rmbTimesArena), need)
			copy(grown, m.rmbTimesArena)
			m.rmbTimesArena = grown
		}
	} else {
		iterator = batch.Mutations()
	}
	var ordinal uint16
	for {
		var mutation replication.MutationView
		if isCompact {
			kStart := len(m.rmbKeyArena)
			vStart := len(m.rmbValArena)
			keyDst := m.rmbKeyArena[kStart:kStart]
			valDst := m.rmbValArena[vStart:vStart]
			keyCap := cap(keyDst)
			valCap := cap(valDst)
			mv, ok, decErr := compactCur.NextMutationInto(keyDst, valDst, &m.rmbRowTimes)
			if decErr != nil {
				return nil, 0, 0, decErr
			}
			if !ok {
				break
			}
			if len(mv.Key) <= keyCap {
				m.rmbKeyArena = m.rmbKeyArena[:kStart+len(mv.Key)]
			} else {
				m.rmbKeyArena = append(m.rmbKeyArena, mv.Key...)
			}
			mv.Key = m.rmbKeyArena[kStart:len(m.rmbKeyArena):len(m.rmbKeyArena)]
			if mv.Kind.StoresRow() && len(mv.Value) > 0 {
				if len(mv.Value) <= valCap {
					m.rmbValArena = m.rmbValArena[:vStart+len(mv.Value)]
				} else {
					m.rmbValArena = append(m.rmbValArena, mv.Value...)
				}
				mv.Value = m.rmbValArena[vStart:len(m.rmbValArena):len(m.rmbValArena)]
			}
			if mv.Kind == replication.MutationDeleteDigestEqual ||
				mv.Kind == replication.MutationPutDigestEqual ||
				mv.Kind == replication.MutationCheckDigestEqual {
				cStart := len(m.rmbValArena)
				m.rmbValArena = binary.LittleEndian.AppendUint64(m.rmbValArena, mv.ExpectedValueLength)
				m.rmbValArena = append(m.rmbValArena, mv.ExpectedValueDigest[:]...)
				cEnd := len(m.rmbValArena)
				mv.Compare = m.rmbValArena[cStart:cEnd:cEnd]
			}
			if mv.Times != nil {
				tIdx := len(m.rmbTimesArena)
				m.rmbTimesArena = append(m.rmbTimesArena, *mv.Times)
				mv.Times = &m.rmbTimesArena[tIdx]
			}
			mutation = mv
		} else {
			if !iterator.Next() {
				break
			}
			mutation = iterator.Mutation()
		}
		mutationOrdinal := ordinal
		ordinal++
		if relation.kind == RelationJSON &&
			mutation.Kind != replication.MutationPut &&
			mutation.Kind != replication.MutationPutAbsentOrEqual &&
			mutation.Kind != replication.MutationPutAbsent &&
			mutation.Kind != replication.MutationPutPresent &&
			mutation.Kind != replication.MutationPutIfAbsent &&
			mutation.Kind != replication.MutationPutConflict &&
			mutation.Kind != replication.MutationJSONInt64Delta &&
			mutation.Kind != replication.MutationPutDigestEqual &&
			mutation.Kind != replication.MutationDelete &&
			mutation.Kind != replication.MutationDeleteDigestEqual &&
			!mutation.Kind.Check() ||
			relation.kind == RelationGlobalIndex &&
				mutation.Kind != replication.MutationPutAbsentOrEqual &&
				mutation.Kind != replication.MutationPutDigestEqual &&
				mutation.Kind != replication.MutationDeleteDigestEqual &&
				!mutation.Kind.Check() {
			code, _ := recordRefusal(uint32(mutationOrdinal), ResultInvalidDocument)
			return nil, 0, code, nil
		}
		at := -1
		for index := range ordered {
			if bytes.Equal(ordered[index].key, mutation.Key) {
				at = index
				break
			}
		}
		if at >= 0 {
			if mutation.Kind.Check() || ordered[at].condition.check() {
				// A check asserts the key's state before this command. Folding
				// it into another mutation of the same key would change what
				// it asserts, so the pair is invalid caller data.
				code, _ := recordRefusal(uint32(mutationOrdinal), ResultInvalidDocument)
				return nil, 0, code, nil
			}
			if mutation.Kind == replication.MutationPutConflict || ordered[at].condition == mutationPutConflict {
				// SQL cannot update one conflicting row twice in one INSERT.
				// Reject before deduplication could erase an earlier program.
				code, _ := recordRefusal(uint32(mutationOrdinal), ResultInvalidDocument)
				return nil, 0, code, nil
			}
			if relation.kind == RelationGlobalIndex {
				if relation.globalIndex.Unique && !ordered[at].isDelete() &&
					mutation.Kind != replication.MutationDeleteDigestEqual {
					// Two rows of one command claim the same unique entry.
					code, _ := recordRefusal(uint32(mutationOrdinal), ResultUniqueIndexViolation)
					return nil, 0, code, nil
				}
				code, _ := recordRefusal(uint32(mutationOrdinal), ResultIndexConflict)
				return nil, 0, code, nil
			}
			ordered[at].setDelete(mutation.Kind == replication.MutationDelete ||
				mutation.Kind == replication.MutationDeleteDigestEqual)
			ordered[at].value = mutation.Value
			ordered[at].ordinal = mutationOrdinal
			ordered[at].setReturnDoc(mutation.ReturnDoc)
			times = setMutationTimes(times, at, mutation.Times)
			// before temporarily owns fixed conditional command metadata until
			// the snapshot lookup below replaces it with the actual prior value.
			// This keeps the pooled final workspace at three slice headers.
			ordered[at].before = mutation.Compare
			ordered[at].condition = finalMutationCondition(mutation.Kind)
			continue
		}
		value := mutation.Value
		if mutation.Kind == replication.MutationDeleteDigestEqual {
			value = mutation.Compare
		}
		ordered = append(ordered, finalMutation{
			key: mutation.Key, value: value,
			ordinal: mutationOrdinal,
			// A check carries no document, so it is validated like a delete:
			// by key grammar and current ownership only.
			before:    mutation.Compare,
			condition: finalMutationCondition(mutation.Kind),
			flags: finalMutationFlags(
				mutation.Kind == replication.MutationDelete ||
					mutation.Kind == replication.MutationDeleteDigestEqual || mutation.Kind.Check(),
				false, false, mutation.ReturnDoc,
			),
		})
		times = setMutationTimes(times, len(ordered)-1, mutation.Times)
		if len(ordered) > target.Limits.MaxDistinctMutations {
			code, _ := recordRefusal(uint32(mutationOrdinal), ResultTargetBound)
			return nil, 0, code, nil
		}
	}
	rawUpperBytes := 0
	rawUpperExceeds := false
	for _, mutation := range ordered {
		if len(mutation.key) > target.Limits.MaxBatchBytes-rawUpperBytes {
			rawUpperExceeds = true
			break
		}
		rawUpperBytes += len(mutation.key)
		if !mutation.isDelete() && len(mutation.value) > target.Limits.MaxBatchBytes-rawUpperBytes {
			rawUpperExceeds = true
			break
		}
		if !mutation.isDelete() {
			rawUpperBytes += len(mutation.value)
		}
	}
	if rawUpperExceeds && scratch != nil {
		scratch.hybridClassificationPasses++
	}
	stagedBytes := 0
	changes := ordered[:0]
	var affectedRows int64
	for i, mutation := range ordered {
		var written *hlc.StatementTimes
		if i < len(times) {
			written = times[i]
		}
		// A conditional delete carries a fixed length+digest comparison payload
		// in mutation.value. It is command metadata, never a stored document, so
		// only puts are constrained by the target document bound.
		if len(mutation.key) > target.Limits.MaxKeyBytes ||
			!mutation.isDelete() && mutation.condition != mutationPutConflict && len(mutation.value) > target.Limits.MaxDocumentBytes {
			code, _ := recordRefusal(uint32(mutation.ordinal), ResultTargetBound)
			return nil, 0, code, nil
		}
		compare := mutation.before
		current, found, err := snapshot.appendRawForPlan(mutation.key, scratch)
		if err != nil {
			return nil, 0, 0, err
		}
		mutation.setBeforeFound(found)
		if mutation.condition.check() {
			code, checkErr := planMutationCheck(
				relation, mutation, compare, current, found, m.state.Binding.OwnedRange,
			)
			if checkErr != nil || code != ResultApplied {
				if checkErr == nil {
					recordRefusal(uint32(mutation.ordinal), code)
				}
				return nil, 0, code, checkErr
			}
			continue
		}
		conflictMatched := true
		if mutation.condition == mutationPutConflict {
			candidate, program, ok := replication.OpenConflictValue(mutation.value)
			validator, supported := target.Validator.(ConflictMutationValidator)
			if !ok || !supported || target.Validation != ValidationDeterministicMutation {
				return nil, 0, ResultInvalidDocument, nil
			}
			if len(candidate) > target.Limits.MaxDocumentBytes {
				return nil, 0, ResultTargetBound, nil
			}
			candidate, code := m.canonicalMutationValue(candidate)
			if code != ResultApplied {
				return nil, 0, code, nil
			}
			value, matched, validation := validator.MaterializeConflict(mutation.key, candidate, program, current, found, written)
			if validation != MutationValidationAccept {
				code, ok := mutationValidationResult(validation)
				if !ok {
					return nil, 0, 0, fmt.Errorf("%w: conflict validator returned %d", ErrInvalidTable, validation)
				}
				return nil, 0, code, nil
			}
			mutation.value = value
			conflictMatched = matched
			if !matched && (!found || !bytes.Equal(value, current)) {
				return nil, 0, ResultInvalidDocument, nil
			}
		}
		// UPDATE of an absent row is an exact zero-row no-op. Check presence
		// before validating the replacement so a coordinator can retain a
		// durable no-op participant without inventing values for required fields.
		if mutation.condition == mutationJSONInt64Delta {
			if !found {
				continue
			}
			value, code := materializeJSONInt64Delta(
				current, mutation.value, target.Limits.MaxDocumentBytes,
			)
			if code != ResultApplied {
				return nil, 0, code, nil
			}
			mutation.value = value
			mutation.condition = mutationUnconditional
		}
		if mutation.condition == mutationPutPresent && !found {
			continue
		}
		if !mutation.isDelete() {
			if relation.kind == RelationJSON {
				value, code := m.canonicalMutationValue(mutation.value)
				if code != ResultApplied {
					return nil, 0, code, nil
				}
				mutation.value = value
				if len(value) > target.Limits.MaxDocumentBytes {
					return nil, 0, ResultTargetBound, nil
				}
			} else if err := vibejson.Validate(mutation.value); err != nil {
				return nil, 0, ResultInvalidDocument, nil
			}
			if relation.kind == RelationGlobalIndex &&
				!validGlobalIndexLocator(mutation.value, relation.globalIndex.LocatorCount) {
				return nil, 0, ResultInvalidDocument, nil
			}
		} else if relation.kind == RelationGlobalIndex &&
			len(mutation.value) != replication.MutationDigestCompareBytes {
			return nil, 0, ResultInvalidDocument, nil
		}
		if target.Validation == ValidationDeterministicMutation {
			validation := MutationValidation(0)
			refusal.Reset()
			if mutation.isDelete() {
				validation = target.Validator.ValidateDelete(mutation.key, current, found)
			} else {
				validation = validateMutationPutDetailed(target.Validator, mutation, written, refusal)
			}
			if validation == MutationValidationAccept {
				ownership := validateRelationMutationOwnership(
					target.Validator, mutation, current, found, m.state.Binding.OwnedRange,
				)
				if retainedPrune {
					switch {
					case !mutation.isDelete():
						validation = MutationValidationInvalid
					case relation.kind == RelationGlobalIndex:
						// Global rows move by their own authenticated key
						// profile, independently of the base row's placement.
						validation = validateGlobalRetainedPrune(
							relation.globalIndex, mutation.key, m.state.Binding.OwnedRange,
						)
					case !found, ownership == MutationValidationWrongShard:
						validation = MutationValidationAccept
					case ownership == MutationValidationAccept:
						validation = MutationValidationWrongShard
					default:
						validation = ownership
					}
				} else {
					validation = ownership
				}
			}
			if validation != MutationValidationAccept {
				code, ok := mutationValidationResult(validation)
				if !ok {
					return nil, 0, 0, fmt.Errorf(
						"%w: mutation validator returned %d", ErrInvalidTable, validation,
					)
				}
				recordRefusal(uint32(mutation.ordinal), code)
				return nil, 0, code, nil
			}
		}
		// A false conflict condition still passes the schema/key and current
		// ownership fence above, including after an ownership transfer.
		if !conflictMatched {
			continue
		}
		if relation.kind == RelationJSON && mutation.condition == mutationPutAbsentOrEqual && found {
			if bytes.Equal(current, mutation.value) {
				continue
			}
			recordRefusal(uint32(mutation.ordinal), ResultIndexConflict)
			return nil, 0, ResultIndexConflict, nil
		}
		if mutation.condition == mutationPutIfAbsent && found {
			continue
		}
		if mutation.condition == mutationPutAbsent {
			if found {
				// An insert-only put of a present key fails identically on
				// every retry: it is the key's uniqueness, not a race.
				recordRefusal(uint32(mutation.ordinal), ResultKeyExists)
				return nil, 0, ResultKeyExists, nil
			}
		}
		if mutation.condition == mutationPutDigestEqual {
			if !found {
				recordRefusal(uint32(mutation.ordinal), ResultIndexConflict)
				return nil, 0, ResultIndexConflict, nil
			}
			expectedLength := binary.LittleEndian.Uint64(compare[:8])
			currentDigest := sha256.Sum256(current)
			if uint64(len(current)) != expectedLength ||
				!bytes.Equal(currentDigest[:], compare[8:]) {
				recordRefusal(uint32(mutation.ordinal), ResultIndexConflict)
				return nil, 0, ResultIndexConflict, nil
			}
		}
		if mutation.condition == mutationDeleteDigestEqual {
			if !found {
				continue
			}
			expectedLength := binary.LittleEndian.Uint64(compare[:8])
			currentDigest := sha256.Sum256(current)
			if uint64(len(current)) != expectedLength ||
				!bytes.Equal(currentDigest[:], compare[8:]) {
				recordRefusal(uint32(mutation.ordinal), ResultIndexConflict)
				return nil, 0, ResultIndexConflict, nil
			}
			mutation.value = nil
		}
		if relation.kind == RelationGlobalIndex {
			if !mutation.isDelete() {
				if found {
					if globalIndexLocatorsEqual(
						current, mutation.value, relation.globalIndex.LocatorCount,
					) {
						continue
					}
					if mutation.condition != mutationPutDigestEqual {
						if relation.globalIndex.Unique {
							// Another row owns this unique entry.
							recordRefusal(uint32(mutation.ordinal), ResultUniqueIndexViolation)
							return nil, 0, ResultUniqueIndexViolation, nil
						}
						recordRefusal(uint32(mutation.ordinal), ResultIndexConflict)
						return nil, 0, ResultIndexConflict, nil
					}
				}
			}
		}
		if mutation.isDelete() && !found || !mutation.isDelete() && found && bytes.Equal(current, mutation.value) {
			if !mutation.isDelete() && found {
				affectedRows++
				if mutation.isReturnDoc() && scratch != nil && scratch.captureReturnDocs {
					scratch.recordReturnDoc(uint16(batch.Relation), uint32(mutation.ordinal), current)
				}
			}
			continue
		}
		affectedRows++
		if len(mutation.key) > target.Limits.MaxBatchBytes-stagedBytes {
			return nil, 0, ResultTargetBound, nil
		}
		stagedBytes += len(mutation.key)
		if len(mutation.value) > target.Limits.MaxBatchBytes-stagedBytes {
			return nil, 0, ResultTargetBound, nil
		}
		stagedBytes += len(mutation.value)
		if mutation.isReturnDoc() && scratch != nil && scratch.captureReturnDocs {
			if mutation.isDelete() {
				scratch.recordReturnDoc(uint16(batch.Relation), uint32(mutation.ordinal), current)
			} else {
				scratch.recordReturnDoc(uint16(batch.Relation), uint32(mutation.ordinal), mutation.value)
			}
		}
		if mutation.isDelete() && mutation.isReturnDoc() && m.returnedRowObserver != nil {
			mutation.before = bytes.Clone(current)
		}
		if !rawUpperExceeds {
			if err := describeFinalMutation(&mutation, current, scratch); err != nil {
				return nil, 0, 0, err
			}
		}
		changes = append(changes, mutation)
	}
	if rawUpperExceeds {
		for index := range changes {
			mutation := &changes[index]
			current, found, err := snapshot.appendRawForPlan(mutation.key, scratch)
			if err != nil {
				return nil, 0, 0, err
			}
			if found != mutation.isBeforeFound() {
				return nil, 0, 0, ErrInconsistentSnapshot
			}
			if scratch != nil {
				scratch.hybridDescriptorRereads++
			}
			if err := describeFinalMutation(mutation, current, scratch); err != nil {
				return nil, 0, 0, err
			}
		}
	}
	slices.SortFunc(changes, func(left, right finalMutation) int {
		return bytes.Compare(left.key, right.key)
	})
	return changes, affectedRows, ResultApplied, nil
}

// setMutationTimes records the times of the row at index, if it has any.
func setMutationTimes(times []*hlc.StatementTimes, index int, t *hlc.StatementTimes) []*hlc.StatementTimes {
	if index >= len(times) {
		if t == nil {
			return times
		}
		times = slices.Grow(times, index+1-len(times))[:index+1]
	}
	times[index] = t
	return times
}

func validateMutationPut(validator MutationValidator, mutation finalMutation, times *hlc.StatementTimes) MutationValidation {
	if timed, ok := validator.(TimedMutationValidator); ok {
		return timed.ValidatePutAt(mutation.key, mutation.value, times)
	}
	if times != nil {
		return MutationValidationInvalid
	}
	return validator.ValidatePut(mutation.key, mutation.value)
}

func validateMutationPutDetailed(validator MutationValidator, mutation finalMutation, times *hlc.StatementTimes, refusal *MutationRefusal) MutationValidation {
	if detailed, ok := validator.(DetailedMutationValidator); ok {
		return detailed.ValidatePutDetailed(mutation.key, mutation.value, times, refusal)
	}
	return validateMutationPut(validator, mutation, times)
}

// validateRelationMutationOwnership applies the mutable placement fence after
// the immutable row/schema validator. A validator that cannot decode the
// relation's physical key grammar is compatible only while the group owns the
// complete keyspace. Once ownership narrows, accepting such a mutation would
// guess which split owns it; refuse instead. This covers independently keyed
// global-index relations while preserving pre-split bundle compatibility.
func validateRelationMutationOwnership(
	validator MutationValidator,
	mutation finalMutation,
	current []byte,
	found bool,
	owned distribution.KeyRange,
) MutationValidation {
	if ownership, ok := validator.(OwnershipMutationValidator); ok {
		if mutation.isDelete() {
			return ownership.ValidateDeleteOwnership(mutation.key, current, found, owned)
		}
		return ownership.ValidatePutOwnership(mutation.key, mutation.value, owned)
	}
	if completeOwnershipRange(owned) {
		return MutationValidationAccept
	}
	return MutationValidationWrongShard
}

func (condition mutationCondition) check() bool {
	return condition == mutationCheckDigestEqual || condition == mutationCheckAbsent
}

// planMutationCheck evaluates one read-only assertion against the planning
// snapshot. The current ownership fence runs first, from the key alone when
// the row is absent, so an absence check never passes on a shard that no
// longer owns the key. A failed assertion is the deterministic conflict.
func planMutationCheck(
	relation *relationTable,
	mutation finalMutation,
	compare, current []byte,
	found bool,
	owned distribution.KeyRange,
) (uint32, error) {
	target := relation.target
	if target.Validation == ValidationDeterministicMutation {
		validation := target.Validator.ValidateDelete(mutation.key, current, found)
		if validation == MutationValidationAccept {
			validation = validateRelationMutationOwnership(
				target.Validator, mutation, current, found, owned,
			)
		}
		if validation != MutationValidationAccept {
			code, ok := mutationValidationResult(validation)
			if !ok {
				return 0, fmt.Errorf("%w: check validator returned %d", ErrInvalidTable, validation)
			}
			return code, nil
		}
	}
	if mutation.condition == mutationCheckAbsent {
		if found {
			return ResultIndexConflict, nil
		}
		return ResultApplied, nil
	}
	if !found || len(compare) != replication.MutationDigestCompareBytes {
		return ResultIndexConflict, nil
	}
	currentDigest := sha256.Sum256(current)
	if uint64(len(current)) != binary.LittleEndian.Uint64(compare[:8]) ||
		!bytes.Equal(currentDigest[:], compare[8:]) {
		return ResultIndexConflict, nil
	}
	return ResultApplied, nil
}

func finalMutationCondition(kind replication.MutationKind) mutationCondition {
	switch kind {
	case replication.MutationPutAbsentOrEqual:
		return mutationPutAbsentOrEqual
	case replication.MutationDeleteDigestEqual:
		return mutationDeleteDigestEqual
	case replication.MutationPutDigestEqual:
		return mutationPutDigestEqual
	case replication.MutationPutAbsent:
		return mutationPutAbsent
	case replication.MutationPutPresent:
		return mutationPutPresent
	case replication.MutationPutIfAbsent:
		return mutationPutIfAbsent
	case replication.MutationPutConflict:
		return mutationPutConflict
	case replication.MutationJSONInt64Delta:
		return mutationJSONInt64Delta
	case replication.MutationCheckDigestEqual:
		return mutationCheckDigestEqual
	case replication.MutationCheckAbsent:
		return mutationCheckAbsent
	default:
		return mutationUnconditional
	}
}

func validGlobalIndexLocator(value []byte, count uint8) bool {
	if len(value) == 0 || count == 0 || count > 8 {
		return false
	}
	var entries [9]vibejson.IndexEntry
	index, err := vibejson.BuildIndex(value, entries[:])
	if err != nil {
		return false
	}
	root := index.Root()
	length, ok := root.ArrayLen()
	if !ok || length != int(count) {
		return false
	}
	for i := 0; i < length; i++ {
		node, _ := root.Index(i)
		if node.Kind() != jsondoc.String && node.Kind() != jsondoc.Number {
			return false
		}
	}
	return true
}

func globalIndexLocatorsEqual(left, right []byte, count uint8) bool {
	if count == 0 || count > 8 {
		return false
	}
	var leftEntries, rightEntries [9]vibejson.IndexEntry
	leftIndex, leftErr := vibejson.BuildIndex(left, leftEntries[:])
	rightIndex, rightErr := vibejson.BuildIndex(right, rightEntries[:])
	if leftErr != nil || rightErr != nil {
		return false
	}
	leftRoot, rightRoot := leftIndex.Root(), rightIndex.Root()
	leftLength, leftArray := leftRoot.ArrayLen()
	rightLength, rightArray := rightRoot.ArrayLen()
	if !leftArray || !rightArray || leftLength != int(count) || rightLength != int(count) {
		return false
	}
	for i := 0; i < int(count); i++ {
		leftNode, leftOK := leftRoot.Index(i)
		rightNode, rightOK := rightRoot.Index(i)
		if !leftOK || !rightOK {
			return false
		}
		if leftNode.Kind() != rightNode.Kind() {
			return false
		}
		switch leftNode.Kind() {
		case jsondoc.String:
			if !jsoncmp.RawStringEqual(
				leftNode.Raw().Bytes(), leftNode.Entry.Flags(),
				rightNode.Raw().Bytes(), rightNode.Entry.Flags(),
			) {
				return false
			}
		case jsondoc.Number:
			if !jsoncmp.NumberEqual(
				leftNode.Raw().Bytes(), rightNode.Raw().Bytes(),
			) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func describeFinalMutation(
	mutation *finalMutation,
	current []byte,
	scratch *commandPlanScratch,
) error {
	if mutation == nil {
		return ErrInvalidTable
	}
	if scratch == nil {
		mutation.before = current
		return nil
	}
	if len(scratch.descriptors) >= math.MaxUint16 {
		return ErrInvalidTable
	}
	descriptor := mutationValueDescriptor{}
	if mutation.isBeforeFound() {
		descriptor.beforeLength = uint64(len(current))
		descriptor.beforeDigest = sha256.Sum256(current)
		scratch.logicalValueHashes++
	}
	if !mutation.isDelete() {
		descriptor.afterLength = uint64(len(mutation.value))
		descriptor.afterDigest = sha256.Sum256(mutation.value)
		scratch.logicalAfterValueHashes++
	}
	mutation.descriptorIndex = uint16(len(scratch.descriptors))
	mutation.setDescribed(true)
	scratch.descriptors = append(scratch.descriptors, descriptor)
	if staging := scratch.beforeImages; staging != nil {
		staging.stage(mutation.descriptorIndex, current)
	}
	return nil
}
