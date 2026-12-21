package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

var errStopRangeCheck = errors.New("replicatedstate: stop range check")

// rangeFromRaw visits rows at or above lower in key order until visit
// returns errStopRangeCheck, which is not an error. A live table seeks to the
// leaf that holds lower; a snapshot seeks its primary graph; an overlay
// merges its own sorted edits into its base's seek.
func (s pointSnapshot) rangeFromRaw(lower []byte, visit func(key, value []byte) error) error {
	var err error
	switch {
	case s.overlay != nil:
		err = s.overlay.rangeFromRaw(lower, visit)
	case s.live != nil:
		_, err = s.live.RangeFromRawCurrentBuffer(lower, nil, visit)
	case s.value != nil:
		_, err = s.value.RangeBoundsRawBuffer(lower, nil, nil, false, visit)
	default:
		return ErrInconsistentSnapshot
	}
	if errors.Is(err, errStopRangeCheck) {
		return nil
	}
	return err
}

func (o *logicalOverlay) rangeFromRaw(lower []byte, visit func(key, value []byte) error) error {
	ordered := o.sorted(func(entry *logicalOverlayEntry) bool {
		return bytes.Compare(o.key(entry), lower) >= 0
	})
	next := 0
	emit := func(index int) error {
		entry := &o.entries[index]
		if entry.deleted {
			return nil
		}
		return visit(o.key(entry), o.value(entry))
	}
	if o.base != nil || o.live != nil {
		err := pointSnapshot{value: o.base, live: o.live}.rangeFromRaw(lower, func(key, value []byte) error {
			for next < len(ordered) {
				comparison := bytes.Compare(o.key(&o.entries[ordered[next]]), key)
				if comparison > 0 {
					break
				}
				next++
				if err := emit(ordered[next-1]); err != nil {
					return err
				}
				if comparison == 0 {
					return nil
				}
			}
			return visit(key, value)
		})
		if err != nil {
			return err
		}
	}
	for ; next < len(ordered); next++ {
		if err := emit(ordered[next]); err != nil {
			return err
		}
	}
	return nil
}

// rangeCheckScratch is the reusable state of one command's range checks.
type rangeCheckScratch struct {
	lower     []byte
	ownKeys   []byte
	ownEnds   []int
	cmdKeys   [][]byte
	ownCursor int
}

// planTransactionRangeChecks decides the range checks a single-target apply
// carries (distributedtxn.RangeCheck). It returns ResultApplied when every
// check holds, ResultIntentBusy when another transaction's intent lies in a
// range, and ResultIndexConflict when a range's rows differ from what the
// transaction read. The work of one check is bounded by its expected row
// count plus one, Owner's intents and writes inside its range, the first
// foreign intent, and the leaf-sized seek overshoot below its lower bound.
func (m *Machine) planTransactionRangeChecks(
	command replication.CommandView,
	payload []byte,
	system pointSnapshot,
	relations relationPointSnapshots,
) (uint32, error) {
	checks, err := distributedtxn.OpenRangeChecks(payload)
	if err != nil {
		return 0, err
	}
	scratch := &m.rangeChecks
	for checks.Next() {
		check := checks.Check()
		ordinal := int(check.Relation) - 1
		if ordinal < 0 || ordinal >= int(relations.count) {
			return ResultUnknownRelation, nil
		}
		code, err := planRangeCheck(command, check, system, relations.values[ordinal], scratch)
		if err != nil || code != ResultApplied {
			return code, err
		}
	}
	return ResultApplied, nil
}

func planRangeCheck(
	command replication.CommandView,
	check distributedtxn.RangeCheck,
	system pointSnapshot,
	rows pointSnapshot,
	scratch *rangeCheckScratch,
) (uint32, error) {
	relation := replication.RelationID(check.Relation)
	// Intents: one ordered seek over the relation's intent keys. Another
	// transaction's intent fails the check; Owner's are remembered, in key
	// order, so the row pass can exempt them.
	prefix := appendTransactionIntentRelationPrefix(scratch.lower[:0], relation)
	prefixLen := len(prefix)
	scratch.lower = append(prefix, transactionIntentOrderPrefix(check.After)...)
	var throughOrder []byte
	if len(check.Through) != 0 {
		throughOrder = transactionIntentOrderPrefix(check.Through)
	}
	scratch.ownKeys, scratch.ownEnds, scratch.ownCursor = scratch.ownKeys[:0], scratch.ownEnds[:0], 0
	foreign := false
	err := system.rangeFromRaw(scratch.lower, func(key, value []byte) error {
		if len(key) < prefixLen || !bytes.Equal(key[:prefixLen], scratch.lower[:prefixLen]) {
			return errStopRangeCheck
		}
		if throughOrder != nil &&
			bytes.Compare(transactionIntentStoredOrderPrefix(key[prefixLen:]), throughOrder) > 0 {
			return errStopRangeCheck
		}
		intent, err := OpenTransactionIntent(value)
		if err != nil || intent.Relation != relation {
			return ErrTransactionStateCorrupt
		}
		raw := intent.RawKey
		if !check.Contains(raw) {
			return nil
		}
		if intent.ID != check.Owner {
			foreign = true
			return errStopRangeCheck
		}
		scratch.ownKeys = append(scratch.ownKeys, raw...)
		scratch.ownEnds = append(scratch.ownEnds, len(scratch.ownKeys))
		return nil
	})
	if err != nil {
		return 0, err
	}
	if foreign {
		return ResultIntentBusy, nil
	}
	// Keys this same command writes are Owner's too (a one-phase commit has
	// no intents yet).
	scratch.cmdKeys = scratch.cmdKeys[:0]
	batches := command.RelationBatches()
	for batches.Next() {
		batch := batches.Batch()
		if batch.Relation != relation {
			continue
		}
		mutations := batch.Mutations()
		for mutations.Next() {
			if mutation := mutations.Mutation(); !mutation.Kind.Check() && check.Contains(mutation.Key) {
				scratch.cmdKeys = append(scratch.cmdKeys, mutation.Key)
			}
		}
	}
	slices.SortFunc(scratch.cmdKeys, bytes.Compare)
	// Rows: one ordered seek. Stop as soon as the range holds more rows
	// than were read.
	var rowsSum distributedtxn.RangeSum
	over := false
	err = rows.rangeFromRaw(check.After, func(key, value []byte) error {
		if len(check.After) != 0 && bytes.Equal(key, check.After) {
			return nil
		}
		if len(check.Through) != 0 && bytes.Compare(key, check.Through) > 0 {
			return errStopRangeCheck
		}
		if scratch.ownsKey(key) {
			return nil
		}
		if rowsSum.Count == check.Rows.Count {
			over = true
			return errStopRangeCheck
		}
		rowsSum.AddRow(key, uint64(len(value)), sha256.Sum256(value))
		return nil
	})
	if err != nil {
		return 0, err
	}
	if over || rowsSum != check.Rows {
		return ResultIndexConflict, nil
	}
	return ResultApplied, nil
}

// ownsKey reports whether Owner holds an intent on key or this command
// writes it. Rows arrive in key order, so the intent cursor only advances.
func (s *rangeCheckScratch) ownsKey(key []byte) bool {
	for s.ownCursor < len(s.ownEnds) {
		start := 0
		if s.ownCursor > 0 {
			start = s.ownEnds[s.ownCursor-1]
		}
		c := bytes.Compare(s.ownKeys[start:s.ownEnds[s.ownCursor]], key)
		if c > 0 {
			break
		}
		if c == 0 {
			return true
		}
		s.ownCursor++
	}
	_, found := slices.BinarySearchFunc(s.cmdKeys, key, bytes.Compare)
	return found
}

// rangeCheckCount is the number of range checks in a validated payload.
func rangeCheckCount(payload []byte) int {
	if len(payload) == 0 {
		return 0
	}
	checks, err := distributedtxn.OpenRangeChecks(payload)
	if err != nil {
		return 0
	}
	return checks.Count()
}

// transactionPayloadRelationCount is the number of distinct relations a
// single-target apply writes or checks.
func transactionPayloadRelationCount(command replication.CommandView, payload []byte) uint16 {
	count := uint16(command.RelationCount())
	if len(payload) == 0 {
		return count
	}
	checks, err := distributedtxn.OpenRangeChecks(payload)
	if err != nil {
		return count
	}
	var seen [distributedtxn.MaxRangeChecks]uint16
	unique := 0
	for checks.Next() {
		relation := checks.Check().Relation
		if commandWritesRelation(command, replication.RelationID(relation)) ||
			slices.Contains(seen[:unique], relation) {
			continue
		}
		seen[unique] = relation
		unique++
	}
	return count + uint16(unique)
}

func commandWritesRelation(command replication.CommandView, relation replication.RelationID) bool {
	batches := command.RelationBatches()
	for batches.Next() {
		if batches.Batch().Relation == relation {
			return true
		}
	}
	return false
}
