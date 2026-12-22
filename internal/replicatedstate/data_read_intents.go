package replicatedstate

import (
	"bytes"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

// IntentSpan is a key range that a read depends on. An empty Lower or Upper
// leaves that side open. Upper is exclusive, and Lower is inclusive unless
// LowerExclusive is set.
type IntentSpan struct {
	Relation       replication.RelationID
	Lower, Upper   []byte
	LowerExclusive bool
}

func (span *IntentSpan) contains(key []byte) bool {
	if len(span.Lower) != 0 {
		if order := bytes.Compare(key, span.Lower); order < 0 || order == 0 && span.LowerExclusive {
			return false
		}
	}
	return len(span.Upper) == 0 || bytes.Compare(key, span.Upper) < 0
}

// UncheckedDataReadCutInto is DataReadCutInto for a reader that knows its key
// ranges only later. It admits a group with unresolved intents. While
// HasIntents reports true, the reader must pass every range it depends on to
// CheckIntents before it uses a row: a transaction may be committed and
// acknowledged with its rows still pending here.
func (m *Machine) UncheckedDataReadCutInto(
	ids []replication.RelationID, minimumApplied uint64, dst *DataReadCut,
) error {
	return m.dataReadCutInto(ids, minimumApplied, dst, nil, true)
}

// HasIntents reports that the group held unresolved intents at this cut.
func (cut *DataReadCut) HasIntents() bool {
	return cut != nil && cut.open && cut.intents
}

// CheckIntents refuses a read whose spans hold an intent at this cut. It
// costs one ordered seek per span, and nothing on a cut without intents.
func (cut *DataReadCut) CheckIntents(spans []IntentSpan) error {
	if !cut.HasIntents() || len(spans) == 0 {
		return nil
	}
	system, ok := cut.cut.TableHandle(cut.owner.system.Table)
	if !ok {
		return ErrInconsistentSnapshot
	}
	owner, found, err := firstTransactionIntent(pointSnapshot{value: system}, spans)
	if err != nil || !found {
		return err
	}
	wait := &IntentWait{machine: cut.owner, spans: make([]IntentSpan, len(spans))}
	for i, span := range spans {
		span.Lower, span.Upper = bytes.Clone(span.Lower), bytes.Clone(span.Upper)
		wait.spans[i] = span
	}
	return &TransactionIntentActiveError{Owner: owner, Wait: wait}
}

// CheckAllIntents refuses a read of unknown extent on a cut with any intent.
func (cut *DataReadCut) CheckAllIntents() error {
	if !cut.HasIntents() {
		return nil
	}
	return &TransactionIntentActiveError{Wait: &IntentWait{machine: cut.owner}}
}

// firstTransactionIntent returns the owner of an intent inside spans.
func firstTransactionIntent(system pointSnapshot, spans []IntentSpan) (owner distributedtxn.ID, found bool, err error) {
	var seek [maxTransactionIntentKeyBytes]byte
	for i := range spans {
		span := &spans[i]
		prefix := appendTransactionIntentRelationPrefix(seek[:0], span.Relation)
		prefixLen := len(prefix)
		// Intent keys order by a prefix of the row key; a longer key's
		// neighbours are told apart by the full key in the intent.
		lower := append(prefix, transactionIntentOrderPrefix(span.Lower)...)
		upper := transactionIntentOrderPrefix(span.Upper)
		err = system.rangeFromRaw(lower, func(key, value []byte) error {
			if len(key) < prefixLen || !bytes.Equal(key[:prefixLen], lower[:prefixLen]) ||
				len(upper) != 0 && bytes.Compare(transactionIntentStoredOrderPrefix(key[prefixLen:]), upper) > 0 {
				return errStopRangeCheck
			}
			intent, err := OpenTransactionIntent(value)
			if err != nil || intent.Relation != span.Relation {
				return ErrTransactionStateCorrupt
			}
			if !span.contains(intent.RawKey) {
				return nil
			}
			owner, found = intent.ID, true
			return errStopRangeCheck
		})
		if err != nil || found {
			return owner, found, err
		}
	}
	return owner, false, nil
}

// IntentWaiter waits for the intents that refused a read. Pending returns nil
// once the read may try again, and otherwise a channel that closes when the
// caller should ask again.
type IntentWaiter interface {
	Pending() <-chan struct{}
}

// IntentWait is what a refused read waits for: its spans free of intents, or
// without spans a group free of them.
type IntentWait struct {
	machine *Machine
	spans   []IntentSpan
}

// Pending implements IntentWaiter. Both the intents and the channel are read
// under the machine's lock, so no release falls between.
func (wait *IntentWait) Pending() <-chan struct{} {
	m := wait.machine
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.checkUsable() != nil {
		return nil
	}
	if len(wait.spans) == 0 {
		if m.state.TransactionIntentRows == 0 {
			return nil
		}
		return m.intentsCleared.join()
	}
	_, found, err := firstTransactionIntent(pointSnapshot{live: m.system.Table}, wait.spans)
	if err != nil || !found {
		// The next attempt reports an error itself.
		return nil
	}
	return m.intentReleased.join()
}

// waitForIntentKey waits for the intent on one key.
func (m *Machine) waitForIntentKey(relation replication.RelationID, key []byte) *IntentWait {
	bound := append(bytes.Clone(key), 0)
	return &IntentWait{machine: m, spans: []IntentSpan{{
		Relation: relation, Lower: bound[:len(key)], Upper: bound,
	}}}
}
