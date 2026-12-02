package replicatedstate

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/store/durable"
)

// MaxExecutionPinActiveScanRows is the hard per-call page cap for an active
// execution-pin scan. Its records fit one native read response well inside
// the response value bound.
const MaxExecutionPinActiveScanRows = 256

// ExecutionPinReadResult is one exact hidden-row point read at a coherent
// replicated publication. Record is detached fixed-width state. CommitClock is
// the group's replicated commit clock at the same cut, the clock a lease
// expiry is measured on.
type ExecutionPinReadResult struct {
	Fence       SnapshotFence
	Found       bool
	Record      executionpin.Record
	CommitClock hlc.Timestamp
}

// ExecutionPinRead performs the serving read used to fence gateway side
// effects. The caller supplies a ReadIndex-derived applied floor; a local or
// follower-only observation cannot satisfy this contract.
func (m *Machine) ExecutionPinRead(
	pin executionpin.PinID,
	minimumApplied uint64,
) (ExecutionPinReadResult, error) {
	if m == nil || pin == (executionpin.PinID{}) || minimumApplied == 0 {
		return ExecutionPinReadResult{}, ErrExecutionPinStateCorrupt
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return ExecutionPinReadResult{}, err
	}
	if !m.initialized {
		return ExecutionPinReadResult{}, ErrWrongBinding
	}
	if m.publication.Applied < minimumApplied {
		return ExecutionPinReadResult{}, ErrReadBehind
	}
	snapshot, err := m.executionPinReadCutLocked()
	if err != nil {
		return ExecutionPinReadResult{}, m.fail(err)
	}
	record, found, readErr := executionPinRecordAt(pointSnapshot{value: snapshot}, pin)
	closeErr := m.applyCut.Close()
	if readErr != nil || closeErr != nil {
		return ExecutionPinReadResult{}, m.fail(errors.Join(readErr, closeErr))
	}
	return ExecutionPinReadResult{
		Fence: m.transactionRecoveryFenceLocked(), Found: found, Record: record,
		CommitClock: m.publication.CommitClock,
	}, nil
}

// LookupExecutionPin returns one exact durable lifecycle row through an indexed
// point read. Terminal tombstones remain visible for delayed-command fencing.
func (m *Machine) LookupExecutionPin(pin executionpin.PinID) (executionpin.Record, bool, error) {
	if pin == (executionpin.PinID{}) {
		return executionpin.Record{}, false, ErrExecutionPinStateCorrupt
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return executionpin.Record{}, false, err
	}
	if !m.initialized {
		return executionpin.Record{}, false, ErrWrongBinding
	}
	snapshot, err := m.executionPinReadCutLocked()
	if err != nil {
		return executionpin.Record{}, false, m.fail(err)
	}
	record, found, readErr := executionPinRecordAt(pointSnapshot{value: snapshot}, pin)
	closeErr := m.applyCut.Close()
	if readErr != nil || closeErr != nil {
		return executionpin.Record{}, false, m.fail(errors.Join(readErr, closeErr))
	}
	return record, found, nil
}

// ExecutionPinScanResult is one PinID-ordered page of active pins. Next is
// the last returned PinID when at least one more active pin follows it, and
// zero when the page ends the scan; an empty page always has a zero Next.
type ExecutionPinScanResult struct {
	Fence   SnapshotFence
	Records []executionpin.Record
	Next    executionpin.PinID
}

// ScanActiveExecutionPins returns the next bounded PinID-ordered page of
// active pins for one exact ledger-home group, strictly after the cursor. It
// seeks the compact active index directly to the cursor, so the work per call
// is at most limit record reads and limit+1 index rows regardless of cursor
// position. Every referenced record digest is verified. The caller supplies a
// ReadIndex-derived applied floor, as for ExecutionPinRead. Lease liveness is
// not filtered: an active pin whose lease has lapsed is returned.
func (m *Machine) ScanActiveExecutionPins(
	group executionpin.ID,
	after executionpin.PinID,
	limit int,
	minimumApplied uint64,
) (ExecutionPinScanResult, error) {
	if group == (executionpin.ID{}) || minimumApplied == 0 ||
		limit <= 0 || limit > MaxExecutionPinActiveScanRows {
		return ExecutionPinScanResult{}, ErrExecutionPinStateCorrupt
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return ExecutionPinScanResult{}, err
	}
	if !m.initialized {
		return ExecutionPinScanResult{}, ErrWrongBinding
	}
	if m.publication.Applied < minimumApplied {
		return ExecutionPinScanResult{}, ErrReadBehind
	}
	snapshot, err := m.executionPinReadCutLocked()
	if err != nil {
		return ExecutionPinScanResult{}, m.fail(err)
	}
	var lower [executionPinActiveStorageKeyBytes]byte
	lower[0] = executionPinActivePrefix
	copy(lower[1:17], group[:])
	copy(lower[17:], after[:])
	var upper [17]byte
	copy(upper[:], lower[:17])
	// The group prefix is below 0xff..ff because its first byte is a fixed
	// system-key prefix, so this carry always terminates inside the prefix.
	for index := 16; index >= 0; index-- {
		upper[index]++
		if upper[index] != 0 {
			break
		}
	}
	lowerKey := lower[:]
	if after == (executionpin.PinID{}) {
		lowerKey = lower[:17]
	}
	result := ExecutionPinScanResult{Records: make([]executionpin.Record, 0, min(limit, 16))}
	err = snapshot.RangeBoundsRaw(lowerKey, upper[:], after != (executionpin.PinID{}),
		func(key, value []byte) error {
			if len(key) != executionPinActiveStorageKeyBytes ||
				len(value) != executionPinActiveValueBytes ||
				!bytes.Equal(key[:17], lower[:17]) {
				return ErrExecutionPinStateCorrupt
			}
			if len(result.Records) == limit {
				result.Next = result.Records[limit-1].PinID
				return errStopExecutionPinScan
			}
			var pin executionpin.PinID
			copy(pin[:], key[17:])
			record, found, readErr := executionPinRecordAt(pointSnapshot{value: snapshot}, pin)
			if readErr != nil || !found {
				return errors.Join(readErr, ErrExecutionPinStateCorrupt)
			}
			encoded, encodeErr := executionpin.AppendRecord(nil, record)
			if encodeErr != nil || !validateExecutionPinActiveRow(key, value, record, encoded) {
				return errors.Join(encodeErr, ErrExecutionPinStateCorrupt)
			}
			result.Records = append(result.Records, record)
			return nil
		})
	if errors.Is(err, errStopExecutionPinScan) {
		err = nil
	}
	closeErr := m.applyCut.Close()
	if err != nil || closeErr != nil {
		return ExecutionPinScanResult{}, m.fail(errors.Join(err, closeErr))
	}
	result.Fence = m.transactionRecoveryFenceLocked()
	return result, nil
}

// ValidExecutionPinScanPage checks one page against the request that produced
// it: at most limit valid active records, all homed on group, in strictly
// increasing PinID order above after, and a Next that is either zero or the
// last PinID of a full page. Servers and clients apply the same check.
func ValidExecutionPinScanPage(
	group executionpin.ID,
	after executionpin.PinID,
	limit int,
	records []executionpin.Record,
	next executionpin.PinID,
) bool {
	if group == (executionpin.ID{}) || limit <= 0 ||
		limit > MaxExecutionPinActiveScanRows || len(records) > limit {
		return false
	}
	prior := after
	for index := range records {
		record := records[index]
		if !record.Valid() || record.Status != executionpin.StatusActive ||
			record.Binding.LedgerHomeGroup != group ||
			(index != 0 || after != (executionpin.PinID{})) &&
				bytes.Compare(record.PinID[:], prior[:]) <= 0 {
			return false
		}
		prior = record.PinID
	}
	return next == (executionpin.PinID{}) ||
		len(records) == limit && next == records[len(records)-1].PinID
}

var errStopExecutionPinScan = errors.New("replicatedstate: stop execution-pin scan")

// The caller holds m.mu and closes the entire reusable cut before returning.
// A standalone system snapshot can require materialization beyond the durable
// checkpoint certificate. The database snapshot API delegates that pressure
// to the collection's owning checkpoint group, certifying every member before
// retrying. Only the system relation needs a read lease: ordinary pin lookups
// must not acquire leases or materialize unrelated user/index relations.
func (m *Machine) executionPinReadCutLocked() (*durable.Snapshot, error) {
	members := [1]durable.NamedCollection{{Name: systemCollectionName, Collection: m.system.Collection}}
	if err := durable.SnapshotCollectionsInto(&m.applyCut, members[:]); err != nil {
		return nil, err
	}
	snapshot, ok := m.applyCut.CollectionHandle(m.system.Collection)
	if !ok || snapshot == nil {
		return nil, errors.Join(ErrInconsistentSnapshot, m.applyCut.Close())
	}
	return snapshot, nil
}
