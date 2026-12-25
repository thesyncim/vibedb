package replicatedstate

import (
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

// AsOfReadCut is a data cut answered as of one timestamp: the pinned applied
// state with every row change above the timestamp undone from the
// before-image window. Like DataReadCut it is caller-owned, reusable,
// single-consumer, and must be closed. It serves point lookups; it exposes
// no physical relation, whose rows are the applied state, not the state at
// the timestamp.
type AsOfReadCut struct {
	data      DataReadCut
	at        hlc.Timestamp
	views     []beforeImageView
	undoBytes uint64
	// undoLimit overrides MaxAsOfUndoBytes when nonzero.
	undoLimit uint64
	// undo indexes, for an artifact export, the earliest change above at of
	// every key; undoIndexed reports whether it describes the pinned views.
	undo        []asOfUndoEntry
	undoIndexed bool
	rewind      asOfRelationRange
}

// ArmAsOf arms the group's before-image window and returns its floor. A
// window armed now holds no history, so its floor is the commit clock.
func (m *Machine) ArmAsOf() (hlc.Timestamp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return hlc.Timestamp{}, err
	}
	if !m.initialized {
		return hlc.Timestamp{}, ErrReadBehind
	}
	if m.beforeImages == nil {
		pool := m.options.beforeImagePool
		if pool == nil {
			pool = processBeforeImagePool
		}
		m.beforeImages = newBeforeImageWindow(pool, m.publication.CommitClock)
	}
	return m.beforeImages.floor(), nil
}

// AsOfFloor returns the window floor and whether the window is armed.
func (m *Machine) AsOfFloor() (hlc.Timestamp, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.beforeImages == nil {
		return hlc.Timestamp{}, false
	}
	return m.beforeImages.floor(), true
}

// DataReadCutAsOfInto pins every admitted relation and the window as of at.
// It admits at when the window floor <= at <= the published closed
// timestamp; below the floor it refuses with an
// *AsOfHistoryUnavailableError carrying the floor. The first as-of read of a
// group arms its window. minimumApplied and ids mean what they mean for
// DataReadCutInto. Reusing a closed destination is allocation-free after
// warmup.
func (m *Machine) DataReadCutAsOfInto(
	ids []replication.RelationID, at hlc.Timestamp, minimumApplied uint64, dst *AsOfReadCut,
) error {
	if m == nil || dst == nil {
		return ErrInvalidTable
	}
	if dst.data.open {
		return ErrDataReadOpen
	}
	m.mu.RLock()
	armed := m.beforeImages != nil
	m.mu.RUnlock()
	if !armed {
		if _, err := m.ArmAsOf(); err != nil {
			return err
		}
	}
	dst.at = at
	return m.dataReadCutInto(ids, minimumApplied, &dst.data, dst, false)
}

// admitLocked runs under the machine's read lock.
func (cut *AsOfReadCut) admitLocked(m *Machine) error {
	window := m.beforeImages
	if window == nil {
		// Disarmed between arming and this read: the next read re-arms.
		return &AsOfHistoryUnavailableError{Requested: cut.at, Floor: m.publication.CommitClock}
	}
	window.readSince.Store(true)
	if m.publication.ClosedTimestamp.Less(cut.at) {
		return ErrAsOfNotClosed
	}
	if floor := window.floor(); cut.at.Less(floor) && beforeImageFaultInjected != beforeImageFaultIgnoreFloor {
		return &AsOfHistoryUnavailableError{Requested: cut.at, Floor: floor}
	}
	return nil
}

// pinLocked runs under the machine's read lock, after the data cut is open.
// Another group's apply can reclaim this window's oldest segment without the
// machine lock, so the floor is checked again under the segments lock, in
// the same critical section that pins what the read will use.
func (cut *AsOfReadCut) pinLocked(window *beforeImageWindow) error {
	cut.views = cut.views[:0]
	cut.undoBytes = 0
	cut.undoIndexed = false
	held := window.segments
	held.mu.Lock()
	defer held.mu.Unlock()
	if cut.at.Less(held.floor) && beforeImageFaultInjected != beforeImageFaultIgnoreFloor {
		return &AsOfHistoryUnavailableError{Requested: cut.at, Floor: held.floor}
	}
	for _, segment := range held.list {
		segment.state.Add(1)
		cut.views = append(cut.views, beforeImageView{
			segment: segment, data: segment.data[:len(segment.data):len(segment.data)],
			sealed: segment.sealed,
		})
	}
	return nil
}

// Timestamp is the timestamp the cut answers at.
func (cut *AsOfReadCut) Timestamp() hlc.Timestamp {
	if cut == nil || !cut.data.open {
		return hlc.Timestamp{}
	}
	return cut.at
}

// Fence is the serving fence of the pinned applied state.
func (cut *AsOfReadCut) Fence() SnapshotFence {
	if cut == nil {
		return SnapshotFence{}
	}
	return cut.data.Fence()
}

// FullOwnership and OwnsKey mean what they mean for DataReadCut.
func (cut *AsOfReadCut) FullOwnership() bool {
	return cut != nil && cut.data.FullOwnership()
}

func (cut *AsOfReadCut) OwnsKey(id replication.RelationID, key []byte) bool {
	return cut != nil && cut.data.OwnsKey(id, key)
}

// AppendRaw appends the value key had in relation id at the cut's timestamp.
func (cut *AsOfReadCut) AppendRaw(
	id replication.RelationID, key []byte, dst []byte,
) ([]byte, bool, error) {
	if cut == nil {
		return dst, false, ErrInvalidTable
	}
	snapshot, ok := cut.data.Relation(id)
	if !ok || len(key) == 0 {
		return dst, false, ErrInvalidTable
	}
	if beforeImageFaultInjected != beforeImageFaultNoUndo {
		for i := range cut.views {
			record, found := cut.views[i].firstAbove(id, key, cut.at)
			if !found {
				continue
			}
			limit := cut.undoLimit
			if limit == 0 {
				limit = MaxAsOfUndoBytes
			}
			if cut.undoBytes+uint64(record.size) > limit {
				return dst, false, &AsOfUndoBoundError{Limit: limit}
			}
			cut.undoBytes += uint64(record.size)
			if !record.found {
				return dst, false, nil
			}
			return append(dst, record.before...), true, nil
		}
	}
	return snapshot.AppendDocument(dst, key)
}

// OwnsAsOfReadCut prevents binding an as-of cut to a different SQL owner.
func (m *Machine) OwnsAsOfReadCut(cut *AsOfReadCut) bool {
	if m == nil || cut == nil {
		return false
	}
	return m.OwnsDataReadCut(&cut.data)
}

// BaseDataCut returns the pinned applied DataReadCut underlying this as-of cut.
// Callers reading from BaseDataCut MUST overlay ForEachUndoAbove for every
// relation they read so rows mutated after Timestamp() are rolled back to their
// exact state at Timestamp().
func (cut *AsOfReadCut) BaseDataCut() *DataReadCut {
	if cut == nil || !cut.data.open {
		return nil
	}
	return &cut.data
}

// ForEachUndoAbove visits the earliest before-image record strictly above
// Timestamp() for every key modified in relation id after Timestamp().
// For each visited key:
//   - existed == true: at Timestamp() the key existed with value before.
//   - existed == false: at Timestamp() the key did not exist (it was inserted
//     after Timestamp()).
//
// Keys not visited were untouched after Timestamp() and match BaseDataCut().
// Enforces the cut's undo byte bound, returning *AsOfUndoBoundError if exceeded.
func (cut *AsOfReadCut) ForEachUndoAbove(
	id replication.RelationID,
	visit func(key, before []byte, existed bool) error,
) error {
	if cut == nil || !cut.data.open || visit == nil {
		return ErrInvalidTable
	}
	if _, ok := cut.data.Relation(id); !ok {
		return ErrInvalidTable
	}
	if beforeImageFaultInjected == beforeImageFaultNoUndo || len(cut.views) == 0 {
		return nil
	}
	limit := cut.undoLimit
	if limit == 0 {
		limit = MaxAsOfUndoBytes
	}
	var seen map[string]struct{}
	for i := range cut.views {
		data := cut.views[i].data
		for offset := 0; offset < len(data); {
			record := decodeBeforeImageRecord(data, offset)
			offset += record.size
			if record.relation != id || !cut.at.Less(record.ts) {
				continue
			}
			keyStr := string(record.key)
			if seen != nil {
				if _, already := seen[keyStr]; already {
					continue
				}
			}
			if cut.undoBytes+uint64(record.size) > limit {
				return &AsOfUndoBoundError{Limit: limit}
			}
			cut.undoBytes += uint64(record.size)
			if seen == nil {
				seen = make(map[string]struct{}, 16)
			}
			seen[keyStr] = struct{}{}
			if err := visit(record.key, record.before, record.found); err != nil {
				return err
			}
		}
	}
	return nil
}

// Close releases the pinned segments and the data cut.
func (cut *AsOfReadCut) Close() error {
	if cut == nil || !cut.data.open {
		return nil
	}
	for i := range cut.views {
		cut.views[i].segment.unpin()
		cut.views[i] = beforeImageView{}
	}
	cut.views = cut.views[:0]
	// The index aliases the unpinned segments: drop the references.
	clear(cut.undo)
	cut.undo = cut.undo[:0]
	cut.undoIndexed = false
	cut.at = hlc.Timestamp{}
	return cut.data.Close()
}
