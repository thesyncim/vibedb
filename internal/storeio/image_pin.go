package storeio

import (
	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/internal/spill"
)

// SplitPin keeps an oversized journal cut readable after the writer gates
// are released. A pin has one reader and must be released before reuse.
type SplitPin struct {
	owner *ImageSplit
	lease *splitLease
}

// The reader borrows the spill until Release. The writer may detach it,
// in which case the reader takes responsibility for the final close.
type splitLease struct {
	from, end          RecoveryPosition
	file               spill.Scratch
	head, tail, suffix int
	windows            []splitWindow
	inline             firstWindows
	reclaim            bool // protected by owner.mu
}

var splitLeases scratchlease.WithFirst[splitLease]

// Pin requires the table writer. The suffix grows backwards from the head
// into free space. Rotations append forwards from the tail. Neither range
// can be reused until Release, even if the writer drops its history.
func (s *ImageSplit) Pin(r *RecoveryJournal, from RecoveryPosition, pin *SplitPin) bool {
	if r == nil || r.hasBufferedBytes.Load() || pin.lease != nil {
		return false
	}
	end := r.Position()
	if sameImageWindow(from.Header, end.Header) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil || s.pin != nil {
		return false
	}
	retained, ok := s.retainedLocked(from, end)
	if !ok || end.Offset > uint64(splitSpillBytes-retained) {
		return false
	}
	suffix := s.head + splitSpillBytes - int(end.Offset)
	if !s.writeSpill(r.file, 0, int(end.Offset), suffix) {
		return false
	}
	v := splitLeases.Acquire()
	v.from, v.end = from, end
	v.head, v.tail, v.suffix = s.head, s.tail, suffix
	v.file = *s.file
	// The two-entry array can return to its pool during rotation. Larger
	// arrays are append-only until Release allows trim to move the head.
	if cap(s.windows) == len(firstWindows{}) {
		v.windows = append(v.inline[:0], s.windows...)
	} else {
		v.windows = s.windows[:len(s.windows):len(s.windows)]
	}
	s.pin = v
	pin.owner, pin.lease = s, v
	return true
}

func (pin *SplitPin) Release() {
	s, v := pin.owner, pin.lease
	if v == nil {
		return
	}
	s.mu.Lock()
	var closeFile spill.Scratch
	if s.pin != v {
		closeFile = v.file
	} else {
		s.pin = nil
		if v.reclaim {
			closeFile = s.reclaim(splitAck(s.ack.Load()))
		}
	}
	s.mu.Unlock()
	closeFile.Close()
	pin.owner, pin.lease = nil, nil
	splitLeases.Release(v)
}

func (pin *SplitPin) Active() bool { return pin.lease != nil }

// Stream reads only the pinned spill, never the active recovery journal.
func (pin *SplitPin) Stream(name string, from, dst RecoveryPosition, out *SplitOutput) (RecoveryPosition, error) {
	var d ImageDelta
	return pin.StreamGroup(&d, name, from, dst, TxnMarkerHeader{}, out)
}

// StreamGroup translates references in the caller's private decision prefix.
func (pin *SplitPin) StreamGroup(d *ImageDelta, name string, from, dst RecoveryPosition, marker TxnMarkerHeader, out *SplitOutput) (RecoveryPosition, error) {
	v := pin.lease
	if v == nil || out == nil || from != v.from || from.Sequence != dst.Sequence || from.Sequence > v.end.Sequence {
		return dst, ErrJournalGap
	}
	return pin.owner.appendWindow(d, nil, name, from, dst, marker, out, v.end, v)
}
