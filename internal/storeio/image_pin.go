package storeio

// SplitPin keeps an oversized journal cut readable after the writer gates
// are released. While pinned, only the split mutex is held. Never acquire
// a table or catalog lock before releasing the pin.
type SplitPin struct {
	s   *ImageSplit
	end RecoveryPosition
}

// Pin requires the table writer. Copy only the live suffix into free ring
// space. Keep the logical tail unchanged so retries and later rotations
// see exactly the original retained history, even after a short write.
func (s *ImageSplit) Pin(r *RecoveryJournal, from RecoveryPosition, pin *SplitPin) bool {
	if r == nil || r.hasBufferedBytes.Load() || pin.s != nil {
		return false
	}
	end := r.Position()
	if sameImageWindow(from.Header, end.Header) {
		return false
	}
	s.mu.Lock()
	if s.file != nil {
		if _, ok := s.retainedLocked(from, end); ok {
			tail := s.tail
			ok = s.retain(r.file, 0, end.Offset, 0, nil)
			s.tail = tail
			if ok {
				pin.s, pin.end = s, end
				return true
			}
		}
	}
	s.mu.Unlock()
	return false
}

func (pin *SplitPin) Release() {
	if pin.s != nil {
		pin.s.mu.Unlock()
		pin.s = nil
	}
}

// Stream reads only the pinned spill, never the active recovery journal.
func (pin *SplitPin) Stream(name string, from, dst RecoveryPosition, out *SplitOutput) (RecoveryPosition, error) {
	if pin.s == nil || out == nil || from.Sequence != dst.Sequence || from.Sequence > pin.end.Sequence || sameImageWindow(from.Header, pin.end.Header) {
		return dst, ErrJournalGap
	}
	var d ImageDelta
	return pin.s.appendWindow(&d, nil, name, from, dst, TxnMarkerHeader{}, out, pin.end, true)
}
