package driver

import (
	"fmt"
)

// tempSeqState holds a temporary table sequence or a memory catalog sequence.
type tempSeqState struct {
	owner     string
	memory    *memorySequenceSession
	meta      sequenceMeta
	curValue  int64
	curCalled bool
}

func (s *tempSeqState) clone() *tempSeqState {
	// Memory snapshots share ordinary nextval/setval advances. DDL replaces
	// the state so a rollback can still restore the prior counter and bounds.
	if s == nil || s.memory != nil {
		return s
	}
	cp := *s
	return &cp
}

// tempSeqProvider resolves session-private temp table sequences before falling
// back to the connection's permanent database sequences.
type tempSeqProvider struct {
	memorySession *byte
	lastMemory    *memorySequenceSession
	conn          *conn
}

func (p *tempSeqProvider) NextVal(name string) (int64, error) {
	if p != nil && p.conn != nil && p.conn.temps != nil {
		if p.conn.memory != nil {
			name = normalizeSequenceName(name)
			if p.conn.isReadOnlyTx() {
				return 0, ErrReadOnlyTransaction
			}
		}
		tc := p.conn.temps
		if seq, ok := tc.sequences[name]; ok && seq != nil {
			var next int64
			if !seq.curCalled {
				next = seq.curValue
			} else {
				var err error
				next, _, err = stepSequenceValue(name, seq.curValue, seq.meta.Increment, seq.meta.MinValue, seq.meta.MaxValue, seq.meta.Cycle)
				if err != nil {
					return 0, err
				}
			}
			seq.curValue = next
			seq.curCalled = true
			if seq.memory != nil {
				p.recordMemoryValue(seq.memory, next)
				p.lastMemory = seq.memory
				return next, nil
			}
			tc.seqMu.Lock()
			if tc.currval == nil {
				tc.currval = make(map[string]int64, 4)
			}
			tc.currval[name] = next
			tc.hasLast = true
			tc.lastval = next
			tc.seqMu.Unlock()
			return next, nil
		}
	}
	if p != nil && p.conn != nil && p.conn.db != nil {
		val, err := p.conn.seqSession.NextVal(name)
		if err == nil && p.conn.temps != nil {
			p.conn.temps.seqMu.Lock()
			p.conn.temps.hasLast = true
			p.conn.temps.lastval = val
			p.conn.temps.seqMu.Unlock()
		}
		return val, err
	}
	return 0, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
}

func (p *tempSeqProvider) CurrVal(name string) (int64, error) {
	if p != nil && p.conn != nil && p.conn.temps != nil {
		if p.conn.memory != nil {
			name = normalizeSequenceName(name)
		}
		tc := p.conn.temps
		if seq, ok := tc.sequences[name]; ok {
			if seq.memory != nil {
				return seq.memory.currval(p.memorySession)
			}
			tc.seqMu.Lock()
			val, defined := tc.currval[name]
			tc.seqMu.Unlock()
			if !defined {
				return 0, fmt.Errorf("%w: currval of sequence %q is not yet defined in this session", ErrSequenceStateNotInitialized, name)
			}
			return val, nil
		}
	}
	if p != nil && p.conn != nil && p.conn.db != nil {
		return p.conn.seqSession.CurrVal(name)
	}
	return 0, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
}

func (p *tempSeqProvider) SetVal(name string, value int64, isCalled bool) (int64, error) {
	if p != nil && p.conn != nil && p.conn.temps != nil {
		if p.conn.memory != nil {
			name = normalizeSequenceName(name)
			if p.conn.isReadOnlyTx() {
				return 0, ErrReadOnlyTransaction
			}
		}
		tc := p.conn.temps
		if seq, ok := tc.sequences[name]; ok && seq != nil {
			if value < seq.meta.MinValue || value > seq.meta.MaxValue {
				return 0, fmt.Errorf("%w: setval: value %d is out of bounds for sequence %q (%d..%d)",
					ErrSequenceValueOutOfRange, value, name, seq.meta.MinValue, seq.meta.MaxValue)
			}
			seq.curValue = value
			seq.curCalled = isCalled
			if seq.memory != nil {
				if isCalled {
					p.recordMemoryValue(seq.memory, value)
				}
				return value, nil
			}
			if isCalled {
				tc.seqMu.Lock()
				if tc.currval == nil {
					tc.currval = make(map[string]int64, 4)
				}
				tc.currval[name] = value
				tc.hasLast = true
				tc.lastval = value
				tc.seqMu.Unlock()
			}
			return value, nil
		}
	}
	if p != nil && p.conn != nil && p.conn.db != nil {
		val, err := p.conn.seqSession.SetVal(name, value, isCalled)
		if err == nil && isCalled && p.conn.temps != nil {
			p.conn.temps.seqMu.Lock()
			p.conn.temps.hasLast = true
			p.conn.temps.lastval = val
			p.conn.temps.seqMu.Unlock()
		}
		return val, err
	}
	return 0, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
}

func (p *tempSeqProvider) LastVal() (int64, error) {
	if p != nil && p.conn != nil && p.conn.temps != nil {
		tc := p.conn.temps
		if p.conn.memory != nil {
			if last := p.lastMemory; last != nil {
				if seq := tc.sequences[last.name]; seq != nil && seq.memory == last {
					return last.value, nil
				}
			}
			return 0, ErrSequenceStateNotInitialized
		}
		tc.seqMu.Lock()
		hasLast := tc.hasLast
		lastval := tc.lastval
		tc.seqMu.Unlock()
		if hasLast {
			return lastval, nil
		}
	}
	if p != nil && p.conn != nil && p.conn.db != nil {
		return p.conn.seqSession.LastVal()
	}
	return 0, fmt.Errorf("%w: lastval is not yet defined in this session", ErrSequenceStateNotInitialized)
}
