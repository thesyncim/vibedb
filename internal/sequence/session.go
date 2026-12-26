package sequence

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

// Source finds the sequence a name means to a session: a temporary one, one
// its open transaction created or altered, or the catalog's. The error
// matches ErrNotFound when there is none. write announces nextval or setval,
// which a read-only transaction refuses.
type Source interface {
	Sequence(name string, write bool) (*Sequence, error)
}

// Session is what one SQL session remembers of its sequences. It implements
// query.SequenceProvider.
type Session struct {
	Source Source

	mu   sync.Mutex
	used map[uint64]*use
	last *use // the sequence of the latest nextval
	rows atomic.Int64
	w    waiter
}

// use is a session's memory of one sequence.
type use struct {
	seq   *Sequence
	id    uint64
	value int64
	// The next left values after value were drawn for the statement's
	// remaining rows, and drawn counts all of its values.
	left  int64
	inc   int64
	epoch uint64
	drawn int64
}

// ExpectRows says that the statement now starting evaluates a sequence
// default once for each of n rows, so that their values can be reserved
// together. It ends what an earlier statement expected.
func (s *Session) ExpectRows(n int) {
	s.mu.Lock()
	s.settle()
	if n > 1 {
		s.rows.Store(int64(n))
	}
	s.mu.Unlock()
}

// Settle returns values an earlier statement reserved and did not use. A
// session calls it between statements.
func (s *Session) Settle() {
	if s.rows.Load() == 0 {
		return
	}
	s.mu.Lock()
	s.settle()
	s.mu.Unlock()
}

func (s *Session) settle() {
	if s.rows.Load() == 0 {
		return
	}
	s.rows.Store(0)
	for _, u := range s.used {
		if u.left > 0 {
			u.seq.giveBack(u.epoch, u.value, u.left, u.inc)
		}
		u.left, u.drawn = 0, 0
	}
}

// NextVal draws the next value of name.
func (s *Session) NextVal(name string) (int64, error) {
	q, err := s.Source.Sequence(name, true)
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if u := s.last; u != nil && u.seq == q && u.left > 0 {
		u.value += u.inc
		u.left--
		return u.value, nil
	}
	return s.draw(q)
}

func (s *Session) draw(q *Sequence) (int64, error) {
	w := &s.w
	w.want = 1
	rows := s.rows.Load()
	if rows > 1 {
		if u := s.find(q); u != nil {
			if u.left > 0 {
				s.last = u
				u.value += u.inc
				u.left--
				return u.value, nil
			}
			// A second column may draw from the same sequence.
			w.want = rows - u.drawn%rows
		} else {
			w.want = rows
		}
	}
	q.draw(w)
	if w.err != nil {
		return 0, w.err
	}
	u := s.remember(q, w.id, w.first)
	s.last = u
	u.left, u.inc, u.epoch = w.n-1, w.inc, w.epoch
	if rows > 1 {
		u.drawn += w.n
	}
	return w.first, nil
}

// find returns the session's memory of q itself, not of an altered copy.
func (s *Session) find(q *Sequence) *use {
	if s.last != nil && s.last.seq == q {
		return s.last
	}
	for _, u := range s.used {
		if u.seq == q {
			return u
		}
	}
	return nil
}

func (s *Session) remember(q *Sequence, id uint64, value int64) *use {
	u := s.last
	if u == nil || u.id != id {
		if u = s.used[id]; u == nil {
			if s.used == nil {
				s.used = make(map[uint64]*use, 4)
			}
			u = &use{id: id}
			s.used[id] = u
		}
	}
	if u.seq != q {
		u.seq, u.left, u.drawn = q, 0, 0
	}
	u.value = value
	return u
}

// CurrVal returns the value this session last drew from name.
func (s *Session) CurrVal(name string) (int64, error) {
	q, err := s.Source.Sequence(name, false)
	if err != nil {
		return 0, err
	}
	id, live := q.ID()
	if !live {
		return 0, q.notFound()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if u := s.used[id]; u != nil {
		return u.value, nil
	}
	return 0, fmt.Errorf("%w: currval of sequence %q is not yet defined in this session", ErrNotDefined, q.name)
}

// SetVal moves name to value, which is the last value handed out, or the
// next one if called is false.
func (s *Session) SetVal(name string, value int64, called bool) (int64, error) {
	q, err := s.Source.Sequence(name, true)
	if err != nil {
		return 0, err
	}
	if err := q.Set(context.Background(), value, called); err != nil {
		return 0, err
	}
	id, _ := q.ID()
	s.mu.Lock()
	defer s.mu.Unlock()
	if called {
		// PostgreSQL moves currval here, and lastval only when this is the
		// sequence nextval last used.
		s.remember(q, id, value)
	}
	if u := s.used[id]; u != nil {
		u.left = 0
	}
	return value, nil
}

// LastVal returns the value of the latest nextval in this session.
func (s *Session) LastVal() (int64, error) {
	s.mu.Lock()
	u := s.last
	var (
		has  bool
		name string
		uid  uint64
		val  int64
	)
	if u != nil {
		has = true
		name = u.seq.name
		uid = u.id
		val = u.value
	}
	s.mu.Unlock()
	if has {
		// The sequence may have been dropped since, or a new one have its name.
		if q, err := s.Source.Sequence(name, false); err == nil {
			if id, live := q.ID(); live && id == uid {
				return val, nil
			}
		}
	}
	return 0, fmt.Errorf("%w: lastval is not yet defined in this session", ErrNotDefined)
}

// Forget drops everything the session remembers (DISCARD SEQUENCES).
func (s *Session) Forget() {
	s.mu.Lock()
	s.settle()
	s.used, s.last = nil, nil
	s.mu.Unlock()
}
