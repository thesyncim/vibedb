package sequence

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"sync"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
)

var errLost = errors.New("connection lost")

// memStore keeps one sequence like a replicated catalog. Every lose-th
// write reports an error, after applying it every other time.
type memStore struct {
	mu    sync.Mutex
	state State
	ahead int64
	swaps int
	lose  int
}

func (m *memStore) Ahead() int64 { return m.ahead }

func (m *memStore) Swap(_ context.Context, _ string, prior, next State) (State, bool, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.swaps++
	next.Version = NewID()
	lost := m.lose > 0 && m.swaps%m.lose == 0
	if lost && m.swaps%(2*m.lose) != 0 {
		return State{}, false, false, errLost
	}
	if m.state.ID == 0 {
		return State{}, false, false, nil
	}
	if prior != m.state {
		return m.state, false, true, nil
	}
	m.state = next
	if lost {
		return State{}, false, false, errLost
	}
	return next, true, true, nil
}

func create(t testing.TB, text string) State {
	t.Helper()
	tree, err := sqlast.ParseStatement("CREATE SEQUENCE s " + text)
	if err != nil {
		t.Fatal(err)
	}
	state, err := Create(tree.CreateSequence.Options, "BIGINT")
	if err != nil {
		t.Fatal(err)
	}
	return state
}

type one struct{ q *Sequence }

func (o one) Sequence(string, bool) (*Sequence, error) { return o.q, nil }

func next(t testing.TB, s *Session, want int64) {
	t.Helper()
	if v, err := s.NextVal("s"); err != nil || v != want {
		t.Fatalf("nextval = %d, %v, want %d", v, err, want)
	}
}

// Gateways that share a store, lose answers and restart never hand out a
// value twice, whatever the sequence's CACHE and the sessions' batches are.
func TestNoValueTwiceAcrossGatewaysAndCrashes(t *testing.T) {
	for _, ddl := range []string{"", "CACHE 7", "INCREMENT BY -3 MAXVALUE 5 START 5", "INCREMENT BY 5 CACHE 3"} {
		for _, ahead := range []int64{1, 32} {
			store := &memStore{state: create(t, ddl), ahead: ahead, lose: 5}
			var mu sync.Mutex
			seen := make(map[int64]bool)
			var wg sync.WaitGroup
			for g := range 3 {
				wg.Go(func() {
					rng := rand.New(rand.NewPCG(uint64(g), 1))
					for range 6 { // each round is a gateway that then crashes
						store.mu.Lock()
						q := New("s", store.state, store)
						store.mu.Unlock()
						var sessions sync.WaitGroup
						for range 4 {
							rows, unused := 1+rng.IntN(20), rng.IntN(3)
							sessions.Go(func() {
								s := &Session{Source: one{q}}
								for range 5 {
									s.ExpectRows(rows)
									for range max(1, rows-unused) {
										v, err := s.NextVal("s")
										if errors.Is(err, errLost) {
											continue
										}
										if err != nil {
											t.Error(err)
											return
										}
										mu.Lock()
										if seen[v] {
											t.Errorf("%q ahead %d: %d came up twice", ddl, ahead, v)
										}
										seen[v] = true
										mu.Unlock()
									}
									s.Settle()
								}
							})
						}
						sessions.Wait()
					}
				})
			}
			wg.Wait()
		}
	}
}

// Queued draws share one write and still get their own values.
func TestDrawsShareWrites(t *testing.T) {
	store := &memStore{state: create(t, ""), ahead: 1}
	s := &Session{Source: one{New("s", store.state, store)}}
	s.ExpectRows(100)
	for i := range int64(100) {
		next(t, s, i+1)
	}
	if store.swaps != 1 {
		t.Fatalf("100 rows took %d writes", store.swaps)
	}
	s.Settle()
	next(t, s, 101)
	// A statement that fails returns what its other rows would have used.
	s.ExpectRows(10)
	next(t, s, 102)
	next(t, s, 103)
	s.Settle()
	next(t, s, 104)
	// But not once another session drew after it.
	other := &Session{Source: s.Source}
	s.ExpectRows(10)
	next(t, s, 105)
	next(t, other, 115)
	s.Settle()
	next(t, s, 116)
}

func TestBoundsAndCycles(t *testing.T) {
	for _, tc := range []struct {
		ddl  string
		want []int64
		err  bool
	}{
		{"MAXVALUE 3", []int64{1, 2, 3}, true},
		{"MAXVALUE 3 CYCLE", []int64{1, 2, 3, 1, 2, 3, 1}, false},
		{"INCREMENT BY -2 MINVALUE -3 MAXVALUE 3 START 1 CYCLE", []int64{1, -1, -3, 3, 1}, false},
		{"INCREMENT BY 10 MAXVALUE 15", []int64{1, 11}, true},
		{"START 9223372036854775806", []int64{math.MaxInt64 - 1, math.MaxInt64}, true},
		{"INCREMENT BY -1 MINVALUE -9223372036854775808 MAXVALUE -1 START -9223372036854775807", []int64{math.MinInt64 + 1, math.MinInt64}, true},
		{"INCREMENT BY 9223372036854775807", []int64{1}, true},
	} {
		for _, cache := range []int64{1, 2, 50} {
			for _, rows := range []int{1, 4} {
				for _, stored := range []bool{false, true} {
					state := create(t, tc.ddl)
					state.Cache = cache
					q := New("s", state, nil)
					if stored {
						q = New("s", state, &memStore{state: state, ahead: 32})
					}
					s := &Session{Source: one{q}}
					s.ExpectRows(rows)
					for _, want := range tc.want {
						next(t, s, want)
					}
					if tc.err {
						for range 2 {
							if _, err := s.NextVal("s"); !errors.Is(err, ErrExhausted) {
								t.Fatalf("%s: %v, want exhaustion", tc.ddl, err)
							}
						}
						if last := q.Position().Last; last != tc.want[len(tc.want)-1] {
							t.Fatalf("%s: exhausted at %d", tc.ddl, last)
						}
					}
				}
			}
		}
	}
}

func TestSessionValues(t *testing.T) {
	a, b := New("a", create(t, ""), nil), New("b", create(t, "START 50"), nil)
	names := map[string]*Sequence{"a": a, "b": b}
	s := &Session{Source: sourceFunc(func(name string) (*Sequence, error) {
		if q := names[name]; q != nil {
			return q, nil
		}
		return nil, ErrNotFound
	})}
	value := func(want int64) func(int64, error) {
		return func(v int64, err error) {
			t.Helper()
			if err != nil || v != want {
				t.Fatalf("got %d, %v, want %d", v, err, want)
			}
		}
	}
	undefined := func(_ int64, err error) {
		t.Helper()
		if !errors.Is(err, ErrNotDefined) {
			t.Fatalf("got %v, want ErrNotDefined", err)
		}
	}
	undefined(s.CurrVal("a"))
	undefined(s.LastVal())
	value(1)(s.NextVal("a"))
	value(50)(s.NextVal("b"))
	value(1)(s.CurrVal("a"))
	value(50)(s.LastVal())
	value(9)(s.SetVal("a", 9, true)) // not the sequence last used
	value(9)(s.CurrVal("a"))
	value(50)(s.LastVal())
	value(70)(s.SetVal("b", 70, true))
	value(70)(s.LastVal())
	value(80)(s.SetVal("b", 80, false))
	value(70)(s.CurrVal("b"))
	value(80)(s.NextVal("b"))
	names["b"] = New("b", create(t, ""), nil)
	undefined(s.LastVal())
	undefined(s.CurrVal("b"))
	value(9)(s.CurrVal("a"))
	s.Forget()
	undefined(s.CurrVal("a"))
}

type sourceFunc func(string) (*Sequence, error)

func (f sourceFunc) Sequence(name string, _ bool) (*Sequence, error) { return f(name) }

func TestDroppedElsewhere(t *testing.T) {
	store := &memStore{state: create(t, ""), ahead: 1}
	q := New("s", store.state, store)
	if _, err := q.Next(); err != nil {
		t.Fatal(err)
	}
	store.state = State{}
	for range 2 {
		if _, err := q.Next(); !errors.Is(err, ErrNotFound) {
			t.Fatal(err)
		}
	}
}

func TestNextValAllocs(t *testing.T) {
	for name, store := range map[string]Store{"memory": nil, "stored": &memStore{state: create(t, ""), ahead: 32}} {
		state := create(t, "")
		if m, ok := store.(*memStore); ok {
			state = m.state
		}
		s := &Session{Source: one{New("s", state, store)}}
		next(t, s, 1)
		if n := testing.AllocsPerRun(1000, func() {
			s.ExpectRows(5)
			for range 5 {
				if _, err := s.NextVal("s"); err != nil {
					t.Fatal(err)
				}
			}
			s.Settle()
		}); n != 0 {
			t.Errorf("%s: nextval allocates %v times", name, n)
		}
	}
}

func TestMerge(t *testing.T) {
	base := State{DataType: "BIGINT", Increment: 1, MinValue: 1, MaxValue: 100, Start: 1, Cache: 1, Last: 1, Called: true, ID: 7}
	at := func(s State, last int64) State { s.Last = last; return s }
	altered, moved := base, base
	altered.MaxValue, altered.Version = 10, 9
	moved.Increment = 5
	for name, tc := range map[string]struct {
		s, now    State
		restarted bool
		last      int64 // 0 for a conflict
	}{
		"nobody drew":            {s: altered, now: base, last: 1},
		"others drew":            {s: altered, now: at(base, 4), last: 4},
		"it drew":                {s: at(altered, 3), now: base, last: 3},
		"both drew":              {s: at(altered, 3), now: at(base, 4)},
		"both drew, restarted":   {s: at(altered, 3), now: at(base, 4), restarted: true, last: 3},
		"past the new maximum":   {s: altered, now: at(base, 11)},
		"altered by someone too": {s: altered, now: moved},
	} {
		got, ok := tc.s.Merge(base, tc.now, tc.restarted)
		if want := at(tc.s, tc.last); ok != (tc.last != 0) || ok && got != want {
			t.Errorf("%s: %+v, %t, want last %d", name, got, ok, tc.last)
		}
	}
	// Undoing a commit keeps what was drawn after it.
	if got, ok := at(base, 4).Merge(at(altered, 4), at(altered, 6), false); !ok || got != at(base, 6) {
		t.Errorf("undo: %+v, %t", got, ok)
	}
}
