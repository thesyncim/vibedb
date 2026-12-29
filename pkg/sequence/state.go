// Package sequence is the one implementation of SQL sequences: their
// options, how values are reserved and handed out, and what a session
// remembers for currval and lastval. Memory, file and cluster mode differ
// only in the Store that keeps a sequence's position.
package sequence

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"

	sqlast "github.com/thesyncim/vibedb/sql"
)

var (
	ErrNotFound = errors.New("vibedb: SQL sequence does not exist")
	// ErrExhausted reports nextval passing MAXVALUE or MINVALUE of a NO CYCLE
	// sequence (SQLSTATE 2200H).
	ErrExhausted = errors.New("vibedb: sequence generator limit exceeded")
	// ErrNotDefined reports currval or lastval before nextval in the session
	// (SQLSTATE 55000).
	ErrNotDefined = errors.New("vibedb: sequence value is not yet defined in this session")
	// ErrOutOfRange reports a value outside [MINVALUE, MAXVALUE] (SQLSTATE 22003).
	ErrOutOfRange = errors.New("vibedb: sequence value is out of bounds")
	// ErrInvalid reports invalid CREATE or ALTER SEQUENCE options (SQLSTATE 22023).
	ErrInvalid = errors.New("vibedb: invalid SQL sequence definition")
	// ErrBusy reports a sequence that other gateways kept moving
	// (SQLSTATE 40001).
	ErrBusy = errors.New("vibedb: sequence is contended, retry")
)

func lowerASCIIBytes(dst []byte, s string) []byte {
	for i := range len(s) {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst = append(dst, c)
	}
	return dst
}

// State is a sequence's definition and position. It is comparable, so a
// store can hold a write to the exact state it was computed from.
type State struct {
	DataType  string // SMALLINT, INTEGER or BIGINT
	Increment int64
	MinValue  int64
	MaxValue  int64
	Start     int64
	Cache     int64
	Cycle     bool

	// Last is the last value handed out or reserved. While Called is false
	// it has not been handed out and is the next value.
	Last   int64
	Called bool

	OwnerTable  string
	OwnerColumn string

	// Version orders the states of one sequence; its store defines when it
	// changes.
	Version uint64
	// ID tells a sequence from a later one of the same name. ALTER keeps it.
	ID uint64
}

// NewID returns the identity of a new sequence.
func NewID() uint64 { return rand.Uint64() | 1 }

// TypeBounds returns the range of a sequence data type.
func TypeBounds(dataType string) (low, high int64) {
	switch dataType {
	case "SMALLINT":
		return math.MinInt16, math.MaxInt16
	case "INTEGER":
		return math.MinInt32, math.MaxInt32
	default:
		return math.MinInt64, math.MaxInt64
	}
}

// Create returns the state CREATE SEQUENCE gives a sequence with these
// options. dataType applies when the options name none.
func Create(opts sqlast.SequenceOptions, dataType string) (State, error) {
	s := State{DataType: dataType, Increment: 1, Cache: 1, ID: NewID()}
	opts.HasRestart, opts.HasRestartValue = true, false
	return s.apply(opts, true)
}

// Alter returns s changed by ALTER SEQUENCE options, as PostgreSQL's
// init_params derives it. OWNED BY is taken as given: the caller checks that
// the column exists.
func (s State) Alter(opts sqlast.SequenceOptions) (State, error) { return s.apply(opts, false) }

func (s State) apply(opts sqlast.SequenceOptions, create bool) (State, error) {
	low, high := TypeBounds(s.DataType)
	atLow, atHigh := false, false
	if opts.HasDataType {
		// A bound that sits at the old type's limit moves to the new one's.
		atLow, atHigh = !create && s.MinValue == low, !create && s.MaxValue == high
		s.DataType = opts.DataType
		low, high = TypeBounds(s.DataType)
	}
	if opts.HasIncrement {
		if opts.Increment == 0 {
			return State{}, fmt.Errorf("%w: INCREMENT must not be zero", ErrInvalid)
		}
		s.Increment = opts.Increment
	}
	switch {
	case opts.HasMaxValue:
		s.MaxValue = opts.MaxValue
	case atHigh || (create || opts.NoMaxValue) && s.Increment > 0:
		s.MaxValue = high
	case create || opts.NoMaxValue:
		s.MaxValue = -1
	}
	if s.MaxValue < low || s.MaxValue > high {
		var buf [32]byte
		return State{}, fmt.Errorf("%w: MAXVALUE (%d) is out of range for sequence data type %s", ErrInvalid, s.MaxValue, lowerASCIIBytes(buf[:0], s.DataType))
	}
	switch {
	case opts.HasMinValue:
		s.MinValue = opts.MinValue
	case atLow || (create || opts.NoMinValue) && s.Increment < 0:
		s.MinValue = low
	case create || opts.NoMinValue:
		s.MinValue = 1
	}
	if s.MinValue < low || s.MinValue > high {
		var buf [32]byte
		return State{}, fmt.Errorf("%w: MINVALUE (%d) is out of range for sequence data type %s", ErrInvalid, s.MinValue, lowerASCIIBytes(buf[:0], s.DataType))
	}
	if s.MinValue >= s.MaxValue {
		return State{}, fmt.Errorf("%w: MINVALUE (%d) must be less than MAXVALUE (%d)", ErrInvalid, s.MinValue, s.MaxValue)
	}
	switch {
	case opts.HasStart:
		s.Start = opts.Start
	case create && s.Increment > 0:
		s.Start = s.MinValue
	case create:
		s.Start = s.MaxValue
	}
	if err := s.within("START", s.Start); err != nil {
		return State{}, err
	}
	what := "last"
	if opts.HasRestart {
		what = "RESTART"
		s.Last, s.Called = s.Start, false
		if opts.HasRestartValue {
			s.Last = opts.RestartValue
		}
	}
	if err := s.within(what, s.Last); err != nil {
		return State{}, err
	}
	if opts.HasCache {
		if opts.Cache < 1 {
			return State{}, fmt.Errorf("%w: CACHE (%d) must be greater than zero", ErrInvalid, opts.Cache)
		}
		s.Cache = opts.Cache
	}
	if opts.HasCycle {
		s.Cycle = opts.Cycle
	}
	if opts.HasOwnedBy {
		s.OwnerTable, s.OwnerColumn = opts.OwnedByTable, opts.OwnedByColumn
		if opts.OwnedByNone {
			s.OwnerTable, s.OwnerColumn = "", ""
		}
	}
	return s, nil
}

// Merge returns what a transaction that altered base to s stores when it
// commits and finds now. Values that others drew meanwhile count as drawn
// before the ALTER, so s goes on after them unless it was restarted. ok is
// false if the definition changed too, if both sides drew values from the
// same position, or if now is past the new bounds.
func (s State) Merge(base, now State, restarted bool) (merged State, ok bool) {
	last, called := now.Last, now.Called
	now.Last, now.Called, now.Version = base.Last, base.Called, base.Version
	if now != base {
		return State{}, false
	}
	if restarted || last == base.Last && called == base.Called {
		return s, true
	}
	if s.Last != base.Last || s.Called != base.Called {
		return State{}, false
	}
	s.Last, s.Called = last, called
	return s, s.within("last", last) == nil
}

func (s *State) within(what string, v int64) error {
	if v < s.MinValue {
		return fmt.Errorf("%w: %s value (%d) cannot be less than MINVALUE (%d)", ErrInvalid, what, v, s.MinValue)
	}
	if v > s.MaxValue {
		return fmt.Errorf("%w: %s value (%d) cannot be greater than MAXVALUE (%d)", ErrInvalid, what, v, s.MaxValue)
	}
	return nil
}

// Validate reports whether a stored state is one that Create and Alter can
// produce.
func (s *State) Validate(name string) error {
	low, high := TypeBounds(s.DataType)
	switch {
	case s.DataType != "SMALLINT" && s.DataType != "INTEGER" && s.DataType != "BIGINT":
		return fmt.Errorf("%w: sequence %q has data type %q", ErrInvalid, name, s.DataType)
	case s.Increment == 0:
		return fmt.Errorf("%w: sequence %q INCREMENT must not be zero", ErrInvalid, name)
	case s.MinValue < low || s.MaxValue > high || s.MinValue >= s.MaxValue:
		return fmt.Errorf("%w: sequence %q has bounds [%d, %d]", ErrInvalid, name, s.MinValue, s.MaxValue)
	case s.Start < s.MinValue || s.Start > s.MaxValue:
		return fmt.Errorf("%w: sequence %q START (%d) must be between MINVALUE (%d) and MAXVALUE (%d)", ErrInvalid, name, s.Start, s.MinValue, s.MaxValue)
	case s.Cache < 1:
		return fmt.Errorf("%w: sequence %q CACHE (%d) must be greater than zero", ErrInvalid, name, s.Cache)
	case s.Last < s.MinValue || s.Last > s.MaxValue:
		return fmt.Errorf("%w: sequence %q value (%d) is out of bounds [%d, %d]", ErrOutOfRange, name, s.Last, s.MinValue, s.MaxValue)
	}
	return nil
}

// next returns the value after s.Last. The distances are unsigned, so they
// cannot overflow.
func (s *State) next(name string) (int64, error) {
	if !s.Called {
		return s.Last, nil
	}
	if s.Increment > 0 {
		switch step := uint64(s.Increment); {
		case step <= uint64(s.MaxValue)-uint64(s.Last):
			return s.Last + s.Increment, nil
		case s.Cycle:
			return s.MinValue, nil
		}
		return 0, fmt.Errorf("%w: nextval: reached maximum value of sequence %q (%d)", ErrExhausted, name, s.MaxValue)
	}
	switch step := -uint64(s.Increment); {
	case step <= uint64(s.Last)-uint64(s.MinValue):
		return s.Last + s.Increment, nil
	case s.Cycle:
		return s.MaxValue, nil
	}
	return 0, fmt.Errorf("%w: nextval: reached minimum value of sequence %q (%d)", ErrExhausted, name, s.MinValue)
}

// run returns how many of want consecutive values starting at first come
// before the bound.
func (s *State) run(first, want int64) int64 {
	if want == 1 {
		return 1
	}
	var more uint64
	if s.Increment > 0 {
		more = (uint64(s.MaxValue) - uint64(first)) / uint64(s.Increment)
	} else {
		more = (uint64(first) - uint64(s.MinValue)) / -uint64(s.Increment)
	}
	if uint64(want-1) > more {
		return int64(more) + 1
	}
	return want
}
