package vitessroute

import (
	"errors"
	"fmt"
)

// KeyspaceWidth is the fixed byte width of a Vitess-compatible keyspace
// position. The compatibility profile admits no other width.
const KeyspaceWidth = 8

// KeyspacePoint is a fixed-width keyspace position ordered as an unsigned
// big-endian integer.
type KeyspacePoint [KeyspaceWidth]byte

// KeyspaceEnd is the exclusive upper bound of a range. Max represents exactly
// 2^64, the one position no KeyspacePoint can hold.
type KeyspaceEnd struct {
	Point KeyspacePoint
	Max   bool
}

// KeyRange is a half-open interval [Start, End) over the fixed-width keyspace.
type KeyRange struct {
	Start KeyspacePoint
	End   KeyspaceEnd
}

// DestinationSet is a mapper's explicit output: zero or more first-class
// points and zero or more half-open ranges.
type DestinationSet struct {
	Points []KeyspacePoint
	Ranges []KeyRange
}

// ScalarKind identifies which member of the closed placement scalar set a
// Scalar holds.
type ScalarKind uint8

const (
	// KindInvalid is the zero value of ScalarKind.
	KindInvalid ScalarKind = iota
	// KindString identifies a binary UTF-8 string scalar.
	KindString
	// KindNumber identifies an exact, canonically decomposed number scalar.
	KindNumber
)

// String renders the kind name for diagnostics.
func (k ScalarKind) String() string {
	switch k {
	case KindString:
		return "String"
	case KindNumber:
		return "Number"
	default:
		return "Invalid"
	}
}

// Scalar is a closed placement value: a String or an exact Number.
type Scalar struct {
	kind ScalarKind
	data string
}

// NewString returns a String scalar over s's raw bytes.
func NewString(s string) Scalar {
	return Scalar{kind: KindString, data: s}
}

// NewNumber returns an exact Number scalar for spelling, a JSON number literal.
func NewNumber(spelling string) (Scalar, error) {
	if !validNumberSpelling(spelling) {
		return Scalar{}, &InvalidNumberError{Spelling: spelling}
	}
	return Scalar{kind: KindNumber, data: spelling}, nil
}

// Kind reports which closed placement scalar variant the value holds.
func (s Scalar) Kind() ScalarKind { return s.kind }

// StringValue returns s's raw bytes and reports whether s is a String scalar.
func (s Scalar) StringValue() (string, bool) {
	if s.kind != KindString {
		return "", false
	}
	return s.data, true
}

// NumberSpelling returns s's validated JSON number spelling and reports
// whether s is a Number scalar.
func (s Scalar) NumberSpelling() (string, bool) {
	if s.kind != KindNumber {
		return "", false
	}
	return s.data, true
}

// MapperVersion identifies a mapper's frozen mapping revision.
type MapperVersion uint32

// PrefixSet is the set of leading prefix lengths a mapper supports, encoded as
// a bitset over 1..63. Length 0 is never a member.
type PrefixSet uint64

// NewPrefixSet returns the set of the given prefix lengths. Lengths outside
// 1..63 are ignored.
func NewPrefixSet(lengths ...int) PrefixSet {
	var s PrefixSet
	for _, l := range lengths {
		if l >= 1 && l <= 63 {
			s |= 1 << uint(l)
		}
	}
	return s
}

// Contains reports whether prefixLen is a supported prefix length.
func (s PrefixSet) Contains(prefixLen int) bool {
	if prefixLen < 1 || prefixLen > 63 {
		return false
	}
	return s&(1<<uint(prefixLen)) != 0
}

// Mapper maps an ordered leading prefix of typed shard-key values to explicit
// keyspace points and ranges.
type Mapper interface {
	Arity() int
	SupportedPrefixes() PrefixSet
	Version() MapperVersion
	Admits(prefixLen int, values []Scalar) error
	MapPrefix(values []Scalar) (DestinationSet, error)
}

// InvalidNumberError reports a spelling that is not a well-formed JSON number.
type InvalidNumberError struct {
	Spelling string
}

func (e *InvalidNumberError) Error() string {
	return fmt.Sprintf("vitessroute: invalid number spelling %q", e.Spelling)
}

// ErrInvalidShardValue is the sentinel every rejected shard-key value matches
// under errors.Is.
var ErrInvalidShardValue = errors.New("vitessroute: invalid shard-key value")

// ShardValueError reports why a shard-key value was rejected. It wraps
// ErrInvalidShardValue.
type ShardValueError struct {
	Reason string
}

func (e *ShardValueError) Error() string {
	return "vitessroute: invalid shard-key value: " + e.Reason
}

func (e *ShardValueError) Unwrap() error { return ErrInvalidShardValue }

// ErrIncompleteShardKey is the sentinel for a shard key that lacks a component
// the requested prefix length requires.
var ErrIncompleteShardKey = errors.New("vitessroute: incomplete shard key")

// ErrUnsupportedMapper is the sentinel every unusable-mapper failure matches
// under errors.Is.
var ErrUnsupportedMapper = errors.New("vitessroute: unsupported mapper")

// MapperError reports why a mapper request was refused. It wraps
// ErrUnsupportedMapper.
type MapperError struct {
	Reason string
}

func (e *MapperError) Error() string {
	return "vitessroute: unsupported mapper: " + e.Reason
}

func (e *MapperError) Unwrap() error { return ErrUnsupportedMapper }

func validNumberSpelling(s string) bool {
	n := len(s)
	i := 0
	if i < n && s[i] == '-' {
		i++
	}
	if i >= n || !isDigit(s[i]) {
		return false
	}
	i++
	if s[i-1] != '0' {
		for i < n && isDigit(s[i]) {
			i++
		}
	}
	if i < n && s[i] == '.' {
		i++
		fracStart := i
		for i < n && isDigit(s[i]) {
			i++
		}
		if i == fracStart {
			return false
		}
	}
	if i < n && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < n && (s[i] == '+' || s[i] == '-') {
			i++
		}
		expStart := i
		for i < n && isDigit(s[i]) {
			i++
		}
		if i == expStart {
			return false
		}
	}
	return i == n
}
