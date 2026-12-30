package query

import (
	"math"

	"github.com/thesyncim/vibedb-ext/asofwindow"
	"github.com/thesyncim/vibedb-ext/filterterm"
	"github.com/thesyncim/vibedb-ext/slab"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibeexpr/sqldecimal"
	"github.com/thesyncim/vibekit/germanstr"
	"github.com/thesyncim/vibekit/qutil"
	"github.com/thesyncim/vibekit/topk"
)

// ErrCardinalityViolation classifies a query whose result cardinality is not
// valid for the expression consuming it.
var (
	ErrCardinalityViolation = qutil.ErrCardinalityViolation
	ErrWorkBudget           = qutil.ErrWorkBudget
	ErrSpillBudget          = qutil.ErrSpillBudget
	ErrSpillCorrupt         = qutil.ErrSpillCorrupt
)

type (
	// CardinalityViolationError reports that a scalar subquery produced more than
	// one row.
	CardinalityViolationError = qutil.CardinalityViolationError
	WorkBudgetError           = qutil.WorkBudgetError
	SpillBudgetError          = qutil.SpillBudgetError
)

// Number is an exact JSON number spelling used by the programmatic plan API
// and SQL parameter binding.
type Number string

func (n Number) validate() error { return qutil.Number(n).Validate() }

func validJSONNumber(text string) bool { return qutil.ValidJSONNumber(text) }

// AppendPositionalNumber appends the SQL text spelling of a JSON number:
// plain positional digits, as PostgreSQL prints integer and numeric values.
// The engine keeps computed numbers in a canonical exponent form
// (1.2e1, 3e1, 1.25e-3) so serial, parallel and spilled evaluation produce
// byte-identical encodings; that form is an internal encoding, not a client
// spelling. A number without an exponent is appended unchanged. Input that is
// not a well-formed JSON number is appended unchanged too.
func AppendPositionalNumber(dst, raw []byte) []byte {
	return sqldecimal.AppendPositionalNumber(dst, raw)
}

// PositionalNumberLen is the number of bytes AppendPositionalNumber appends
// for raw, computed without writing them.
func PositionalNumberLen(raw []byte) int {
	return sqldecimal.PositionalNumberLen(raw)
}

// ValueType identifies one current result-value kind.
type ValueType = sqlscalar.ValueType

const (
	// TypeAny is a schema-level dynamic JSON value. A cell never has TypeAny;
	// its concrete type is carried per value.
	TypeAny    = sqlscalar.TypeAny
	TypeNull   = sqlscalar.TypeNull
	TypeBool   = sqlscalar.TypeBool
	TypeNumber = sqlscalar.TypeNumber
	TypeString = sqlscalar.TypeString
	// TypeJSON is an array or object retained as exact JSON bytes.
	TypeJSON = sqlscalar.TypeJSON
)

func topNFunc[T any](items []T, k int, cmp func(a, b T) int) []T {
	return topk.TopNFunc(items, k, cmp)
}

func topNFuncCancelable[T any](
	items []T,
	k int,
	cancel *CancelFlag,
	cmp func(a, b T) int,
) ([]T, error) {
	var flag *qutil.CancelFlag
	if cancel != nil {
		flag = &cancel.CancelFlag
	}
	return topk.TopNFuncCancelable(items, k, flag, cmp)
}

func checkedAddInt64(a, b int64) (int64, bool) { return filterterm.AddInt64(a, b) }
func absInt64(v int64) uint64                  { return filterterm.AbsInt64(v) }
func uintDigits(v uint64) int                  { return filterterm.UintDigits(v) }
func equalBytes(a, b []byte) bool              { return string(a) == string(b) }

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func saturatedIntAdd(left, right int) int {
	if right > 0 && left > math.MaxInt-right {
		return math.MaxInt
	}
	if right < 0 && left < math.MinInt-right {
		return math.MinInt
	}
	return left + right
}

const (
	// byteSlabMinBytes is the initial dynamic slab size for byteSlabArena.
	byteSlabMinBytes = 4 << 10
	// byteSlabMaxBytes caps standard bump-allocated slabs so tail slack stays
	// bounded while avoiding per-cell allocations.
	byteSlabMaxBytes = 256 << 10
)

// byteSlabArena delegates immutable slab bump allocation to vibedb-ext/slab.
type byteSlabArena struct {
	slab.ByteSlabArena
}

func (a *byteSlabArena) enableOffHeap()              { a.EnableOffHeap() }
func (a *byteSlabArena) len() int                    { return a.Len() }
func (a *byteSlabArena) cap() int                    { return a.Cap() }
func (a *byteSlabArena) largeSlabsLen() int          { return a.LargeSlabsLen() }
func (a *byteSlabArena) reset()                      { a.Reset() }
func (a *byteSlabArena) scrubAndReset()              { a.ScrubAndReset() }
func (a *byteSlabArena) release()                    { a.Release() }
func (a *byteSlabArena) resetExact(need int)         { a.ResetExact(need) }
func (a *byteSlabArena) alloc(need int) []byte       { return a.Alloc(need) }
func (a *byteSlabArena) appendBytes(s []byte) []byte { return a.AppendBytes(s) }
func (a *byteSlabArena) appendString(s string) string {
	return a.AppendString(s)
}
func (a *byteSlabArena) appendJSONString(s string) []byte {
	return a.AppendJSONString(s)
}

const germanInlineLimit = 12

type germanString = germanstr.GermanString

func makeGermanString(src []byte, arena *[]byte, arenaTag uint32) (germanString, bool) {
	return germanstr.Make(src, arena, arenaTag)
}
func newGermanStringInline(src []byte) (germanString, bool) { return germanstr.NewInline(src) }
func newGermanStringHeader(src []byte) (germanString, bool) { return germanstr.NewHeader(src) }
func compareGermanHeader(a, b germanString, rawA, rawB []byte) int {
	return germanstr.CompareHeader(a, b, rawA, rawB)
}
func equalGermanHeader(a, b germanString, rawA, rawB []byte) bool {
	return germanstr.EqualHeader(a, b, rawA, rawB)
}
func bytesEqual4(a, b []byte) bool       { return germanstr.BytesEqual4(a, b) }
func bytesHasPrefix4(s, pfx []byte) bool { return germanstr.BytesHasPrefix4(s, pfx) }
func bytesHasSuffix4(s, sfx []byte) bool { return germanstr.BytesHasSuffix4(s, sfx) }

// ASOFDirection selects candidate matching direction for ASOFJoinInto.
type ASOFDirection = asofwindow.ASOFDirection

const (
	ASOFBackward = asofwindow.ASOFBackward
	ASOFForward  = asofwindow.ASOFForward
	ASOFNearest  = asofwindow.ASOFNearest
)

// RangeWindowAggRow holds exact RANGE BETWEEN aggregates for one row.
type RangeWindowAggRow = asofwindow.RangeWindowAggRow

// ASOFWindowScratch holds reusable monotonic-deque ring buffers.
type ASOFWindowScratch = asofwindow.ASOFWindowScratch

// ASOFJoinInto executes an O(N + M) two-pointer ASOF LEFT JOIN.
func ASOFJoinInto(
	leftPart []uint64, leftTS []int64,
	rightPart []uint64, rightTS []int64,
	dir ASOFDirection, tolerance int64, dst []int32,
) []int32 {
	return asofwindow.ASOFJoinInto(leftPart, leftTS, rightPart, rightTS, dir, tolerance, dst)
}

// SlidingMinMaxInto computes exact trailing sliding-window MIN and MAX.
func SlidingMinMaxInto(vals []int64, width int, minDst, maxDst []int64, sc *ASOFWindowScratch) ([]int64, []int64) {
	return asofwindow.SlidingMinMaxInto(vals, width, minDst, maxDst, sc)
}

// RangeWindowAggInto computes exact RANGE BETWEEN aggregates.
func RangeWindowAggInto(
	parts []uint64, ts, vals []int64,
	preceding, following int64,
	dst []RangeWindowAggRow, sc *ASOFWindowScratch,
) []RangeWindowAggRow {
	return asofwindow.RangeWindowAggInto(parts, ts, vals, preceding, following, dst, sc)
}
