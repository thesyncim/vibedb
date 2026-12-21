package query

import (
	"bytes"
	"cmp"
	"strconv"
	"time"

	"github.com/thesyncim/vibedb/internal/pginput"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ExtremeOrder is the ordering MIN and MAX use, fixed by the argument's
// static type. Typed date/time and text arguments arrive as strings in
// their PostgreSQL output form.
type ExtremeOrder uint8

const (
	// ExtremeJSON orders numbers by exact value. It serves numeric
	// arguments and schemaless paths, whose non-number values MIN and MAX
	// skip.
	ExtremeJSON ExtremeOrder = iota
	// ExtremeBytes orders the stored spelling bytewise: text in the
	// engine's C collation, and date, time and timestamp(tz), whose
	// fixed-width output forms (years 1-9999, timestamps in UTC, with
	// -infinity and infinity at either end) sort in time order.
	ExtremeBytes
	// ExtremeTimeTZ orders time with time zone as PostgreSQL's
	// timetz_cmp: by the UTC instant, then by zone.
	ExtremeTimeTZ
	// ExtremeInterval orders intervals as PostgreSQL's interval_cmp: a
	// month is 30 days and a day 24 hours.
	ExtremeInterval
)

// ExtremeOrderOf is the MIN/MAX ordering of an argument type.
func ExtremeOrderOf(t sqlast.SQLType) ExtremeOrder {
	switch t {
	case sqlast.SQLTypeText, sqlast.SQLTypeTimestamp, sqlast.SQLTypeTimestampTZ,
		sqlast.SQLTypeDate, sqlast.SQLTypeTime:
		return ExtremeBytes
	case sqlast.SQLTypeTimeTZ:
		return ExtremeTimeTZ
	case sqlast.SQLTypeInterval:
		return ExtremeInterval
	}
	return ExtremeJSON
}

// Textual reports whether the order's values are strings.
func (o ExtremeOrder) Textual() bool { return o != ExtremeJSON }

// accepts reports whether MIN or MAX under o folds a value of kind k;
// every other kind (a NULL, or a value of another JSON kind in a
// schemaless path) is skipped.
func (o ExtremeOrder) accepts(k scalarKind) bool {
	if o == ExtremeJSON {
		return k == kindNumber
	}
	return k == kindString
}

// extremeKey is a parsed ordering key compared as (hi, lo).
type extremeKey struct{ hi, lo int64 }

func (k extremeKey) compare(o extremeKey) int {
	if c := cmp.Compare(k.hi, o.hi); c != 0 {
		return c
	}
	return cmp.Compare(k.lo, o.lo)
}

const extremeMicrosPerDay = 86_400_000_000

// extremeKeyOf parses text under a keyed order. ok is false for text that
// is not the type's output form, which then orders bytewise.
func extremeKeyOf(o ExtremeOrder, text string) (extremeKey, bool) {
	switch o {
	case ExtremeInterval:
		iv, err := pginput.ParseInterval(text)
		if err != nil {
			return extremeKey{}, false
		}
		// interval_cmp_value: (months*30 + days) days plus the time part,
		// compared as one 128-bit microsecond count. Carrying whole days
		// out of the time part keeps both halves in int64.
		days := int64(iv.Months)*30 + int64(iv.Days)
		q, r := iv.Micros/extremeMicrosPerDay, iv.Micros%extremeMicrosPerDay
		if r < 0 {
			q--
			r += extremeMicrosPerDay
		}
		return extremeKey{hi: days + q, lo: r}, true
	case ExtremeTimeTZ:
		micros, zone, err := pginput.ParseTime(text, true, time.Time{})
		if err != nil {
			return extremeKey{}, false
		}
		// PostgreSQL keeps the zone in seconds west of UTC and orders
		// equal instants by it; zone here is seconds east.
		return extremeKey{hi: micros - int64(zone)*1_000_000, lo: -int64(zone)}, true
	}
	return extremeKey{}, false
}

// CompareExtremeText compares two values of a textual order.
func CompareExtremeText(o ExtremeOrder, a, b string) int {
	if o == ExtremeTimeTZ || o == ExtremeInterval {
		ka, okA := extremeKeyOf(o, a)
		kb, okB := extremeKeyOf(o, b)
		if okA && okB {
			return ka.compare(kb)
		}
	}
	return cmp.Compare(a, b)
}

// compareExtreme compares value with the accumulator's current extreme
// under o, parsing the current extreme's key at most once.
func (n *numberAcc) compareExtreme(o ExtremeOrder, value *scalar) int {
	if o == ExtremeJSON {
		return compareScalar(*value, n.extreme)
	}
	if o == ExtremeBytes {
		return cmp.Compare(value.sval, n.extreme.sval)
	}
	if !n.keyOK {
		n.key, n.keyOK = extremeKeyOf(o, n.extreme.sval)
		if !n.keyOK {
			return cmp.Compare(value.sval, n.extreme.sval)
		}
	}
	k, ok := extremeKeyOf(o, value.sval)
	if !ok {
		return cmp.Compare(value.sval, n.extreme.sval)
	}
	return k.compare(n.key)
}

// sameExtremeSpelling reports whether two equal extremes print alike.
func sameExtremeSpelling(a, b scalar) bool {
	if a.kind == kindString || b.kind == kindString {
		return a.kind == b.kind && a.sval == b.sval
	}
	switch {
	case len(a.num) != 0 && len(b.num) != 0:
		return bytes.Equal(a.num, b.num)
	case len(a.num) == 0 && len(b.num) == 0:
		return a.isInt && b.isInt && a.ival == b.ival
	case len(a.num) == 0:
		return a.isInt && isCanonicalInlineInt64(b) && b.ival == a.ival
	default:
		return b.isInt && isCanonicalInlineInt64(a) && a.ival == b.ival
	}
}

// foldExtreme folds a candidate extreme standing for count inputs into a
// MIN or MAX accumulator. A strictly better candidate replaces the
// current extreme; so does an equal one spelled differently (1.50 after
// 1.5, 24:00:00 after 1 day), because PostgreSQL's smaller/larger
// transition keeps the later of two equal inputs. Partial states merge in
// input order, which keeps that rule across workers and spill runs.
//
// The accumulator owns its extreme: the candidate's bytes are copied, so
// the state never borrows a batch, a spill page or another accumulator.
func (a *aggAcc) foldExtreme(kind aggKind, o ExtremeOrder, value scalar, count int, b *aggregateBudget) error {
	n, err := a.number(b)
	if err != nil {
		return err
	}
	if n.n != 0 {
		c := n.compareExtreme(o, &value)
		if kind == aggMin {
			c = -c
		}
		if c < 0 || c == 0 && sameExtremeSpelling(value, n.extreme) {
			n.n += count
			return nil
		}
	}
	return a.replaceExtreme(n, value, count, b)
}

// replaceExtreme makes value, standing for count more inputs, the
// accumulator's owned extreme, charging its bytes to the budget.
//
//go:noinline
func (a *aggAcc) replaceExtreme(n *numberAcc, value scalar, count int, b *aggregateBudget) error {
	size := len(value.num)
	if value.kind == kindString {
		size = len(value.sval)
	} else if size == 0 {
		size = 24
	}
	if err := a.lease.reserve(b, aggregateAccBaseBytes+int64(size)); err != nil {
		return err
	}
	copyAggregateExtreme(n, value)
	n.n += count
	return nil
}

// extremeScalar is the accumulator's MIN or MAX state as one candidate
// value and the number of inputs it stands for.
func (a *aggAcc) extremeScalar() (scalar, int) {
	if a.flags&aggFlagOverflow == 0 {
		if a.flags&aggFlagInlineExtreme == 0 || a.numN == 0 {
			return scalar{}, 0
		}
		return scalar{kind: kindNumber, isInt: true, ival: a.smallCoeff}, a.numN
	}
	if a.num == nil || a.num.n == 0 {
		return scalar{}, 0
	}
	return a.num.extreme, a.num.n
}

// mergeExtreme folds another MIN or MAX state, holding later inputs, into a.
func (a *aggAcc) mergeExtreme(kind aggKind, o ExtremeOrder, src *aggAcc, b *aggregateBudget) error {
	if src.flags&aggFlagOverflow == 0 && src.flags&aggFlagInlineExtreme != 0 && a.flags&aggFlagOverflow == 0 {
		if err := a.lease.reserve(b, aggregateAccBaseBytes); err != nil {
			return err
		}
		if a.flags&aggFlagInlineExtreme == 0 ||
			kind == aggMin && src.smallCoeff < a.smallCoeff ||
			kind == aggMax && src.smallCoeff > a.smallCoeff {
			a.smallCoeff = src.smallCoeff
			a.flags |= aggFlagInlineExtreme
		}
		a.numN += src.numN
		return nil
	}
	value, count := src.extremeScalar()
	if count == 0 {
		return nil
	}
	return a.foldExtreme(kind, o, value, count, b)
}

// copyAggregateExtreme makes src the accumulator's owned extreme.
func copyAggregateExtreme(dst *numberAcc, src scalar) {
	dst.keyOK = false
	if src.kind == kindString {
		dst.owned = append(dst.owned[:0], src.sval...)
		dst.extreme = scalar{kind: kindString, sval: byteview.String(dst.owned)}
		return
	}
	if len(src.num) == 0 && src.isInt {
		dst.owned = strconv.AppendInt(dst.owned[:0], src.ival, 10)
	} else {
		dst.owned = append(dst.owned[:0], src.num...)
	}
	dst.extreme = src
	dst.extreme.num = dst.owned
	dst.extreme.raw = dst.owned
}
