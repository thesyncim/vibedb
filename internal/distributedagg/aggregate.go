// Package distributedagg combines algebraic aggregate fragments carried as
// typed cells. It is shared by gateway fallback aggregation and
// worker-local exchange reducers so both paths have exactly the same numeric
// and grouping semantics.
package distributedagg

import (
	"bytes"
	"errors"
	"fmt"
	"math/big"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibedb/internal/filterterm"
	"github.com/thesyncim/vibedb/internal/pginput"
	queryplanner "github.com/thesyncim/vibedb/planner"
	queryengine "github.com/thesyncim/vibedb/query"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

var (
	// ErrAggregate reports a malformed or non-algebraic fragment.
	ErrAggregate = errors.New("distributed aggregate: fragments cannot be merged")
	// ErrLimit reports an exact state or output that exceeds its admitted bound.
	ErrLimit = errors.New("distributed aggregate: memory or output limit exceeded")
)

// Kind is the compact aggregate program carried between trusted workers.
type Kind uint8

const (
	None Kind = iota
	Count
	Sum
	Min
	Max
	// The textual extremes: MIN and MAX over a typed text, date/time or
	// interval argument, whose states are JSON strings in the type's
	// output form. Min and Max order numbers.
	MinText
	MaxText
	MinTimeTZ
	MaxTimeTZ
	MinInterval
	MaxInterval
	// SumFloat8 is SUM over a float8 argument: partials add as doubles
	// (float8Sum).
	SumFloat8
)

func (k Kind) Valid() bool { return k <= SumFloat8 }

// ExtremeKind is the MIN (maximum false) or MAX program for an argument
// ordered by order.
func ExtremeKind(maximum bool, order queryengine.ExtremeOrder) Kind {
	var k Kind
	switch order {
	case queryengine.ExtremeBytes:
		k = MinText
	case queryengine.ExtremeTimeTZ:
		k = MinTimeTZ
	case queryengine.ExtremeInterval:
		k = MinInterval
	default:
		k = Min
	}
	if maximum {
		k++
	}
	return k
}

// Extreme reports whether k is a MIN or MAX program, which of the two, and
// its ordering.
func (k Kind) Extreme() (ok, maximum bool, order queryengine.ExtremeOrder) {
	switch k {
	case Min, Max:
		return true, k == Max, queryengine.ExtremeJSON
	case MinText, MaxText:
		return true, k == MaxText, queryengine.ExtremeBytes
	case MinTimeTZ, MaxTimeTZ:
		return true, k == MaxTimeTZ, queryengine.ExtremeTimeTZ
	case MinInterval, MaxInterval:
		return true, k == MaxInterval, queryengine.ExtremeInterval
	}
	return false, false, queryengine.ExtremeJSON
}

type extreme struct {
	cell   queryengine.Cell
	number []byte // the trimmed JSON spelling; nil for a native integer
	text   []byte // a textual state's decoded string
	short  shortNumber
	set    bool
}

// shortNumber is the value of an integer or a short decimal.
type shortNumber struct {
	value int64
	scale uint8 // the value is value/10^scale
	ok    bool
}

// compare orders two short numbers, unless a common scale needs more than an
// int64.
func (a shortNumber) compare(b shortNumber) (order int, ok bool) {
	if !a.ok || !b.ok {
		return 0, false
	}
	if a.scale != b.scale {
		scale := max(a.scale, b.scale)
		var okA, okB bool
		a.value, okA = rescale(a.value, scale-a.scale)
		b.value, okB = rescale(b.value, scale-b.scale)
		if !okA || !okB {
			return 0, false
		}
	}
	return cmpInt64(a.value, b.value), true
}

// extremeInput is one parsed MIN or MAX partial state.
type extremeInput struct {
	spelling []byte // nil for a native integer
	text     []byte
	short    shortNumber
}

// spelling returns the trimmed JSON text of cell, in scratch when the cell has
// none.
func spelling(cell *queryengine.Cell, scratch []byte) []byte {
	if raw := cell.Payload(); raw != nil {
		return trimJSONSpace(raw)
	}
	return cell.AppendJSON(scratch[:0])
}

// nativeInt returns the value of an integer without a spelling, which is how
// integers arrive from the wire. Its display scale is zero.
func nativeInt(cell *queryengine.Cell) (int64, bool) {
	if cell.Payload() != nil {
		return 0, false
	}
	return cell.Int64()
}

// parseExtreme validates cell as a partial state of order, decoding a
// textual state's string into scratch.
func parseExtreme(cell *queryengine.Cell, order queryengine.ExtremeOrder, scratch []byte) (extremeInput, []byte, error) {
	if value, ok := nativeInt(cell); ok && !order.Textual() {
		return extremeInput{short: shortNumber{value: value, ok: true}}, scratch, nil
	}
	in := extremeInput{spelling: trimJSONSpace(cell.Payload())}
	if in.spelling == nil {
		in.spelling = cell.AppendJSON(nil)
	}
	if order.Textual() {
		text, isString, err := vibejson.RawValue{Src: in.spelling}.AppendText(scratch[:0])
		if !isString || err != nil {
			return in, scratch, fmt.Errorf("%w: MIN/MAX state is not a string", ErrAggregate)
		}
		in.text = text
		return in, text, nil
	}
	short := &in.short
	if short.value, short.ok = parseCanonicalInt64(in.spelling); !short.ok {
		short.value, short.scale, short.ok = parseSmallDecimal(in.spelling)
	}
	if !short.ok {
		raw := vibejson.RawValue{Src: in.spelling}
		if raw.Kind() != jsondoc.Number || !vibejson.Valid(in.spelling) {
			return in, scratch, fmt.Errorf("%w: MIN/MAX state is not numeric", ErrAggregate)
		}
	}
	return in, scratch, nil
}

// replaces reports whether in replaces the current state. Partial states
// arrive from shards in no particular order, so of two equal values the
// bytewise smaller spelling wins (1.5 over 1.50, "1 day" over
// "24:00:00"): every arrival order merges to the same answer.
func (state *extreme) replaces(in extremeInput, maximum bool, order queryengine.ExtremeOrder) bool {
	if !state.set {
		return true
	}
	c, short := in.short.compare(state.short)
	if order.Textual() {
		c = queryengine.CompareExtremeText(order, byteview.String(in.text), byteview.String(state.text))
	} else if !short {
		var a, b [20]byte
		c = filterterm.CompareValidatedJSONNumbers(
			integerSpelling(in.spelling, in.short.value, a[:0]), integerSpelling(state.number, state.short.value, b[:0]))
	}
	if maximum {
		c = -c
	}
	if c != 0 {
		return c < 0
	}
	if in.spelling == nil && state.number == nil {
		return false
	}
	var a, b [20]byte
	return bytes.Compare(integerSpelling(in.spelling, in.short.value, a[:0]),
		integerSpelling(state.number, state.short.value, b[:0])) < 0
}

func integerSpelling(spelling []byte, value int64, scratch []byte) []byte {
	if spelling != nil {
		return spelling
	}
	return strconv.AppendInt(scratch, value, 10)
}

func cmpInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// exactCount stores a 64-bit count inline (16 bytes) and lazily promotes to a
// heap-allocated big.Int only on uint64 overflow.
type exactCount struct {
	small uint64
	wide  *big.Int
}

func (c *exactCount) add(value uint64) {
	if c.wide == nil && ^uint64(0)-c.small >= value {
		c.small += value
		return
	}
	if c.wide == nil {
		c.wide = new(big.Int).SetUint64(c.small)
	}
	var term big.Int
	term.SetUint64(value)
	c.wide.Add(c.wide, &term)
}

func (c *exactCount) addBig(value *big.Int) {
	if c.wide == nil {
		c.wide = new(big.Int).SetUint64(c.small)
	}
	c.wide.Add(c.wide, value)
}

func (c *exactCount) appendTo(dst []byte) []byte {
	if c.wide != nil {
		return c.wide.Append(dst, 10)
	}
	return strconv.AppendUint(dst, c.small, 10)
}

func (c *exactCount) retainedBytes() uint64 {
	if c.wide == nil {
		return 0
	}
	return retainedBigIntBytes(c.wide)
}

type exactSumWide struct {
	integer  big.Int
	rational big.Rat
	fraction bool
}

// exactSum stores a sum of integers and short decimals inline (24 bytes) and
// allocates exactSumWide only once the sum leaves an int64 or a state is not a
// plain decimal.
type exactSum struct {
	small int64 // the sum times 10^scale
	wide  *exactSumWide
	set   bool
	scale uint8
	// dscale is the largest display scale of any merged state. PostgreSQL's
	// numeric sum carries it, so SUM of 1.50 and 2.250 prints 3.750.
	dscale int32
}

// maxSmallScale keeps 10^scale an int64.
const maxSmallScale = 18

var powersOf10 = [maxSmallScale + 1]int64{1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18}

// rescale returns value times 10^scale when that is an int64.
func rescale(value int64, scale uint8) (int64, bool) {
	if scale == 0 {
		return value, true
	}
	out := value * powersOf10[scale]
	return out, out/powersOf10[scale] == value
}

// addSmall adds value/10^scale if the sum stays inline.
func (s *exactSum) addSmall(value int64, scale uint8) bool {
	if s.wide != nil {
		return false
	}
	sum, to, ok := s.small, max(s.scale, scale), true
	if s.scale != scale {
		if sum, ok = rescale(sum, to-s.scale); !ok {
			return false
		}
		if value, ok = rescale(value, to-scale); !ok {
			return false
		}
	}
	total := sum + value
	if (total > sum) != (value > 0) && value != 0 {
		return false
	}
	s.small, s.scale, s.set = total, to, true
	return true
}

// widen moves an inline sum to wide.
func (s *exactSum) widen() {
	if s.wide != nil {
		return
	}
	s.wide = &exactSumWide{fraction: s.scale != 0}
	if s.wide.fraction {
		s.wide.rational.SetFrac64(s.small, powersOf10[s.scale])
	} else {
		s.wide.integer.SetInt64(s.small)
	}
	s.scale = 0
}

func (s *exactSum) addInt64(value int64) {
	if s.addSmall(value, 0) {
		return
	}
	s.widen()
	if s.wide.fraction {
		var term big.Rat
		term.SetInt64(value)
		s.wide.rational.Add(&s.wide.rational, &term)
	} else {
		var term big.Int
		term.SetInt64(value)
		s.wide.integer.Add(&s.wide.integer, &term)
	}
	s.set = true
}

func (s *exactSum) addBigInt(value *big.Int) {
	s.widen()
	if s.wide.fraction {
		var term big.Rat
		term.SetInt(value)
		s.wide.rational.Add(&s.wide.rational, &term)
	} else {
		s.wide.integer.Add(&s.wide.integer, value)
	}
	s.set = true
}

func (s *exactSum) addRat(value *big.Rat) {
	s.widen()
	if !s.wide.fraction {
		s.wide.rational.SetInt(&s.wide.integer)
		s.wide.integer = big.Int{}
		s.wide.fraction = true
	}
	s.wide.rational.Add(&s.wide.rational, value)
	s.set = true
}

// parseSmallDecimal reads a JSON number spelled as digits, a point and digits,
// at most 18 of them, as value/10^scale.
func parseSmallDecimal(b []byte) (value int64, scale uint8, ok bool) {
	negative := len(b) != 0 && b[0] == '-'
	if negative {
		b = b[1:]
	}
	if len(b) < 3 || len(b) > maxSmallScale+1 || b[0] == '0' && b[1] != '.' {
		return 0, 0, false
	}
	point := -1
	for i, c := range b {
		if d := c - '0'; d <= 9 {
			value = value*10 + int64(d)
		} else if c == '.' && point < 0 && i != 0 {
			point = i
		} else {
			return 0, 0, false
		}
	}
	if point < 0 || point == len(b)-1 {
		return 0, 0, false
	}
	if negative {
		value = -value
	}
	return value, uint8(len(b) - 1 - point), true
}

func (s *exactSum) add(cell *queryengine.Cell, maxBytes uint64, scratch []byte) ([]byte, error) {
	if cell.IsNull() {
		return scratch, nil
	}
	if value, ok := nativeInt(cell); ok {
		s.addInt64(value)
		return scratch, nil
	}
	spelling := spelling(cell, nil)
	if maxBytes != 0 && uint64(len(spelling)) > maxBytes {
		return scratch, fmt.Errorf("%w: SUM state exceeds exact numeric admission", ErrLimit)
	}
	if value, scale, ok := parseSmallDecimal(spelling); ok && s.addSmall(value, scale) {
		s.dscale = max(s.dscale, int32(scale))
		return scratch, nil
	}
	s.dscale = max(s.dscale, pginput.NumericScale(spelling))
	if value, ok := parseCanonicalInt64(spelling); ok {
		s.addInt64(value)
		return scratch, nil
	}
	raw := vibejson.RawValue{Src: spelling}
	if value, ok := raw.Int64(); ok {
		s.addInt64(value)
		return scratch, nil
	}
	if isPlainJSONInteger(spelling) && vibejson.Valid(spelling) {
		var value big.Int
		// math/big exposes only a string parser; byteview makes this a borrowed,
		// allocation-free compatibility boundary on the promoted-number path.
		if _, ok := value.SetString(byteview.String(spelling), 10); !ok {
			return scratch, fmt.Errorf("%w: SUM state is not an exact number", ErrAggregate)
		}
		s.addBigInt(&value)
		return scratch, nil
	}

	canonical, canonicalErr := queryplanner.AppendCanonicalScalarJSON(scratch, spelling)
	if canonicalErr != nil || len(canonical) == 0 || canonical[0] == '"' ||
		canonical[0] == 't' || canonical[0] == 'f' || canonical[0] == 'n' ||
		!queryplanner.CanonicalNumberFitsDecimalBytes(byteview.String(canonical), maxBytes) {
		return canonical, fmt.Errorf("%w: SUM state exceeds exact numeric admission", ErrLimit)
	}
	var value big.Rat
	if _, ok := value.SetString(byteview.String(canonical)); !ok {
		return canonical, fmt.Errorf("%w: SUM state is not an exact number", ErrAggregate)
	}
	s.addRat(&value)
	return canonical, nil
}

func (s *exactSum) appendIntegerTo(dst []byte) []byte {
	if s.wide != nil {
		return s.wide.integer.Append(dst, 10)
	}
	return strconv.AppendInt(dst, s.small, 10)
}

// appendDecimalTo appends the sum with at least dscale fraction digits. scratch
// serves an integer sum.
func (s *exactSum) appendDecimalTo(dst []byte, scratch *big.Rat, maxBytes uint64) ([]byte, error) {
	switch {
	case s.wide == nil:
		return s.appendSmallTo(dst, maxBytes)
	case s.wide.fraction:
		return appendExactDecimal(dst, &s.wide.rational, s.dscale, maxBytes)
	}
	return appendExactDecimal(dst, scratch.SetInt(&s.wide.integer), s.dscale, maxBytes)
}

func (s *exactSum) appendSmallTo(dst []byte, maxBytes uint64) ([]byte, error) {
	start, unit, magnitude := len(dst), uint64(powersOf10[s.scale]), uint64(s.small)
	if maxBytes != 0 && uint64(s.dscale) > maxBytes {
		return dst, fmt.Errorf("%w: SUM output exceeds aggregate byte cap", ErrLimit)
	}
	if s.small < 0 {
		dst = append(dst, '-')
		magnitude = -magnitude
	}
	dst = strconv.AppendUint(dst, magnitude/unit, 10)
	if s.dscale != 0 {
		// The unit's own leading digit keeps the fraction's zeros and becomes
		// the point.
		point := len(dst)
		dst = strconv.AppendUint(dst, unit+magnitude%unit, 10)
		dst[point] = '.'
		for range int(s.dscale) - int(s.scale) {
			dst = append(dst, '0')
		}
	}
	if maxBytes != 0 && uint64(len(dst)-start) > maxBytes {
		return dst[:start], fmt.Errorf("%w: SUM output exceeds aggregate byte cap", ErrLimit)
	}
	return dst, nil
}

func (s *exactSum) isFraction() bool {
	return s.wide != nil && s.wide.fraction
}

func (s *exactSum) retainedBytes() uint64 {
	if s.wide == nil {
		return 0
	}
	if s.wide.fraction {
		return retainedBigRatBytes(&s.wide.rational)
	}
	return retainedBigIntBytes(&s.wide.integer)
}

func trimJSONSpace(b []byte) []byte {
	if len(b) == 0 || (b[0] > ' ' && b[len(b)-1] > ' ') {
		return b
	}
	return bytes.TrimSpace(b)
}

// parseCanonicalUint64 validates and parses a canonical JSON non-negative
// integer (no leading zeros except "0", no decimals/exponents) in one pass.
func parseCanonicalUint64(b []byte) (uint64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	if b[0] == '0' {
		return 0, len(b) == 1
	}
	if b[0] < '1' || b[0] > '9' {
		return 0, false
	}
	var val uint64
	for i := 0; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if val > (^uint64(0)-d)/10 {
			return 0, false
		}
		val = val*10 + d
	}
	return val, true
}

// parseCanonicalInt64 validates and parses a canonical JSON signed integer
// (optional '-', no leading zeros except "0"/"-0", no decimals/exponents) in
// one pass.
func parseCanonicalInt64(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if len(b) == 1 {
			return 0, false
		}
	}
	if b[i] == '0' {
		return 0, len(b) == i+1
	}
	if b[i] < '1' || b[i] > '9' {
		return 0, false
	}
	const maxPos = uint64(1<<63 - 1)
	const maxNeg = uint64(1 << 63)
	limit := maxPos
	if neg {
		limit = maxNeg
	}
	var mag uint64
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if mag > (limit-d)/10 {
			return 0, false
		}
		mag = mag*10 + d
	}
	if neg {
		return -int64(mag), true
	}
	return int64(mag), true
}

func addCount(total *exactCount, cell *queryengine.Cell, maxBytes uint64) error {
	if cell.IsNull() {
		return fmt.Errorf("%w: COUNT state is null", ErrAggregate)
	}
	if value, ok := nativeInt(cell); ok && value >= 0 {
		total.add(uint64(value))
		return nil
	}
	spelling := spelling(cell, nil)
	if maxBytes != 0 && uint64(len(spelling)) > maxBytes {
		return fmt.Errorf("%w: COUNT state exceeds aggregate byte cap", ErrLimit)
	}
	if count, ok := parseCanonicalUint64(spelling); ok {
		total.add(count)
		return nil
	}
	if count, ok := (vibejson.RawValue{Src: spelling}).Uint64(); ok {
		total.add(count)
		return nil
	}
	var count big.Int
	if !isPlainJSONInteger(spelling) || !vibejson.Valid(spelling) {
		return fmt.Errorf("%w: COUNT state is not a non-negative integer", ErrAggregate)
	}
	if _, ok := count.SetString(byteview.String(spelling), 10); !ok || count.Sign() < 0 {
		return fmt.Errorf("%w: COUNT state is not a non-negative integer", ErrAggregate)
	}
	total.addBig(&count)
	return nil
}

// addExtreme folds one borrowed partial state into a MergeCells state,
// which keeps its own copy of the decoded text.
func addExtreme(state *extreme, cell *queryengine.Cell, maximum bool, order queryengine.ExtremeOrder, scratch []byte) ([]byte, error) {
	if cell.IsNull() {
		return scratch, nil
	}
	in, scratch, err := parseExtreme(cell, order, scratch)
	if err != nil {
		return scratch, err
	}
	if state.replaces(in, maximum, order) {
		state.cell, state.number, state.short, state.set = *cell, in.spelling, in.short, true
		state.text = append(state.text[:0], in.text...)
	}
	return scratch, nil
}

// MergeCells combines one scalar aggregate column. The result may borrow from
// cells.
func MergeCells(kind Kind, cells []queryengine.Cell, maxBytes uint64) (queryengine.Cell, error) {
	switch kind {
	case Count:
		var total exactCount
		for i := range cells {
			if err := addCount(&total, &cells[i], maxBytes); err != nil {
				return queryengine.Cell{}, err
			}
		}
		spelling := total.appendTo(nil)
		if maxBytes != 0 && uint64(len(spelling)) > maxBytes {
			return queryengine.Cell{}, fmt.Errorf("%w: COUNT output exceeds aggregate byte cap", ErrLimit)
		}
		return queryengine.ParseJSONCell(spelling)
	case SumFloat8:
		var total float8Sum
		for i := range cells {
			if err := total.add(&cells[i]); err != nil {
				return queryengine.Cell{}, err
			}
		}
		if !total.set {
			return queryengine.NullCell(), nil
		}
		return queryengine.ParseJSONCell(total.appendTo(nil))
	case Sum:
		var total exactSum
		var scratch []byte
		for i := range cells {
			var err error
			scratch, err = total.add(&cells[i], maxBytes, scratch[:0])
			if err != nil {
				return queryengine.Cell{}, err
			}
		}
		if !total.set {
			return queryengine.NullCell(), nil
		}
		if !total.isFraction() && total.dscale == 0 {
			spelling := total.appendIntegerTo(nil)
			if maxBytes != 0 && uint64(len(spelling)) > maxBytes {
				return queryengine.Cell{}, fmt.Errorf("%w: SUM output exceeds aggregate byte cap", ErrLimit)
			}
			return queryengine.ParseJSONCell(spelling)
		}
		var value big.Rat
		spelling, err := total.appendDecimalTo(nil, &value, maxBytes)
		if err != nil {
			return queryengine.Cell{}, err
		}
		return queryengine.ParseJSONCell(spelling)
	case Min, Max, MinText, MaxText, MinTimeTZ, MaxTimeTZ, MinInterval, MaxInterval:
		_, maximum, order := kind.Extreme()
		var state extreme
		var scratch []byte
		for i := range cells {
			var err error
			if scratch, err = addExtreme(&state, &cells[i], maximum, order, scratch); err != nil {
				return queryengine.Cell{}, err
			}
		}
		if !state.set {
			return queryengine.NullCell(), nil
		}
		return state.cell, nil
	default:
		return queryengine.Cell{}, fmt.Errorf("%w: aggregate kind %d has no scalar combiner", ErrAggregate, kind)
	}
}

var (
	bigOne  = big.NewInt(1)
	bigTwo  = big.NewInt(2)
	bigFive = big.NewInt(5)
	bigTen  = big.NewInt(10)
)

func mulUint128Small(hi, lo, factor uint64) (uint64, uint64, bool) {
	pHi, pLo := bits.Mul64(lo, factor)
	hHi, hLo := bits.Mul64(hi, factor)
	if hHi != 0 {
		return 0, 0, false
	}
	sumHi, carry := bits.Add64(pHi, hLo, 0)
	if carry != 0 {
		return 0, 0, false
	}
	return sumHi, pLo, true
}

func mulPowSmall128(hi, lo, base uint64, exp int) (uint64, uint64, bool) {
	for range exp {
		var ok bool
		hi, lo, ok = mulUint128Small(hi, lo, base)
		if !ok {
			return 0, 0, false
		}
	}
	return hi, lo, true
}

func appendUint128(dst []byte, hi, lo uint64) []byte {
	if hi == 0 {
		return strconv.AppendUint(dst, lo, 10)
	}
	const chunk = uint64(1e19)
	var parts [3]uint64
	n := 0
	for hi != 0 || lo != 0 {
		var rem uint64
		hi, rem = bits.Div64(0, hi, chunk)
		lo, rem = bits.Div64(rem, lo, chunk)
		parts[n] = rem
		n++
	}
	dst = strconv.AppendUint(dst, parts[n-1], 10)
	for i := n - 2; i >= 0; i-- {
		var pad [20]byte
		s := strconv.AppendUint(pad[:0], parts[i], 10)
		for range 19 - len(s) {
			dst = append(dst, '0')
		}
		dst = append(dst, s...)
	}
	return dst
}

// appendExactDecimalFast handles reduced rationals whose numerator fits in
// int64 and denominator fits in uint64 without allocating big.Int values.
func appendExactDecimalFast(dst []byte, value *big.Rat, dscale int32, maxBytes uint64) ([]byte, bool, error) {
	num := value.Num()
	den := value.Denom()
	if !den.IsUint64() || !num.IsInt64() {
		return dst, false, nil
	}
	d := den.Uint64()
	twos := bits.TrailingZeros64(d)
	d >>= twos
	fives := 0
	for d%5 == 0 {
		d /= 5
		fives++
	}
	if d != 1 {
		return dst, true, fmt.Errorf("%w: SUM state is not a finite decimal", ErrAggregate)
	}
	scale := max(twos, fives)
	pad := int(dscale) - scale
	if pad > 0 && maxBytes != 0 && uint64(pad) > maxBytes {
		return dst, true, fmt.Errorf("%w: SUM output exceeds aggregate byte cap", ErrLimit)
	}
	finalScale := scale
	if pad > 0 {
		finalScale = int(dscale)
	}
	n := num.Int64()
	negative := n < 0
	mag := uint64(n)
	if negative {
		mag = -mag
	}
	var hi, lo uint64
	if mag != 0 {
		lo = mag
		var ok bool
		if twos < scale {
			hi, lo, ok = mulPowSmall128(hi, lo, 2, scale-twos)
			if !ok {
				return dst, false, nil
			}
		}
		if fives < scale {
			hi, lo, ok = mulPowSmall128(hi, lo, 5, scale-fives)
			if !ok {
				return dst, false, nil
			}
		}
		if pad > 0 {
			hi, lo, ok = mulPowSmall128(hi, lo, 10, pad)
			if !ok {
				return dst, false, nil
			}
		}
	}
	var digitBuf [40]byte
	digits := appendUint128(digitBuf[:0], hi, lo)
	out, err := appendFormattedDecimalDigits(dst, negative, digits, finalScale, maxBytes)
	return out, true, err
}

func appendFormattedDecimalDigits(dst []byte, negative bool, digits []byte, scale int, maxBytes uint64) ([]byte, error) {
	needed := len(digits)
	if scale >= len(digits) {
		needed = scale + 2
	} else if scale != 0 {
		needed++
	}
	if negative {
		needed++
	}
	if maxBytes != 0 && uint64(needed) > maxBytes {
		return dst, fmt.Errorf("%w: SUM output exceeds aggregate byte cap", ErrLimit)
	}
	if negative && !(len(digits) == 1 && digits[0] == '0') {
		dst = append(dst, '-')
	}
	if scale == 0 {
		return append(dst, digits...), nil
	}
	if scale >= len(digits) {
		dst = append(dst, '0', '.')
		for range scale - len(digits) {
			dst = append(dst, '0')
		}
		dst = append(dst, digits...)
	} else {
		point := len(digits) - scale
		dst = append(dst, digits[:point]...)
		dst = append(dst, '.')
		dst = append(dst, digits[point:]...)
	}
	return dst, nil
}

// appendExactDecimal writes a finite decimal with at least dscale fraction
// digits, as PostgreSQL prints a numeric at its display scale.
func appendExactDecimal(dst []byte, value *big.Rat, dscale int32, maxBytes uint64) ([]byte, error) {
	if out, handled, err := appendExactDecimalFast(dst, value, dscale, maxBytes); handled {
		return out, err
	}
	var denominator, remainder, coefficient, pow, exp big.Int
	denominator.Set(value.Denom())
	twos := int(denominator.TrailingZeroBits())
	if twos > 0 {
		denominator.Rsh(&denominator, uint(twos))
	}
	fives := 0
	for {
		remainder.Mod(&denominator, bigFive)
		if remainder.Sign() != 0 {
			break
		}
		denominator.Quo(&denominator, bigFive)
		fives++
	}
	if denominator.Cmp(bigOne) != 0 {
		return dst, fmt.Errorf("%w: SUM state is not a finite decimal", ErrAggregate)
	}
	scale := max(twos, fives)
	coefficient.Set(value.Num())
	if twos < scale {
		exp.SetInt64(int64(scale - twos))
		pow.Exp(bigTwo, &exp, nil)
		coefficient.Mul(&coefficient, &pow)
	}
	if fives < scale {
		exp.SetInt64(int64(scale - fives))
		pow.Exp(bigFive, &exp, nil)
		coefficient.Mul(&coefficient, &pow)
	}
	if pad := int(dscale) - scale; pad > 0 {
		if maxBytes != 0 && uint64(pad) > maxBytes {
			return dst, fmt.Errorf("%w: SUM output exceeds aggregate byte cap", ErrLimit)
		}
		exp.SetInt64(int64(pad))
		pow.Exp(bigTen, &exp, nil)
		coefficient.Mul(&coefficient, &pow)
		scale = int(dscale)
	}
	negative := coefficient.Sign() < 0
	coefficient.Abs(&coefficient)
	var digitBuf [64]byte
	digits := coefficient.Append(digitBuf[:0], 10)
	return appendFormattedDecimalDigits(dst, negative, digits, scale, maxBytes)
}

func isPlainJSONInteger(value []byte) bool {
	if len(value) == 0 {
		return false
	}
	start := 0
	if value[0] == '-' {
		start = 1
	}
	if start == len(value) {
		return false
	}
	for _, char := range value[start:] {
		if char < '0' || char > '9' {
			return false
		}
	}
	return true
}

func retainedBigIntBytes(value *big.Int) uint64 {
	return uint64(cap(value.Bits())) * uint64(bits.UintSize/8)
}

func retainedBigRatBytes(value *big.Rat) uint64 {
	return retainedBigIntBytes(value.Num()) + retainedBigIntBytes(value.Denom())
}
