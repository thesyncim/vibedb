package query

import (
	"bytes"
	"cmp"
	"fmt"
	"github.com/thesyncim/vibedb-ext/filterterm"
	"github.com/thesyncim/vibedb-ext/qcell"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibedb-ext/windowkernel"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/keyhash"
	"github.com/thesyncim/vibekit/joinbloom"
	"io"
	"math"
	"math/bits"
	"os"
	"strconv"
)

// Package-internal helpers retained for top-k test implementations.
func tkCmpNullableInt64(av int64, aNull bool, bv int64, bNull bool, desc, nullsFirst bool) int {
	if aNull || bNull {
		if aNull && bNull {
			return 0
		}
		if aNull == nullsFirst {
			return -1
		}
		return 1
	}
	if av == bv {
		return 0
	}
	if (av < bv) != desc {
		return -1
	}
	return 1
}

func tkHash64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func tkHashPair(a, b uint64) uint64 {
	return tkHash64(b ^ (tkHash64(a) * 0x9e3779b97f4a7c15))
}

func tkNextPow2(n int) int {
	if n < 16 {
		return 16
	}
	return 1 << bits.Len(uint(n-1))
}

func tkBitIsSet(bm []uint64, row uint32) bool {
	w := int(row >> 6)
	return w < len(bm) && (bm[w]&(uint64(1)<<(row&63))) != 0
}

func tkHeapSort[T any](h []T, better func(a, b T) bool) {
	for i := len(h)/2 - 1; i >= 0; i-- {
		TopKSiftDown(h, i, better)
	}
	for end := len(h) - 1; end > 0; end-- {
		h[0], h[end] = h[end], h[0]
		TopKSiftDown(h[:end], 0, better)
	}
}

func evalArrayQuant(root vibejson.Node, left scalar, op Op, isAll bool) bool {
	if root.Kind() != document.Array {
		return false
	}
	it, ok := root.ArrayIter()
	if !ok {
		return isAll
	}
	var scratch []byte
	for {
		el, hasNext := it.Next()
		if !hasNext {
			return isAll
		}
		right, ok := decodeArrayElemScalar(el, &scratch)
		if !ok {
			if isAll {
				return false
			}
			continue
		}
		matched := evalCmp(left, op, right)
		if isAll && !matched {
			return false
		}
		if !isAll && matched {
			return true
		}
	}
}

func (s *relationSpool) rawAt(col, row int) []byte {
	return s.colOwner(col).rawOf(s.columns[col].cells[row])
}

func (lo *relationSpool) compareCells(lc spoolCell, ro *relationSpool, rc spoolCell) int {
	if (lc.flags|rc.flags)&spoolFlagExternal != 0 {
		return compareScalar(lo.scalarOf(lc), ro.scalarOf(rc))
	}
	lk, rk := lc.kind(), rc.kind()
	if lk != rk {
		return cmp.Compare(lk, rk)
	}
	switch lk {
	case kindNull:
		return 0
	case kindBool:
		lb, rb := lc.bval(), rc.bval()
		if lb == rb {
			return 0
		}
		if !lb {
			return -1
		}
		return 1
	case kindNumber:
		const numFast = spoolFlagIsInt | spoolFlagCompactDec
		lf, rf := lc.flags&numFast, rc.flags&numFast
		if lf != 0 && rf != 0 {
			if lf == rf && (lf == spoolFlagIsInt || (lc.ival&0x0f) == (rc.ival&0x0f)) {
				return cmp.Compare(lc.ival, rc.ival)
			}
			var lm, rm int64
			var ls, rs int
			if lf&spoolFlagIsInt != 0 {
				lm, ls = lc.ival, 0
			} else {
				lm, ls = lc.ival>>4, int(lc.ival&0x0f)
			}
			if rf&spoolFlagIsInt != 0 {
				rm, rs = rc.ival, 0
			} else {
				rm, rs = rc.ival>>4, int(rc.ival&0x0f)
			}
			if c, ok := compareScaledInt64(lm, ls, rm, rs); ok {
				return c
			}
		}
		ls := lo.sliceAt(lc.slabID, lc.rawOff, lc.rawLen)
		rs := ro.sliceAt(rc.slabID, rc.rawOff, rc.rawLen)
		if bytes.Equal(ls, rs) {
			return 0
		}
		return filterterm.CompareValidatedJSONNumbers(ls, rs)
	case kindString:
		return bytes.Compare(lo.stringBytesOf(lc), ro.stringBytesOf(rc))
	default:
		return bytes.Compare(lo.sliceAt(lc.slabID, lc.rawOff, lc.rawLen), ro.sliceAt(rc.slabID, rc.rawOff, rc.rawLen))
	}
}

func (s *relationSpool) dataCapacity() int {
	if s == nil {
		return 0
	}
	return s.dataCap
}

func (s *relationSpool) firstDataBytePtr() *byte {
	if s == nil {
		return nil
	}
	for i := range s.slabs {
		if len(s.slabs[i]) != 0 {
			return &s.slabs[i][0]
		}
	}
	for i := range s.largeSlabs {
		if len(s.largeSlabs[i]) != 0 {
			return &s.largeSlabs[i][0]
		}
	}
	return nil
}

func relationCellOwnedBytes(cell Cell) int {
	bytes, _ := relationCellOwnedBytesCancelable(cell, nil)
	return bytes
}

func requireNumberArg(name string, v statementScalarValue) (float64, error) {
	if v.Direct || v.Exact {
		if n, ok := v.Cell.Int64(); ok {
			return float64(n), nil
		}
	}
	if v.Value.Kind != kindNumber {
		return 0, &ScalarTypeError{Operation: name, Left: valueTypeOfScalar(fromSScalar(v.Value)), Right: TypeNumber}
	}
	if v.Value.IsInt {
		return float64(v.Value.IVal), nil
	}
	f, err := strconv.ParseFloat(byteview.String(v.Value.Num), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, sqlscalar.ErrScalarNumericRange
	}
	return f, nil
}

func evalJSONBConcat(left, right statementScalarValue, arena *[]byte, intermediate *intermediateBudget, charge *int64) (statementScalarValue, error) {
	var qi qcell.IntermediateBudget
	var qCharge int64
	out, err := sqlscalar.EvalJSONBConcat(left, right, arena, bindQIntBudget(&qi, intermediate), &qCharge)
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar jsonb concat", qCharge); rErr != nil {
			return statementScalarValue{}, rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func evalJSONBDelete(pos int, left, right statementScalarValue, arena *[]byte, intermediate *intermediateBudget, charge *int64) (statementScalarValue, error) {
	var qi qcell.IntermediateBudget
	var qCharge int64
	out, err := sqlscalar.EvalJSONBDelete(pos, left, right, arena, bindQIntBudget(&qi, intermediate), &qCharge)
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar jsonb delete", qCharge); rErr != nil {
			return statementScalarValue{}, rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func appendRegexpReplace(arena *[]byte, cr *compiledPGRegexp, src, repl string, global bool, intermediate *intermediateBudget, charge *int64, cancel *CancelFlag) (string, error) {
	var qi qcell.IntermediateBudget
	var qc qcell.CancelFlag
	var qCharge int64
	out, err := sqlscalar.AppendRegexpReplace(arena, cr, src, repl, global, bindQIntBudget(&qi, intermediate), &qCharge, bindQCancel(&qc, cancel))
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar regexp_replace", qCharge); rErr != nil {
			return "", rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func (t *fileGroupIndex) lookupBytes(key []byte, groups []fileGroup) (int, bool) {
	if t.count == 0 {
		return 0, false
	}
	id, _, ok := t.lookupBytesSlot(key, keyhash.Bytes(key), groups)
	return id, ok
}

func (t *fileGroupIndex) lookupBytesHash(
	key []byte, hash uint32, groups []fileGroup,
) (int, bool) {
	id, _, ok := t.lookupBytesSlot(key, hash, groups)
	return id, ok
}

func (t *fileGroupIndex) lookupString(key string, groups []fileGroup) (int, bool) {
	if t.count == 0 {
		return 0, false
	}
	id, _, ok := t.lookupStringSlot(key, keyhash.String(key), groups)
	return id, ok
}

func (t *fileGroupIndex) lookupStringHash(
	key string, hash uint32, groups []fileGroup,
) (int, bool) {
	id, _, ok := t.lookupStringSlot(key, hash, groups)
	return id, ok
}

// installRecursiveDefinition is the hook a future WITH RECURSIVE
// lowerer calls after it has prepared the owning Statement and separately
// prepared both physical terms. It does not parse or mutate SQL AST metadata.
func (owner *Statement) installRecursiveDefinition(definition *statementCTE, descriptor *RecursiveCTEDescriptor, baseTable string) (*statementRecursiveDefinition, error) {
	if owner == nil || definition == nil || descriptor == nil || definition.definition == nil || definition.recursiveDefinition != nil {
		return nil, fmt.Errorf("query: recursive definition installation has nil or duplicate state: %w", errStatementRecursiveDefinition)
	}
	if err := owner.validateRecursiveDefinitionColumns(definition, descriptor); err != nil {
		return nil, err
	}
	anchor, anchorOK := descriptor.anchor.(*RecursiveCTEStatementTerm)
	recursive, recursiveOK := descriptor.recursive.(*RecursiveCTEStatementTerm)
	if !anchorOK || !recursiveOK || anchor == nil || recursive == nil ||
		anchor == recursive || anchor.statement == nil || recursive.statement == nil ||
		anchor.statement == recursive.statement || anchor.statement == owner ||
		recursive.statement == owner || anchor.target != nil || recursive.target == nil {
		return nil, fmt.Errorf("query: recursive definition %q requires distinct prepared anchor and recursive Statements: %w", descriptor.name, errStatementRecursiveDefinition)
	}
	params := owner.NumParams()
	if !anchor.rangeFits(params) || !recursive.rangeFits(params) || anchor.rangesOverlap(recursive) {
		return nil, fmt.Errorf("query: recursive definition %q has invalid or overlapping term placeholder ranges inside %d owning parameters: %w", descriptor.name, params, errStatementRecursiveDefinition)
	}
	if baseTable == "" {
		baseTable = anchor.statement.Table()
	}
	if baseTable == "" {
		return nil, fmt.Errorf("query: recursive definition %q has no base table: %w", descriptor.name, errStatementRecursiveDefinition)
	}
	return publishRecursiveDefinition(definition, descriptor, anchor, recursive, anchor.statement, recursive.statement, baseTable, params)
}

func (s *spillManager) writer(file *os.File) io.Writer {
	if s.limit < 0 && s.cancel == nil {
		return file
	}
	return mappedSpillWriter{w: s.ensureManager().Writer(file)}
}

func (s *spillManager) create(pattern string) (*os.File, error) {
	if err := s.cancel.err(); err != nil {
		return nil, err
	}
	f, err := s.ensureManager().Create(pattern)
	s.syncFromManager()
	return f, mapFilespillErr(err)
}

func newStatementFrame(options ExecOptions) (*statementFrame, error) {
	frame := new(statementFrame)
	if err := frame.begin(options); err != nil {
		return nil, err
	}
	return frame, nil
}

func parseFastJSONInt64(raw []byte) (int64, bool) {
	n := len(raw)
	if n == 0 || (raw[0] == '0' && n > 1) || (raw[0] == '-' && (n == 1 || raw[1] == '0' || n > 19)) || (raw[0] != '-' && n > 18) {
		return 0, false
	}
	return int64Spelling(byteview.String(raw))
}

func (term *RecursiveCTEStatementTerm) rangeFits(bound int) bool {
	if term == nil || term.statement == nil || term.paramBase < 0 || bound < 0 || term.paramBase > bound {
		return false
	}
	return term.statement.NumParams() <= bound-term.paramBase
}

func (left *RecursiveCTEStatementTerm) rangesOverlap(right *RecursiveCTEStatementTerm) bool {
	leftParams, rightParams := left.statement.NumParams(), right.statement.NumParams()
	if leftParams == 0 || rightParams == 0 {
		return false
	}
	return left.paramBase < right.paramBase+rightParams && right.paramBase < left.paramBase+leftParams
}

func appendExtSingleKeyCell(dst []byte, c Cell) []byte {
	if c.IsNull() {
		return append(dst, 0)
	}
	return appendExtKeyPayload(append(dst, 1), c)
}

func (input *relationSpool) compareWindowOrderCells(left, right spoolCell, key windowOrderKey) int {
	return windowkernel.CompareOrderValues(
		toQScalar(input.scalarOf(left)),
		toQScalar(input.scalarOf(right)),
		windowkernel.OrderKey{
			Column:     key.column,
			Descending: key.descending,
			Nulls:      key.nulls,
		},
	)
}

func (r *statementSetSQL) paramRepresentation(index int) OutputRepresentation {
	if r == nil || index < 0 || index >= len(r.paramTypes) {
		return OutputJSON
	}
	return r.paramTypes[index]
}

func compareScaledInt64(lm int64, ls int, rm int64, rs int) (int, bool) {
	if ls == rs {
		return cmp.Compare(lm, rm), true
	}
	if ls < rs {
		p := compactDecPow10[rs-ls]
		limit := math.MaxInt64 / p
		if lm > limit || lm < -limit {
			return 0, false
		}
		return cmp.Compare(lm*p, rm), true
	}
	p := compactDecPow10[ls-rs]
	limit := math.MaxInt64 / p
	if rm > limit || rm < -limit {
		return 0, false
	}
	return cmp.Compare(lm, rm*p), true
}

func (s *relationSpool) stringBytesOf(c spoolCell) []byte {
	if c.flags&spoolFlagSameSval != 0 && c.rawLen >= 2 {
		raw := s.sliceAt(c.slabID, c.rawOff, c.rawLen)
		return raw[1 : len(raw)-1]
	}
	if c.ival >= 0 {
		sp := s.extStrings[c.ival]
		return s.sliceAt(sp.slabID, sp.off, sp.length)
	}
	return nil
}

func appendLower(arena *[]byte, s string, intermediate *intermediateBudget, charge *int64) (string, error) {
	var qi qcell.IntermediateBudget
	var qCharge int64
	out, err := sqlscalar.AppendLower(arena, s, bindQIntBudget(&qi, intermediate), &qCharge)
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar lower", qCharge); rErr != nil {
			return "", rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func appendUpper(arena *[]byte, s string, intermediate *intermediateBudget, charge *int64) (string, error) {
	var qi qcell.IntermediateBudget
	var qCharge int64
	out, err := sqlscalar.AppendUpper(arena, s, bindQIntBudget(&qi, intermediate), &qCharge)
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar upper", qCharge); rErr != nil {
			return "", rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func pgInputIsValid(text, target string, cancel *CancelFlag) (bool, error) {
	var qc qcell.CancelFlag
	ok, err := sqlscalar.PGInputIsValid(text, target, bindQCancel(&qc, cancel))
	return ok, mapWindowErr(err)
}

func (b *joinBloom) admitsBatch(hashes []uint64, admitted []bool, pr *joinProbe) int {
	var t joinbloom.ProbeTallies
	hits := b.filter.AdmitsBatch(hashes, admitted, &t)
	if pr != nil {
		pr.tested += t.Tested
		pr.admitted += t.Admitted
	}
	return hits
}
