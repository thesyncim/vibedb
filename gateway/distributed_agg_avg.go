package gateway

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	// exactAverageDigits matches query/aggregate.go's IEEE 754 decimal128
	// significant-digit precision for AVG(x).
	exactAverageDigits = 34
	// maxFixedAVGJSON matches query/aggregate.go's maxFixedAggregateJSON threshold
	// before switching from fixed-point to scientific JSON notation.
	maxFixedAVGJSON = int64(4096)
)

var (
	avgBigOne  = big.NewInt(1)
	avgBigTwo  = big.NewInt(2)
	avgBigFive = big.NewInt(5)
	avgBigTen  = big.NewInt(10)
)

// preparedLimitOffsetPlan holds the compile-once shard SQL rewrite for a
// multi-shard non-aggregate SELECT carrying OFFSET (with or without LIMIT).
// Single-shard routes continue to dispatch the caller's original SQL verbatim.
type preparedLimitOffsetPlan struct {
	shardSQL      string
	keptParams    int
	useLimitParam bool
	hasLimit      bool
}

// planDistributedLimitOffset rewrites a non-aggregate, non-grouped SELECT with
// OFFSET so multi-shard fanout fetches at most (LIMIT + OFFSET) rows per shard
// with no shard-local OFFSET, allowing mergeRowsWindow on the gateway to slice
// [OFFSET : OFFSET+LIMIT] with exact global semantics.
func planDistributedLimitOffset(stmt *sqlast.SelectStmt, sqlText string) (*preparedLimitOffsetPlan, bool) {
	if stmt == nil || stmt.Offset == nil || stmt.Set != nil || stmt.With != nil ||
		len(stmt.From) == 0 || len(stmt.GroupBy) != 0 || len(stmt.GroupByScalarExprs()) != 0 ||
		stmt.Distinct || len(stmt.DistinctOnPaths()) != 0 || stmt.Having != nil || len(stmt.Windows) != 0 {
		return nil, false
	}

	cleanSQL, stripped := stripLeadingExplainWithOffset(sqlText)
	firstPos := stmt.Offset.Pos - stripped
	if stmt.Limit != nil {
		if lp := stmt.Limit.Pos - stripped; lp < firstPos {
			firstPos = lp
		}
	}
	if firstPos < 0 || firstPos > len(cleanSQL) {
		return nil, false
	}

	clauseStart, clauseEnd, ok := findLimitOffsetTailBounds(cleanSQL, firstPos)
	if !ok || clauseStart < 0 || clauseEnd <= clauseStart || clauseEnd > len(cleanSQL) {
		return nil, false
	}

	tailParams := 0
	if stmt.Limit != nil && stmt.Limit.Kind == sqlast.OperandParam {
		tailParams++
	}
	if stmt.Offset.Kind == sqlast.OperandParam {
		tailParams++
	}
	keptParams := stmt.Params - tailParams
	if keptParams < 0 {
		return nil, false
	}
	if stmt.Limit != nil && stmt.Limit.Kind == sqlast.OperandParam && stmt.Limit.Ordinal < keptParams {
		return nil, false
	}
	if stmt.Offset.Kind == sqlast.OperandParam && stmt.Offset.Ordinal < keptParams {
		return nil, false
	}

	prefix := strings.TrimRight(cleanSQL[:clauseStart], " \t\r\n")
	suffix := strings.TrimSpace(strings.TrimRight(cleanSQL[clauseEnd:], " \t\r\n;"))

	var b strings.Builder
	b.Grow(len(cleanSQL) + 24)
	b.WriteString(prefix)

	useLimitParam := false
	hasLimit := stmt.Limit != nil
	if hasLimit {
		if stmt.Limit.Kind == sqlast.OperandNumber && stmt.Offset.Kind == sqlast.OperandNumber {
			limVal, okL := parseLimitUint31(byteview.Bytes(stmt.Limit.Text))
			offVal, okO := parseLimitUint31(byteview.Bytes(stmt.Offset.Text))
			if !okL || !okO {
				return nil, false
			}
			var shardLimit int64
			if limVal > 0 {
				if int64(limVal) > math.MaxInt64-int64(offVal) {
					return nil, false
				}
				shardLimit = int64(limVal) + int64(offVal)
				if shardLimit > int64(math.MaxInt) {
					return nil, false
				}
			}
			b.WriteString(" LIMIT ")
			b.WriteString(strconv.FormatInt(shardLimit, 10))
		} else {
			b.WriteString(" LIMIT ?")
			useLimitParam = true
		}
	}
	if suffix != "" {
		b.WriteByte(' ')
		b.WriteString(suffix)
	}
	rewritten := b.String()

	// Self-verify the rewritten SQL parses cleanly with exact expected shape.
	var p sqlast.Parser
	var check sqlast.Statement
	if err := p.ParseStatement(&check, rewritten); err != nil {
		return nil, false
	}
	if check.Kind != sqlast.KindSelect || check.Select == nil {
		return nil, false
	}
	if check.Select.Offset != nil || (check.Select.Limit != nil) != hasLimit {
		return nil, false
	}
	if len(check.Select.Columns) != len(stmt.Columns) ||
		len(check.Select.OrderBy) != len(stmt.OrderBy) ||
		check.Select.LockMode != stmt.LockMode {
		return nil, false
	}
	wantParams := keptParams
	if useLimitParam {
		wantParams++
	}
	if check.Params() != wantParams {
		return nil, false
	}

	return &preparedLimitOffsetPlan{
		shardSQL:      rewritten,
		keptParams:    keptParams,
		useLimitParam: useLimitParam,
		hasLimit:      hasLimit,
	}, true
}

// resolveShardRequest produces the rewritten shard SQL and parameter slices
// for a multi-shard LIMIT+OFFSET request. It returns ok=false when LIMIT+OFFSET
// overflows or exceeds the profile's per-shard row cap so the caller can fall
// back cleanly to the coordinator.
func (p *preparedLimitOffsetPlan) resolveShardRequest(
	q *Query,
	limit, offset int,
	perShardRows uint64,
) (string, []shardservice.Param, []sqldriver.ParamType, bool) {
	if p == nil || q == nil || limit < 0 || offset < 0 || p.keptParams > len(q.Params) {
		return "", nil, nil, false
	}
	var shardLimit int64
	if p.hasLimit && limit > 0 {
		if int64(limit) > math.MaxInt64-int64(offset) {
			return "", nil, nil, false
		}
		shardLimit = int64(limit) + int64(offset)
		if shardLimit > int64(math.MaxInt) {
			return "", nil, nil, false
		}
		if perShardRows > 0 && uint64(shardLimit) > perShardRows {
			return "", nil, nil, false
		}
	}

	if !p.useLimitParam {
		params := q.Params[:p.keptParams]
		paramTypes := normalizeShardParamTypes(sliceParamTypes(q.ParamTypes, p.keptParams))
		return p.shardSQL, params, paramTypes, true
	}

	params := make([]shardservice.Param, p.keptParams+1)
	copy(params, q.Params[:p.keptParams])
	params[p.keptParams] = shardservice.NumberParam(strconv.FormatInt(shardLimit, 10))

	var paramTypes []sqldriver.ParamType
	if len(q.ParamTypes) > 0 && p.keptParams <= len(q.ParamTypes) {
		pt := make([]sqldriver.ParamType, p.keptParams+1)
		copy(pt, q.ParamTypes[:p.keptParams])
		pt[p.keptParams] = sqldriver.ParamTypeOther
		paramTypes = normalizeShardParamTypes(pt)
	}
	return p.shardSQL, params, paramTypes, true
}

// avgSlot maps one user-visible AVG(expr) projection column to the lowered
// shard SUM(expr) column (in-place at outputCol) and appended COUNT(expr)
// column (at countCol >= outputWidth).
type avgSlot struct {
	outputCol int
	sumCol    int
	countCol  int
}

// preparedAVGPlan holds the compile-once metadata for lowering distributed
// AVG(x) queries into shard-local (SUM(x), COUNT(x)) partial aggregates and
// finalizing exact decimal AVG = SUM / COUNT on the gateway.
type preparedAVGPlan struct {
	shardSQL        string
	shardParamCount int
	outputWidth     int
	outputKinds     []sqlast.AggKind
	outputHeaders   []string
	slots           []avgSlot
}

// planDistributedAVG rewrites a SELECT containing one or more direct AVG(path)
// columns into a shard-local SQL fragment where each AVG(arg) at column i is
// replaced in-place with SUM(arg) and a companion COUNT(arg) is appended after
// the original SELECT list. Preserving positions 0..M-1 keeps positional GROUP BY
// ordinals and group-key indices unchanged.
func planDistributedAVG(
	stmt *sqlast.SelectStmt,
	sqlText string,
	outputKinds []sqlast.AggKind,
	outputHeaders []string,
) (*preparedAVGPlan, []sqlast.AggKind, []string, bool) {
	if stmt == nil || len(stmt.Columns) == 0 || len(outputKinds) != len(stmt.Columns) ||
		len(outputHeaders) != len(stmt.Columns) {
		return nil, nil, nil, false
	}

	cleanSQL, _ := stripLeadingExplainWithOffset(sqlText)
	selectEnd, fromStart, tailStart, ok := findSelectClauseBounds(cleanSQL)
	if !ok || selectEnd >= fromStart || fromStart >= tailStart {
		return nil, nil, nil, false
	}

	colList := cleanSQL[selectEnd:fromStart]
	parts := splitSelectColumnsCSV(colList)
	if len(parts) != len(stmt.Columns) {
		return nil, nil, nil, false
	}

	outWidth := len(stmt.Columns)
	slots := make([]avgSlot, 0, 2)
	shardKinds := make([]sqlast.AggKind, outWidth)
	shardHeaders := make([]string, outWidth)
	countExprs := make([]string, 0, 2)
	countAliases := make([]string, 0, 2)

	var b strings.Builder
	b.Grow(len(cleanSQL) + 96)
	b.WriteString("SELECT ")

	for i := range stmt.Columns {
		if i > 0 {
			b.WriteString(", ")
		}
		col := &stmt.Columns[i]
		if col.Agg != sqlast.AggAvg {
			part := strings.TrimSpace(parts[i])
			if i == 0 {
				part = stripLeadingAllKeyword(part)
			}
			b.WriteString(part)
			shardKinds[i] = outputKinds[i]
			shardHeaders[i] = outputHeaders[i]
			continue
		}
		if col.AggDistinct || col.AggFilter != nil || col.Path == nil || col.Scalar != nil || col.Window != nil {
			return nil, nil, nil, false
		}
		argExpr, argOK := extractAVGArgExpr(parts[i], i == 0)
		if !argOK {
			return nil, nil, nil, false
		}
		slotIdx := len(slots)
		sumAlias := "__vdb_avg_sum_" + strconv.Itoa(slotIdx)
		cntAlias := "__vdb_avg_cnt_" + strconv.Itoa(slotIdx)
		b.WriteString("SUM(")
		b.WriteString(argExpr)
		b.WriteString(") AS ")
		b.WriteString(quoteSQLIdentifier(sumAlias))

		shardKinds[i] = sqlast.AggSum
		shardHeaders[i] = sumAlias
		countExprs = append(countExprs, argExpr)
		countAliases = append(countAliases, cntAlias)
		slots = append(slots, avgSlot{
			outputCol: i,
			sumCol:    i,
			countCol:  outWidth + slotIdx,
		})
	}
	if len(slots) == 0 {
		return nil, nil, nil, false
	}

	for j, argExpr := range countExprs {
		b.WriteString(", COUNT(")
		b.WriteString(argExpr)
		b.WriteString(") AS ")
		b.WriteString(quoteSQLIdentifier(countAliases[j]))
		shardKinds = append(shardKinds, sqlast.AggCount)
		shardHeaders = append(shardHeaders, countAliases[j])
	}

	fromBody := strings.TrimSpace(cleanSQL[fromStart:tailStart])
	if fromBody == "" {
		return nil, nil, nil, false
	}
	b.WriteByte(' ')
	b.WriteString(fromBody)
	rewritten := b.String()

	// Self-verify the lowered shard SQL before admitting it into PreparedPlan.
	var p sqlast.Parser
	var check sqlast.Statement
	if err := p.ParseStatement(&check, rewritten); err != nil {
		return nil, nil, nil, false
	}
	if check.Kind != sqlast.KindSelect || check.Select == nil {
		return nil, nil, nil, false
	}
	cs := check.Select
	if len(cs.Columns) != len(shardKinds) ||
		len(cs.OrderBy) != 0 || cs.Limit != nil || cs.Offset != nil ||
		len(cs.GroupBy) != len(stmt.GroupBy) {
		return nil, nil, nil, false
	}
	for gi := range stmt.GroupBy {
		if !samePlanPath(cs.GroupBy[gi], stmt.GroupBy[gi]) {
			return nil, nil, nil, false
		}
	}
	for i := range stmt.Columns {
		if stmt.Columns[i].Agg == sqlast.AggAvg {
			if cs.Columns[i].Agg != sqlast.AggSum || !samePlanPath(cs.Columns[i].Path, stmt.Columns[i].Path) {
				return nil, nil, nil, false
			}
		} else if cs.Columns[i].Agg != stmt.Columns[i].Agg {
			return nil, nil, nil, false
		}
	}
	for _, slot := range slots {
		cntCol := &cs.Columns[slot.countCol]
		if cntCol.Agg != sqlast.AggCount || !samePlanPath(cntCol.Path, stmt.Columns[slot.outputCol].Path) {
			return nil, nil, nil, false
		}
	}

	tailParams := 0
	if stmt.Limit != nil && stmt.Limit.Kind == sqlast.OperandParam {
		tailParams++
	}
	if stmt.Offset != nil && stmt.Offset.Kind == sqlast.OperandParam {
		tailParams++
	}
	keptParams := stmt.Params - tailParams
	if keptParams < 0 || check.Params() != keptParams {
		return nil, nil, nil, false
	}
	if stmt.Limit != nil && stmt.Limit.Kind == sqlast.OperandParam && stmt.Limit.Ordinal < keptParams {
		return nil, nil, nil, false
	}
	if stmt.Offset != nil && stmt.Offset.Kind == sqlast.OperandParam && stmt.Offset.Ordinal < keptParams {
		return nil, nil, nil, false
	}

	avgPlan := &preparedAVGPlan{
		shardSQL:        rewritten,
		shardParamCount: keptParams,
		outputWidth:     outWidth,
		outputKinds:     outputKinds,
		outputHeaders:   outputHeaders,
		slots:           slots,
	}
	return avgPlan, shardKinds, shardHeaders, true
}

// finalizeAVGColumnsAndRows replaces each lowered (SUM, COUNT) slot pair with
// its exact decimal AVG = SUM / COUNT cell, trims the trailing COUNT helper
// columns, and restores the user's output column names.
func finalizeAVGColumnsAndRows(
	columns []shardservice.Column,
	rows [][]shardservice.Cell,
	avg *preparedAVGPlan,
	maxBytes uint64,
) ([]shardservice.Column, [][]shardservice.Cell, error) {
	if avg == nil {
		return columns, rows, nil
	}
	wantWidth := avg.outputWidth + len(avg.slots)
	if len(columns) != wantWidth {
		return nil, nil, ErrMergeSchema
	}

	outCols := make([]shardservice.Column, avg.outputWidth)
	copy(outCols, columns[:avg.outputWidth])
	for _, slot := range avg.slots {
		outCols[slot.outputCol].Name = avg.outputHeaders[slot.outputCol]
	}

	var avgBytes uint64
	for r := range rows {
		row := rows[r]
		if len(row) != wantWidth {
			return nil, nil, ErrMergeSchema
		}
		for _, slot := range avg.slots {
			cell, err := computeExactAVGCell(row[slot.sumCol], row[slot.countCol], maxBytes)
			if err != nil {
				return nil, nil, err
			}
			if maxBytes != 0 {
				cellLen := uint64(len(cell.Bytes))
				if ^uint64(0)-avgBytes < cellLen || avgBytes+cellLen > maxBytes {
					return nil, nil, fmt.Errorf("%w: AVG output exceeds aggregate byte cap", ErrMergeAggregate)
				}
				avgBytes += cellLen
			}
			row[slot.outputCol] = cell
		}
		rows[r] = row[:avg.outputWidth:avg.outputWidth]
	}
	return outCols, rows, nil
}

// computeExactAVGCell computes exact decimal AVG = SUM / COUNT matching
// query/aggregate.go's exactAverageCell (exact finite decimal up to 34
// significant digits, else 34-significant-digit round-half-to-even; fixed-point
// JSON up to 4096 bytes, else scientific notation).
func computeExactAVGCell(
	sumCell, countCell shardservice.Cell,
	maxBytes uint64,
) (shardservice.Cell, error) {
	if countCell.Null {
		return shardservice.Cell{}, fmt.Errorf("%w: AVG count state is null", ErrMergeAggregate)
	}
	cntBytes := bytes.TrimSpace(countCell.Bytes)
	if maxBytes != 0 && uint64(len(cntBytes)) > maxBytes {
		return shardservice.Cell{}, fmt.Errorf("%w: AVG count state exceeds byte cap", ErrMergeAggregate)
	}
	cntSmall, cntIsSmall, cntBig, err := parseExactNonNegativeCount(cntBytes)
	if err != nil {
		return shardservice.Cell{}, errors.Join(ErrMergeAggregate, err)
	}
	if cntIsSmall && cntSmall == 0 {
		return shardservice.Cell{Null: true}, nil
	}
	if sumCell.Null {
		return shardservice.Cell{Null: true}, nil
	}
	sumBytes := bytes.TrimSpace(sumCell.Bytes)
	if len(sumBytes) == 0 {
		return shardservice.Cell{Null: true}, nil
	}
	if maxBytes != 0 && uint64(len(sumBytes)) > maxBytes {
		return shardservice.Cell{}, fmt.Errorf("%w: AVG sum state exceeds byte cap", ErrMergeAggregate)
	}

	// Fast path: int64 sum + uint64 count.
	if cntIsSmall {
		if sumInt, ok := parseCanonicalJSONInt64(sumBytes); ok {
			if sumInt == 0 {
				return shardservice.Cell{Bytes: []byte{'0'}}, nil
			}
			if cntSmall == 1 {
				out := formatCompactDecimalAVG(sumInt, 0)
				if maxBytes != 0 && uint64(len(out)) > maxBytes {
					return shardservice.Cell{}, fmt.Errorf("%w: AVG output exceeds byte cap", ErrMergeAggregate)
				}
				return shardservice.Cell{Bytes: out}, nil
			}
			if coeff, scale, ok := exactCompactDecimalAVG(sumInt, 0, cntSmall); ok {
				out := formatCompactDecimalAVG(coeff, scale)
				if maxBytes != 0 && uint64(len(out)) > maxBytes {
					return shardservice.Cell{}, fmt.Errorf("%w: AVG output exceeds byte cap", ErrMergeAggregate)
				}
				return shardservice.Cell{Bytes: out}, nil
			}
		}
	}

	// General exact decimal path: parse sum as (-1)^neg * coeff * 10^scale.
	neg, sumCoeff, sumScale, zero, err := parseExactDecimalJSON(sumBytes)
	if err != nil {
		return shardservice.Cell{}, errors.Join(ErrMergeAggregate, err)
	}
	if zero {
		return shardservice.Cell{Bytes: []byte{'0'}}, nil
	}

	// Fast compact finite-decimal path for small decimal sums too.
	if cntIsSmall && sumCoeff.IsInt64() && sumScale.IsInt64() {
		sc := sumCoeff.Int64()
		if neg {
			sc = -sc
		}
		ss := sumScale.Int64()
		if cntSmall == 1 {
			out := formatCompactDecimalAVG(sc, ss)
			if maxBytes != 0 && uint64(len(out)) > maxBytes {
				return shardservice.Cell{}, fmt.Errorf("%w: AVG output exceeds byte cap", ErrMergeAggregate)
			}
			return shardservice.Cell{Bytes: out}, nil
		}
		if coeff, scale, ok := exactCompactDecimalAVG(sc, ss, cntSmall); ok {
			out := formatCompactDecimalAVG(coeff, scale)
			if maxBytes != 0 && uint64(len(out)) > maxBytes {
				return shardservice.Cell{}, fmt.Errorf("%w: AVG output exceeds byte cap", ErrMergeAggregate)
			}
			return shardservice.Cell{Bytes: out}, nil
		}
	}

	var den *big.Int
	if cntIsSmall {
		den = new(big.Int).SetUint64(cntSmall)
	} else {
		den = new(big.Int).Set(cntBig)
	}

	// Reduce |sumCoeff| / den by gcd.
	var g big.Int
	g.GCD(nil, nil, sumCoeff, den)
	num := new(big.Int).Quo(sumCoeff, &g)
	den.Quo(den, &g)

	// Check whether reduced denominator has only prime factors 2 and 5 (finite decimal).
	remDen := new(big.Int).Set(den)
	twos, fives := 0, 0
	for remDen.Sign() > 0 && remDen.Bit(0) == 0 {
		remDen.Rsh(remDen, 1)
		twos++
	}
	var mod big.Int
	for remDen.Cmp(avgBigOne) > 0 {
		mod.Mod(remDen, avgBigFive)
		if mod.Sign() != 0 {
			break
		}
		remDen.Quo(remDen, avgBigFive)
		fives++
	}

	if remDen.Cmp(avgBigOne) == 0 {
		scaleDown := max(twos, fives)
		finiteCoeff := new(big.Int).Set(num)
		if twos < scaleDown {
			finiteCoeff.Lsh(finiteCoeff, uint(scaleDown-twos))
		}
		if fives < scaleDown {
			var pow5 big.Int
			pow5.Exp(avgBigFive, big.NewInt(int64(scaleDown-fives)), nil)
			finiteCoeff.Mul(finiteCoeff, &pow5)
		}
		finiteScale := new(big.Int).Sub(sumScale, big.NewInt(int64(scaleDown)))
		digits := normalizeBigDecimalUnsigned(finiteCoeff, finiteScale)
		if len(digits) <= exactAverageDigits {
			out, err := formatBigDecimalAVG(neg, digits, finiteScale, maxBytes)
			if err != nil {
				return shardservice.Cell{}, err
			}
			return shardservice.Cell{Bytes: out}, nil
		}
	}

	// Non-terminating decimal or finite decimal exceeding 34 significant digits:
	// compute 34-significant-digit half-even rounded quotient matching query/aggregate.go.
	numDigits := bigDecimalDigits(num)
	denDigits := bigDecimalDigits(den)
	order := numDigits - denDigits
	var tmp big.Int
	if order >= 0 {
		tmp.Exp(avgBigTen, big.NewInt(int64(order)), nil)
		tmp.Mul(&tmp, den)
		if num.Cmp(&tmp) < 0 {
			order--
		}
	} else {
		tmp.Exp(avgBigTen, big.NewInt(int64(-order)), nil)
		tmp.Mul(&tmp, num)
		if tmp.Cmp(den) < 0 {
			order--
		}
	}

	shift := exactAverageDigits - 1 - order
	var q, rem, aux big.Int
	if shift >= 0 {
		tmp.Exp(avgBigTen, big.NewInt(int64(shift)), nil)
		tmp.Mul(&tmp, num)
		q.QuoRem(&tmp, den, &rem)
		aux.Lsh(&rem, 1)
		switch cmp := aux.Cmp(den); {
		case cmp > 0, cmp == 0 && q.Bit(0) != 0:
			q.Add(&q, avgBigOne)
		}
	} else {
		tmp.Exp(avgBigTen, big.NewInt(int64(-shift)), nil)
		tmp.Mul(&tmp, den)
		q.QuoRem(num, &tmp, &rem)
		aux.Lsh(&rem, 1)
		switch cmp := aux.Cmp(&tmp); {
		case cmp > 0, cmp == 0 && q.Bit(0) != 0:
			q.Add(&q, avgBigOne)
		}
	}

	outScale := new(big.Int).Sub(sumScale, big.NewInt(int64(shift)))
	digits := normalizeBigDecimalUnsigned(&q, outScale)
	out, err := formatBigDecimalAVG(neg, digits, outScale, maxBytes)
	if err != nil {
		return shardservice.Cell{}, err
	}
	return shardservice.Cell{Bytes: out}, nil
}

func exactCompactDecimalAVG(smallCoeff, smallScale int64, count uint64) (int64, int64, bool) {
	if smallCoeff == 0 {
		return 0, 0, true
	}
	neg := smallCoeff < 0
	numerator := absUint64FromInt64(smallCoeff)
	divisor := avgGCDUint64(numerator, count)
	num := numerator / divisor
	den := count / divisor
	twos, fives := 0, 0
	for den%2 == 0 {
		den /= 2
		twos++
	}
	for den%5 == 0 {
		den /= 5
		fives++
	}
	if den != 1 {
		return 0, 0, false
	}
	scaleDown := max(twos, fives)
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = 1 << 63
	}
	for i := twos; i < scaleDown; i++ {
		if num > maxMag/2 {
			return 0, 0, false
		}
		num *= 2
	}
	for i := fives; i < scaleDown; i++ {
		if num > maxMag/5 {
			return 0, 0, false
		}
		num *= 5
	}
	newScale, ok := avgCheckedAddInt64(smallScale, -int64(scaleDown))
	if !ok {
		return 0, 0, false
	}
	var signed int64
	if neg {
		if num == 1<<63 {
			signed = math.MinInt64
		} else {
			signed = -int64(num)
		}
	} else {
		signed = int64(num)
	}
	return signed, newScale, true
}

func formatCompactDecimalAVG(coeff, scale int64) []byte {
	if coeff == 0 {
		return []byte{'0'}
	}
	neg := coeff < 0
	var zeros int64
	for coeff%10 == 0 {
		coeff /= 10
		zeros++
	}
	if newScale, ok := avgCheckedAddInt64(scale, zeros); ok {
		digits := avgIntDigits64(coeff)
		if width, fixed := avgFixedJSONWidth(digits, neg, newScale); fixed {
			dst := make([]byte, 0, width)
			dst = strconv.AppendInt(dst, coeff, 10)
			return avgFinishFixedJSON(dst, 0, newScale)
		}
		dst := make([]byte, 0, digits+24)
		dst = strconv.AppendInt(dst, coeff, 10)
		if newScale != 0 {
			dst = append(dst, 'e')
			dst = strconv.AppendInt(dst, newScale, 10)
		}
		return dst
	}
	// scale + zeros overflowed int64 (both positive).
	dst := make([]byte, 0, 48)
	dst = strconv.AppendInt(dst, coeff, 10)
	dst = append(dst, 'e')
	dst = strconv.AppendUint(dst, uint64(scale)+uint64(zeros), 10)
	return dst
}

func formatBigDecimalAVG(neg bool, unsignedDigits []byte, scale *big.Int, maxBytes uint64) ([]byte, error) {
	if len(unsignedDigits) == 0 || (len(unsignedDigits) == 1 && unsignedDigits[0] == '0') {
		return []byte{'0'}, nil
	}
	if scale.IsInt64() {
		sc := scale.Int64()
		if width, fixed := avgFixedJSONWidth(len(unsignedDigits), neg, sc); fixed {
			if maxBytes != 0 && uint64(width) > maxBytes {
				return nil, fmt.Errorf("%w: AVG output exceeds aggregate byte cap", ErrMergeAggregate)
			}
			dst := make([]byte, 0, width)
			if neg {
				dst = append(dst, '-')
			}
			dst = append(dst, unsignedDigits...)
			return avgFinishFixedJSON(dst, 0, sc), nil
		}
	}
	dst := make([]byte, 0, len(unsignedDigits)+32)
	if neg {
		dst = append(dst, '-')
	}
	dst = append(dst, unsignedDigits...)
	if scale.Sign() != 0 {
		dst = append(dst, 'e')
		dst = scale.Append(dst, 10)
	}
	if maxBytes != 0 && uint64(len(dst)) > maxBytes {
		return nil, fmt.Errorf("%w: AVG output exceeds aggregate byte cap", ErrMergeAggregate)
	}
	return dst, nil
}

func avgFixedJSONWidth(digits int, negative bool, scale int64) (int64, bool) {
	sign := int64(0)
	if negative {
		sign = 1
	}
	width := int64(digits) + sign
	if scale == math.MinInt64 {
		return 0, false
	}
	switch {
	case scale >= 0:
		if scale > math.MaxInt64-width {
			return 0, false
		}
		width += scale
	case scale > -int64(digits):
		width++ // decimal point inside coefficient
	default:
		zeros := -scale - int64(digits)
		if zeros > math.MaxInt64-width-2 {
			return 0, false
		}
		width += 2 + zeros
	}
	return width, width <= maxFixedAVGJSON
}

func avgFinishFixedJSON(dst []byte, start int, scale int64) []byte {
	digitStart := start
	if dst[digitStart] == '-' {
		digitStart++
	}
	digits := len(dst) - digitStart
	if scale >= 0 {
		for range scale {
			dst = append(dst, '0')
		}
		return dst
	}
	point := int64(digits) + scale
	if point > 0 {
		at := digitStart + int(point)
		dst = append(dst, 0)
		copy(dst[at+1:], dst[at:len(dst)-1])
		dst[at] = '.'
		return dst
	}
	zeros := int(-point)
	extra := zeros + 2
	oldEnd := len(dst)
	for range extra {
		dst = append(dst, 0)
	}
	copy(dst[digitStart+extra:], dst[digitStart:oldEnd])
	dst[digitStart] = '0'
	dst[digitStart+1] = '.'
	for i := 0; i < zeros; i++ {
		dst[digitStart+2+i] = '0'
	}
	return dst
}

// normalizeBigDecimalUnsigned strips trailing base-10 zeros from unsigned
// coeff, adds the stripped zero count to scale, and returns the decimal digits.
func normalizeBigDecimalUnsigned(coeff, scale *big.Int) []byte {
	if coeff.Sign() == 0 {
		scale.SetInt64(0)
		return []byte{'0'}
	}
	digits := coeff.Append(nil, 10)
	end := len(digits)
	for end > 1 && digits[end-1] == '0' {
		end--
	}
	if stripped := len(digits) - end; stripped > 0 {
		scale.Add(scale, big.NewInt(int64(stripped)))
		digits = digits[:end]
	}
	return digits
}

func bigDecimalDigits(v *big.Int) int {
	if v.Sign() == 0 {
		return 1
	}
	return len(v.Append(nil, 10))
}

func parseExactNonNegativeCount(b []byte) (uint64, bool, *big.Int, error) {
	if len(b) == 0 {
		return 0, false, nil, errors.New("AVG count state is empty")
	}
	if v, ok := parseCanonicalJSONUint64(b); ok {
		return v, true, nil, nil
	}
	if v, ok := (vibejson.RawValue{Src: b}).Uint64(); ok {
		return v, true, nil, nil
	}
	if !vibejson.Valid(b) {
		return 0, false, nil, errors.New("AVG count state is not valid JSON")
	}
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false, nil, errors.New("AVG count state is not a non-negative integer")
		}
	}
	var bi big.Int
	if _, ok := bi.SetString(byteview.String(b), 10); !ok || bi.Sign() < 0 {
		return 0, false, nil, errors.New("AVG count state is not a non-negative integer")
	}
	if bi.IsUint64() {
		return bi.Uint64(), true, nil, nil
	}
	return 0, false, &bi, nil
}

func parseCanonicalJSONUint64(b []byte) (uint64, bool) {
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

// parseExactDecimalJSON parses a validated JSON number into
// (-1)^neg * coeff * 10^scale without expanding scientific exponents.
func parseExactDecimalJSON(b []byte) (neg bool, coeff *big.Int, scale *big.Int, zero bool, err error) {
	if !vibejson.Valid(b) || len(b) == 0 {
		return false, nil, nil, false, errors.New("AVG sum state is not a valid JSON number")
	}
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
	}
	if i >= len(b) || (b[i] < '0' || b[i] > '9') {
		return false, nil, nil, false, errors.New("AVG sum state is not numeric")
	}

	intStart := i
	for i < len(b) && b[i] >= '0' && b[i] <= '9' {
		i++
	}
	intPart := b[intStart:i]

	var fracPart []byte
	if i < len(b) && b[i] == '.' {
		i++
		fracStart := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		fracPart = b[fracStart:i]
	}

	scale = big.NewInt(-int64(len(fracPart)))
	if i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		i++
		expNeg := false
		if i < len(b) && (b[i] == '+' || b[i] == '-') {
			expNeg = b[i] == '-'
			i++
		}
		expStart := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		if expStart == i {
			return false, nil, nil, false, errors.New("AVG sum exponent is malformed")
		}
		var exp big.Int
		if _, ok := exp.SetString(byteview.String(b[expStart:i]), 10); !ok {
			return false, nil, nil, false, errors.New("AVG sum exponent is malformed")
		}
		if expNeg {
			exp.Neg(&exp)
		}
		scale.Add(scale, &exp)
	}
	if i != len(b) {
		return false, nil, nil, false, errors.New("AVG sum state has trailing bytes")
	}

	digits := make([]byte, 0, len(intPart)+len(fracPart))
	digits = append(digits, intPart...)
	digits = append(digits, fracPart...)
	// Trim leading zeros.
	start := 0
	for start < len(digits) && digits[start] == '0' {
		start++
	}
	if start == len(digits) {
		return false, big.NewInt(0), big.NewInt(0), true, nil
	}
	digits = digits[start:]
	// Trim trailing zeros and fold them into scale.
	end := len(digits)
	for end > 1 && digits[end-1] == '0' {
		end--
	}
	if stripped := len(digits) - end; stripped > 0 {
		scale.Add(scale, big.NewInt(int64(stripped)))
		digits = digits[:end]
	}
	coeff = new(big.Int)
	if _, ok := coeff.SetString(byteview.String(digits), 10); !ok {
		return false, nil, nil, false, errors.New("AVG sum coefficient is malformed")
	}
	return neg, coeff, scale, false, nil
}

func absUint64FromInt64(v int64) uint64 {
	if v >= 0 {
		return uint64(v)
	}
	return uint64(-(v + 1)) + 1
}

func avgGCDUint64(a, b uint64) uint64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

func avgCheckedAddInt64(a, b int64) (int64, bool) {
	sum := a + b
	if (a^b) >= 0 && (a^sum) < 0 {
		return 0, false
	}
	return sum, true
}

func avgIntDigits64(v int64) int {
	u := absUint64FromInt64(v)
	digits := 1
	for u >= 10 {
		u /= 10
		digits++
	}
	return digits
}

// --- SQL lexical scanning helpers for shard rewriting ---

func stripLeadingExplainWithOffset(text string) (string, int) {
	n := len(text)
	i := 0
	for i < n && isSQLSpace(text[i]) {
		i++
	}
	if n-i >= 7 && strings.EqualFold(text[i:i+7], "EXPLAIN") && (i+7 == n || !isSQLIdentPart(text[i+7])) {
		i += 7
		for i < n && isSQLSpace(text[i]) {
			i++
		}
		if n-i >= 7 && strings.EqualFold(text[i:i+7], "ANALYZE") && (i+7 == n || !isSQLIdentPart(text[i+7])) {
			i += 7
			for i < n && isSQLSpace(text[i]) {
				i++
			}
		}
		return text[i:], i
	}
	return text, 0
}

func isSQLSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

// findLimitOffsetTailBounds finds the top-level span [clauseStart, clauseEnd)
// covering all LIMIT, OFFSET, and FETCH clauses at the tail of a SELECT,
// stopping before any trailing FOR locking clause or semicolon.
func findLimitOffsetTailBounds(s string, firstOperandPos int) (clauseStart, clauseEnd int, ok bool) {
	n := len(s)
	depth := 0
	seenSelect := false
	seenFrom := false
	clauseStart = -1
	clauseEnd = n
	var prevNonSpace byte
	for i := 0; i < n; {
		c := s[i]
		if c == '\'' {
			i = skipSQLSingleQuoted(s, i)
			prevNonSpace = '\''
			continue
		}
		if c == '"' {
			i = skipSQLDoubleQuoted(s, i)
			prevNonSpace = '"'
			continue
		}
		if c == '-' && i+1 < n && s[i+1] == '-' {
			i = skipSQLLineComment(s, i)
			continue
		}
		if c == '/' && i+1 < n && s[i+1] == '*' {
			i = skipSQLBlockComment(s, i)
			continue
		}
		if c == '(' {
			depth++
			prevNonSpace = c
			i++
			continue
		}
		if c == ')' {
			if depth > 0 {
				depth--
			}
			prevNonSpace = c
			i++
			continue
		}
		if depth == 0 && c == ';' {
			clauseEnd = i
			break
		}
		if depth == 0 && isSQLIdentStart(c) {
			start := i
			i++
			for i < n && isSQLIdentPart(s[i]) {
				i++
			}
			afterDot := prevNonSpace == '.'
			prevNonSpace = s[i-1]
			if afterDot {
				continue
			}
			word := s[start:i]
			if !seenSelect {
				if strings.EqualFold(word, "SELECT") {
					seenSelect = true
				}
				continue
			}
			if !seenFrom {
				if strings.EqualFold(word, "FROM") {
					seenFrom = true
				}
				continue
			}
			if clauseStart < 0 {
				if start < firstOperandPos &&
					(strings.EqualFold(word, "LIMIT") || strings.EqualFold(word, "OFFSET") || strings.EqualFold(word, "FETCH")) {
					clauseStart = start
				}
				continue
			}
			if strings.EqualFold(word, "FOR") {
				clauseEnd = start
				break
			}
			continue
		}
		if !isSQLSpace(c) {
			prevNonSpace = c
		}
		i++
	}
	return clauseStart, clauseEnd, seenSelect && seenFrom && clauseStart >= 0 && clauseStart < clauseEnd
}

// splitSelectColumnsCSV splits a SELECT projection list by top-level commas,
// skipping strings, quoted identifiers, comments, and parenthesized expressions.
func splitSelectColumnsCSV(s string) []string {
	var parts []string
	n := len(s)
	depth := 0
	start := 0
	for i := 0; i < n; {
		c := s[i]
		if c == '\'' {
			i = skipSQLSingleQuoted(s, i)
			continue
		}
		if c == '"' {
			i = skipSQLDoubleQuoted(s, i)
			continue
		}
		if c == '-' && i+1 < n && s[i+1] == '-' {
			i = skipSQLLineComment(s, i)
			continue
		}
		if c == '/' && i+1 < n && s[i+1] == '*' {
			i = skipSQLBlockComment(s, i)
			continue
		}
		if c == '(' {
			depth++
			i++
			continue
		}
		if c == ')' {
			if depth > 0 {
				depth--
			}
			i++
			continue
		}
		if depth == 0 && c == ',' {
			parts = append(parts, s[start:i])
			start = i + 1
		}
		i++
	}
	if start <= n {
		parts = append(parts, s[start:])
	}
	return parts
}

func skipSQLTrivia(s string, i int) int {
	n := len(s)
	for i < n {
		if isSQLSpace(s[i]) {
			i++
			continue
		}
		if s[i] == '-' && i+1 < n && s[i+1] == '-' {
			i = skipSQLLineComment(s, i)
			continue
		}
		if s[i] == '/' && i+1 < n && s[i+1] == '*' {
			i = skipSQLBlockComment(s, i)
			continue
		}
		break
	}
	return i
}

func stripLeadingAllKeyword(s string) string {
	i := skipSQLTrivia(s, 0)
	if len(s)-i >= 3 && strings.EqualFold(s[i:i+3], "ALL") && (i+3 == len(s) || !isSQLIdentPart(s[i+3])) {
		next := skipSQLTrivia(s, i+3)
		if next < len(s) {
			return s[next:]
		}
	}
	return s
}

func extractAVGArgExpr(part string, allowLeadingAll bool) (string, bool) {
	s := part
	if allowLeadingAll {
		s = stripLeadingAllKeyword(s)
	}
	i := skipSQLTrivia(s, 0)
	n := len(s)
	if i >= n || !isSQLIdentStart(s[i]) {
		return "", false
	}
	start := i
	for i < n && isSQLIdentPart(s[i]) {
		i++
	}
	if !strings.EqualFold(s[start:i], "AVG") {
		return "", false
	}
	i = skipSQLTrivia(s, i)
	if i >= n || s[i] != '(' {
		return "", false
	}
	lparen := i
	i++
	depth := 1
	for i < n && depth > 0 {
		c := s[i]
		if c == '\'' {
			i = skipSQLSingleQuoted(s, i)
			continue
		}
		if c == '"' {
			i = skipSQLDoubleQuoted(s, i)
			continue
		}
		if c == '-' && i+1 < n && s[i+1] == '-' {
			i = skipSQLLineComment(s, i)
			continue
		}
		if c == '/' && i+1 < n && s[i+1] == '*' {
			i = skipSQLBlockComment(s, i)
			continue
		}
		if c == '(' {
			depth++
			i++
			continue
		}
		if c == ')' {
			depth--
			if depth == 0 {
				arg := strings.TrimSpace(s[lparen+1 : i])
				return arg, arg != ""
			}
			i++
			continue
		}
		i++
	}
	return "", false
}

func skipSQLSingleQuoted(s string, i int) int {
	n := len(s)
	i++
	for i < n {
		if s[i] == '\'' {
			i++
			if i < n && s[i] == '\'' {
				i++
				continue
			}
			return i
		}
		i++
	}
	return n
}

func skipSQLDoubleQuoted(s string, i int) int {
	n := len(s)
	i++
	for i < n {
		if s[i] == '"' {
			i++
			if i < n && s[i] == '"' {
				i++
				continue
			}
			return i
		}
		i++
	}
	return n
}

func skipSQLLineComment(s string, i int) int {
	n := len(s)
	i += 2
	for i < n && s[i] != '\n' {
		i++
	}
	return i
}

func skipSQLBlockComment(s string, i int) int {
	n := len(s)
	i += 2
	for i+1 < n && !(s[i] == '*' && s[i+1] == '/') {
		i++
	}
	if i+1 < n {
		return i + 2
	}
	return n
}

func sliceParamTypes(types []sqldriver.ParamType, n int) []sqldriver.ParamType {
	if len(types) == 0 || n <= 0 || n > len(types) {
		return nil
	}
	return types[:n]
}

// normalizeShardParamTypes preserves a non-empty parameter-type vector only
// when at least one kept parameter carries an explicit SQL type, matching the
// shard wire codec's validation contract.
func normalizeShardParamTypes(types []sqldriver.ParamType) []sqldriver.ParamType {
	for _, t := range types {
		if t != sqldriver.ParamTypeUnspecified {
			return types
		}
	}
	return nil
}
