package gateway

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
// exactAverageDigits matches query/aggregate.go's IEEE 754 decimal128
// significant-digit precision for AVG(x).
// maxFixedAVGJSON matches query/aggregate.go's maxFixedAggregateJSON threshold
// before switching from fixed-point to scientific JSON notation.
)

var ()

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
		stmt.Distinct || len(stmt.DistinctOnExprs()) != 0 || stmt.Having != nil || len(stmt.Windows) != 0 {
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
	// float8 marks AVG over float8: float8_avg divides the double sum by
	// the count, and the answer is float8.
	float8 bool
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
			float8:    col.Path.Type.IsFloat(),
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
	rows colwire.Rows,
	avg *preparedAVGPlan,
	maxBytes uint64,
) ([]shardservice.Column, colwire.Rows, error) {
	if avg == nil {
		return columns, rows, nil
	}
	wantWidth := avg.outputWidth + len(avg.slots)
	if len(columns) != wantWidth || rows.Len() != 0 && rows.Columns() != wantWidth {
		return nil, colwire.Rows{}, ErrMergeSchema
	}

	outCols := make([]shardservice.Column, avg.outputWidth)
	copy(outCols, columns[:avg.outputWidth])
	for _, slot := range avg.slots {
		outCols[slot.outputCol].Name = avg.outputHeaders[slot.outputCol]
	}
	if rows.Len() == 0 {
		return outCols, colwire.Rows{}, nil
	}

	var avgBytes uint64
	out := rows.Slice(0, rows.Len())
	var text []byte
	for _, slot := range avg.slots {
		compute := computeExactAVGCell
		if slot.float8 {
			compute = computeFloat8AVGCell
		}
		sums, counts := rows.Column(slot.sumCol), rows.Column(slot.countCol)
		cells := make([]query.Cell, rows.Len())
		for r := range cells {
			var sum, count shardservice.Cell
			sum, text = shardservice.JSONCell(text[:0], &sums[r])
			count, text = shardservice.JSONCell(text, &counts[r])
			cell, err := compute(sum, count, maxBytes)
			if err != nil {
				return nil, colwire.Rows{}, err
			}
			if maxBytes != 0 {
				cellLen := uint64(len(cell.Bytes))
				if ^uint64(0)-avgBytes < cellLen || avgBytes+cellLen > maxBytes {
					return nil, colwire.Rows{}, fmt.Errorf("%w: AVG output exceeds aggregate byte cap", ErrMergeAggregate)
				}
				avgBytes += cellLen
			}
			if cell.Null {
				cells[r] = query.NullCell()
			} else if cells[r], err = query.ParseJSONCell(cell.Bytes); err != nil {
				return nil, colwire.Rows{}, errors.Join(ErrMergeAggregate, err)
			}
		}
		out.SetColumn(slot.outputCol, cells)
	}
	return outCols, out.Head(avg.outputWidth), nil
}

// computeExactAVGCell computes AVG = SUM / COUNT exactly as one node's
// query.Workspace prints it: PostgreSQL's numeric_div with select_div_scale.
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
	cntSmall, cntIsSmall, _, err := parseExactNonNegativeCount(cntBytes)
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

	// One node prints AVG as numeric_div of the exact sum, at the display
	// scale its spelling carries, by the count. The merged per-shard SUM
	// keeps that scale, so the cluster prints the same bytes.
	budget := int64(math.MaxInt64)
	if maxBytes != 0 && maxBytes < math.MaxInt64/64 {
		budget = int64(maxBytes) * 64
	}
	out, err := query.AppendNumericAverage(nil, sumBytes, cntBytes, budget)
	if err != nil {
		return shardservice.Cell{}, errors.Join(ErrMergeAggregate, err)
	}
	if maxBytes != 0 && uint64(len(out)) > maxBytes {
		return shardservice.Cell{}, fmt.Errorf("%w: AVG output exceeds byte cap", ErrMergeAggregate)
	}
	return shardservice.Cell{Bytes: out}, nil
}

// computeFloat8AVGCell is AVG over float8 as one node's float8_avg answers:
// the double SUM divided by the count, spelled as a float8 cell.
func computeFloat8AVGCell(sumCell, countCell shardservice.Cell, maxBytes uint64) (shardservice.Cell, error) {
	if countCell.Null {
		return shardservice.Cell{}, fmt.Errorf("%w: AVG count state is null", ErrMergeAggregate)
	}
	cntBytes := bytes.TrimSpace(countCell.Bytes)
	if maxBytes != 0 && uint64(len(cntBytes)) > maxBytes {
		return shardservice.Cell{}, fmt.Errorf("%w: AVG count state exceeds byte cap", ErrMergeAggregate)
	}
	count, small, wide, err := parseExactNonNegativeCount(cntBytes)
	if err != nil {
		return shardservice.Cell{}, errors.Join(ErrMergeAggregate, err)
	}
	if (small && count == 0) || sumCell.Null {
		return shardservice.Cell{Null: true}, nil
	}
	sum, err := strconv.ParseFloat(string(bytes.TrimSpace(sumCell.Bytes)), 64)
	if err != nil && !math.IsInf(sum, 0) {
		return shardservice.Cell{}, fmt.Errorf("%w: float8 AVG sum state is not a number", ErrMergeAggregate)
	}
	n := float64(count)
	if !small {
		n, _ = new(big.Float).SetInt(wide).Float64()
	}
	return shardservice.Cell{Bytes: strconv.AppendFloat(nil, sum/n, 'g', -1, 64)}, nil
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
