package gateway

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

var avgSumAliases = [16]string{
	"__vdb_avg_sum_0", "__vdb_avg_sum_1", "__vdb_avg_sum_2", "__vdb_avg_sum_3",
	"__vdb_avg_sum_4", "__vdb_avg_sum_5", "__vdb_avg_sum_6", "__vdb_avg_sum_7",
	"__vdb_avg_sum_8", "__vdb_avg_sum_9", "__vdb_avg_sum_10", "__vdb_avg_sum_11",
	"__vdb_avg_sum_12", "__vdb_avg_sum_13", "__vdb_avg_sum_14", "__vdb_avg_sum_15",
}

var avgCntAliases = [16]string{
	"__vdb_avg_cnt_0", "__vdb_avg_cnt_1", "__vdb_avg_cnt_2", "__vdb_avg_cnt_3",
	"__vdb_avg_cnt_4", "__vdb_avg_cnt_5", "__vdb_avg_cnt_6", "__vdb_avg_cnt_7",
	"__vdb_avg_cnt_8", "__vdb_avg_cnt_9", "__vdb_avg_cnt_10", "__vdb_avg_cnt_11",
	"__vdb_avg_cnt_12", "__vdb_avg_cnt_13", "__vdb_avg_cnt_14", "__vdb_avg_cnt_15",
}

func avgSumAlias(slot int) string {
	if slot < len(avgSumAliases) {
		return avgSumAliases[slot]
	}
	return "__vdb_avg_sum_" + strconv.Itoa(slot)
}

func avgCntAlias(slot int) string {
	if slot < len(avgCntAliases) {
		return avgCntAliases[slot]
	}
	return "__vdb_avg_cnt_" + strconv.Itoa(slot)
}

// preparedLimitOffsetPlan holds the compile-once shard SQL rewrite for a
// multi-shard non-aggregate SELECT carrying OFFSET (with or without LIMIT).
// Single-shard routes continue to dispatch the caller's original SQL verbatim.
type preparedLimitOffsetPlan struct {
	shardSQL      string
	keptParams    int
	useLimitParam bool
	hasLimit      bool
}

type limitOffsetScratch struct {
	limitOp sqlast.Operand
	numBuf  [24]byte
}

// appendLimitOffsetSQLInto prints the shard-local LIMIT/OFFSET rewrite of stmt
// into dst[:0] using sql.AppendSelect, avoiding allocations when dst and scratch
// are reused. It temporarily updates and restores stmt's Limit/Offset/Params
// fields, so callers must not read stmt concurrently.
func appendLimitOffsetSQLInto(
	dst []byte,
	scratch *limitOffsetScratch,
	stmt *sqlast.SelectStmt,
) ([]byte, int, bool, bool, bool) {
	if stmt == nil || stmt.Offset == nil || stmt.Set != nil || stmt.With != nil ||
		len(stmt.From) == 0 || len(stmt.GroupBy) != 0 || len(stmt.GroupByScalarExprs()) != 0 ||
		stmt.Distinct || len(stmt.DistinctOnExprs()) != 0 || stmt.Having != nil || len(stmt.Windows) != 0 {
		return dst, 0, false, false, false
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
		return dst, 0, false, false, false
	}
	if stmt.Limit != nil && stmt.Limit.Kind == sqlast.OperandParam && stmt.Limit.Ordinal < keptParams {
		return dst, 0, false, false, false
	}
	if stmt.Offset.Kind == sqlast.OperandParam && stmt.Offset.Ordinal < keptParams {
		return dst, 0, false, false, false
	}

	savedLimit, savedOffset, savedParams := stmt.Limit, stmt.Offset, stmt.Params
	stmt.Offset = nil
	hasLimit := savedLimit != nil
	useLimitParam := false

	if hasLimit {
		if savedLimit.Kind == sqlast.OperandNumber && savedOffset.Kind == sqlast.OperandNumber {
			limVal, okL := parseLimitUint31(byteview.Bytes(savedLimit.Text))
			offVal, okO := parseLimitUint31(byteview.Bytes(savedOffset.Text))
			if !okL || !okO {
				stmt.Limit, stmt.Offset, stmt.Params = savedLimit, savedOffset, savedParams
				return dst, 0, false, false, false
			}
			var shardLimit int64
			if limVal > 0 {
				if int64(limVal) > math.MaxInt64-int64(offVal) {
					stmt.Limit, stmt.Offset, stmt.Params = savedLimit, savedOffset, savedParams
					return dst, 0, false, false, false
				}
				shardLimit = int64(limVal) + int64(offVal)
				if shardLimit > int64(math.MaxInt) {
					stmt.Limit, stmt.Offset, stmt.Params = savedLimit, savedOffset, savedParams
					return dst, 0, false, false, false
				}
			}
			scratch.limitOp = sqlast.Operand{
				Kind: sqlast.OperandNumber,
				Text: byteview.String(strconv.AppendInt(scratch.numBuf[:0], shardLimit, 10)),
			}
			stmt.Limit = &scratch.limitOp
			stmt.Params = keptParams
		} else {
			scratch.limitOp = sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: keptParams}
			stmt.Limit = &scratch.limitOp
			stmt.Params = keptParams + 1
			useLimitParam = true
		}
	} else {
		stmt.Params = keptParams
	}

	out, err := sqlast.AppendSelect(dst[:0], stmt)
	stmt.Limit, stmt.Offset, stmt.Params = savedLimit, savedOffset, savedParams
	if err != nil {
		return dst, 0, false, false, false
	}
	return out, keptParams, useLimitParam, hasLimit, true
}

// planDistributedLimitOffset rewrites a non-aggregate, non-grouped SELECT with
// OFFSET so multi-shard fanout fetches at most (LIMIT + OFFSET) rows per shard
// with no shard-local OFFSET, allowing mergeRowsWindow on the gateway to slice
// [OFFSET : OFFSET+LIMIT] with exact global semantics.
func planDistributedLimitOffset(stmt *sqlast.SelectStmt, _ string) (*preparedLimitOffsetPlan, bool) {
	if stmt == nil || stmt.FetchWithTies() {
		return nil, false
	}
	var stack [512]byte
	var scratch limitOffsetScratch
	out, keptParams, useLimitParam, hasLimit, ok := appendLimitOffsetSQLInto(stack[:0], &scratch, stmt)
	if !ok {
		return nil, false
	}
	return &preparedLimitOffsetPlan{
		shardSQL:      string(out),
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
		pt[p.keptParams] = sqldriver.ParamTypeInt8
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

// appendAVGSQLInto prints the lowered shard-local SUM/COUNT rewrite of stmt
// into dst[:0], reusing colScratch for the projection list so warm calls do not
// allocate.
func appendAVGSQLInto(
	dst []byte,
	colScratch []sqlast.ResultColumn,
	stmt *sqlast.SelectStmt,
) ([]byte, []sqlast.ResultColumn, int, int, bool) {
	if stmt == nil || len(stmt.Columns) == 0 {
		return dst, colScratch, 0, 0, false
	}
	avgCount := 0
	for i := range stmt.Columns {
		col := &stmt.Columns[i]
		if col.Agg != sqlast.AggAvg {
			continue
		}
		if col.AggDistinct || col.AggFilter != nil || col.Path == nil || col.Scalar != nil || col.Window != nil {
			return dst, colScratch, 0, 0, false
		}
		avgCount++
	}
	if avgCount == 0 {
		return dst, colScratch, 0, 0, false
	}

	tailParams := 0
	if stmt.Limit != nil && stmt.Limit.Kind == sqlast.OperandParam {
		tailParams++
	}
	if stmt.Offset != nil && stmt.Offset.Kind == sqlast.OperandParam {
		tailParams++
	}
	keptParams := stmt.Params - tailParams
	if keptParams < 0 {
		return dst, colScratch, 0, 0, false
	}
	if stmt.Limit != nil && stmt.Limit.Kind == sqlast.OperandParam && stmt.Limit.Ordinal < keptParams {
		return dst, colScratch, 0, 0, false
	}
	if stmt.Offset != nil && stmt.Offset.Kind == sqlast.OperandParam && stmt.Offset.Ordinal < keptParams {
		return dst, colScratch, 0, 0, false
	}

	outWidth := len(stmt.Columns)
	totalCols := outWidth + avgCount
	if cap(colScratch) < totalCols {
		colScratch = make([]sqlast.ResultColumn, totalCols)
	} else {
		colScratch = colScratch[:totalCols]
	}

	slotIdx := 0
	for i := range stmt.Columns {
		col := &stmt.Columns[i]
		if col.Agg != sqlast.AggAvg {
			colScratch[i] = *col
			continue
		}
		colScratch[i] = sqlast.ResultColumn{
			Agg:   sqlast.AggSum,
			Path:  col.Path,
			Alias: avgSumAlias(slotIdx),
		}
		colScratch[outWidth+slotIdx] = sqlast.ResultColumn{
			Agg:   sqlast.AggCount,
			Path:  col.Path,
			Alias: avgCntAlias(slotIdx),
		}
		slotIdx++
	}

	savedCols, savedOrder, savedLimit, savedOffset, savedParams := stmt.Columns, stmt.OrderBy, stmt.Limit, stmt.Offset, stmt.Params
	stmt.Columns = colScratch
	stmt.OrderBy = nil
	stmt.Limit = nil
	stmt.Offset = nil
	stmt.Params = keptParams

	out, err := sqlast.AppendSelect(dst[:0], stmt)
	stmt.Columns, stmt.OrderBy, stmt.Limit, stmt.Offset, stmt.Params = savedCols, savedOrder, savedLimit, savedOffset, savedParams
	if err != nil {
		return dst, colScratch, 0, 0, false
	}
	return out, colScratch, keptParams, avgCount, true
}

// planDistributedAVG rewrites a SELECT containing one or more direct AVG(path)
// columns into a shard-local SQL fragment where each AVG(arg) at column i is
// replaced in-place with SUM(arg) and a companion COUNT(arg) is appended after
// the original SELECT list. Preserving positions 0..M-1 keeps positional GROUP BY
// ordinals and group-key indices unchanged.
func planDistributedAVG(
	stmt *sqlast.SelectStmt,
	_ string,
	outputKinds []sqlast.AggKind,
	outputHeaders []string,
) (*preparedAVGPlan, []sqlast.AggKind, []string, bool) {
	if stmt == nil || len(stmt.Columns) == 0 || len(outputKinds) != len(stmt.Columns) ||
		len(outputHeaders) != len(stmt.Columns) {
		return nil, nil, nil, false
	}

	var stackSQL [512]byte
	var stackCols [16]sqlast.ResultColumn
	out, _, keptParams, avgCount, ok := appendAVGSQLInto(stackSQL[:0], stackCols[:0], stmt)
	if !ok {
		return nil, nil, nil, false
	}

	outWidth := len(stmt.Columns)
	slots := make([]avgSlot, 0, avgCount)
	shardKinds := make([]sqlast.AggKind, outWidth+avgCount)
	shardHeaders := make([]string, outWidth+avgCount)

	for i := range stmt.Columns {
		col := &stmt.Columns[i]
		if col.Agg != sqlast.AggAvg {
			shardKinds[i] = outputKinds[i]
			shardHeaders[i] = outputHeaders[i]
			continue
		}
		slotIdx := len(slots)
		sumAlias := avgSumAlias(slotIdx)
		cntAlias := avgCntAlias(slotIdx)
		shardKinds[i] = sqlast.AggSum
		shardHeaders[i] = sumAlias
		shardKinds[outWidth+slotIdx] = sqlast.AggCount
		shardHeaders[outWidth+slotIdx] = cntAlias
		slots = append(slots, avgSlot{
			outputCol: i,
			sumCol:    i,
			countCol:  outWidth + slotIdx,
			float8:    col.Path.Type.IsFloat(),
		})
	}

	avgPlan := &preparedAVGPlan{
		shardSQL:        string(out),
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
	arena := make([]byte, 0, rows.Len()*24)
	var scratch avgNumScratch
	for _, slot := range avg.slots {
		compute := computeExactAVGCellInto
		if slot.float8 {
			compute = computeFloat8AVGCellInto
		}
		sums, counts := rows.Column(slot.sumCol), rows.Column(slot.countCol)
		cells := make([]query.Cell, rows.Len())
		for r := range cells {
			var cell query.Cell
			var err error
			arena, cell, err = compute(arena, &scratch, &sums[r], &counts[r], maxBytes)
			if err != nil {
				return nil, colwire.Rows{}, err
			}
			if maxBytes != 0 {
				size := uint64(query.CellPayloadSize(&cell))
				if ^uint64(0)-avgBytes < size || avgBytes+size > maxBytes {
					return nil, colwire.Rows{}, fmt.Errorf("%w: AVG output exceeds aggregate byte cap", ErrMergeAggregate)
				}
				avgBytes += size
			}
			cells[r] = cell
		}
		out.SetColumn(slot.outputCol, cells)
	}
	return outCols, out.Head(avg.outputWidth), nil
}

type avgNumScratch struct {
	countText [32]byte
	sumText   [32]byte
}

// computeExactAVGCell computes AVG = SUM / COUNT exactly as one node's
// query.Workspace prints it: PostgreSQL's numeric_div with select_div_scale.
func computeExactAVGCell(
	sumCell, countCell *query.Cell,
	maxBytes uint64,
) (query.Cell, error) {
	var scratch avgNumScratch
	_, cell, err := computeExactAVGCellInto(nil, &scratch, sumCell, countCell, maxBytes)
	return cell, err
}

func computeExactAVGCellInto(
	arena []byte,
	scratch *avgNumScratch,
	sumCell, countCell *query.Cell,
	maxBytes uint64,
) ([]byte, query.Cell, error) {
	if countCell.IsNull() {
		return arena, query.Cell{}, fmt.Errorf("%w: AVG count state is null", ErrMergeAggregate)
	}
	cntBytes := spelledNumber(countCell, scratch.countText[:0])
	if maxBytes != 0 && uint64(len(cntBytes)) > maxBytes {
		return arena, query.Cell{}, fmt.Errorf("%w: AVG count state exceeds byte cap", ErrMergeAggregate)
	}
	cntSmall, cntIsSmall, _, err := parseExactNonNegativeCount(cntBytes)
	if err != nil {
		return arena, query.Cell{}, errors.Join(ErrMergeAggregate, err)
	}
	if cntIsSmall && cntSmall == 0 {
		return arena, query.NullCell(), nil
	}
	if sumCell.IsNull() {
		return arena, query.NullCell(), nil
	}
	sumBytes := spelledNumber(sumCell, scratch.sumText[:0])
	if len(sumBytes) == 0 {
		return arena, query.NullCell(), nil
	}
	if maxBytes != 0 && uint64(len(sumBytes)) > maxBytes {
		return arena, query.Cell{}, fmt.Errorf("%w: AVG sum state exceeds byte cap", ErrMergeAggregate)
	}

	// One node prints AVG as numeric_div of the exact sum, at the display
	// scale its spelling carries, by the count. The merged per-shard SUM
	// keeps that scale, so the cluster prints the same bytes.
	budget := int64(math.MaxInt64)
	if maxBytes != 0 && maxBytes < math.MaxInt64/64 {
		budget = int64(maxBytes) * 64
	}
	start := len(arena)
	arena, err = query.AppendNumericAverage(arena, sumBytes, cntBytes, budget)
	if err != nil {
		return arena, query.Cell{}, errors.Join(ErrMergeAggregate, err)
	}
	out := arena[start:]
	if maxBytes != 0 && uint64(len(out)) > maxBytes {
		return arena, query.Cell{}, fmt.Errorf("%w: AVG output exceeds byte cap", ErrMergeAggregate)
	}
	cell, err := query.ParseJSONCell(out)
	return arena, cell, err
}

// computeFloat8AVGCellInto is AVG over float8 as one node's float8_avg answers:
// the double SUM divided by the count, spelled as a float8 cell in arena.
func computeFloat8AVGCellInto(arena []byte, scratch *avgNumScratch, sumCell, countCell *query.Cell, maxBytes uint64) ([]byte, query.Cell, error) {
	if countCell.IsNull() {
		return arena, query.Cell{}, fmt.Errorf("%w: AVG count state is null", ErrMergeAggregate)
	}
	cntBytes := spelledNumber(countCell, scratch.countText[:0])
	if maxBytes != 0 && uint64(len(cntBytes)) > maxBytes {
		return arena, query.Cell{}, fmt.Errorf("%w: AVG count state exceeds byte cap", ErrMergeAggregate)
	}
	count, small, wide, err := parseExactNonNegativeCount(cntBytes)
	if err != nil {
		return arena, query.Cell{}, errors.Join(ErrMergeAggregate, err)
	}
	if (small && count == 0) || sumCell.IsNull() {
		return arena, query.NullCell(), nil
	}
	sum, err := strconv.ParseFloat(byteview.String(spelledNumber(sumCell, scratch.sumText[:0])), 64)
	if err != nil && !math.IsInf(sum, 0) {
		return arena, query.Cell{}, fmt.Errorf("%w: float8 AVG sum state is not a number", ErrMergeAggregate)
	}
	n := float64(count)
	if !small {
		n, _ = new(big.Float).SetInt(wide).Float64()
	}
	avg := sum / n
	start := len(arena)
	arena = strconv.AppendFloat(arena, avg, 'g', -1, 64)
	if !math.IsNaN(avg) && !math.IsInf(avg, 0) {
		return arena, query.FloatSpellingCell(avg, arena[start:]), nil
	}
	cell, err := query.ParseJSONCell(arena[start:])
	return arena, cell, err
}

// spelledNumber returns the trimmed JSON text of cell, in scratch when the
// cell has none.
func spelledNumber(cell *query.Cell, scratch []byte) []byte {
	if raw := cell.Payload(); raw != nil {
		return bytes.TrimSpace(raw)
	}
	return cell.AppendJSON(scratch)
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
