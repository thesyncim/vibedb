// Package pipe includes CoExec64Q, a single-pass bit-parallel multi-query
// execution engine that co-executes up to 64 distinct analytical queries over
// one shared scan using L1-resident transposed predicate bitmasks and 4,096-row
// block zone maps.
//
// Zero background goroutines, zero unsafe, and zero CGO are used. Warm calls
// reusing CoExec64QScratch perform 0 B/op and 0 allocs/op.
package pipe

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
)

const (
	// CoExecMaxQueries is the maximum number of concurrent queries per batch.
	CoExecMaxQueries = 64
	// CoExecBlockRows is the fixed row count per zone-map pruning block.
	CoExecBlockRows = 4096
	// CoExecMaxPredCols caps predicate columns per compiled batch.
	CoExecMaxPredCols = 8
	// CoExecMaxCodeCard caps code-column dictionary cardinality indexed in L1.
	CoExecMaxCodeCard = 4096
)

// CoExecPredOp selects one scalar comparison predicate.
type CoExecPredOp uint8

const (
	CoExecPredTrue CoExecPredOp = iota
	CoExecPredEq
	CoExecPredNe
	CoExecPredLt
	CoExecPredLe
	CoExecPredGt
	CoExecPredGe
	CoExecPredBetween
	CoExecPredInMask // bit (code & 63) for code columns with code < 64
)

// CoExecColKind distinguishes bounded code columns from arbitrary int64 columns.
type CoExecColKind uint8

const (
	CoExecColCode CoExecColKind = iota
	CoExecColInt
)

// CoExecSinkKind selects the per-query aggregation sink.
type CoExecSinkKind uint8

const (
	CoExecSinkScalarAgg CoExecSinkKind = iota
	CoExecSinkGroupSum
)

// CoExecPred defines one column predicate inside a CoExecQuery.
type CoExecPred struct {
	Kind CoExecColKind
	Col  int
	Op   CoExecPredOp
	Lo   int64
	Hi   int64
	Mask uint64 // used by CoExecPredInMask on CoExecColCode
}

// CoExecQuery defines one query in a co-execution batch (up to 64 queries).
// All predicates in Preds are combined with logical AND.
type CoExecQuery struct {
	Preds []CoExecPred
	Sink  CoExecSinkKind
	// ValCol indexes CoExecBatch.IntCols (value aggregated by both sinks).
	ValCol int
	// GroupCol indexes CoExecBatch.CodeCols (used when Sink == CoExecSinkGroupSum).
	GroupCol int
}

// CoExecCodeCol describes one dictionary/bounded-code column in [0, Card).
// Valid is an optional LSB-first bitmap (bit 1 = non-NULL, bit 0 = NULL).
type CoExecCodeCol struct {
	Card  int
	Codes []uint16
	Valid []uint64
}

// CoExecIntCol describes one int64 column and optional 4,096-row block zone maps.
// Valid is an optional LSB-first bitmap (bit 1 = non-NULL, bit 0 = NULL).
// ZoneMin/ZoneMax/ZoneAllNull/ZoneHasNull are optional; if nil or short, zone
// map pruning is skipped cleanly for that column.
type CoExecIntCol struct {
	Vals        []int64
	Valid       []uint64
	ZoneMin     []int64
	ZoneMax     []int64
	ZoneAllNull []bool
	ZoneHasNull []bool
}

// CoExecBatch holds immutable columnar inputs for one CoExec64Q execution.
type CoExecBatch struct {
	Rows     int
	CodeCols []CoExecCodeCol
	IntCols  []CoExecIntCol
}

// CoExecScalarResult holds exact scalar aggregates for one query.
type CoExecScalarResult struct {
	CountAll uint64
	CountVal uint64
	Sum      int64
	Min      int64
	Max      int64
	HasVal   bool
}

// CoExecStats records pruning and memory-traffic telemetry for one execution.
type CoExecStats struct {
	BlocksTotal   int
	BlocksScanned int
	BlocksSkipped int
	BytesRead     int64
}

// CoExec64QScratch holds caller-owned, pointer-free output buffers reused across
// executions for 0 B/op, 0 allocs/op warm. Single-consumer per goroutine.
type CoExec64QScratch struct {
	Scalars     [CoExecMaxQueries]CoExecScalarResult
	GroupCounts []uint64
	GroupSums   []int64
	GroupStride int
}

// CoExec64Q is an immutable compiled plan for up to 64 concurrent queries.
// Safe for concurrent read-only Execute calls when each goroutine supplies its
// own CoExec64QScratch.
type CoExec64Q struct {
	numQueries    int
	allQMask      uint64
	scalarQMask   uint64
	groupQMask    uint64
	numCodeCols   int
	numIntCols    int
	codeCard      [CoExecMaxPredCols]int
	codeTables    [CoExecMaxPredCols][]uint64 // transposed code -> 64-bit query mask
	codeNullMask  [CoExecMaxPredCols]uint64   // queries accepting NULL on this code col
	codeUsedMask  uint64
	intUsedMask   uint64
	intPredMask   uint64
	intPredQMask  [CoExecMaxPredCols]uint64 // queries with a non-True pred on int col
	intPreds      [CoExecMaxPredCols][CoExecMaxQueries]CoExecPred
	intNullAccept [CoExecMaxPredCols]uint64
	intZonesUsed  bool
	queries       [CoExecMaxQueries]CoExecQuery
	maxGroupCard  int
}

var (
	// ErrCoExecInvalid reports invalid query count, predicates, or batch bounds.
	ErrCoExecInvalid = errors.New("pipe: invalid coexec64q plan or batch")
)

// CompileCoExec64Q compiles up to 64 queries into L1-resident transposed
// predicate bitmask tables. codeCards gives the upper bound Card for each code
// column that will be supplied in CoExecBatch.CodeCols.
func CompileCoExec64Q(queries []CoExecQuery, codeCards []int, numIntCols int) (*CoExec64Q, error) {
	if len(queries) == 0 || len(queries) > CoExecMaxQueries {
		return nil, fmt.Errorf("%w: query count %d must be in [1, %d]", ErrCoExecInvalid, len(queries), CoExecMaxQueries)
	}
	if len(codeCards) > CoExecMaxPredCols || numIntCols < 0 || numIntCols > CoExecMaxPredCols {
		return nil, fmt.Errorf("%w: column count exceeds %d", ErrCoExecInvalid, CoExecMaxPredCols)
	}
	plan := &CoExec64Q{
		numQueries:  len(queries),
		numCodeCols: len(codeCards),
		numIntCols:  numIntCols,
	}
	if len(queries) == CoExecMaxQueries {
		plan.allQMask = ^uint64(0)
	} else {
		plan.allQMask = (uint64(1) << uint(len(queries))) - 1
	}
	for c, card := range codeCards {
		if card <= 0 || card > CoExecMaxCodeCard {
			return nil, fmt.Errorf("%w: code col %d card %d must be in [1, %d]", ErrCoExecInvalid, c, card, CoExecMaxCodeCard)
		}
		plan.codeCard[c] = card
		tbl := make([]uint64, card)
		for i := range tbl {
			tbl[i] = plan.allQMask
		}
		plan.codeTables[c] = tbl
		plan.codeNullMask[c] = plan.allQMask
	}
	for c := range numIntCols {
		plan.intNullAccept[c] = plan.allQMask
	}
	for qi, q := range queries {
		bit := uint64(1) << uint(qi)
		if q.Sink > CoExecSinkGroupSum {
			return nil, fmt.Errorf("%w: query %d unknown sink %d", ErrCoExecInvalid, qi, q.Sink)
		}
		if q.ValCol < 0 || q.ValCol >= numIntCols {
			return nil, fmt.Errorf("%w: query %d ValCol %d out of range", ErrCoExecInvalid, qi, q.ValCol)
		}
		plan.intUsedMask |= uint64(1) << uint(q.ValCol)
		if q.Sink == CoExecSinkScalarAgg {
			plan.scalarQMask |= bit
		} else {
			if q.GroupCol < 0 || q.GroupCol >= len(codeCards) {
				return nil, fmt.Errorf("%w: query %d GroupCol %d out of range", ErrCoExecInvalid, qi, q.GroupCol)
			}
			plan.groupQMask |= bit
			plan.codeUsedMask |= uint64(1) << uint(q.GroupCol)
			if codeCards[q.GroupCol] > plan.maxGroupCard {
				plan.maxGroupCard = codeCards[q.GroupCol]
			}
		}
		plan.queries[qi] = q
		plan.queries[qi].Preds = nil
		for _, pr := range q.Preds {
			if pr.Op > CoExecPredInMask {
				return nil, fmt.Errorf("%w: query %d unknown op %d", ErrCoExecInvalid, qi, pr.Op)
			}
			if pr.Op == CoExecPredTrue {
				continue
			}
			switch pr.Kind {
			case CoExecColCode:
				if pr.Col < 0 || pr.Col >= len(codeCards) {
					return nil, fmt.Errorf("%w: query %d code col %d out of range", ErrCoExecInvalid, qi, pr.Col)
				}
				plan.codeUsedMask |= uint64(1) << uint(pr.Col)
				plan.codeNullMask[pr.Col] &^= bit
				tbl := plan.codeTables[pr.Col]
				for code := range len(tbl) {
					if !evalCoExecPred(pr, int64(code)) {
						tbl[code] &^= bit
					}
				}
			case CoExecColInt:
				if pr.Col < 0 || pr.Col >= numIntCols {
					return nil, fmt.Errorf("%w: query %d int col %d out of range", ErrCoExecInvalid, qi, pr.Col)
				}
				if pr.Op == CoExecPredInMask {
					return nil, fmt.Errorf("%w: query %d InMask requires CoExecColCode", ErrCoExecInvalid, qi)
				}
				if plan.intPredQMask[pr.Col]&bit != 0 {
					return nil, fmt.Errorf("%w: query %d duplicate predicate on int col %d", ErrCoExecInvalid, qi, pr.Col)
				}
				plan.intUsedMask |= uint64(1) << uint(pr.Col)
				plan.intPredMask |= uint64(1) << uint(pr.Col)
				plan.intPredQMask[pr.Col] |= bit
				plan.intPreds[pr.Col][qi] = pr
				plan.intNullAccept[pr.Col] &^= bit
				plan.intZonesUsed = true
			default:
				return nil, fmt.Errorf("%w: query %d unknown col kind %d", ErrCoExecInvalid, qi, pr.Kind)
			}
		}
	}
	return plan, nil
}

// NumQueries returns the number of compiled queries in this batch.
func (p *CoExec64Q) NumQueries() int { return p.numQueries }

// BuildIntZoneMaps computes exact 4,096-row block zone maps for col in place.
func BuildIntZoneMaps(col *CoExecIntCol) {
	n := len(col.Vals)
	blocks := (n + CoExecBlockRows - 1) / CoExecBlockRows
	zMin := make([]int64, blocks)
	zMax := make([]int64, blocks)
	zAllNull := make([]bool, blocks)
	zHasNull := make([]bool, blocks)
	for b := range blocks {
		lo := b * CoExecBlockRows
		hi := min(lo+CoExecBlockRows, n)
		mn, mx := int64(math.MaxInt64), int64(math.MinInt64)
		nonNull, hasNull := 0, false
		for i := lo; i < hi; i++ {
			if col.Valid != nil && (col.Valid[i>>6]&(uint64(1)<<uint(i&63))) == 0 {
				hasNull = true
				continue
			}
			v := col.Vals[i]
			if v < mn {
				mn = v
			}
			if v > mx {
				mx = v
			}
			nonNull++
		}
		zAllNull[b] = nonNull == 0
		zHasNull[b] = hasNull
		if nonNull > 0 {
			zMin[b], zMax[b] = mn, mx
		}
	}
	col.ZoneMin, col.ZoneMax, col.ZoneAllNull, col.ZoneHasNull = zMin, zMax, zAllNull, zHasNull
}

// Execute evaluates all compiled queries over batch in a single shared pass,
// writing exact results into sc and returning block-pruning and traffic stats.
func (p *CoExec64Q) Execute(batch *CoExecBatch, sc *CoExec64QScratch) (CoExecStats, error) {
	if p == nil || batch == nil || sc == nil {
		return CoExecStats{}, ErrCoExecInvalid
	}
	if err := p.validateBatch(batch); err != nil {
		return CoExecStats{}, err
	}
	if p.groupQMask != 0 {
		stride := p.maxGroupCard + 1 // extra slot for NULL group keys
		need := p.numQueries * stride
		if cap(sc.GroupCounts) < need {
			sc.GroupCounts = make([]uint64, need)
			sc.GroupSums = make([]int64, need)
		} else {
			sc.GroupCounts = sc.GroupCounts[:need]
			sc.GroupSums = sc.GroupSums[:need]
			clear(sc.GroupCounts)
			clear(sc.GroupSums)
		}
		sc.GroupStride = stride
	}
	var stats CoExecStats
	n := batch.Rows
	if n == 0 {
		for q := range p.numQueries {
			sc.Scalars[q] = CoExecScalarResult{}
		}
		return stats, nil
	}
	for q := range p.numQueries {
		sc.Scalars[q] = CoExecScalarResult{Min: math.MaxInt64, Max: math.MinInt64}
	}
	// Collect active predicate column indices onto stack arrays for tight loops.
	var predCodeCols [CoExecMaxPredCols]int
	var nPredCode int
	for c := range p.numCodeCols {
		if p.codeUsedMask&(uint64(1)<<uint(c)) != 0 {
			// Skip code cols used only as GROUP BY target if no query filters on them.
			filtered := p.codeNullMask[c] != p.allQMask
			if filtered {
				predCodeCols[nPredCode] = c
				nPredCode++
			}
		}
	}
	var predIntCols [CoExecMaxPredCols]int
	var nPredInt int
	for c := range p.numIntCols {
		if p.intPredMask&(uint64(1)<<uint(c)) != 0 {
			predIntCols[nPredInt] = c
			nPredInt++
		}
	}

	blocks := (n + CoExecBlockRows - 1) / CoExecBlockRows
	stats.BlocksTotal = blocks

	for b := range blocks {
		lo := b * CoExecBlockRows
		hi := min(lo+CoExecBlockRows, n)
		activeQ := p.allQMask
		var guaranteedInt [CoExecMaxPredCols]uint64
		if p.intZonesUsed {
			for pi := range nPredInt {
				c := predIntCols[pi]
				col := &batch.IntCols[c]
				if b >= len(col.ZoneMin) || b >= len(col.ZoneMax) {
					continue
				}
				allNull := col.ZoneAllNull != nil && b < len(col.ZoneAllNull) && col.ZoneAllNull[b]
				hasNull := col.ZoneHasNull != nil && b < len(col.ZoneHasNull) && col.ZoneHasNull[b]
				zMin, zMax := col.ZoneMin[b], col.ZoneMax[b]
				rem := activeQ & p.intPredQMask[c]
				for rem != 0 {
					q := bits.TrailingZeros64(rem)
					rem &= rem - 1
					bit := uint64(1) << uint(q)
					if allNull {
						activeQ &^= bit
						continue
					}
					pr := p.intPreds[c][q]
					always, never := zonePredState(pr, zMin, zMax, hasNull)
					if never {
						activeQ &^= bit
					} else if always {
						guaranteedInt[pi] |= bit
					}
				}
				if activeQ == 0 {
					break
				}
			}
		}
		if activeQ == 0 {
			stats.BlocksSkipped++
			continue
		}
		stats.BlocksScanned++
		rowCount := int64(hi - lo)
		for c := range p.numCodeCols {
			if p.codeUsedMask&(uint64(1)<<uint(c)) != 0 {
				stats.BytesRead += rowCount * 2
			}
		}
		for c := range p.numIntCols {
			if p.intUsedMask&(uint64(1)<<uint(c)) != 0 {
				stats.BytesRead += rowCount * 8
			}
		}

		// Precompute which int cols have undecided queries in this block.
		var undecidedInt [CoExecMaxPredCols]uint64
		hasUndecidedInt := false
		for pi := range nPredInt {
			c := predIntCols[pi]
			u := activeQ & p.intPredQMask[c] &^ guaranteedInt[pi]
			undecidedInt[pi] = u
			if u != 0 {
				hasUndecidedInt = true
			}
		}

		// Tight 1-pass row loop: L1 code-table ANDs -> optional int checks -> sink dispatch.
		for row := lo; row < hi; row++ {
			rowMask := activeQ
			for ci := range nPredCode {
				c := predCodeCols[ci]
				col := &batch.CodeCols[c]
				if col.Valid != nil && (col.Valid[row>>6]&(uint64(1)<<uint(row&63))) == 0 {
					rowMask &= p.codeNullMask[c]
				} else {
					code := int(col.Codes[row])
					if code >= col.Card {
						return stats, fmt.Errorf("%w: code col %d value %d >= card %d", ErrCoExecInvalid, c, code, col.Card)
					}
					rowMask &= p.codeTables[c][code]
				}
				if rowMask == 0 {
					break
				}
			}
			if rowMask == 0 {
				continue
			}
			if hasUndecidedInt {
				for pi := range nPredInt {
					rem := rowMask & undecidedInt[pi]
					if rem == 0 {
						continue
					}
					c := predIntCols[pi]
					col := &batch.IntCols[c]
					if col.Valid != nil && (col.Valid[row>>6]&(uint64(1)<<uint(row&63))) == 0 {
						rowMask &= p.intNullAccept[c]
					} else {
						v := col.Vals[row]
						for rem != 0 {
							q := bits.TrailingZeros64(rem)
							rem &= rem - 1
							if !evalCoExecPred(p.intPreds[c][q], v) {
								rowMask &^= uint64(1) << uint(q)
							}
						}
					}
					if rowMask == 0 {
						break
					}
				}
				if rowMask == 0 {
					continue
				}
			}
			// Dispatch only matching query bits into scalar or group accumulators.
			for rowMask != 0 {
				q := bits.TrailingZeros64(rowMask)
				rowMask &= rowMask - 1
				qry := &p.queries[q]
				vc := &batch.IntCols[qry.ValCol]
				valOK := vc.Valid == nil || (vc.Valid[row>>6]&(uint64(1)<<uint(row&63))) != 0
				var v int64
				if valOK {
					v = vc.Vals[row]
				}
				if qry.Sink == CoExecSinkScalarAgg {
					dst := &sc.Scalars[q]
					dst.CountAll++
					if valOK {
						dst.CountVal++
						dst.Sum += v
						dst.HasVal = true
						if v < dst.Min {
							dst.Min = v
						}
						if v > dst.Max {
							dst.Max = v
						}
					}
				} else if valOK {
					gc := &batch.CodeCols[qry.GroupCol]
					gSlot := gc.Card // NULL group slot
					if gc.Valid == nil || (gc.Valid[row>>6]&(uint64(1)<<uint(row&63))) != 0 {
						gSlot = int(gc.Codes[row])
						if gSlot >= gc.Card {
							return stats, fmt.Errorf("%w: group col %d value %d >= card %d", ErrCoExecInvalid, qry.GroupCol, gSlot, gc.Card)
						}
					}
					idx := q*sc.GroupStride + gSlot
					sc.GroupCounts[idx]++
					sc.GroupSums[idx] += v
				}
			}
		}
	}
	for q := range p.numQueries {
		if !sc.Scalars[q].HasVal {
			sc.Scalars[q].Min = 0
			sc.Scalars[q].Max = 0
		}
	}
	return stats, nil
}

func evalCoExecPred(pr CoExecPred, val int64) bool {
	switch pr.Op {
	case CoExecPredTrue:
		return true
	case CoExecPredEq:
		return val == pr.Lo
	case CoExecPredNe:
		return val != pr.Lo
	case CoExecPredLt:
		return val < pr.Lo
	case CoExecPredLe:
		return val <= pr.Lo
	case CoExecPredGt:
		return val > pr.Lo
	case CoExecPredGe:
		return val >= pr.Lo
	case CoExecPredBetween:
		return val >= pr.Lo && val <= pr.Hi
	case CoExecPredInMask:
		return val >= 0 && val < 64 && (pr.Mask&(uint64(1)<<uint(val))) != 0
	default:
		return false
	}
}

func zonePredState(pr CoExecPred, zMin, zMax int64, hasNull bool) (always, never bool) {
	switch pr.Op {
	case CoExecPredEq:
		if pr.Lo < zMin || pr.Lo > zMax {
			return false, true
		}
		return !hasNull && zMin == zMax && zMin == pr.Lo, false
	case CoExecPredNe:
		if zMin == zMax && zMin == pr.Lo {
			return false, true
		}
		return !hasNull && (pr.Lo < zMin || pr.Lo > zMax), false
	case CoExecPredLt:
		return !hasNull && zMax < pr.Lo, zMin >= pr.Lo
	case CoExecPredLe:
		return !hasNull && zMax <= pr.Lo, zMin > pr.Lo
	case CoExecPredGt:
		return !hasNull && zMin > pr.Lo, zMax <= pr.Lo
	case CoExecPredGe:
		return !hasNull && zMin >= pr.Lo, zMax < pr.Lo
	case CoExecPredBetween:
		if pr.Hi < pr.Lo || zMax < pr.Lo || zMin > pr.Hi {
			return false, true
		}
		return !hasNull && zMin >= pr.Lo && zMax <= pr.Hi, false
	default:
		return false, false
	}
}

func (p *CoExec64Q) validateBatch(batch *CoExecBatch) error {
	if batch.Rows < 0 || len(batch.CodeCols) < p.numCodeCols || len(batch.IntCols) < p.numIntCols {
		return ErrCoExecInvalid
	}
	needWords := (batch.Rows + 63) >> 6
	for c := range p.numCodeCols {
		col := &batch.CodeCols[c]
		if col.Card != p.codeCard[c] || len(col.Codes) < batch.Rows || (col.Valid != nil && len(col.Valid) < needWords) {
			return fmt.Errorf("%w: code col %d mismatch", ErrCoExecInvalid, c)
		}
	}
	for c := range p.numIntCols {
		col := &batch.IntCols[c]
		if len(col.Vals) < batch.Rows || (col.Valid != nil && len(col.Valid) < needWords) {
			return fmt.Errorf("%w: int col %d mismatch", ErrCoExecInvalid, c)
		}
	}
	return nil
}
