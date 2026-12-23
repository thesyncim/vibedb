package query

import (
	"math"

	"github.com/thesyncim/vibedb/internal/exprjit"
)

// VecPipelineBatch supplies one vectorized batch (up to UVecBatchRows = 1,024
// rows) to VecPipelinePlan.ExecuteBatchesInto. All slices are caller-owned.
type VecPipelineBatch struct {
	Cols        UVecBatch
	GroupCodes  []uint32 // optional dictionary codes for DirectCodeAgg
	MetricVals  []int64  // optional int64 metric column for agg/TopK
	MetricValid []uint64 // optional NULL bitset for MetricVals (1 = valid; nil = all valid)
	RowIDs      []uint64 // optional primary key tie-breaker for TopK
}

// VecPipelineTopKRow is one surviving row retained by a pipeline Top-K stage.
type VecPipelineTopKRow struct {
	RowID     uint64
	SortKey   int64
	SortValid bool
}

// VecPipelineResult holds the combined output of a vectorized pipeline run.
type VecPipelineResult struct {
	RowsScanned uint64
	RowsMatched uint64
	Agg         DirectAggSlot
	Groups      []DirectAggResult
	TopK        []VecPipelineTopKRow
}

// VecPipelineScratch owns reusable caller buffers so repeated
// ExecuteBatchesInto calls allocate 0 B/op, 0 allocs/op on warm runs.
// Not safe for concurrent use; give each goroutine its own instance.
type VecPipelineScratch struct {
	vm        UniversalVecVM
	sel       []uint16
	selCodes  []uint32
	selVals   []int64
	agg       *DirectCodeAgg
	groups    []DirectAggResult
	topHeap   []VecPipelineTopKRow
	topOut    []VecPipelineTopKRow
	jitIn     exprjit.EvalInput
	jitOutIdx []uint32
	jitGSum   []int64
	jitGCnt   []uint64
}

func (sc *VecPipelineScratch) ensure(groupHint, topK int) {
	if cap(sc.sel) < UVecBatchRows {
		sc.sel = make([]uint16, 0, UVecBatchRows)
	} else {
		sc.sel = sc.sel[:0]
	}
	if groupHint > 0 {
		if cap(sc.selCodes) < UVecBatchRows {
			sc.selCodes = make([]uint32, 0, UVecBatchRows)
		}
		if cap(sc.selVals) < UVecBatchRows {
			sc.selVals = make([]int64, 0, UVecBatchRows)
		}
		if sc.agg == nil {
			sc.agg = NewDirectCodeAgg(groupHint)
		} else {
			sc.agg.Reset()
		}
	}
	if topK > 0 {
		if cap(sc.topHeap) < topK {
			sc.topHeap = make([]VecPipelineTopKRow, 0, topK)
		} else {
			sc.topHeap = sc.topHeap[:0]
		}
		if cap(sc.topOut) < topK {
			sc.topOut = make([]VecPipelineTopKRow, 0, topK)
		} else {
			sc.topOut = sc.topOut[:0]
		}
	}
}

// ExecuteBatchesInto evaluates p across batches strictly in vectorized space
// using UniversalVecVM, DirectCodeAgg, and query/topk_common helpers.
// Records observed output cardinality into p.LEOTable when configured.
// Warm calls reusing sc allocate 0 B/op, 0 allocs/op.
func (p *VecPipelinePlan) ExecuteBatchesInto(batches []VecPipelineBatch, sc *VecPipelineScratch) (VecPipelineResult, error) {
	var res VecPipelineResult
	if p == nil {
		return res, ErrVecPipelineUnsupported
	}
	if sc == nil {
		sc = &VecPipelineScratch{}
	}
	if ok, jres, jerr := p.tryExecuteBatchesJIT(batches, sc); ok {
		return jres, jerr
	}
	groupHint := 0
	if p.AggOp == VecAggDirectCode {
		groupHint = p.GroupHint
	}
	sc.ensure(groupHint, p.TopK)

	var mn int64 = math.MaxInt64
	var mx int64 = math.MinInt64
	var cAll, cVal uint64
	var sum int64
	order := p.Order
	rowBase := uint64(0)

	topBetter := func(a, b VecPipelineTopKRow) bool {
		return order.Outranks(a.SortKey, a.SortValid, a.RowID, b.SortKey, b.SortValid, b.RowID)
	}

	for bi := range batches {
		b := &batches[bi]
		n := b.Cols.Rows
		if n == 0 {
			continue
		}
		res.RowsScanned += uint64(n)

		var sel []uint16
		if p.PredProg != nil && p.CondReg >= 0 {
			if err := sc.vm.EvalBatch(p.PredProg, &b.Cols); err != nil {
				return res, err
			}
			sel = sc.vm.FilterInto(sc.sel[:0], p.CondReg, n)
			sc.sel = sel
		} else {
			sel = sc.sel[:n]
			for i := range n {
				sel[i] = uint16(i)
			}
			sc.sel = sel
		}
		res.RowsMatched += uint64(len(sel))
		if len(sel) == 0 {
			rowBase += uint64(n)
			continue
		}

		// GroupBy path via DirectCodeAgg (zero-hash direct array + Swiss fallback).
		if p.AggOp == VecAggDirectCode && b.GroupCodes != nil && b.MetricVals != nil {
			if b.MetricValid == nil {
				codes := sc.selCodes[:len(sel)]
				vals := sc.selVals[:len(sel)]
				for i, rowIdx := range sel {
					codes[i] = b.GroupCodes[rowIdx]
					vals[i] = b.MetricVals[rowIdx]
				}
				sc.selCodes = codes
				sc.selVals = vals
				sc.agg.AddBatchInt64(codes, vals)
			} else {
				for _, rowIdx := range sel {
					vOk := (b.MetricValid[rowIdx>>6] & (uint64(1) << uint(rowIdx&63))) != 0
					sc.agg.AddRow(b.GroupCodes[rowIdx], false, b.MetricVals[rowIdx], !vOk)
				}
			}
		} else {
			// Scalar aggregates (sentinel min/max avoids count==0 branch).
			if b.MetricVals == nil {
				cAll += uint64(len(sel))
			} else if b.MetricValid == nil {
				cAll += uint64(len(sel))
				cVal += uint64(len(sel))
				for _, rowIdx := range sel {
					v := b.MetricVals[rowIdx]
					sum += v
					if v < mn {
						mn = v
					}
					if v > mx {
						mx = v
					}
				}
			} else {
				for _, rowIdx := range sel {
					cAll++
					if (b.MetricValid[rowIdx>>6] & (uint64(1) << uint(rowIdx&63))) != 0 {
						v := b.MetricVals[rowIdx]
						cVal++
						sum += v
						if v < mn {
							mn = v
						}
						if v > mx {
							mx = v
						}
					}
				}
			}
		}

		if p.TopK > 0 && b.MetricVals != nil {
			for _, rowIdx := range sel {
				rid := rowBase + uint64(rowIdx)
				if b.RowIDs != nil {
					rid = b.RowIDs[rowIdx]
				}
				vOk := b.MetricValid == nil || (b.MetricValid[rowIdx>>6]&(uint64(1)<<uint(rowIdx&63))) != 0
				cand := VecPipelineTopKRow{
					RowID:     rid,
					SortKey:   b.MetricVals[rowIdx],
					SortValid: vOk,
				}
				sc.topHeap, _ = TopKPush(sc.topHeap, p.TopK, cand, topBetter)
			}
		}
		rowBase += uint64(n)
	}

	if p.AggOp == VecAggDirectCode {
		sc.groups = sc.agg.EmitInto(sc.groups)
		res.Groups = sc.groups
	} else {
		res.Agg = DirectAggSlot{CountAll: cAll, CountVal: cVal, Sum: sum}
		if cVal > 0 {
			res.Agg.Min = mn
			res.Agg.Max = mx
		}
	}
	if p.TopK > 0 && len(sc.topHeap) > 0 {
		sc.topOut = TopKDrainInto(sc.topOut, sc.topHeap, topBetter)
		res.TopK = sc.topOut
	}
	if p.LEOTable != nil && p.EstRows > 0 {
		p.LEOTable.Record(p.LEOKey, p.MutEpoch, p.EstRows, res.RowsMatched)
	}
	return res, nil
}

// ExecuteAdaptiveJoinPipeline runs an equi-join through AdaptiveJoinExec
// (zero duplicated join logic; direct-array -> hash+bloom adaptation).
func ExecuteAdaptiveJoinPipeline(
	exec *AdaptiveJoinExec,
	build, probe []AdaptiveJoinTuple,
	dst []AdaptiveJoinPair,
) ([]AdaptiveJoinPair, AdaptiveJoinStats) {
	exec.Reset()
	exec.AddBuildBatch(build)
	exec.FinalizeBuild()
	out := exec.ProbeBatch(probe, dst)
	return out, exec.Finish()
}

// ExecuteCodeDomainJoinPipeline builds or reuses a DictCodeMap linking probe
// dictionary codes to build dictionary codes with zero row string decoding.
func ExecuteCodeDomainJoinPipeline(
	dst *DictCodeMap,
	build, probe *CDEDictColumn,
	sc *CodeDomainJoinScratch,
) (*DictCodeMap, error) {
	return BuildDictCodeMap(dst, build, probe, sc)
}
