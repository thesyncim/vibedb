//go:build !noext

package driver

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
)

func buildLeafHCSBundles(schema storeio.VPK1Schema, view *storeio.VPK1View) [][]byte {
	nCols := len(schema.Cols)
	out := make([][]byte, nCols)
	nRows := view.Rows()
	var buf []byte
	for c := range nCols {
		if schema.Cols[c].Kind != storeio.VPK1Int64 {
			continue
		}
		var moments query.HCSMoments
		hll := query.NewHCSHLL(sotaHCSHLLPrecision)
		kll := query.NewHCSKLL(sotaHCSKLLK)
		topK := query.NewHCSSpaceSaving(sotaHCSTopKCap)
		for r := range nRows {
			v, valid := view.GetInt64(c, r)
			if !valid {
				moments.AddNull()
				continue
			}
			moments.AddInt64(v)
			hll.AddInt64(v)
			kll.Add(v)
			topK.Add(v, 1)
		}
		bundle := query.HCSBundle{
			Moments: moments,
			HLL:     hll,
			KLL:     kll,
			TopK:    topK,
		}
		buf = query.MarshalHCS1Append(buf[:0], &bundle)
		cp := make([]byte, len(buf))
		copy(cp, buf)
		out[c] = cp
	}
	return out
}

func (b *SOTASQLBridge) ApproxDistinctAndQuantile(
	tableName string,
	colName string,
	q float64,
) (distinct uint64, quantile int64, ok bool, fromCache bool, err error) {
	tKey := strings.ToLower(strings.TrimSpace(tableName))
	cKey := strings.ToLower(strings.TrimSpace(colName))

	// Zero-alloc warm read fast path under RLock.
	b.mu.RLock()
	tbl := b.tableLocked(tKey)
	if tbl == nil {
		b.mu.RUnlock()
		return 0, 0, false, false, ErrSOTABridgeTableNotFound
	}
	colIdx, exists := tbl.colIdx(cKey)
	if !exists {
		b.mu.RUnlock()
		return 0, 0, false, false, ErrSOTABridgeColNotFound
	}
	cache := &tbl.sketches[colIdx]
	if !cache.dirty {
		for i := range sotaQuantileSlots {
			slot := &cache.quantiles[i]
			if slot.valid && slot.q == q {
				d, v, vok := cache.estDistinct, slot.val, slot.ok
				b.mu.RUnlock()
				return d, v, vok, true, nil
			}
		}
	}
	b.mu.RUnlock()

	// Cold / cache-miss path: decode & merge leaf HCS1 bundles under write lock.
	b.mu.Lock()
	defer b.mu.Unlock()
	tbl = b.tableLocked(tKey)
	if tbl == nil {
		return 0, 0, false, false, ErrSOTABridgeTableNotFound
	}
	cache = &tbl.sketches[colIdx]
	if cache.dirty {
		if err := mergeLeafHCSLocked(tbl, colIdx, cache); err != nil {
			return 0, 0, false, false, err
		}
	}
	for i := range sotaQuantileSlots {
		slot := &cache.quantiles[i]
		if slot.valid && slot.q == q {
			return cache.estDistinct, slot.val, slot.ok, true, nil
		}
	}
	qv, qok := cache.kll.Quantile(q)
	cache.quantiles[cache.nextSlot] = sotaCachedQuantile{q: q, val: qv, ok: qok, valid: true}
	cache.nextSlot = (cache.nextSlot + 1) % sotaQuantileSlots
	return cache.estDistinct, qv, qok, false, nil
}

// MergeLeafSketches forces a fresh HCS1 decode + merge across all leaves for
// (tableName, colName) without hitting the warm quantile cache.
func (b *SOTASQLBridge) MergeLeafSketches(tableName, colName string, q float64) (distinct uint64, quantile int64, ok bool, err error) {
	tKey := strings.ToLower(strings.TrimSpace(tableName))
	cKey := strings.ToLower(strings.TrimSpace(colName))
	b.mu.Lock()
	defer b.mu.Unlock()
	tbl := b.tableLocked(tKey)
	if tbl == nil {
		return 0, 0, false, ErrSOTABridgeTableNotFound
	}
	colIdx, exists := tbl.colIdx(cKey)
	if !exists {
		return 0, 0, false, ErrSOTABridgeColNotFound
	}
	cache := &tbl.sketches[colIdx]
	if err := mergeLeafHCSLocked(tbl, colIdx, cache); err != nil {
		return 0, 0, false, err
	}
	qv, qok := cache.kll.Quantile(q)
	cache.quantiles[0] = sotaCachedQuantile{q: q, val: qv, ok: qok, valid: true}
	cache.nextSlot = 1
	return cache.estDistinct, qv, qok, nil
}

func mergeLeafHCSLocked(tbl *sotaVPKTable, colIdx int, dst *sotaColSketchCache) error {
	if tbl.schema.Cols[colIdx].Kind != storeio.VPK1Int64 {
		return fmt.Errorf("sota-sql: HCS1 sketch requires int64 column %q", tbl.schema.Cols[colIdx].Name)
	}
	var mergedMoments query.HCSMoments
	mergedHLL := query.NewHCSHLL(sotaHCSHLLPrecision)
	mergedKLL := query.NewHCSKLL(sotaHCSKLLK)
	for _, leaf := range tbl.leaves {
		raw := leaf.hcsBytes[colIdx]
		if len(raw) == 0 {
			continue
		}
		bundle, err := query.OpenHCS1(raw)
		if err != nil {
			return err
		}
		mergedMoments.Merge(bundle.Moments)
		if bundle.HLL != nil {
			mergedHLL.Merge(bundle.HLL)
		}
		if bundle.KLL != nil {
			mergedKLL.Merge(bundle.KLL)
		}
	}
	dst.moments = mergedMoments
	dst.hll = mergedHLL
	dst.kll = mergedKLL
	dst.estDistinct = mergedHLL.Estimate()
	for i := range dst.quantiles {
		dst.quantiles[i] = sotaCachedQuantile{}
	}
	dst.nextSlot = 0
	dst.dirty = false
	return nil
}

func (b *SOTASQLBridge) execSelectHCS(tableName, selPart string) (*SOTASQLResult, error) {
	exprs := splitTopLevelComma(selPart)
	cols := make([]string, len(exprs))
	row := make([]any, len(exprs))
	allCache := true
	for i, expr := range exprs {
		e := strings.TrimSpace(expr)
		ue := strings.ToUpper(e)
		switch {
		case strings.HasPrefix(ue, "APPROX_COUNT_DISTINCT(") && strings.HasSuffix(e, ")"):
			col := strings.TrimSpace(e[len("APPROX_COUNT_DISTINCT(") : len(e)-1])
			d, _, _, cached, err := b.ApproxDistinctAndQuantile(tableName, col, 0.5)
			if err != nil {
				return nil, err
			}
			cols[i] = "approx_count_distinct"
			row[i] = d
			allCache = allCache && cached
		case strings.HasPrefix(ue, "APPROX_QUANTILE(") && strings.HasSuffix(e, ")"):
			inner := e[len("APPROX_QUANTILE(") : len(e)-1]
			parts := strings.Split(inner, ",")
			if len(parts) != 2 {
				return nil, fmt.Errorf("%w: APPROX_QUANTILE requires (col, q)", ErrSOTABridgeSyntax)
			}
			col := strings.TrimSpace(parts[0])
			q, err := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
			if err != nil {
				return nil, err
			}
			_, qv, ok, cached, err := b.ApproxDistinctAndQuantile(tableName, col, q)
			if err != nil {
				return nil, err
			}
			cols[i] = "approx_quantile"
			if ok {
				row[i] = qv
			}
			allCache = allCache && cached
		default:
			return nil, fmt.Errorf("%w: unsupported sketch expression %s", ErrSOTABridgeSyntax, e)
		}
	}
	return &SOTASQLResult{
		Columns:    cols,
		Rows:       [][]any{row},
		UsedEngine: "hcs1",
		FromCache:  allCache,
	}, nil
}
