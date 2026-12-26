//go:build !noext

package driver

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
)

func (b *SOTASQLBridge) ApplyIVMDelta(viewName string, deltaA, deltaB *query.ZSetBatch) error {
	key := strings.ToLower(strings.TrimSpace(viewName))
	b.mu.Lock()
	v := b.viewLocked(key)
	if v == nil {
		b.mu.Unlock()
		return ErrSOTABridgeTableNotFound
	}
	v.pipeline.Step(deltaA, deltaB)
	b.mu.Unlock()
	return nil
}

// ReadIVMTopK returns the live materialized Top-K slice of viewName (0 B/op, 0 allocs/op warm).
func (b *SOTASQLBridge) ReadIVMTopK(viewName string) ([]query.IVMGroupResult, bool) {
	key := strings.ToLower(strings.TrimSpace(viewName))
	b.mu.RLock()
	v := b.viewLocked(key)
	if v == nil {
		b.mu.RUnlock()
		return nil, false
	}
	out := v.pipeline.TopK()
	b.mu.RUnlock()
	return out, true
}

// LookupIVMGroup returns the exact materialized aggregate for groupKey in viewName.
func (b *SOTASQLBridge) LookupIVMGroup(viewName string, groupKey int64) (query.IVMGroupResult, bool) {
	key := strings.ToLower(strings.TrimSpace(viewName))
	b.mu.RLock()
	v := b.viewLocked(key)
	if v == nil {
		b.mu.RUnlock()
		return query.IVMGroupResult{}, false
	}
	res, ok := v.pipeline.LookupGroup(groupKey)
	b.mu.RUnlock()
	return res, ok
}

// ApproxDistinctAndQuantile returns HLL++ approximate distinct count and KLL
// approximate quantile q from merged leaf HCS1 sketches. Warm repeated calls
// for cached q allocate 0 B/op, 0 allocs/op.
// Note: HCS1 leaf sketches reflect immutable compacted VPK1 base leaves; call
// CompactTable after DML1 mutations to refresh leaf sketch summaries.

func (b *SOTASQLBridge) execCreateIncrementalView(stmt string) (*SOTASQLResult, error) {
	fields := strings.Fields(stmt)
	// CREATE(0) INCREMENTAL(1) VIEW(2) <view>(3) FROM(4) <a>(5) JOIN(6) <b>(7) ...
	if len(fields) < 8 || strings.ToUpper(fields[4]) != "FROM" || strings.ToUpper(fields[6]) != "JOIN" {
		return nil, fmt.Errorf("%w: expected CREATE INCREMENTAL VIEW v FROM a JOIN b", ErrSOTABridgeSyntax)
	}
	viewName := strings.ToLower(fields[3])
	nameA := strings.ToLower(fields[5])
	nameB := strings.ToLower(fields[7])

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrSOTABridgeClosed
	}
	tblA := b.tableLocked(nameA)
	tblB := b.tableLocked(nameB)
	if tblA == nil || tblB == nil {
		return nil, ErrSOTABridgeTableNotFound
	}
	joinColA := 0
	joinColB := 0
	grpColB := 0
	if len(tblB.schema.Cols) > 1 && tblB.schema.Cols[1].Kind == storeio.VPK1Int64 {
		grpColB = 1
	}
	valColA := 0
	if len(tblA.schema.Cols) > 1 && tblA.schema.Cols[1].Kind == storeio.VPK1Int64 {
		valColA = 1
	}
	topK := 16

	for i := 8; i < len(fields); i++ {
		tok := strings.ToUpper(fields[i])
		switch tok {
		case "ON":
			if i+3 < len(fields) && fields[i+2] == "=" {
				if idx, ok := resolveQualifiedCol(tblA, fields[i+1]); ok {
					joinColA = idx
				} else if idx, ok := resolveQualifiedCol(tblB, fields[i+1]); ok {
					joinColB = idx
				}
				if idx, ok := resolveQualifiedCol(tblB, fields[i+3]); ok {
					joinColB = idx
				} else if idx, ok := resolveQualifiedCol(tblA, fields[i+3]); ok {
					joinColA = idx
				}
				i += 3
			}
		case "GROUP":
			if i+2 < len(fields) && strings.ToUpper(fields[i+1]) == "BY" {
				if idx, ok := resolveQualifiedCol(tblB, fields[i+2]); ok {
					grpColB = idx
				}
				i += 2
			}
		case "SUM":
			if i+1 < len(fields) {
				if idx, ok := resolveQualifiedCol(tblA, fields[i+1]); ok {
					valColA = idx
				}
				i++
			}
		case "TOP":
			if i+1 < len(fields) {
				k, err := strconv.Atoi(fields[i+1])
				if err != nil || k < 0 {
					return nil, fmt.Errorf("%w: invalid TOP %s", ErrSOTABridgeSyntax, fields[i+1])
				}
				topK = k
				i++
			}
		}
	}

	capRows := max(tblA.baseRows+tblB.baseRows, 64)
	pipe := query.NewDBSPViewPipeline(
		capRows,
		64,
		topK,
		nil,
		nil,
		nil,
		nil,
		func(a, b query.ZSetEntry) query.ZSetEntry {
			return query.ZSetEntry{JoinKey: a.JoinKey, GroupKey: b.GroupKey, Val: a.Val}
		},
	)
	v := &sotaIVMView{
		name:     viewName,
		tableA:   nameA,
		tableB:   nameB,
		joinColA: joinColA,
		joinColB: joinColB,
		grpColB:  grpColB,
		valColA:  valColA,
		topK:     topK,
		pipeline: pipe,
	}
	// Seed pipeline from existing MVCC-visible base rows.
	snap := b.txCounter
	for _, leaf := range tblA.leaves {
		n := leaf.view.Rows()
		for r := range n {
			alive, jv, okJ := leaf.patch.GetInt64(&leaf.view, joinColA, r, snap)
			if !alive || !okJ {
				continue
			}
			_, vv, _ := leaf.patch.GetInt64(&leaf.view, valColA, r, snap)
			v.deltaA.Insert(jv, 0, vv)
		}
	}
	for _, leaf := range tblB.leaves {
		n := leaf.view.Rows()
		for r := range n {
			alive, jv, okJ := leaf.patch.GetInt64(&leaf.view, joinColB, r, snap)
			if !alive || !okJ {
				continue
			}
			_, gv, _ := leaf.patch.GetInt64(&leaf.view, grpColB, r, snap)
			v.deltaB.Insert(jv, gv, 0)
		}
	}
	v.pipeline.Step(&v.deltaA, &v.deltaB)
	v.deltaA.Reset()
	v.deltaB.Reset()

	b.setViewLocked(viewName, v)
	tblA.viewsAsA = append(tblA.viewsAsA, v)
	tblB.viewsAsB = append(tblB.viewsAsB, v)
	return &SOTASQLResult{
		SnapshotTx: snap,
		UsedEngine: "ivm1",
	}, nil
}
