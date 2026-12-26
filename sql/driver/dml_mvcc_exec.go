//go:build !noext

package driver

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// ============================================================================
// Typed Zero-Alloc Warm Fast Paths
// ============================================================================

// FilterSumMVCC executes a snapshot-isolated, DML1-compensated range filter +
// COUNT/SUM across all VPK1 leaves of tableName. Allocates 0 B/op, 0 allocs/op warm.
func (b *SOTASQLBridge) FilterSumMVCC(
	tableName string,
	filterCol int,
	lo, hi int64,
	sumCol int,
	snapTxID uint64,
) (count int64, sum int64, ok bool) {
	key := strings.ToLower(tableName)
	b.mu.RLock()
	tbl := b.tableLocked(key)
	if tbl == nil || filterCol < 0 || filterCol >= len(tbl.schema.Cols) || sumCol < 0 || sumCol >= len(tbl.schema.Cols) {
		b.mu.RUnlock()
		return 0, 0, false
	}
	for _, leaf := range tbl.leaves {
		c, s := leaf.patch.FilterSumInt64(&leaf.view, filterCol, lo, hi, sumCol, snapTxID)
		count += c
		sum += s
	}
	b.mu.RUnlock()
	return count, sum, true
}

// GetInt64MVCC performs a snapshot-isolated PK lookup returning column col at snapTxID.
// Allocates 0 B/op, 0 allocs/op warm.
func (b *SOTASQLBridge) GetInt64MVCC(
	tableName string,
	pk int64,
	col int,
	snapTxID uint64,
) (alive bool, val int64, valid bool, found bool) {
	key := strings.ToLower(tableName)
	b.mu.RLock()
	tbl := b.tableLocked(key)
	if tbl == nil || col < 0 || col >= len(tbl.schema.Cols) {
		b.mu.RUnlock()
		return false, 0, false, false
	}
	leaf, row := findPKLeafLocked(tbl, pk)
	if leaf == nil {
		b.mu.RUnlock()
		return false, 0, false, false
	}
	alive, val, valid = leaf.patch.GetInt64(&leaf.view, col, row, snapTxID)
	b.mu.RUnlock()
	return alive, val, valid, true
}

// UpdateInt64MVCC appends an O(1) DML1 MVCC update for pk/col, returns the new txID,
// and forwards any change to subscribed DBSP IVM1 views.
func (b *SOTASQLBridge) UpdateInt64MVCC(tableName string, pk int64, col int, val int64) (uint64, error) {
	key := strings.ToLower(tableName)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, ErrSOTABridgeClosed
	}
	tbl := b.tableLocked(key)
	if tbl == nil {
		return 0, ErrSOTABridgeTableNotFound
	}
	if col < 0 || col >= len(tbl.schema.Cols) {
		return 0, ErrSOTABridgeColNotFound
	}
	txID, err := b.updateInt64Locked(tbl, pk, col, val)
	return txID, err
}

func (b *SOTASQLBridge) updateInt64Locked(tbl *sotaVPKTable, pk int64, col int, val int64) (uint64, error) {
	leaf, row := findPKLeafLocked(tbl, pk)
	if leaf == nil {
		return 0, ErrSOTABridgeRowNotFound
	}
	prevSnap := b.txCounter
	// Snapshot per-view pre-images for subscribed IVM views before mutating.
	hasViews := len(tbl.viewsAsA) > 0 || len(tbl.viewsAsB) > 0
	var preABuf, preBBuf [4][2]int64
	var preA [][2]int64
	var preB [][2]int64
	if hasViews {
		if len(tbl.viewsAsA) > 0 {
			if len(tbl.viewsAsA) <= len(preABuf) {
				preA = preABuf[:len(tbl.viewsAsA)]
			} else {
				preA = make([][2]int64, len(tbl.viewsAsA))
			}
			for i, v := range tbl.viewsAsA {
				_, oj, _ := leaf.patch.GetInt64(&leaf.view, v.joinColA, row, prevSnap)
				_, ov, _ := leaf.patch.GetInt64(&leaf.view, v.valColA, row, prevSnap)
				preA[i] = [2]int64{oj, ov}
			}
		}
		if len(tbl.viewsAsB) > 0 {
			if len(tbl.viewsAsB) <= len(preBBuf) {
				preB = preBBuf[:len(tbl.viewsAsB)]
			} else {
				preB = make([][2]int64, len(tbl.viewsAsB))
			}
			for i, v := range tbl.viewsAsB {
				_, oj, _ := leaf.patch.GetInt64(&leaf.view, v.joinColB, row, prevSnap)
				_, og, _ := leaf.patch.GetInt64(&leaf.view, v.grpColB, row, prevSnap)
				preB[i] = [2]int64{oj, og}
			}
		}
	}
	nextTx := b.txCounter + 1
	if err := leaf.patch.UpdateInt64(uint32(row), uint16(col), nextTx, val); err != nil {
		return 0, err
	}
	b.txCounter = nextTx
	if hasViews {
		for i, v := range tbl.viewsAsA {
			oldJoin, oldVal := preA[i][0], preA[i][1]
			newJoin, newVal := oldJoin, oldVal
			if col == v.joinColA {
				newJoin = val
			}
			if col == v.valColA {
				newVal = val
			}
			if newJoin != oldJoin || newVal != oldVal {
				v.deltaA.Reset()
				v.deltaA.Update(oldJoin, 0, oldVal, newJoin, 0, newVal)
				v.pipeline.Step(&v.deltaA, nil)
			}
		}
		for i, v := range tbl.viewsAsB {
			oldJoin, oldGrp := preB[i][0], preB[i][1]
			newJoin, newGrp := oldJoin, oldGrp
			if col == v.joinColB {
				newJoin = val
			}
			if col == v.grpColB {
				newGrp = val
			}
			if newJoin != oldJoin || newGrp != oldGrp {
				v.deltaB.Reset()
				v.deltaB.Update(oldJoin, oldGrp, 0, newJoin, newGrp, 0)
				v.pipeline.Step(nil, &v.deltaB)
			}
		}
	}
	return nextTx, nil
}

// DeleteMVCC appends an O(1) DML1 MVCC tombstone for pk and returns the new txID.
func (b *SOTASQLBridge) DeleteMVCC(tableName string, pk int64) (uint64, error) {
	key := strings.ToLower(tableName)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, ErrSOTABridgeClosed
	}
	tbl := b.tableLocked(key)
	if tbl == nil {
		return 0, ErrSOTABridgeTableNotFound
	}
	return b.deletePKLocked(tbl, pk)
}

func (b *SOTASQLBridge) deletePKLocked(tbl *sotaVPKTable, pk int64) (uint64, error) {
	leaf, row := findPKLeafLocked(tbl, pk)
	if leaf == nil {
		return 0, ErrSOTABridgeRowNotFound
	}
	prevSnap := b.txCounter
	alive, _, _ := leaf.patch.GetInt64(&leaf.view, 0, row, prevSnap)
	if !alive {
		return 0, ErrSOTABridgeRowNotFound
	}
	nextTx := b.txCounter + 1
	if err := leaf.patch.Delete(uint32(row), nextTx); err != nil {
		return 0, err
	}
	b.txCounter = nextTx
	for _, v := range tbl.viewsAsA {
		_, jv, _ := leaf.patch.GetInt64(&leaf.view, v.joinColA, row, prevSnap)
		_, vv, _ := leaf.patch.GetInt64(&leaf.view, v.valColA, row, prevSnap)
		v.deltaA.Reset()
		v.deltaA.Delete(jv, 0, vv)
		v.pipeline.Step(&v.deltaA, nil)
	}
	for _, v := range tbl.viewsAsB {
		_, jv, _ := leaf.patch.GetInt64(&leaf.view, v.joinColB, row, prevSnap)
		_, gv, _ := leaf.patch.GetInt64(&leaf.view, v.grpColB, row, prevSnap)
		v.deltaB.Reset()
		v.deltaB.Delete(jv, gv, 0)
		v.pipeline.Step(nil, &v.deltaB)
	}
	return nextTx, nil
}

// CompactTable materializes all dirty DML1 patch logs into clean tombstone-free
// VPK1 leaves and rebuilds each compacted leaf's HCS1 sketch bundle.
func (b *SOTASQLBridge) CompactTable(tableName string) (compactedLeaves int, liveRows int, err error) {
	key := strings.ToLower(tableName)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, 0, ErrSOTABridgeClosed
	}
	tbl := b.tableLocked(key)
	if tbl == nil {
		return 0, 0, ErrSOTABridgeTableNotFound
	}
	return b.compactTableLocked(tbl)
}

func (b *SOTASQLBridge) compactTableLocked(tbl *sotaVPKTable) (compactedLeaves int, liveRows int, err error) {
	snap := b.txCounter
	totalLive := 0
	var outBuf []byte
	for i, leaf := range tbl.leaves {
		if leaf.patch.Clean() {
			totalLive += leaf.view.Rows()
			continue
		}
		outBuf, nLive, err := leaf.patch.CompactToVPK1Into(
			&leaf.view, tbl.schema, tbl.hasSortedIntPK, snap, outBuf[:0], &tbl.encScratch,
		)
		if err != nil {
			return compactedLeaves, totalLive, err
		}
		cp := make([]byte, len(outBuf))
		copy(cp, outBuf)
		newLeaf := &sotaVPKLeaf{raw: cp}
		if err := storeio.OpenVPK1Into(newLeaf.raw, tbl.schemaHash, &newLeaf.view); err != nil {
			return compactedLeaves, totalLive, err
		}
		np, err := storeio.NewDML1PatchLog(uint32(newLeaf.view.Rows()), uint16(newLeaf.view.ColCount()), tbl.schemaHash)
		if err != nil {
			return compactedLeaves, totalLive, err
		}
		newLeaf.patch = np
		if tbl.hasSortedIntPK && newLeaf.view.Rows() > 0 {
			if lo, ok := newLeaf.view.GetInt64(0, 0); ok {
				if hi, ok2 := newLeaf.view.GetInt64(0, newLeaf.view.Rows()-1); ok2 {
					newLeaf.minPK = lo
					newLeaf.maxPK = hi
					newLeaf.hasPK = true
				}
			}
		}
		newLeaf.hcsBytes = buildLeafHCSBundles(tbl.schema, &newLeaf.view)
		tbl.leaves[i] = newLeaf
		compactedLeaves++
		totalLive += nLive
	}
	tbl.baseRows = totalLive
	for i := range tbl.sketches {
		tbl.sketches[i].dirty = true
	}
	return compactedLeaves, totalLive, nil
}

func findPKLeafLocked(tbl *sotaVPKTable, pk int64) (*sotaVPKLeaf, int) {
	if tbl.hasSortedIntPK {
		for _, leaf := range tbl.leaves {
			if leaf.hasPK && (pk < leaf.minPK || pk > leaf.maxPK) {
				continue
			}
			if row, ok := leaf.view.LookupInt64PK(pk); ok {
				return leaf, row
			}
		}
		return nil, -1
	}
	for _, leaf := range tbl.leaves {
		n := leaf.view.Rows()
		for r := range n {
			v, valid := leaf.view.GetInt64(0, r)
			if valid && v == pk {
				return leaf, r
			}
		}
	}
	return nil, -1
}

// ScanParquetInto executes a zero-copy columnar Parquet scan with predicate
// pruning into caller-reused dst/sc buffers (0 B/op, 0 allocs/op warm).

func (b *SOTASQLBridge) execInsert(stmt string) (*SOTASQLResult, error) {
	up := strings.ToUpper(stmt)
	if !strings.HasPrefix(up, "INSERT INTO ") {
		return nil, ErrSOTABridgeSyntax
	}
	valIdx := strings.Index(up, " VALUES ")
	if valIdx < 0 {
		return nil, ErrSOTABridgeSyntax
	}
	head := strings.TrimSpace(stmt[len("INSERT INTO "):valIdx])
	valsStr := strings.TrimSpace(stmt[valIdx+len(" VALUES "):])
	tableName := head
	var colNames []string
	if lp := strings.IndexByte(head, '('); lp >= 0 {
		rp := strings.LastIndexByte(head, ')')
		if rp < lp {
			return nil, ErrSOTABridgeSyntax
		}
		tableName = strings.TrimSpace(head[:lp])
		for _, c := range strings.Split(head[lp+1:rp], ",") {
			colNames = append(colNames, strings.ToLower(strings.TrimSpace(c)))
		}
	}
	tableName = strings.ToLower(tableName)
	valsStr = strings.TrimPrefix(valsStr, "(")
	valsStr = strings.TrimSuffix(valsStr, ")")
	rawVals := strings.Split(valsStr, ",")
	if len(rawVals) == 0 {
		return nil, ErrSOTABridgeSyntax
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	tbl := b.tableLocked(tableName)
	if tbl == nil {
		return nil, ErrSOTABridgeTableNotFound
	}
	// Build a 1-row VPK1 leaf and push +1 Z-set delta into subscribed IVM views.
	cols := make([]storeio.VPK1ColumnInput, len(tbl.schema.Cols))
	for i, c := range tbl.schema.Cols {
		switch c.Kind {
		case storeio.VPK1Int64:
			cols[i].Ints = []int64{0}
		case storeio.VPK1Float64:
			cols[i].Floats = []float64{0}
		case storeio.VPK1Bool:
			cols[i].Bools = []bool{false}
		case storeio.VPK1String:
			cols[i].Strings = [][]byte{nil}
		}
	}
	for i, rv := range rawVals {
		cIdx := i
		if len(colNames) > 0 {
			if i >= len(colNames) {
				break
			}
			var ok bool
			cIdx, ok = tbl.colIdx(colNames[i])
			if !ok {
				return nil, fmt.Errorf("%w: %s", ErrSOTABridgeColNotFound, colNames[i])
			}
		}
		if cIdx >= len(tbl.schema.Cols) {
			return nil, ErrSOTABridgeSyntax
		}
		tok := strings.TrimSpace(rv)
		switch tbl.schema.Cols[cIdx].Kind {
		case storeio.VPK1Int64:
			v, err := strconv.ParseInt(tok, 10, 64)
			if err != nil {
				return nil, err
			}
			cols[cIdx].Ints[0] = v
		case storeio.VPK1Float64:
			v, err := strconv.ParseFloat(tok, 64)
			if err != nil {
				return nil, err
			}
			cols[cIdx].Floats[0] = v
		case storeio.VPK1Bool:
			v, err := strconv.ParseBool(tok)
			if err != nil {
				return nil, err
			}
			cols[cIdx].Bools[0] = v
		case storeio.VPK1String:
			cols[cIdx].Strings[0] = []byte(unquoteSOTA(tok))
		}
	}
	leaf, err := buildSOTAVPKLeaf(tbl, cols)
	if err != nil {
		return nil, err
	}
	tbl.leaves = append(tbl.leaves, leaf)
	tbl.baseRows++
	for i := range tbl.sketches {
		tbl.sketches[i].dirty = true
	}
	engine := "dml1"
	if len(tbl.viewsAsA) > 0 || len(tbl.viewsAsB) > 0 {
		engine = "ivm1"
		for _, v := range tbl.viewsAsA {
			v.deltaA.Reset()
			v.deltaA.Insert(cols[v.joinColA].Ints[0], 0, cols[v.valColA].Ints[0])
			v.pipeline.Step(&v.deltaA, nil)
		}
		for _, v := range tbl.viewsAsB {
			v.deltaB.Reset()
			v.deltaB.Insert(cols[v.joinColB].Ints[0], cols[v.grpColB].Ints[0], 0)
			v.pipeline.Step(nil, &v.deltaB)
		}
	}
	return &SOTASQLResult{
		RowsAffected: 1,
		SnapshotTx:   b.txCounter,
		UsedEngine:   engine,
	}, nil
}

// --- Engine 3: DML1 MVCC UPDATE / DELETE / COMPACT ---

func (b *SOTASQLBridge) execCompact(stmt string) (*SOTASQLResult, error) {
	fields := strings.Fields(stmt)
	if len(fields) != 2 {
		return nil, ErrSOTABridgeSyntax
	}
	_, live, err := b.CompactTable(fields[1])
	if err != nil {
		return nil, err
	}
	return &SOTASQLResult{
		RowsAffected: int64(live),
		SnapshotTx:   b.CurrentTxID(),
		UsedEngine:   "dml1",
	}, nil
}

func (b *SOTASQLBridge) execUpdate(stmt string) (*SOTASQLResult, error) {
	up := strings.ToUpper(stmt)
	setIdx := strings.Index(up, " SET ")
	whereIdx := strings.Index(up, " WHERE ")
	if setIdx < 0 || whereIdx < setIdx {
		return nil, ErrSOTABridgeSyntax
	}
	tableName := strings.ToLower(strings.TrimSpace(stmt[len("UPDATE "):setIdx]))
	setPart := strings.TrimSpace(stmt[setIdx+len(" SET ") : whereIdx])
	wherePart := strings.TrimSpace(stmt[whereIdx+len(" WHERE "):])

	eqSet := strings.IndexByte(setPart, '=')
	eqWhere := strings.IndexByte(wherePart, '=')
	if eqSet <= 0 || eqWhere <= 0 {
		return nil, ErrSOTABridgeSyntax
	}
	colName := strings.ToLower(strings.TrimSpace(setPart[:eqSet]))
	newValStr := strings.TrimSpace(setPart[eqSet+1:])
	pkVal, err := strconv.ParseInt(strings.TrimSpace(wherePart[eqWhere+1:]), 10, 64)
	if err != nil {
		return nil, err
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	tbl := b.tableLocked(tableName)
	if tbl == nil {
		return nil, ErrSOTABridgeTableNotFound
	}
	colIdx, ok := tbl.colIdx(colName)
	if !ok {
		return nil, ErrSOTABridgeColNotFound
	}
	newVal, err := strconv.ParseInt(newValStr, 10, 64)
	if err != nil {
		return nil, err
	}
	txID, err := b.updateInt64Locked(tbl, pkVal, colIdx, newVal)
	if err != nil {
		return nil, err
	}
	return &SOTASQLResult{
		RowsAffected: 1,
		SnapshotTx:   txID,
		UsedEngine:   "dml1",
	}, nil
}

func (b *SOTASQLBridge) execDelete(stmt string) (*SOTASQLResult, error) {
	up := strings.ToUpper(stmt)
	if !strings.HasPrefix(up, "DELETE FROM ") {
		return nil, ErrSOTABridgeSyntax
	}
	whereIdx := strings.Index(up, " WHERE ")
	if whereIdx < 0 {
		return nil, ErrSOTABridgeSyntax
	}
	tableName := strings.ToLower(strings.TrimSpace(stmt[len("DELETE FROM "):whereIdx]))
	wherePart := strings.TrimSpace(stmt[whereIdx+len(" WHERE "):])
	eqWhere := strings.IndexByte(wherePart, '=')
	if eqWhere <= 0 {
		return nil, ErrSOTABridgeSyntax
	}
	pkVal, err := strconv.ParseInt(strings.TrimSpace(wherePart[eqWhere+1:]), 10, 64)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	tbl := b.tableLocked(tableName)
	if tbl == nil {
		return nil, ErrSOTABridgeTableNotFound
	}
	txID, err := b.deletePKLocked(tbl, pkVal)
	if err != nil {
		return nil, err
	}
	return &SOTASQLResult{
		RowsAffected: 1,
		SnapshotTx:   txID,
		UsedEngine:   "dml1",
	}, nil
}

func (b *SOTASQLBridge) execSelectFilterSum(tableName, selPart, wherePart string, snapTx uint64) (*SOTASQLResult, error) {
	b.mu.RLock()
	tbl := b.tableLocked(tableName)
	if tbl == nil {
		b.mu.RUnlock()
		return nil, ErrSOTABridgeTableNotFound
	}
	sumColIdx := 0
	cols := splitTopLevelComma(selPart)
	outNames := make([]string, len(cols))
	for i, c := range cols {
		tc := strings.TrimSpace(c)
		uc := strings.ToUpper(tc)
		if strings.HasPrefix(uc, "SUM(") && strings.HasSuffix(uc, ")") {
			cn := strings.ToLower(strings.TrimSpace(tc[strings.IndexByte(tc, '(')+1 : len(tc)-1]))
			idx, ok := tbl.colIdx(cn)
			if !ok {
				b.mu.RUnlock()
				return nil, ErrSOTABridgeColNotFound
			}
			sumColIdx = idx
			outNames[i] = "sum"
		} else {
			outNames[i] = "count"
		}
	}
	filterColIdx := 0
	lo := int64(-1 << 62)
	hi := int64(1<<62 - 1)
	if wherePart != "" {
		upW := strings.ToUpper(wherePart)
		idx := strings.Index(upW, " BETWEEN ")
		if idx <= 0 {
			b.mu.RUnlock()
			return nil, ErrSOTABridgeSyntax
		}
		fn := strings.ToLower(strings.TrimSpace(wherePart[:idx]))
		var ok bool
		filterColIdx, ok = tbl.colIdx(fn)
		if !ok {
			b.mu.RUnlock()
			return nil, ErrSOTABridgeColNotFound
		}
		rng := strings.TrimSpace(wherePart[idx+len(" BETWEEN "):])
		andIdx := strings.Index(strings.ToUpper(rng), " AND ")
		if andIdx <= 0 {
			b.mu.RUnlock()
			return nil, ErrSOTABridgeSyntax
		}
		var err error
		lo, err = strconv.ParseInt(strings.TrimSpace(rng[:andIdx]), 10, 64)
		if err != nil {
			b.mu.RUnlock()
			return nil, err
		}
		hi, err = strconv.ParseInt(strings.TrimSpace(rng[andIdx+5:]), 10, 64)
		if err != nil {
			b.mu.RUnlock()
			return nil, err
		}
	}
	b.mu.RUnlock()

	cnt, sum, ok := b.FilterSumMVCC(tableName, filterColIdx, lo, hi, sumColIdx, snapTx)
	if !ok {
		return nil, ErrSOTABridgeTableNotFound
	}
	row := make([]any, len(outNames))
	for i, n := range outNames {
		if n == "sum" {
			row[i] = sum
		} else {
			row[i] = cnt
		}
	}
	return &SOTASQLResult{
		Columns:    outNames,
		Rows:       [][]any{row},
		SnapshotTx: snapTx,
		UsedEngine: "dml1",
	}, nil
}

func (b *SOTASQLBridge) execSelectPoint(tableName, selPart, wherePart string, snapTx uint64) (*SOTASQLResult, error) {
	eqIdx := strings.IndexByte(wherePart, '=')
	if eqIdx <= 0 {
		return nil, ErrSOTABridgeSyntax
	}
	pk, err := strconv.ParseInt(strings.TrimSpace(wherePart[eqIdx+1:]), 10, 64)
	if err != nil {
		return nil, err
	}
	colName := strings.ToLower(strings.TrimSpace(selPart))
	b.mu.RLock()
	tbl := b.tableLocked(tableName)
	if tbl == nil {
		b.mu.RUnlock()
		return nil, ErrSOTABridgeTableNotFound
	}
	colIdx, ok := tbl.colIdx(colName)
	if !ok {
		b.mu.RUnlock()
		return nil, ErrSOTABridgeColNotFound
	}
	b.mu.RUnlock()

	alive, val, valid, found := b.GetInt64MVCC(tableName, pk, colIdx, snapTx)
	if !found || !alive {
		return &SOTASQLResult{
			Columns:    []string{colName},
			SnapshotTx: snapTx,
			UsedEngine: "dml1",
		}, nil
	}
	var cell any
	if valid {
		cell = val
	}
	return &SOTASQLResult{
		Columns:    []string{colName},
		Rows:       [][]any{{cell}},
		SnapshotTx: snapTx,
		UsedEngine: "dml1",
	}, nil
}
