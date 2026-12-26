//go:build !noext

package driver

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/parquet"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func (b *SOTASQLBridge) ScanParquetInto(
	r *parquet.ParquetReader,
	projCols []string,
	preds []parquet.ParquetPredicate,
	dst *parquet.ParquetBatch,
	sc *parquet.ParquetScratch,
) (parquet.ParquetScanStats, error) {
	return r.ScanParquetColumnsInto(projCols, preds, dst, sc)
}

// ApplyIVMDelta propagates (deltaA, deltaB) directly through the DBSP IVM1
// pipeline backing viewName in O(|deltaA| + |deltaB|) with 0 B/op, 0 allocs/op warm.

// --- Engine 1: COPY TO / COPY FROM / read_parquet ---

func (b *SOTASQLBridge) execCopy(stmt string) (*SOTASQLResult, error) {
	fields := strings.Fields(stmt)
	if len(fields) < 4 {
		return nil, ErrSOTABridgeSyntax
	}
	tableName := strings.ToLower(fields[1])
	dir := strings.ToUpper(fields[2])
	if dir != "TO" && dir != "FROM" {
		return nil, ErrSOTABridgeSyntax
	}
	rest := strings.TrimSpace(stmt[strings.Index(strings.ToUpper(stmt), " "+dir+" ")+len(dir)+2:])
	pathTok, optStr := splitPathAndOptions(rest)
	filePath := b.resolvePath(unquoteSOTA(pathTok))
	if dir == "TO" {
		return b.execCopyToParquet(tableName, filePath, optStr)
	}
	return b.execCopyFromParquet(tableName, filePath)
}

func splitPathAndOptions(rest string) (string, string) {
	rest = strings.TrimSpace(rest)
	if strings.HasPrefix(rest, "'") {
		end := -1
		for i := 1; i < len(rest); i++ {
			if rest[i] == '\'' {
				if i+1 < len(rest) && rest[i+1] == '\'' {
					i++
					continue
				}
				end = i
				break
			}
		}
		if end >= 0 {
			return rest[:end+1], strings.TrimSpace(rest[end+1:])
		}
	}
	parts := strings.SplitN(rest, " ", 2)
	if len(parts) == 2 {
		return parts[0], strings.TrimSpace(parts[1])
	}
	return rest, ""
}

func parseParquetCopyOptions(optStr string) (parquet.WriteOptions, int32, error) {
	opts := parquet.WriteOptions{
		RowGroupRows: 65536,
		WriteCRC:     true,
		CreatedBy:    "vibedb-sota-sql-bridge",
	}
	codec := parquet.CodecLZ4Raw
	s := strings.TrimSpace(optStr)
	if s == "" {
		return opts, codec, nil
	}
	if strings.HasPrefix(strings.ToUpper(s), "WITH") {
		s = strings.TrimSpace(s[4:])
	}
	s = strings.TrimPrefix(s, "(")
	s = strings.TrimSuffix(s, ")")
	for _, part := range strings.Split(s, ",") {
		kv := strings.Fields(strings.TrimSpace(part))
		if len(kv) != 2 {
			continue
		}
		switch strings.ToUpper(kv[0]) {
		case "ROW_GROUP_ROWS":
			n, err := strconv.Atoi(kv[1])
			if err != nil || n <= 0 {
				return opts, codec, fmt.Errorf("%w: invalid ROW_GROUP_ROWS %s", ErrSOTABridgeSyntax, kv[1])
			}
			opts.RowGroupRows = n
		case "CODEC":
			switch strings.ToUpper(unquoteSOTA(kv[1])) {
			case "UNCOMPRESSED":
				codec = parquet.CodecUncompressed
			case "SNAPPY":
				codec = parquet.CodecSnappy
			case "LZ4_RAW", "LZ4":
				codec = parquet.CodecLZ4Raw
			default:
				return opts, codec, fmt.Errorf("%w: unsupported CODEC %s", ErrSOTABridgeSyntax, kv[1])
			}
		}
	}
	return opts, codec, nil
}

func (b *SOTASQLBridge) execCopyToParquet(tableName, filePath, optStr string) (*SOTASQLResult, error) {
	opts, codec, err := parseParquetCopyOptions(optStr)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrSOTABridgeClosed
	}
	tbl := b.tableLocked(tableName)
	if tbl == nil {
		return nil, ErrSOTABridgeTableNotFound
	}
	snap := b.txCounter
	nCols := len(tbl.schema.Cols)
	pqSchema := parquet.Schema{Columns: make([]parquet.ColumnSchema, nCols)}
	pqCols := make([]parquet.ColumnInput, nCols)
	for c, col := range tbl.schema.Cols {
		var pt int32
		switch col.Kind {
		case storeio.VPK1Int64:
			pt = parquet.TypeInt64
		case storeio.VPK1Float64:
			pt = parquet.TypeDouble
		case storeio.VPK1Bool:
			pt = parquet.TypeBoolean
		case storeio.VPK1String:
			pt = parquet.TypeByteArr
		}
		pqSchema.Columns[c] = parquet.ColumnSchema{
			Name:     col.Name,
			Type:     pt,
			Optional: true,
			Codec:    codec,
		}
	}
	var strArena []byte
	type strRange struct {
		start, end int
		valid      bool
	}
	strRanges := make([][]strRange, nCols)
	var rowsExported int64
	for _, leaf := range tbl.leaves {
		nRows := leaf.view.Rows()
		for r := range nRows {
			if leaf.patch.IsDeletedAt(uint32(r), snap) {
				continue
			}
			rowsExported++
			for c, col := range tbl.schema.Cols {
				switch col.Kind {
				case storeio.VPK1Int64:
					_, v, valid := leaf.patch.GetInt64(&leaf.view, c, r, snap)
					pqCols[c].Int64s = append(pqCols[c].Int64s, v)
					pqCols[c].Valid = append(pqCols[c].Valid, valid)
				case storeio.VPK1Float64:
					_, v, valid := leaf.patch.GetFloat64(&leaf.view, c, r, snap)
					pqCols[c].Doubles = append(pqCols[c].Doubles, v)
					pqCols[c].Valid = append(pqCols[c].Valid, valid)
				case storeio.VPK1Bool:
					_, v, valid := leaf.patch.GetBool(&leaf.view, c, r, snap)
					pqCols[c].Bools = append(pqCols[c].Bools, v)
					pqCols[c].Valid = append(pqCols[c].Valid, valid)
				case storeio.VPK1String:
					start := len(strArena)
					var valid bool
					_, strArena, valid = leaf.patch.GetStringInto(&leaf.view, c, r, snap, strArena)
					strRanges[c] = append(strRanges[c], strRange{start: start, end: len(strArena), valid: valid})
					pqCols[c].Valid = append(pqCols[c].Valid, valid)
				}
			}
		}
	}
	for c, col := range tbl.schema.Cols {
		if col.Kind == storeio.VPK1String {
			bs := make([][]byte, int(rowsExported))
			for i, rg := range strRanges[c] {
				if rg.valid {
					bs[i] = strArena[rg.start:rg.end]
				}
			}
			pqCols[c].Bytes = bs
		}
	}
	b.pqBuf, err = parquet.WriteParquet(b.pqBuf[:0], pqSchema, pqCols, opts)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(filePath), 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filePath, b.pqBuf, 0o644); err != nil {
		return nil, err
	}
	return &SOTASQLResult{
		RowsAffected: rowsExported,
		SnapshotTx:   snap,
		UsedEngine:   "parquet",
	}, nil
}

func (b *SOTASQLBridge) execCopyFromParquet(tableName, filePath string) (*SOTASQLResult, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	pr, err := parquet.OpenParquetReader(f, fi.Size())
	if err != nil {
		return nil, err
	}
	meta := pr.Meta()
	proj := make([]string, len(meta.Schema.Columns))
	vpkCols := make([]storeio.VPK1ColSchema, len(meta.Schema.Columns))
	for i, c := range meta.Schema.Columns {
		proj[i] = c.Name
		var k storeio.VPK1ColKind
		switch c.Type {
		case parquet.TypeInt32, parquet.TypeInt64:
			k = storeio.VPK1Int64
		case parquet.TypeFloat, parquet.TypeDouble:
			k = storeio.VPK1Float64
		case parquet.TypeBoolean:
			k = storeio.VPK1Bool
		case parquet.TypeByteArr:
			k = storeio.VPK1String
		default:
			return nil, fmt.Errorf("sota-sql: unsupported parquet column type %d for %q", c.Type, c.Name)
		}
		vpkCols[i] = storeio.VPK1ColSchema{Name: c.Name, Kind: k}
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrSOTABridgeClosed
	}
	stats, err := pr.ScanParquetColumnsInto(proj, nil, &b.pqBatch, &b.pqScratch)
	if err != nil {
		return nil, err
	}
	tbl := b.tableLocked(tableName)
	if tbl == nil {
		sortedPK := len(vpkCols) > 0 && vpkCols[0].Kind == storeio.VPK1Int64 && isStrictlySortedInt64Batch(&b.pqBatch.Cols[0])
		tbl = newSOTAVPKTable(tableName, storeio.VPK1Schema{Cols: vpkCols}, sortedPK)
		b.setTableLocked(tableName, tbl)
	}
	inputs := make([]storeio.VPK1ColumnInput, len(tbl.schema.Cols))
	for i, col := range tbl.schema.Cols {
		cb := &b.pqBatch.Cols[i]
		switch col.Kind {
		case storeio.VPK1Int64:
			if cb.Type == parquet.TypeInt32 {
				ints := make([]int64, len(cb.Int32s))
				for j, v := range cb.Int32s {
					ints[j] = int64(v)
				}
				inputs[i].Ints = ints
			} else {
				inputs[i].Ints = cb.Int64s
			}
		case storeio.VPK1Float64:
			if cb.Type == parquet.TypeFloat {
				fs := make([]float64, len(cb.Floats))
				for j, v := range cb.Floats {
					fs[j] = float64(v)
				}
				inputs[i].Floats = fs
			} else {
				inputs[i].Floats = cb.Doubles
			}
		case storeio.VPK1Bool:
			inputs[i].Bools = cb.Bools
		case storeio.VPK1String:
			inputs[i].Strings = cb.Bytes
		}
		if cb.HasNull {
			inputs[i].Valid = cb.Valid
		}
	}
	leaf, err := buildSOTAVPKLeaf(tbl, inputs)
	if err != nil {
		return nil, err
	}
	tbl.leaves = append(tbl.leaves, leaf)
	tbl.baseRows += leaf.view.Rows()
	for i := range tbl.sketches {
		tbl.sketches[i].dirty = true
	}
	return &SOTASQLResult{
		RowsAffected: int64(b.pqBatch.NumRows),
		ScanStats:    stats,
		SnapshotTx:   b.txCounter,
		UsedEngine:   "parquet",
	}, nil
}

func isStrictlySortedInt64Batch(cb *parquet.ColumnBatch) bool {
	if cb.HasNull || cb.Len == 0 {
		return false
	}
	if cb.Type == parquet.TypeInt32 {
		for i := 1; i < len(cb.Int32s); i++ {
			if cb.Int32s[i] <= cb.Int32s[i-1] {
				return false
			}
		}
		return true
	}
	for i := 1; i < len(cb.Int64s); i++ {
		if cb.Int64s[i] <= cb.Int64s[i-1] {
			return false
		}
	}
	return true
}

func (b *SOTASQLBridge) execSelectParquet(selectPart, filePath, wherePart string) (*SOTASQLResult, error) {
	fullPath := b.resolvePath(unquoteSOTA(filePath))
	data, err := os.ReadFile(fullPath)
	if err != nil {
		return nil, err
	}
	pr, err := parquet.OpenParquetReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	meta := pr.Meta()
	var proj []string
	selTrim := strings.TrimSpace(selectPart)
	if selTrim == "*" {
		proj = make([]string, len(meta.Schema.Columns))
		for i, c := range meta.Schema.Columns {
			proj[i] = c.Name
		}
	} else {
		for _, p := range strings.Split(selTrim, ",") {
			proj = append(proj, strings.TrimSpace(p))
		}
	}
	preds, err := parseParquetPredicates(wherePart)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	stats, err := pr.ScanParquetColumnsInto(proj, preds, &b.pqBatch, &b.pqScratch)
	if err != nil {
		b.mu.Unlock()
		return nil, err
	}
	// Apply exact row-level filter matching pushed predicates (Parquet pruning is zone-map coarse).
	rows := make([][]any, 0, b.pqBatch.NumRows)
	var predColIdxBuf [8]int
	var predColIdx []int
	if len(preds) <= len(predColIdxBuf) {
		predColIdx = predColIdxBuf[:len(preds)]
	} else {
		predColIdx = make([]int, len(preds))
	}
	for pi, pr := range preds {
		idx := -1
		for i, name := range b.pqBatch.Names {
			if strings.EqualFold(name, pr.ColName) {
				idx = i
				break
			}
		}
		predColIdx[pi] = idx
	}
	for r := range b.pqBatch.NumRows {
		if !batchRowMatchesPreds(&b.pqBatch, predColIdx, r, preds) {
			continue
		}
		row := make([]any, len(proj))
		for c := range proj {
			row[c] = batchCellValue(&b.pqBatch.Cols[c], r)
		}
		rows = append(rows, row)
	}
	b.mu.Unlock()
	return &SOTASQLResult{
		Columns:    proj,
		Rows:       rows,
		ScanStats:  stats,
		UsedEngine: "parquet",
	}, nil
}

func parseParquetPredicates(wherePart string) ([]parquet.ParquetPredicate, error) {
	w := strings.TrimSpace(wherePart)
	if w == "" {
		return nil, nil
	}
	parts := splitByKeyword(w, "AND")
	preds := make([]parquet.ParquetPredicate, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		up := strings.ToUpper(p)
		if idx := strings.Index(up, " BETWEEN "); idx > 0 {
			col := strings.TrimSpace(p[:idx])
			rng := strings.TrimSpace(p[idx+len(" BETWEEN "):])
			upRng := strings.ToUpper(rng)
			andIdx := strings.Index(upRng, " AND ")
			if andIdx <= 0 {
				return nil, fmt.Errorf("%w: malformed BETWEEN: %s", ErrSOTABridgeSyntax, p)
			}
			lo, err := strconv.ParseInt(strings.TrimSpace(rng[:andIdx]), 10, 64)
			if err != nil {
				return nil, err
			}
			hi, err := strconv.ParseInt(strings.TrimSpace(rng[andIdx+5:]), 10, 64)
			if err != nil {
				return nil, err
			}
			preds = append(preds, parquet.ParquetPredicate{
				ColName: col, HasMin: true, HasMax: true, MinInt: lo, MaxInt: hi,
			})
			continue
		}
		if idx := strings.Index(p, ">="); idx > 0 {
			col := strings.TrimSpace(p[:idx])
			v, err := strconv.ParseInt(strings.TrimSpace(p[idx+2:]), 10, 64)
			if err != nil {
				return nil, err
			}
			preds = append(preds, parquet.ParquetPredicate{ColName: col, HasMin: true, MinInt: v})
			continue
		}
		if idx := strings.Index(p, "<="); idx > 0 {
			col := strings.TrimSpace(p[:idx])
			v, err := strconv.ParseInt(strings.TrimSpace(p[idx+2:]), 10, 64)
			if err != nil {
				return nil, err
			}
			preds = append(preds, parquet.ParquetPredicate{ColName: col, HasMax: true, MaxInt: v})
			continue
		}
		if idx := strings.Index(p, "="); idx > 0 {
			col := strings.TrimSpace(p[:idx])
			rhs := strings.TrimSpace(p[idx+1:])
			if strings.HasPrefix(rhs, "'") {
				s := []byte(unquoteSOTA(rhs))
				preds = append(preds, parquet.ParquetPredicate{
					ColName: col, HasMin: true, HasMax: true, MinStr: s, MaxStr: s,
				})
				continue
			}
			v, err := strconv.ParseInt(rhs, 10, 64)
			if err != nil {
				return nil, err
			}
			preds = append(preds, parquet.ParquetPredicate{
				ColName: col, HasMin: true, HasMax: true, MinInt: v, MaxInt: v,
			})
			continue
		}
		return nil, fmt.Errorf("%w: unsupported WHERE predicate: %s", ErrSOTABridgeSyntax, p)
	}
	return preds, nil
}

func splitByKeyword(s, kw string) []string {
	up := strings.ToUpper(s)
	tok := " " + kw + " "
	var out []string
	start := 0
	for i := 0; i+len(tok) <= len(s); i++ {
		if up[i:i+len(tok)] == tok {
			// Avoid splitting "BETWEEN x AND y" on its inner AND.
			prev := strings.ToUpper(s[start:i])
			if kw == "AND" && strings.Contains(prev, " BETWEEN ") && !strings.Contains(prev[strings.LastIndex(prev, " BETWEEN "):], " AND ") {
				// Look ahead for the next AND after this BETWEEN's AND.
				next := strings.Index(up[i+len(tok):], tok)
				if next < 0 {
					break
				}
				i = i + len(tok) + next
			}
			out = append(out, s[start:i])
			start = i + len(tok)
			i = start - 1
		}
	}
	out = append(out, s[start:])
	return out
}

func batchRowMatchesPreds(batch *parquet.ParquetBatch, predColIdx []int, row int, preds []parquet.ParquetPredicate) bool {
	for pi, pr := range preds {
		idx := predColIdx[pi]
		if idx < 0 {
			continue
		}
		cb := &batch.Cols[idx]
		if cb.HasNull && !cb.Valid[row] {
			return false
		}
		switch cb.Type {
		case parquet.TypeInt64:
			v := cb.Int64s[row]
			if pr.HasMin && v < pr.MinInt {
				return false
			}
			if pr.HasMax && v > pr.MaxInt {
				return false
			}
		case parquet.TypeInt32:
			v := int64(cb.Int32s[row])
			if pr.HasMin && v < pr.MinInt {
				return false
			}
			if pr.HasMax && v > pr.MaxInt {
				return false
			}
		case parquet.TypeByteArr:
			v := cb.Bytes[row]
			if pr.HasMin && bytes.Compare(v, pr.MinStr) < 0 {
				return false
			}
			if pr.HasMax && bytes.Compare(v, pr.MaxStr) > 0 {
				return false
			}
		}
	}
	return true
}

func batchCellValue(cb *parquet.ColumnBatch, row int) any {
	if cb.HasNull && !cb.Valid[row] {
		return nil
	}
	switch cb.Type {
	case parquet.TypeInt64:
		return cb.Int64s[row]
	case parquet.TypeInt32:
		return int64(cb.Int32s[row])
	case parquet.TypeDouble:
		return cb.Doubles[row]
	case parquet.TypeFloat:
		return float64(cb.Floats[row])
	case parquet.TypeBoolean:
		return cb.Bools[row]
	case parquet.TypeByteArr:
		cp := make([]byte, len(cb.Bytes[row]))
		copy(cp, cb.Bytes[row])
		return string(cp)
	default:
		return nil
	}
}

// --- Engine 2: DBSP IVM1 Incremental Views ---

// Syntax:
// CREATE INCREMENTAL VIEW <view> FROM <a> JOIN <b> [ON a.<c1> = b.<c2>] [GROUP BY <g>] [SUM <v>] [TOP <k>]
