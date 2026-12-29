package driver

import (
	"context"
	"encoding/binary"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/fastconv"
	"github.com/thesyncim/vibemem/memlife"
)

// CopyExportFormat selects the PostgreSQL COPY TO STDOUT wire format.
type CopyExportFormat uint8

const (
	CopyExportText CopyExportFormat = iota
	CopyExportCSV
	CopyExportBinary
)

const (
	// CopyExportFrameHeader reserves 5 bytes ('d' + uint32 length) at the front
	// of every flushed CopyData frame so pgwire writes frames with zero copy.
	CopyExportFrameHeader = 5
	// CopyExportFrameTarget is the target payload threshold per CopyData frame.
	CopyExportFrameTarget = 128 << 10

	copyExportBinSignature = "PGCOPY\n\xff\r\n\x00"
	copyExportJSONBVer     = 1
	copyExportPGEpochDays  = int64(10957) // days from 1970-01-01 to 2000-01-01
)

// CopyExportOptions configures a direct leaf-to-CopyData export.
type CopyExportOptions struct {
	Table   string
	Columns []string
	Format  CopyExportFormat
	Delim   byte
	Quote   byte
	Escape  byte
	NullStr string
	Header  bool
}

type copyExportColKind uint8

const (
	ceText copyExportColKind = iota
	ceInt2
	ceInt4
	ceInt8
	ceFloat4
	ceFloat8
	ceBool
	ceBytea
	ceUUID
	ceDate
	ceTimestamp
	ceTimestamptz
	ceJSON
	ceJSONB
)

type copyExportCol struct {
	name string
	path string
	kind copyExportColKind
}

// copyExportPreDict caches formatted, escaped, quoted, or binary-framed
// dictionary entries once per leaf (including trailing delimiter or newline).
type copyExportPreDict struct {
	data    []byte
	offsets []uint32
}

func (p *copyExportPreDict) reset() {
	p.data = p.data[:0]
	if cap(p.offsets) == 0 {
		p.offsets = make([]uint32, 1, 65)
	} else {
		p.offsets = p.offsets[:1]
	}
	p.offsets[0] = 0
}

func (p *copyExportPreDict) appendEntry(sc *copyExportScratch, raw []byte, kind copyExportColKind, opts CopyExportOptions, isLast bool, sep byte) error {
	var err error
	p.data, sc.tmp, sc.unescape, err = appendFormattedJSONField(p.data, sc.tmp, sc.unescape, raw, kind, opts, isLast, sep)
	if err != nil {
		return err
	}
	p.offsets = append(p.offsets, uint32(len(p.data)))
	return nil
}

type copyExportScratch struct {
	frame    []byte
	blocks   durable.ColumnBlockScratch
	preDict  []copyExportPreDict
	tmp      []byte
	unescape []byte
	rawPos   []int
	rawVals  [][]byte
	rawNull  []bool
}

var copyExportScratchPool = memlife.NewPool[copyExportScratch](func() *copyExportScratch {
	return &copyExportScratch{
		frame:    make([]byte, CopyExportFrameHeader, CopyExportFrameTarget+CopyExportFrameHeader+4096),
		tmp:      make([]byte, 0, 256),
		unescape: make([]byte, 0, 256),
	}
}, (*copyExportScratch).resetForPool)

func (sc *copyExportScratch) ensureCols(n int) {
	if cap(sc.preDict) < n {
		sc.preDict = make([]copyExportPreDict, n)
	} else {
		sc.preDict = sc.preDict[:n]
	}
	if cap(sc.rawPos) < n {
		sc.rawPos = make([]int, n)
		sc.rawVals = make([][]byte, n)
		sc.rawNull = make([]bool, n)
	} else {
		sc.rawPos = sc.rawPos[:n]
		sc.rawVals = sc.rawVals[:n]
		sc.rawNull = sc.rawNull[:n]
	}
}

func (sc *copyExportScratch) resetForPool() bool {
	if cap(sc.frame) > 2*CopyExportFrameTarget+CopyExportFrameHeader || cap(sc.preDict) > 1024 || sc.blocks.Bytes() > 8<<20 {
		return false
	}
	sc.blocks.Scrub()
	sc.frame = memlife.ReuseBytes(sc.frame, 2*CopyExportFrameTarget+CopyExportFrameHeader)[:CopyExportFrameHeader]
	sc.tmp = memlife.ReuseBytes(sc.tmp, 64<<10)
	sc.unescape = memlife.ReuseBytes(sc.unescape, 64<<10)
	sc.rawVals = memlife.ResetSlice(sc.rawVals[:cap(sc.rawVals)], 1024)
	budget := 4 << 20
	for i := range sc.preDict[:cap(sc.preDict)] {
		d := &sc.preDict[:cap(sc.preDict)][i]
		budget -= cap(d.data) + 4*cap(d.offsets)
		if budget < 0 {
			return false
		}
	}
	return true
}

func appendInt64Fast(dst []byte, v int64) []byte {
	return fastconv.AppendInt64(dst, v)
}

func (f *schemaFieldMeta) resolveCopyExportColKind() (copyExportColKind, bool) {
	fold := parserFoldBuffers.Get()
	defer parserFoldBuffers.Put(fold)
	rawSQL := fold.upper(strings.TrimSpace(f.SQLType))
	switch rawSQL {
	case "SMALLINT", "INT2", "SMALLSERIAL", "SERIAL2":
		return ceInt2, true
	case "INTEGER", "INT", "INT4", "SERIAL", "SERIAL4":
		return ceInt4, true
	case "BIGINT", "INT8", "BIGSERIAL", "SERIAL8":
		return ceInt8, true
	case "REAL", "FLOAT4":
		return ceFloat4, true
	case "DOUBLE PRECISION", "DOUBLE", "FLOAT", "FLOAT8":
		return ceFloat8, true
	case "BOOLEAN", "BOOL":
		return ceBool, true
	case "BYTEA":
		return ceBytea, true
	case "UUID":
		return ceUUID, true
	case "DATE":
		return ceDate, true
	case "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE":
		return ceTimestamp, true
	case "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE":
		return ceTimestamptz, true
	case "JSON":
		return ceJSON, true
	case "JSONB":
		return ceJSONB, true
	case "TEXT", "VARCHAR", "CHARACTER VARYING", "CHAR", "CHARACTER", "BPCHAR", "NAME":
		return ceText, true
	case "":
		switch storeType := store.SchemaType(f.Types) &^ store.SchemaNull; storeType {
		case store.SchemaInteger:
			return ceInt8, true
		case store.SchemaNumber, store.SchemaInteger | store.SchemaNumber:
			return ceFloat8, true
		case store.SchemaBool:
			return ceBool, true
		case store.SchemaString:
			return ceText, true
		default:
			return 0, false
		}
	default:
		if kind, _ := modifiedSQLType(rawSQL); kind == typedVarchar || kind == typedBPChar {
			return ceText, true
		}
		switch sqlast.ClassifyTimestampSQLType(rawSQL) {
		case sqlast.TimestampTypeWithTZ:
			return ceTimestamptz, true
		case sqlast.TimestampTypeNoTZ:
			return ceTimestamp, true
		}
		return 0, false
	}
}

func appendLowerASCII(dst []byte, s string) []byte {
	for i := range len(s) {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst = append(dst, c)
	}
	return dst
}

func (meta *tableMeta) resolveCopyExportCols(requested []string) ([]copyExportCol, []string, bool) {
	if meta == nil || meta.Schema == nil || len(meta.Schema.Fields) == 0 {
		return nil, nil, false
	}
	nFields := len(meta.Schema.Fields)
	const linearLimit = 32
	var byName bytemap.Table[int]
	var lowerBuf [128]byte
	useMap := nFields > linearLimit
	if useMap {
		byName.Reserve(nFields)
	}
	for i := range nFields {
		f := &meta.Schema.Fields[i]
		name := strings.TrimPrefix(f.Path, "/")
		if name == "" || strings.ContainsRune(name, '/') {
			return nil, nil, false
		}
		if f.GeneratedExpr != "" {
			return nil, nil, false
		}
		if useMap {
			key := appendLowerASCII(lowerBuf[:0], name)
			byName.Put(key, i)
		}
	}
	var idxBuf [32]int
	var idxs []int
	if len(requested) == 0 {
		if nFields <= len(idxBuf) {
			idxs = idxBuf[:nFields]
		} else {
			idxs = make([]int, nFields)
		}
		for i := range idxs {
			idxs[i] = i
		}
	} else {
		if len(requested) <= len(idxBuf) {
			idxs = idxBuf[:len(requested)]
		} else {
			idxs = make([]int, len(requested))
		}
		for i, name := range requested {
			if useMap {
				key := appendLowerASCII(lowerBuf[:0], name)
				idx, ok := byName.Get(key)
				if !ok {
					return nil, nil, false
				}
				idxs[i] = idx
			} else {
				found := -1
				for j := range nFields {
					fname := strings.TrimPrefix(meta.Schema.Fields[j].Path, "/")
					if strings.EqualFold(fname, name) {
						found = j
						break
					}
				}
				if found < 0 {
					return nil, nil, false
				}
				idxs[i] = found
			}
		}
	}
	cols := make([]copyExportCol, len(idxs))
	paths := make([]string, len(idxs))
	for i, idx := range idxs {
		f := &meta.Schema.Fields[idx]
		kind, ok := f.resolveCopyExportColKind()
		if !ok {
			return nil, nil, false
		}
		name := strings.TrimPrefix(f.Path, "/")
		cols[i] = copyExportCol{name: name, path: f.Path, kind: kind}
		paths[i] = f.Path
	}
	return cols, paths, true
}

func beginCopyDirectExport(
	cols []copyExportCol,
	opts CopyExportOptions,
	begin func(numCols int, binary bool) error,
	flushFrame func(frame []byte) error,
) (*copyExportScratch, copyDirectEmitter, error) {
	sc := copyExportScratchPool.Get()
	sc.ensureCols(len(cols))
	exp := newCopyDirectEmitter(cols, opts, sc, flushFrame)
	if err := begin(len(cols), opts.Format == CopyExportBinary); err != nil {
		copyExportScratchPool.Put(sc)
		return nil, exp, err
	}
	if err := exp.writeStreamHeader(); err != nil {
		sc.frame = exp.frame
		copyExportScratchPool.Put(sc)
		return nil, exp, err
	}
	return sc, exp, nil
}

// ExportCopyDirect streams a plain table directly from compressed durable leaf
// ColumnBlocks (or columnar memoryColumns) into 128 KiB PostgreSQL CopyData
// frames without SQL parsing, planning, BackendRows, query.Cell boxing, or JSON
// document materialization.
//
// Returns handled=false (without invoking begin or flushFrame) whenever the
// request cannot take the direct path (active transaction, view, RLS, columnar
// table, generated columns, triggers, or unsupported types) so the caller falls
// back cleanly to standard COPY TO STDOUT with identical output.
func (s *Session) ExportCopyDirect(
	ctx context.Context,
	opts CopyExportOptions,
	begin func(numCols int, binary bool) error,
	flushFrame func(frame []byte) error,
) (int64, bool, error) {
	if s == nil || s.conn == nil || s.state != SessionIdle || s.conn.tx != nil || s.current != nil {
		return 0, false, nil
	}
	if opts.Table == "" || begin == nil || flushFrame == nil {
		return 0, false, nil
	}
	c := s.conn
	var fold foldBuffer
	tableKey := fold.lower(opts.Table)
	// Temp tables (or :memory: DBs) take the direct memoryColumns fast path when eligible.
	if c.temps != nil {
		if tt := c.temps.tables.get(tableKey); tt != nil {
			return exportMemoryCopyDirect(ctx, tt, opts, begin, flushFrame)
		}
		if c.temps.views != nil && c.temps.views.get(tableKey) != nil {
			return 0, false, nil
		}
	}
	if c.db == nil {
		return 0, false, nil
	}

	d := c.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return 0, true, err
	}
	if d.closed {
		d.mu.RUnlock()
		return 0, true, ErrDatabaseClosed
	}
	if d.catalog.Views != nil && d.catalog.Views.get(tableKey) != nil {
		d.mu.RUnlock()
		return 0, false, nil
	}
	t := d.tables.get(tableKey)
	if t == nil || t.collection == nil || t.meta == nil || t.isColumnar() ||
		t.meta.MaterializedView != nil ||
		len(t.meta.Triggers) != 0 || t.meta.hasGeneratedColumns() {
		d.mu.RUnlock()
		return 0, false, nil
	}
	cols, paths, ok := t.meta.resolveCopyExportCols(opts.Columns)
	if !ok {
		d.mu.RUnlock()
		return 0, false, nil
	}
	var snap durable.Snapshot
	if err := t.collection.SnapshotIntoExclusive(&snap); err != nil {
		d.mu.RUnlock()
		return 0, false, nil
	}
	d.mu.RUnlock()
	defer func() { _ = snap.Close() }()

	if !snap.HasDocumentLeaves() {
		return 0, false, nil
	}
	pf, err := durable.NewProjectionFilter(paths)
	if err != nil {
		return 0, false, nil
	}

	sc, exp, err := beginCopyDirectExport(cols, opts, begin, flushFrame)
	if err != nil {
		return 0, true, err
	}
	defer copyExportScratchPool.Put(sc)

	_, err = snap.VisitColumnBlocks(
		pf,
		nil,
		nil,
		false,
		-1,
		0,
		nil,
		&sc.blocks,
		exp.emitLeaf,
		exp.emitRawFallback,
	)
	sc.frame = exp.frame
	if err != nil {
		return exp.rows, true, err
	}
	if err := exp.finish(); err != nil {
		return exp.rows, true, err
	}
	return exp.rows, true, nil
}

func exportMemoryCopyDirect(
	ctx context.Context,
	tt *tempTable,
	opts CopyExportOptions,
	begin func(numCols int, binary bool) error,
	flushFrame func(frame []byte) error,
) (int64, bool, error) {
	if tt == nil || tt.materialization != nil || tt.meta == nil ||
		len(tt.meta.Triggers) != 0 || tt.meta.hasGeneratedColumns() ||
		tt.rows.columns == nil {
		return 0, false, nil
	}
	cols, _, ok := tt.meta.resolveCopyExportCols(opts.Columns)
	if !ok {
		return 0, false, nil
	}
	mc := tt.rows.columns
	var ordBuf [32]int
	var colOrdinals []int
	if len(cols) <= len(ordBuf) {
		colOrdinals = ordBuf[:len(cols)]
	} else {
		colOrdinals = make([]int, len(cols))
	}
	for i, col := range cols {
		ord := mc.index(col.name)
		if ord < 0 {
			return 0, false, nil
		}
		colOrdinals[i] = ord
	}

	sc, exp, err := beginCopyDirectExport(cols, opts, begin, flushFrame)
	if err != nil {
		return 0, true, err
	}
	defer copyExportScratchPool.Put(sc)

	// Pre-format every memoryDictionary column ONCE across the whole table.
	numCols := len(cols)
	for ci, ord := range colOrdinals {
		f := &mc.fields[ord]
		if f.text == nil {
			continue
		}
		pd := &sc.preDict[ci]
		pd.reset()
		isLast, sep := copyExportColSep(ci, numCols, opts.Delim)
		for di := range f.text.values {
			cell := f.text.values[di]
			var raw []byte
			if !cell.IsNull() {
				raw = cell.Payload()
				if raw == nil {
					sc.tmp = cell.AppendJSON(sc.tmp[:0])
					raw = sc.tmp
				}
			}
			if err := pd.appendEntry(sc, raw, cols[ci].kind, opts, isLast, sep); err != nil {
				sc.frame = exp.frame
				return exp.rows, true, err
			}
		}
	}

	count := tt.rows.count
	first := tt.rows.first
	var fcBuf [2]byte
	binary.BigEndian.PutUint16(fcBuf[:], uint16(numCols))
	for r := range count {
		if r&4095 == 0 {
			if err := ctx.Err(); err != nil {
				sc.frame = exp.frame
				return exp.rows, true, err
			}
		}
		if opts.Format == CopyExportBinary {
			exp.frame = append(exp.frame, fcBuf[:]...)
		}
		for ci, ord := range colOrdinals {
			f := &mc.fields[ord]
			if f.text != nil {
				code := f.code(r)
				pd := &sc.preDict[ci]
				exp.frame = append(exp.frame, pd.data[pd.offsets[code]:pd.offsets[code+1]]...)
				continue
			}
			v := mc.integer(ord, r, first)
			if opts.Format == CopyExportBinary {
				exp.frame = appendBinaryInt(exp.frame, v, cols[ci].kind)
			} else {
				exp.frame = appendInt64Fast(exp.frame, v)
				_, sep := copyExportColSep(ci, numCols, opts.Delim)
				exp.frame = append(exp.frame, sep)
			}
		}
		exp.rows++
		if err := exp.flushIfFull(); err != nil {
			sc.frame = exp.frame
			return exp.rows, true, err
		}
	}
	sc.frame = exp.frame
	if err := exp.finish(); err != nil {
		return exp.rows, true, err
	}
	return exp.rows, true, nil
}
