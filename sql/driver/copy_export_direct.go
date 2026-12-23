package driver

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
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
	isNull  []bool
}

func (p *copyExportPreDict) reset() {
	p.data = p.data[:0]
	if cap(p.offsets) == 0 {
		p.offsets = make([]uint32, 1, 65)
	} else {
		p.offsets = p.offsets[:1]
	}
	p.offsets[0] = 0
	p.isNull = p.isNull[:0]
}

type copyExportScratch struct {
	frame    []byte
	blocks   durable.ColumnBlockScratch
	preDict  []copyExportPreDict
	tmp      []byte
	unescape []byte
	nullIdx  []bool
	rawPos   []int
	rawVals  [][]byte
	rawNull  []bool
}

var copyExportScratchPool = sync.Pool{
	New: func() any {
		return &copyExportScratch{
			frame:    make([]byte, CopyExportFrameHeader, CopyExportFrameTarget+CopyExportFrameHeader+4096),
			tmp:      make([]byte, 0, 256),
			unescape: make([]byte, 0, 256),
		}
	},
}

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

func releaseCopyExportScratch(sc *copyExportScratch) {
	if sc == nil {
		return
	}
	sc.frame = sc.frame[:CopyExportFrameHeader]
	sc.tmp = sc.tmp[:0]
	sc.unescape = sc.unescape[:0]
	clear(sc.rawVals)
	if cap(sc.frame) <= (CopyExportFrameTarget*2)+CopyExportFrameHeader {
		copyExportScratchPool.Put(sc)
	}
}

// itoa100 is an L1-resident two-digit lookup table for fast integer formatting.
const itoa100 = "00010203040506070809" +
	"10111213141516171819" +
	"20212223242526272829" +
	"30313233343536373839" +
	"40414243444546474849" +
	"50515253545556575859" +
	"60616263646566676869" +
	"70717273747576777879" +
	"80818283848586878889" +
	"90919293949596979899"

func appendInt64Fast(dst []byte, v int64) []byte {
	var u uint64
	neg := v < 0
	if neg {
		u = uint64(-v)
	} else {
		u = uint64(v)
	}
	if u < 10 {
		if neg {
			return append(dst, '-', byte('0'+u))
		}
		return append(dst, byte('0'+u))
	}
	var buf [20]byte
	i := len(buf)
	for u >= 100 {
		q := u / 100
		r := (u - q*100) * 2
		u = q
		i -= 2
		buf[i] = itoa100[r]
		buf[i+1] = itoa100[r+1]
	}
	if u >= 10 {
		r := u * 2
		i -= 2
		buf[i] = itoa100[r]
		buf[i+1] = itoa100[r+1]
	} else {
		i--
		buf[i] = byte('0' + u)
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return append(dst, buf[i:]...)
}

func resolveCopyExportColKind(f *schemaFieldMeta) (copyExportColKind, bool) {
	rawSQL := strings.ToUpper(strings.TrimSpace(f.SQLType))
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
		if sqlast.ClassifyTimestampSQLType(rawSQL) == sqlast.TimestampTypeWithTZ {
			return ceTimestamptz, true
		}
		if sqlast.ClassifyTimestampSQLType(rawSQL) == sqlast.TimestampTypeNoTZ {
			return ceTimestamp, true
		}
		return 0, false
	}
}

func resolveCopyExportCols(meta *tableMeta, requested []string) ([]copyExportCol, []string, bool) {
	if meta == nil || meta.Schema == nil || len(meta.Schema.Fields) == 0 {
		return nil, nil, false
	}
	byName := make(map[string]int, len(meta.Schema.Fields))
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		name := strings.TrimPrefix(f.Path, "/")
		if name == "" || strings.ContainsRune(name, '/') {
			return nil, nil, false
		}
		if f.GeneratedExpr != "" {
			return nil, nil, false
		}
		byName[strings.ToLower(name)] = i
	}
	var idxs []int
	if len(requested) == 0 {
		idxs = make([]int, len(meta.Schema.Fields))
		for i := range idxs {
			idxs[i] = i
		}
	} else {
		idxs = make([]int, len(requested))
		for i, name := range requested {
			idx, ok := byName[strings.ToLower(name)]
			if !ok {
				return nil, nil, false
			}
			idxs[i] = idx
		}
	}
	cols := make([]copyExportCol, len(idxs))
	paths := make([]string, len(idxs))
	for i, idx := range idxs {
		f := &meta.Schema.Fields[idx]
		kind, ok := resolveCopyExportColKind(f)
		if !ok {
			return nil, nil, false
		}
		name := strings.TrimPrefix(f.Path, "/")
		cols[i] = copyExportCol{name: name, path: f.Path, kind: kind}
		paths[i] = f.Path
	}
	return cols, paths, true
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
	tableKey := strings.ToLower(opts.Table)
	// Temp tables (or :memory: DBs) take the direct memoryColumns fast path when eligible.
	if c.temps != nil {
		if tt := c.temps.tables[tableKey]; tt != nil {
			return exportMemoryCopyDirect(ctx, tt, opts, begin, flushFrame)
		}
		if c.temps.views != nil && c.temps.views[tableKey] != nil {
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
	if d.catalog.Views != nil && d.catalog.Views[tableKey] != nil {
		d.mu.RUnlock()
		return 0, false, nil
	}
	t := d.tables[tableKey]
	if t == nil || t.collection == nil || t.meta == nil || t.isColumnar() ||
		t.meta.MaterializedView != nil ||
		len(t.meta.Triggers) != 0 || hasGeneratedColumns(t.meta) {
		d.mu.RUnlock()
		return 0, false, nil
	}
	cols, paths, ok := resolveCopyExportCols(t.meta, opts.Columns)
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

	sc := copyExportScratchPool.Get().(*copyExportScratch)
	sc.ensureCols(len(cols))
	defer releaseCopyExportScratch(sc)

	exp := copyDirectEmitter{
		cols:       cols,
		opts:       opts,
		sc:         sc,
		flushFrame: flushFrame,
		frame:      sc.frame[:CopyExportFrameHeader],
	}
	if err := begin(len(cols), opts.Format == CopyExportBinary); err != nil {
		return 0, true, err
	}
	if err := exp.writeStreamHeader(); err != nil {
		return exp.rows, true, err
	}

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
		len(tt.meta.Triggers) != 0 || hasGeneratedColumns(tt.meta) ||
		tt.rows.columns == nil {
		return 0, false, nil
	}
	cols, _, ok := resolveCopyExportCols(tt.meta, opts.Columns)
	if !ok {
		return 0, false, nil
	}
	mc := tt.rows.columns
	colOrdinals := make([]int, len(cols))
	for i, col := range cols {
		ord := mc.index(col.name)
		if ord < 0 {
			return 0, false, nil
		}
		colOrdinals[i] = ord
	}

	sc := copyExportScratchPool.Get().(*copyExportScratch)
	sc.ensureCols(len(cols))
	defer releaseCopyExportScratch(sc)

	exp := copyDirectEmitter{
		cols:       cols,
		opts:       opts,
		sc:         sc,
		flushFrame: flushFrame,
		frame:      sc.frame[:CopyExportFrameHeader],
	}
	if err := begin(len(cols), opts.Format == CopyExportBinary); err != nil {
		return 0, true, err
	}
	if err := exp.writeStreamHeader(); err != nil {
		return exp.rows, true, err
	}

	// Pre-format every memoryDictionary column ONCE across the whole table.
	numCols := len(cols)
	for ci, ord := range colOrdinals {
		f := &mc.fields[ord]
		if f.text == nil {
			continue
		}
		pd := &sc.preDict[ci]
		pd.reset()
		sep := opts.Delim
		if ci == numCols-1 {
			sep = '\n'
		}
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
			var err error
			pd.data, sc.tmp, sc.unescape, err = appendFormattedJSONField(pd.data, sc.tmp, sc.unescape, raw, cols[ci].kind, opts, ci == numCols-1, sep)
			if err != nil {
				sc.frame = exp.frame
				return exp.rows, true, err
			}
			pd.offsets = append(pd.offsets, uint32(len(pd.data)))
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
				if ci == numCols-1 {
					exp.frame = append(exp.frame, '\n')
				} else {
					exp.frame = append(exp.frame, opts.Delim)
				}
			}
		}
		exp.rows++
		if len(exp.frame) >= CopyExportFrameTarget+CopyExportFrameHeader {
			if err := exp.flush(); err != nil {
				sc.frame = exp.frame
				return exp.rows, true, err
			}
		}
	}
	sc.frame = exp.frame
	if err := exp.finish(); err != nil {
		return exp.rows, true, err
	}
	return exp.rows, true, nil
}

type copyDirectEmitter struct {
	cols          []copyExportCol
	opts          CopyExportOptions
	sc            *copyExportScratch
	flushFrame    func(frame []byte) error
	frame         []byte
	rows          int64
	hasLastDate   bool
	lastDate      [10]byte
	lastDayBaseUs int64
}

func (e *copyDirectEmitter) flush() error {
	if len(e.frame) <= CopyExportFrameHeader {
		return nil
	}
	if err := e.flushFrame(e.frame); err != nil {
		return err
	}
	e.frame = e.frame[:CopyExportFrameHeader]
	return nil
}

func (e *copyDirectEmitter) writeStreamHeader() error {
	if e.opts.Format == CopyExportBinary {
		e.frame = append(e.frame, copyExportBinSignature...)
		e.frame = append(e.frame, 0, 0, 0, 0, 0, 0, 0, 0)
		return nil
	}
	if !e.opts.Header {
		return nil
	}
	for i, col := range e.cols {
		if i > 0 {
			e.frame = append(e.frame, e.opts.Delim)
		}
		if e.opts.Format == CopyExportCSV {
			e.frame = appendCopyCSVDirect(e.frame, byteview.Bytes(col.name), e.opts)
		} else {
			e.frame = appendCopyTextDirect(e.frame, byteview.Bytes(col.name), e.opts.Delim)
		}
	}
	e.frame = append(e.frame, '\n')
	return nil
}

func (e *copyDirectEmitter) finish() error {
	if e.opts.Format == CopyExportBinary {
		e.frame = append(e.frame, 0xff, 0xff)
	}
	return e.flush()
}

func (e *copyDirectEmitter) emitLeaf(rows int, blocks []storeio.ColumnBlock) error {
	numCols := len(e.cols)
	sc := e.sc
	// Fail closed on nested shape columns if encountered.
	for c := range numCols {
		if blocks[c].Kind == storeio.ColumnBlockShape {
			return errCopyDirectUnsupportedShape
		}
	}

	// Pre-format every dictionary column ONCE per leaf (including trailing delim/newline).
	for c := range numCols {
		blk := &blocks[c]
		if blk.Kind != storeio.ColumnBlockDict {
			continue
		}
		pd := &sc.preDict[c]
		pd.reset()
		sep := e.opts.Delim
		isLast := c == numCols-1
		if isLast {
			sep = '\n'
		}
		for _, entry := range blk.Entries {
			var err error
			pd.data, sc.tmp, sc.unescape, err = appendFormattedJSONField(pd.data, sc.tmp, sc.unescape, entry, e.cols[c].kind, e.opts, isLast, sep)
			if err != nil {
				return err
			}
			pd.offsets = append(pd.offsets, uint32(len(pd.data)))
		}
	}

	// Dense value cursor per column (ColumnBlock values omit rows with Nulls bit set).
	var posBuf [32]int
	var valPos []int
	if numCols <= len(posBuf) {
		valPos = posBuf[:numCols]
	} else {
		valPos = sc.rawPos[:numCols]
		clear(valPos)
	}

	isBinary := e.opts.Format == CopyExportBinary
	var fcBuf [2]byte
	binary.BigEndian.PutUint16(fcBuf[:], uint16(numCols))
	if isBinary && rows > 0 {
		e.frame = slices.Grow(e.frame, min(rows*(2+numCols*12), CopyExportFrameTarget))
	}

	for r := range rows {
		if isBinary {
			e.frame = append(e.frame, fcBuf[:]...)
		}
		for c := range numCols {
			blk := &blocks[c]
			isLast := c == numCols-1
			sep := e.opts.Delim
			if isLast {
				sep = '\n'
			}
			if blk.Kind == storeio.ColumnBlockMissing || (blk.Nulls != nil && (blk.Nulls[r>>6]&(uint64(1)<<(uint(r)&63))) != 0) {
				e.frame = appendCopyNull(e.frame, e.opts, isLast, sep)
				continue
			}
			vi := valPos[c]
			valPos[c] = vi + 1
			switch blk.Kind {
			case storeio.ColumnBlockDict:
				code := blk.Codes[vi]
				pd := &sc.preDict[c]
				e.frame = append(e.frame, pd.data[pd.offsets[code]:pd.offsets[code+1]]...)
			case storeio.ColumnBlockInts:
				if isBinary {
					e.frame = appendBinaryInt(e.frame, blk.Ints[vi], e.cols[c].kind)
				} else {
					e.frame = appendInt64Fast(e.frame, blk.Ints[vi])
					e.frame = append(e.frame, sep)
				}
			case storeio.ColumnBlockDigits:
				// Build digits string directly into sc.tmp, then format.
				sc.tmp = appendDigitsJSON(sc.tmp[:0], blk.Prefix, blk.Suffix, blk.Width, blk.Ints[vi])
				var err error
				e.frame, sc.tmp, sc.unescape, err = appendFormattedJSONField(e.frame, sc.tmp, sc.unescape, sc.tmp, e.cols[c].kind, e.opts, isLast, sep)
				if err != nil {
					return err
				}
			case storeio.ColumnBlockJSON:
				sp := blk.Spans[vi]
				raw := blk.Data[sp.Start:sp.End]
				var err error
				if isBinary {
					e.frame, sc.tmp, sc.unescape, err = e.appendBinaryJSONFieldCached(e.frame, sc.tmp, sc.unescape, raw, e.cols[c].kind)
				} else {
					e.frame, sc.tmp, sc.unescape, err = appendFormattedJSONField(e.frame, sc.tmp, sc.unescape, raw, e.cols[c].kind, e.opts, isLast, sep)
				}
				if err != nil {
					return err
				}
			}
		}
		e.rows++
		if len(e.frame) >= CopyExportFrameTarget+CopyExportFrameHeader {
			if err := e.flush(); err != nil {
				return err
			}
		}
	}
	return nil
}

var errCopyDirectUnsupportedShape = errors.New("vibedb: unsupported column shape in direct COPY export")

// emitRawFallback handles rare non-native or overflow rows encountered inside a
// durable table without losing a single row or altering output parity.
func (e *copyDirectEmitter) emitRawFallback(raw []byte) error {
	idx, poolBuf, err := buildPooledJSONIndex(raw)
	if err != nil {
		return err
	}
	defer releasePooledJSONIndex(poolBuf)
	iter, isObj := idx.Root().ObjectIter()
	if !isObj {
		return errors.New("vibedb: expected JSON object row in COPY export")
	}
	sc := e.sc
	numCols := len(e.cols)
	for i := range numCols {
		sc.rawVals[i] = nil
		sc.rawNull[i] = true
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	for {
		k, v, ok := iter.NextRaw()
		if !ok {
			break
		}
		kb, clean := k.StringBytes()
		if !clean {
			keyText, _, err = k.AppendText(keyText[:0])
			if err != nil {
				return err
			}
			kb = keyText
		}
		for i := range numCols {
			if string(kb) == e.cols[i].name {
				sc.rawVals[i] = v.Src
				sc.rawNull[i] = bytes.Equal(v.Src, jsonNullBytes)
				break
			}
		}
	}
	if e.opts.Format == CopyExportBinary {
		var fcBuf [2]byte
		binary.BigEndian.PutUint16(fcBuf[:], uint16(numCols))
		e.frame = append(e.frame, fcBuf[:]...)
	}
	for c := range numCols {
		isLast := c == numCols-1
		sep := e.opts.Delim
		if isLast {
			sep = '\n'
		}
		if sc.rawNull[c] {
			e.frame = appendCopyNull(e.frame, e.opts, isLast, sep)
			continue
		}
		e.frame, sc.tmp, sc.unescape, err = appendFormattedJSONField(e.frame, sc.tmp, sc.unescape, sc.rawVals[c], e.cols[c].kind, e.opts, isLast, sep)
		if err != nil {
			return err
		}
	}
	e.rows++
	if len(e.frame) >= CopyExportFrameTarget+CopyExportFrameHeader {
		return e.flush()
	}
	return nil
}

func appendCopyNull(dst []byte, opts CopyExportOptions, isLast bool, sep byte) []byte {
	if opts.Format == CopyExportBinary {
		return append(dst, 0xff, 0xff, 0xff, 0xff)
	}
	dst = append(dst, opts.NullStr...)
	return append(dst, sep)
}

func appendBinaryInt(dst []byte, v int64, kind copyExportColKind) []byte {
	switch kind {
	case ceInt2:
		var b [6]byte
		binary.BigEndian.PutUint32(b[0:4], 2)
		binary.BigEndian.PutUint16(b[4:6], uint16(int16(v)))
		return append(dst, b[:]...)
	case ceInt4:
		var b [8]byte
		binary.BigEndian.PutUint32(b[0:4], 4)
		binary.BigEndian.PutUint32(b[4:8], uint32(int32(v)))
		return append(dst, b[:]...)
	case ceFloat4:
		var b [8]byte
		binary.BigEndian.PutUint32(b[0:4], 4)
		binary.BigEndian.PutUint32(b[4:8], math.Float32bits(float32(v)))
		return append(dst, b[:]...)
	case ceFloat8:
		var b [12]byte
		binary.BigEndian.PutUint32(b[0:4], 8)
		binary.BigEndian.PutUint64(b[4:12], math.Float64bits(float64(v)))
		return append(dst, b[:]...)
	default:
		var b [12]byte
		binary.BigEndian.PutUint32(b[0:4], 8)
		binary.BigEndian.PutUint64(b[4:12], uint64(v))
		return append(dst, b[:]...)
	}
}

func appendDigitsJSON(dst, prefix, suffix []byte, width int, v int64) []byte {
	dst = append(dst, prefix...)
	var buf [20]byte
	pos := len(buf)
	u := uint64(v)
	for u > 0 {
		pos--
		buf[pos] = byte('0' + u%10)
		u /= 10
	}
	for len(buf)-pos < width {
		pos--
		buf[pos] = '0'
	}
	dst = append(dst, buf[pos:]...)
	return append(dst, suffix...)
}

func appendFormattedJSONField(
	dst, tmp, unescape, raw []byte,
	kind copyExportColKind,
	opts CopyExportOptions,
	isLast bool,
	sep byte,
) ([]byte, []byte, []byte, error) {
	if len(raw) == 0 || bytes.Equal(raw, jsonNullBytes) {
		return appendCopyNull(dst, opts, isLast, sep), tmp, unescape, nil
	}

	// Binary format encoding.
	if opts.Format == CopyExportBinary {
		var err error
		dst, tmp, unescape, err = appendBinaryJSONField(dst, tmp, unescape, raw, kind)
		return dst, tmp, unescape, err
	}

	// TEXT / CSV format encoding with raw canonical numeric passthrough.
	var val []byte
	switch raw[0] {
	case 't':
		val = []byte{'t'}
	case 'f':
		val = []byte{'f'}
	case '"':
		if len(raw) >= 2 && raw[len(raw)-1] == '"' {
			inner := raw[1 : len(raw)-1]
			if bytes.IndexByte(inner, '\\') < 0 {
				val = inner
			} else {
				var ok bool
				unescape, ok = unescapeJSONStringBytes(unescape[:0], raw)
				if !ok {
					return dst, tmp, unescape, errors.New("vibedb: invalid JSON string escape in COPY export")
				}
				val = unescape
			}
			if kind == ceTimestamp || kind == ceTimestamptz {
				if formatted, ok := appendPGTimestampText(tmp[:0], val, kind == ceTimestamptz); ok {
					tmp = formatted
					val = tmp
				}
			}
		} else {
			val = raw
		}
	default:
		// Canonical numeric or raw JSON passthrough (zero float64/Ryu round-trip).
		if kind == ceFloat4 || kind == ceFloat8 {
			raw = trimTrailingFloatZeros(raw)
		}
		val = raw
	}
	if opts.Format == CopyExportCSV {
		dst = appendCopyCSVDirect(dst, val, opts)
	} else {
		dst = appendCopyTextDirect(dst, val, opts.Delim)
	}
	return append(dst, sep), tmp, unescape, nil
}

func trimTrailingFloatZeros(raw []byte) []byte {
	if len(raw) == 0 || bytes.IndexByte(raw, 'e') >= 0 || bytes.IndexByte(raw, 'E') >= 0 {
		return raw
	}
	dot := bytes.IndexByte(raw, '.')
	if dot >= 0 {
		end := len(raw)
		for end > dot+1 && raw[end-1] == '0' {
			end--
		}
		if end == dot+1 {
			end = dot
		}
		raw = raw[:end]
	}
	if len(raw) == 2 && raw[0] == '-' && raw[1] == '0' {
		return raw[1:]
	}
	return raw
}

// pow10Fast holds exact IEEE-754 float64 powers of 10 for Clinger fast path.
var pow10Fast = [23]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19,
	1e20, 1e21, 1e22,
}

// parseFloat64Fast parses common decimal JSON numbers (<=15 significant digits,
// no exponent, |fracDigits| <= 22) using Clinger's exact IEEE-754 theorem.
// Returns ok=false for everything else so callers fall back to strconv.ParseFloat.
func parseFloat64Fast(raw []byte) (float64, bool) {
	n := len(raw)
	if n == 0 || n > 24 {
		return 0, false
	}
	i := 0
	neg := false
	if raw[0] == '-' {
		neg = true
		i = 1
		if i >= n {
			return 0, false
		}
	}
	var mant uint64
	totalDigits := 0
	sigDigits := 0
	frac := 0
	seenDot := false
	for ; i < n; i++ {
		c := raw[i]
		if c >= '0' && c <= '9' {
			totalDigits++
			if seenDot {
				frac++
			}
			if sigDigits == 0 && c == '0' {
				continue
			}
			if sigDigits < 15 {
				mant = mant*10 + uint64(c-'0')
				sigDigits++
			} else {
				return 0, false
			}
			continue
		}
		if c == '.' && !seenDot {
			seenDot = true
			continue
		}
		return 0, false
	}
	if totalDigits == 0 || frac >= len(pow10Fast) {
		return 0, false
	}
	f := float64(mant)
	if frac > 0 {
		f /= pow10Fast[frac]
	}
	if neg {
		f = -f
	}
	return f, true
}

func (e *copyDirectEmitter) appendBinaryJSONFieldCached(dst, tmp, unescape, raw []byte, kind copyExportColKind) ([]byte, []byte, []byte, error) {
	if len(raw) == 0 || bytes.Equal(raw, jsonNullBytes) {
		return append(dst, 0xff, 0xff, 0xff, 0xff), tmp, unescape, nil
	}
	if kind == ceTimestamp || kind == ceTimestamptz {
		if raw[0] == '"' && len(raw) == 29 && raw[28] == '"' &&
			raw[11] == 'T' && raw[20] == '.' && raw[27] == 'Z' &&
			raw[5] == '-' && raw[8] == '-' && raw[14] == ':' && raw[17] == ':' {
			val := raw[1:28]
			var dayBaseUs int64
			if e.hasLastDate &&
				binary.LittleEndian.Uint64(val[0:8]) == binary.LittleEndian.Uint64(e.lastDate[0:8]) &&
				binary.LittleEndian.Uint16(val[8:10]) == binary.LittleEndian.Uint16(e.lastDate[8:10]) {
				dayBaseUs = e.lastDayBaseUs
			} else {
				y, okY := parseASCII4Digits(val[0:4])
				m, okM := parseASCII2Digits(val[5:7])
				d, okD := parseASCII2Digits(val[8:10])
				if !okY || !okM || !okD {
					return appendBinaryJSONField(dst, tmp, unescape, raw, kind)
				}
				dayBaseUs = (fastDaysFromCivil(y, m, d) - copyExportPGEpochDays) * 86400 * 1_000_000
				copy(e.lastDate[:], val[0:10])
				e.lastDayBaseUs = dayBaseUs
				e.hasLastDate = true
			}
			h, okH := parseASCII2Digits(val[11:13])
			mi, okMi := parseASCII2Digits(val[14:16])
			se, okS := parseASCII2Digits(val[17:19])
			f0, ok0 := parseASCII2Digits(val[20:22])
			f1, ok1 := parseASCII2Digits(val[22:24])
			f2, ok2 := parseASCII2Digits(val[24:26])
			if okH && okMi && okS && ok0 && ok1 && ok2 {
				micro := int64(f0)*10000 + int64(f1)*100 + int64(f2)
				us := dayBaseUs + (int64(h)*3600+int64(mi)*60+int64(se))*1_000_000 + micro
				var b [12]byte
				binary.BigEndian.PutUint32(b[0:4], 8)
				binary.BigEndian.PutUint64(b[4:12], uint64(us))
				return append(dst, b[:]...), tmp, unescape, nil
			}
		}
	}
	return appendBinaryJSONField(dst, tmp, unescape, raw, kind)
}

func appendBinaryJSONField(dst, tmp, unescape, raw []byte, kind copyExportColKind) ([]byte, []byte, []byte, error) {
	switch kind {
	case ceInt2, ceInt4, ceInt8:
		v, exact := parsePlainJSONInt(raw)
		if !exact {
			return dst, tmp, unescape, errors.New("vibedb: non-integer JSON value in binary integer COPY export")
		}
		return appendBinaryInt(dst, v, kind), tmp, unescape, nil
	case ceFloat4:
		f, ok := parseFloat64Fast(raw)
		if !ok {
			var err error
			f, err = strconv.ParseFloat(byteview.String(raw), 64)
			if err != nil {
				return dst, tmp, unescape, err
			}
		}
		var b [8]byte
		binary.BigEndian.PutUint32(b[0:4], 4)
		binary.BigEndian.PutUint32(b[4:8], math.Float32bits(float32(f)))
		return append(dst, b[:]...), tmp, unescape, nil
	case ceFloat8:
		f, ok := parseFloat64Fast(raw)
		if !ok {
			var err error
			f, err = strconv.ParseFloat(byteview.String(raw), 64)
			if err != nil {
				return dst, tmp, unescape, err
			}
		}
		var b [12]byte
		binary.BigEndian.PutUint32(b[0:4], 8)
		binary.BigEndian.PutUint64(b[4:12], math.Float64bits(f))
		return append(dst, b[:]...), tmp, unescape, nil
	case ceBool:
		if raw[0] == 't' {
			return append(dst, 0, 0, 0, 1, 1), tmp, unescape, nil
		}
		return append(dst, 0, 0, 0, 1, 0), tmp, unescape, nil
	case ceJSON:
		var l [4]byte
		binary.BigEndian.PutUint32(l[:], uint32(len(raw)))
		dst = append(dst, l[:]...)
		return append(dst, raw...), tmp, unescape, nil
	case ceJSONB:
		var l [4]byte
		binary.BigEndian.PutUint32(l[:], uint32(len(raw)+1))
		dst = append(dst, l[:]...)
		dst = append(dst, copyExportJSONBVer)
		return append(dst, raw...), tmp, unescape, nil
	}
	var val []byte
	if raw[0] == '"' && len(raw) >= 2 && raw[len(raw)-1] == '"' {
		inner := raw[1 : len(raw)-1]
		if bytes.IndexByte(inner, '\\') < 0 {
			val = inner
		} else {
			var ok bool
			unescape, ok = unescapeJSONStringBytes(unescape[:0], raw)
			if !ok {
				return dst, tmp, unescape, errors.New("vibedb: invalid JSON string escape in binary COPY export")
			}
			val = unescape
		}
	} else {
		val = raw
	}
	switch kind {
	case ceBytea:
		if len(val) >= 2 && val[0] == '\\' && (val[1] == 'x' || val[1] == 'X') {
			n := hex.DecodedLen(len(val) - 2)
			var l [4]byte
			binary.BigEndian.PutUint32(l[:], uint32(n))
			dst = append(dst, l[:]...)
			var err error
			dst, err = hex.AppendDecode(dst, val[2:])
			return dst, tmp, unescape, err
		}
		var l [4]byte
		binary.BigEndian.PutUint32(l[:], uint32(len(val)))
		dst = append(dst, l[:]...)
		return append(dst, val...), tmp, unescape, nil
	case ceUUID:
		var u [16]byte
		if !parseCopyUUID(val, &u) {
			return dst, tmp, unescape, errors.New("vibedb: invalid uuid in binary COPY export")
		}
		var b [20]byte
		binary.BigEndian.PutUint32(b[0:4], 16)
		copy(b[4:20], u[:])
		return append(dst, b[:]...), tmp, unescape, nil
	case ceDate:
		if len(val) != 10 || val[4] != '-' || val[7] != '-' {
			return dst, tmp, unescape, errors.New("vibedb: invalid date in binary COPY export")
		}
		y, okY := parseASCII4Digits(val[0:4])
		m, okM := parseASCII2Digits(val[5:7])
		d, okD := parseASCII2Digits(val[8:10])
		if !okY || !okM || !okD {
			return dst, tmp, unescape, errors.New("vibedb: invalid date in binary COPY export")
		}
		days := fastDaysFromCivil(y, m, d) - copyExportPGEpochDays
		var b [8]byte
		binary.BigEndian.PutUint32(b[0:4], 4)
		binary.BigEndian.PutUint32(b[4:8], uint32(int32(days)))
		return append(dst, b[:]...), tmp, unescape, nil
	case ceTimestamp, ceTimestamptz:
		var ok bool
		tmp, ok = parseFastCanonicalTimestamp(tmp[:0], val, kind == ceTimestamptz)
		if !ok {
			kindAst := sqlast.TimestampTypeNoTZ
			if kind == ceTimestamptz {
				kindAst = sqlast.TimestampTypeWithTZ
			}
			s, okAst := sqlast.CanonicalizeTimestampForKind(byteview.String(val), kindAst)
			if !okAst {
				return dst, tmp, unescape, errors.New("vibedb: invalid timestamp in binary COPY export")
			}
			tmp = append(tmp[:0], s...)
		}
		y, _ := parseASCII4Digits(tmp[0:4])
		m, _ := parseASCII2Digits(tmp[5:7])
		d, _ := parseASCII2Digits(tmp[8:10])
		h, _ := parseASCII2Digits(tmp[11:13])
		mi, _ := parseASCII2Digits(tmp[14:16])
		se, _ := parseASCII2Digits(tmp[17:19])
		micro := int(tmp[20]-'0')*100000 + int(tmp[21]-'0')*10000 + int(tmp[22]-'0')*1000 +
			int(tmp[23]-'0')*100 + int(tmp[24]-'0')*10 + int(tmp[25]-'0')
		sec := fastDaysFromCivil(y, m, d)*86400 + int64(h)*3600 + int64(mi)*60 + int64(se)
		us := (sec-copyExportPGEpochDays*86400)*1_000_000 + int64(micro)
		var b [12]byte
		binary.BigEndian.PutUint32(b[0:4], 8)
		binary.BigEndian.PutUint64(b[4:12], uint64(us))
		return append(dst, b[:]...), tmp, unescape, nil
	default:
		var l [4]byte
		binary.BigEndian.PutUint32(l[:], uint32(len(val)))
		dst = append(dst, l[:]...)
		return append(dst, val...), tmp, unescape, nil
	}
}

func appendPGTimestampText(dst, raw []byte, withTZ bool) ([]byte, bool) {
	if len(raw) != 27 || raw[4] != '-' || raw[7] != '-' || raw[10] != 'T' || raw[19] != '.' || raw[26] != 'Z' {
		return dst, false
	}
	end := 26
	for end > 20 && raw[end-1] == '0' {
		end--
	}
	if end == 20 {
		end = 19
	}
	at := len(dst)
	dst = append(dst, raw[:19]...)
	dst[at+10] = ' '
	if end > 19 {
		dst = append(dst, raw[19:end]...)
	}
	if withTZ {
		dst = append(dst, "+00"...)
	}
	return dst, true
}

func unescapeJSONStringBytes(dst, raw []byte) ([]byte, bool) {
	rv := vibejson.RawValue{Src: raw}
	out, ok, err := rv.AppendText(dst)
	return out, err == nil && ok
}

func parseCopyUUID(raw []byte, out *[16]byte) bool {
	if len(raw) != 36 || raw[8] != '-' || raw[13] != '-' || raw[18] != '-' || raw[23] != '-' {
		return false
	}
	var compact [32]byte
	copy(compact[0:8], raw[0:8])
	copy(compact[8:12], raw[9:13])
	copy(compact[12:16], raw[14:18])
	copy(compact[16:20], raw[19:23])
	copy(compact[20:32], raw[24:36])
	_, err := hex.Decode(out[:], compact[:])
	return err == nil
}

func swarCopyHasByte(w uint64, b byte) uint64 {
	x := w ^ (uint64(b) * 0x0101010101010101)
	return (x - 0x0101010101010101) & ^x & 0x8080808080808080
}

func appendCopyTextDirect(dst, src []byte, delim byte) []byte {
	start := 0
	n := len(src)
	i := 0
	for i < n {
		for n-i >= 8 {
			w := binary.LittleEndian.Uint64(src[i : i+8])
			// Fast reject: backslash (0x5c), delim, and control bytes < 0x0e (\b,\t,\n,\v,\f,\r).
			hasCtrl := (w - 0x0e0e0e0e0e0e0e0e) & ^w & 0x8080808080808080
			mask := hasCtrl | swarCopyHasByte(w, '\\') | swarCopyHasByte(w, delim)
			if mask != 0 {
				i += bits.TrailingZeros64(mask) / 8
				break
			}
			i += 8
		}
		if i >= n {
			break
		}
		c := src[i]
		var esc byte
		switch c {
		case '\\':
			esc = '\\'
		case '\b':
			esc = 'b'
		case '\f':
			esc = 'f'
		case '\n':
			esc = 'n'
		case '\r':
			esc = 'r'
		case '\t':
			esc = 't'
		case '\v':
			esc = 'v'
		default:
			if c == delim {
				esc = delim
			} else {
				i++
				continue
			}
		}
		dst = append(dst, src[start:i]...)
		dst = append(dst, '\\', esc)
		i++
		start = i
	}
	return append(dst, src[start:]...)
}

func appendCopyCSVDirect(dst, src []byte, opts CopyExportOptions) []byte {
	needQuote := len(src) == 0 || (len(src) == len(opts.NullStr) && byteview.String(src) == opts.NullStr)
	if !needQuote {
		n := len(src)
		i := 0
		for n-i >= 8 {
			w := binary.LittleEndian.Uint64(src[i : i+8])
			mask := swarCopyHasByte(w, opts.Delim) | swarCopyHasByte(w, opts.Quote) | swarCopyHasByte(w, '\n') | swarCopyHasByte(w, '\r')
			if mask != 0 {
				needQuote = true
				break
			}
			i += 8
		}
		if !needQuote {
			for ; i < n; i++ {
				c := src[i]
				if c == opts.Delim || c == opts.Quote || c == '\n' || c == '\r' {
					needQuote = true
					break
				}
			}
		}
	}
	if !needQuote {
		return append(dst, src...)
	}
	dst = append(dst, opts.Quote)
	for _, c := range src {
		if c == opts.Quote {
			dst = append(dst, opts.Escape, opts.Quote)
		} else {
			dst = append(dst, c)
		}
	}
	return append(dst, opts.Quote)
}
