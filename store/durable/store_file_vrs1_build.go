package durable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

const (
	vrs1PoolMaxRows      = 4096
	vrs1PoolMaxTextArena = 128 << 10
	vrs1PoolMaxTextSpans = 8192
)

type vrs1TextSpan struct {
	col, row, off, n uint32
}

type vrs1ByteBuf struct {
	b []byte
}

type vrs1BuildScratch struct {
	nullArena     []byte
	nullStride    int
	ncols         int
	hasNull       []bool
	ints          [][]int64
	floats        [][]float64
	bools         [][]bool
	texts         [][][]byte
	textArena     []byte
	textSpans     []vrs1TextSpan
	colIdx        []int
	unescBuf      []byte
	inputs        []storeio.VRT1ColumnInput
	stripeScratch storeio.VRT1StripeScratch
}

var (
	vrs1BuildScratchPool sync.Pool
	vrs1PKNullBufPool    sync.Pool
)

func getVRS1PKNullBuf(n int) *vrs1ByteBuf {
	if p, ok := vrs1PKNullBufPool.Get().(*vrs1ByteBuf); ok {
		if cap(p.b) < n {
			p.b = make([]byte, n)
		} else {
			p.b = p.b[:n]
			clear(p.b)
		}
		return p
	}
	return &vrs1ByteBuf{b: make([]byte, n)}
}

func putVRS1PKNullBuf(p *vrs1ByteBuf) {
	if p == nil || cap(p.b) > (vrs1PoolMaxRows+7)/8 {
		return
	}
	vrs1PKNullBufPool.Put(p)
}

func getVRS1BuildScratch() *vrs1BuildScratch {
	if p, ok := vrs1BuildScratchPool.Get().(*vrs1BuildScratch); ok {
		return p
	}
	return &vrs1BuildScratch{}
}

func putVRS1BuildScratch(sc *vrs1BuildScratch) {
	if sc == nil {
		return
	}
	if cap(sc.textArena) > vrs1PoolMaxTextArena ||
		cap(sc.textSpans) > vrs1PoolMaxTextSpans ||
		cap(sc.unescBuf) > vrs1PoolMaxTextArena {
		// Drop oversized build scratch (including embedded stripeScratch) so
		// GC reclaims peak build buffers immediately after a large snapshot build.
		return
	}
	for i := range sc.texts {
		if cap(sc.texts[i]) > vrs1PoolMaxRows {
			return
		}
		clear(sc.texts[i])
		sc.texts[i] = sc.texts[i][:0]
	}
	for i := range sc.ints {
		if cap(sc.ints[i]) > vrs1PoolMaxRows {
			return
		}
		sc.ints[i] = sc.ints[i][:0]
	}
	for i := range sc.floats {
		if cap(sc.floats[i]) > vrs1PoolMaxRows {
			return
		}
		sc.floats[i] = sc.floats[i][:0]
	}
	for i := range sc.bools {
		if cap(sc.bools[i]) > vrs1PoolMaxRows {
			return
		}
		sc.bools[i] = sc.bools[i][:0]
	}
	if sc.nullStride > (vrs1PoolMaxRows+7)/8 {
		return
	}
	sc.nullArena = sc.nullArena[:0]
	sc.nullStride = 0
	sc.ncols = 0
	clear(sc.hasNull)
	sc.hasNull = sc.hasNull[:0]
	clear(sc.inputs)
	sc.inputs = sc.inputs[:0]
	sc.textArena = sc.textArena[:0]
	sc.textSpans = sc.textSpans[:0]
	sc.unescBuf = sc.unescBuf[:0]
	sc.colIdx = sc.colIdx[:0]
	vrs1BuildScratchPool.Put(sc)
}

func (sc *vrs1BuildScratch) prepare(ncols int) {
	sc.ncols = ncols
	sc.nullStride = 0
	if cap(sc.hasNull) < ncols {
		sc.hasNull = make([]bool, ncols)
	} else {
		sc.hasNull = sc.hasNull[:ncols]
		clear(sc.hasNull)
	}
	if cap(sc.ints) < ncols {
		sc.ints = make([][]int64, ncols)
	} else {
		sc.ints = sc.ints[:ncols]
	}
	if cap(sc.floats) < ncols {
		sc.floats = make([][]float64, ncols)
	} else {
		sc.floats = sc.floats[:ncols]
	}
	if cap(sc.bools) < ncols {
		sc.bools = make([][]bool, ncols)
	} else {
		sc.bools = sc.bools[:ncols]
	}
	if cap(sc.texts) < ncols {
		sc.texts = make([][][]byte, ncols)
	} else {
		sc.texts = sc.texts[:ncols]
	}
	if cap(sc.inputs) < ncols {
		sc.inputs = make([]storeio.VRT1ColumnInput, ncols)
	} else {
		sc.inputs = sc.inputs[:ncols]
		clear(sc.inputs)
	}
}

func (sc *vrs1BuildScratch) ensureNullStride(need int) {
	if need <= sc.nullStride {
		return
	}
	newStride := max(need, sc.nullStride*2)
	total := sc.ncols * newStride
	var grown []byte
	if cap(sc.nullArena) < total {
		grown = make([]byte, total)
	} else {
		grown = sc.nullArena[:total]
	}
	oldStride := sc.nullStride
	if oldStride > 0 && len(sc.nullArena) >= sc.ncols*oldStride {
		// Copy backward so in-place re-striding never overwrites unread columns.
		for col := sc.ncols - 1; col >= 0; col-- {
			dstOff := col * newStride
			srcOff := col * oldStride
			copy(grown[dstOff:dstOff+oldStride], sc.nullArena[srcOff:srcOff+oldStride])
			clear(grown[dstOff+oldStride : dstOff+newStride])
		}
	} else {
		clear(grown)
	}
	sc.nullArena = grown
	sc.nullStride = newStride
}

func (sc *vrs1BuildScratch) setNull(col, row int) {
	byteIdx := row >> 3
	if byteIdx >= sc.nullStride {
		sc.ensureNullStride(byteIdx + 1)
	}
	sc.nullArena[col*sc.nullStride+byteIdx] |= 1 << (uint(row) & 7)
	sc.hasNull[col] = true
}

func finalizeTableVRS1Index(id SnapshotIdentity, schema *TypedTupleSchema, pkCol int, rawStripe []byte) (*TableVRS1Index, error) {
	stripe, err := OpenTypedTupleStripe(rawStripe, schema)
	if err != nil {
		return nil, err
	}
	rowCount := stripe.RowCount()
	effectivePK := -1
	var pkVals []int64
	var pgmRaw []byte
	var pgmView storeio.VLI2View
	var hasPGM bool
	if pkCol >= 0 && pkCol < len(schema.cols) {
		k := schema.cols[pkCol].kind
		if (k == TypedColInt64 || k == TypedColTimestamp) && rowCount > 0 {
			nullBuf := getVRS1PKNullBuf((rowCount + 7) / 8)
			vals, nulls, pErr := stripe.ProjectInt64ColumnInto(make([]int64, rowCount), nullBuf.b, pkCol)
			if pErr == nil && len(vals) == rowCount {
				ok := true
				for r := range rowCount {
					if len(nulls) != 0 && (nulls[r>>3]&(1<<(uint(r)&7))) != 0 {
						ok = false
						break
					}
					if r > 0 && vals[r] <= vals[r-1] {
						ok = false
						break
					}
				}
				if ok {
					effectivePK = pkCol
					pkVals = vals
					if len(vals) >= vrs1PGMMinRows {
						if raw, view, vErr := storeio.BuildVLI2Int64Into(nil, vals, storeio.VLI2DefaultEpsilon); vErr == nil && view.Len() == uint64(len(vals)) {
							pgmRaw = raw
							pgmView = view
							hasPGM = true
						}
					}
				}
			}
			putVRS1PKNullBuf(nullBuf)
		} else if (k == TypedColInt64 || k == TypedColTimestamp) && rowCount == 0 {
			effectivePK = pkCol
		}
	}
	return &TableVRS1Index{
		Identity:   id,
		RowCount:   rowCount,
		SchemaHash: computeTypedSchemaHash(schema),
		PKCol:      effectivePK,
		schema:     schema,
		rawStripe:  rawStripe,
		stripe:     stripe,
		pkVals:     pkVals,
		pgmRaw:     pgmRaw,
		pgmView:    pgmView,
		hasPGM:     hasPGM,
	}, nil
}

// BuildTableVRS1FromTuples builds a snapshot-pinned TableVRS1Index directly from
// canonical VRT1 tuples with zero JSON encoding or parsing.
func BuildTableVRS1FromTuples(
	id SnapshotIdentity,
	schema *TypedTupleSchema,
	pkCol int,
	tuples [][]byte,
	scratch *TypedTupleStripeScratch,
) (*TableVRS1Index, error) {
	if schema == nil || schema.stripe == nil {
		return nil, ErrTableVRS1Schema
	}
	raw, err := EncodeTypedTuplesToStripeInto(nil, schema, tuples, scratch)
	if err != nil {
		return nil, err
	}
	return finalizeTableVRS1Index(id, schema, pkCol, raw)
}

// BuildTableVRS1FromSnapshot builds a snapshot-pinned TableVRS1Index from s.
// Columnar VCSB tables transpose straight from columnbatch.Batch with zero JSON;
// VCS1 document tables parse top-level fields with stack-backed vibejson index.
func BuildTableVRS1FromSnapshot(
	s *Snapshot,
	schema *TypedTupleSchema,
	pkCol int,
) (*TableVRS1Index, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return nil, ErrClosed
	}
	if schema == nil || schema.stripe == nil {
		return nil, ErrTableVRS1Schema
	}
	estRows := int(s.Len())
	if estRows < 0 {
		estRows = 0
	}
	ncols := len(schema.cols)
	sc := getVRS1BuildScratch()
	defer putVRS1BuildScratch(sc)
	sc.prepare(ncols)
	estNullBytes := (estRows + 7) / 8
	if estNullBytes > 0 {
		sc.ensureNullStride(estNullBytes)
	}
	textCols := 0
	for i, c := range schema.cols {
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			if cap(sc.ints[i]) < estRows {
				sc.ints[i] = make([]int64, 0, estRows)
			} else {
				sc.ints[i] = sc.ints[i][:0]
			}
		case TypedColFloat64:
			if cap(sc.floats[i]) < estRows {
				sc.floats[i] = make([]float64, 0, estRows)
			} else {
				sc.floats[i] = sc.floats[i][:0]
			}
		case TypedColBool:
			if cap(sc.bools[i]) < estRows {
				sc.bools[i] = make([]bool, 0, estRows)
			} else {
				sc.bools[i] = sc.bools[i][:0]
			}
		case TypedColText:
			textCols++
			if cap(sc.texts[i]) < estRows {
				sc.texts[i] = make([][]byte, 0, estRows)
			} else {
				sc.texts[i] = sc.texts[i][:0]
			}
		default:
			return nil, fmt.Errorf("%w: snapshot build does not support kind %d", ErrTableVRS1Schema, c.kind)
		}
	}
	if textCols > 0 && estRows > 0 {
		estArena := min(estRows*32*textCols, 1<<20)
		if cap(sc.textArena) < estArena {
			sc.textArena = make([]byte, 0, estArena)
		}
		estSpans := min(estRows*textCols, 65536)
		if cap(sc.textSpans) < estSpans {
			sc.textSpans = make([]vrs1TextSpan, 0, estSpans)
		}
	}
	ints := sc.ints
	floats := sc.floats
	bools := sc.bools
	texts := sc.texts
	textArena := sc.textArena[:0]
	textSpans := sc.textSpans[:0]

	rowCount := 0
	var keyTracker vrs1KeyTracker
	trackKeys := pkCol >= 0 && pkCol < ncols &&
		(schema.cols[pkCol].kind == TypedColInt64 || schema.cols[pkCol].kind == TypedColTimestamp)
	if trackKeys {
		keyTracker.reset()
	}
	if s.collection.isColumnar() {
		batch := columnbatch.GetBatch()
		defer columnbatch.PutBatch(batch)
		if cap(sc.colIdx) < ncols {
			sc.colIdx = make([]int, ncols)
		} else {
			sc.colIdx = sc.colIdx[:ncols]
		}
		colIdx := sc.colIdx
		for i, name := range schema.names {
			found := -1
			for bi, spec := range s.collection.options.ColumnarCols {
				if spec.Name == name {
					found = bi
					break
				}
			}
			if found < 0 {
				return nil, fmt.Errorf("%w: columnar column %q missing", ErrTableVRS1Schema, name)
			}
			colIdx[i] = found
		}
		err := s.ScanColumnarInto(colIdx, batch, func(b *columnbatch.Batch) error {
			for r := range b.Rows {
				for i, c := range schema.cols {
					bc := &b.Cols[i]
					if bc.IsNull(r) {
						sc.setNull(i, rowCount)
						switch c.kind {
						case TypedColInt64, TypedColTimestamp:
							ints[i] = append(ints[i], 0)
						case TypedColFloat64:
							floats[i] = append(floats[i], 0)
						case TypedColBool:
							bools[i] = append(bools[i], false)
						case TypedColText:
							texts[i] = append(texts[i], nil)
						}
						continue
					}
					switch c.kind {
					case TypedColInt64, TypedColTimestamp:
						if bc.Type != columnbatch.TypeInt64 {
							return ErrTableVRS1Schema
						}
						ints[i] = append(ints[i], bc.I64[r])
					case TypedColFloat64:
						switch bc.Type {
						case columnbatch.TypeFloat64:
							floats[i] = append(floats[i], bc.F64[r])
						case columnbatch.TypeInt64:
							floats[i] = append(floats[i], float64(bc.I64[r]))
						default:
							return ErrTableVRS1Schema
						}
					case TypedColBool:
						if bc.Type != columnbatch.TypeBool {
							return ErrTableVRS1Schema
						}
						bools[i] = append(bools[i], bc.Bool(r))
					case TypedColText:
						if bc.Type != columnbatch.TypeBytes {
							return ErrTableVRS1Schema
						}
						raw := bc.Bytes(r)
						off := len(textArena)
						if uint64(off)+uint64(len(raw)) > math.MaxUint32 || uint64(rowCount) > math.MaxUint32 {
							return ErrTableVRS1Schema
						}
						textArena = append(textArena, raw...)
						textSpans = append(textSpans, vrs1TextSpan{col: uint32(i), row: uint32(rowCount), off: uint32(off), n: uint32(len(raw))})
						texts[i] = append(texts[i], nil)
					}
				}
				rowCount++
			}
			return nil
		})
		sc.textArena = textArena
		sc.textSpans = textSpans
		if err != nil {
			return nil, err
		}
	} else {
		var entries [32]vibejson.IndexEntry
		unescBuf := sc.unescBuf[:0]
		err := s.RangeRaw(func(rawKey, doc []byte) error {
			if IsTypedTuple(doc) {
				if err := validateTypedTupleHeader(schema, doc); err != nil {
					return err
				}
				bitmap := doc[typedTupleHeaderBytes:schema.fixedStart]
				fixed := doc[schema.fixedStart:schema.varOffStart]
				varOff := doc[schema.varOffStart:schema.varDataOff]
				varData := doc[schema.varDataOff:]
				varLen := uint32(len(varData))
				var prev uint32
				for i, c := range schema.cols {
					isNull := (bitmap[i>>3] & (1 << (uint(i) & 7))) != 0
					if c.kind == TypedColText {
						end := binary.LittleEndian.Uint32(varOff[int(c.offset)*4:])
						if end < prev || end > varLen {
							return ErrTableVRS1Schema
						}
						if isNull {
							if end != prev {
								return ErrTableVRS1Schema
							}
							sc.setNull(i, rowCount)
							texts[i] = append(texts[i], nil)
						} else {
							raw := varData[prev:end]
							off := len(textArena)
							if uint64(off)+uint64(len(raw)) > math.MaxUint32 || uint64(rowCount) > math.MaxUint32 {
								return ErrTableVRS1Schema
							}
							textArena = append(textArena, raw...)
							textSpans = append(textSpans, vrs1TextSpan{col: uint32(i), row: uint32(rowCount), off: uint32(off), n: uint32(len(raw))})
							texts[i] = append(texts[i], nil)
						}
						prev = end
						continue
					}
					if isNull {
						if i == pkCol {
							trackKeys = false
						}
						sc.setNull(i, rowCount)
						switch c.kind {
						case TypedColInt64, TypedColTimestamp:
							ints[i] = append(ints[i], 0)
						case TypedColFloat64:
							floats[i] = append(floats[i], 0)
						case TypedColBool:
							bools[i] = append(bools[i], false)
						}
						continue
					}
					switch c.kind {
					case TypedColInt64, TypedColTimestamp:
						v := int64(binary.LittleEndian.Uint64(fixed[c.offset:]))
						ints[i] = append(ints[i], v)
						if trackKeys && i == pkCol {
							keyTracker.observe(rawKey, v)
						}
					case TypedColFloat64:
						floats[i] = append(floats[i], math.Float64frombits(binary.LittleEndian.Uint64(fixed[c.offset:])))
					case TypedColBool:
						b := fixed[c.offset]
						if b > 1 {
							return ErrTableVRS1Schema
						}
						bools[i] = append(bools[i], b == 1)
					default:
						return ErrTableVRS1Schema
					}
				}
				if prev != varLen {
					return ErrTableVRS1Schema
				}
				rowCount++
				return nil
			}
			idx, err := vibejson.BuildIndex(doc, entries[:])
			var root vibejson.Node
			if errors.Is(err, document.ErrIndexFull) {
				parsed, parseErr := vibejson.ParseOptions(doc, vibejson.Options{ZeroCopy: true})
				if parseErr != nil {
					return parseErr
				}
				root = parsed.Node()
			} else if err != nil {
				return err
			} else {
				root = idx.Root()
			}
			for i, c := range schema.cols {
				node, ok := root.Get(schema.names[i])
				if !ok || node.Kind() == document.Null {
					if i == pkCol {
						trackKeys = false
					}
					sc.setNull(i, rowCount)
					switch c.kind {
					case TypedColInt64, TypedColTimestamp:
						ints[i] = append(ints[i], 0)
					case TypedColFloat64:
						floats[i] = append(floats[i], 0)
					case TypedColBool:
						bools[i] = append(bools[i], false)
					case TypedColText:
						texts[i] = append(texts[i], nil)
					}
					continue
				}
				switch c.kind {
				case TypedColInt64, TypedColTimestamp:
					if node.Kind() != document.Number {
						return ErrTableVRS1Schema
					}
					v, ok := node.Int64()
					if !ok {
						return ErrTableVRS1Schema
					}
					ints[i] = append(ints[i], v)
					if trackKeys && i == pkCol {
						keyTracker.observe(rawKey, v)
					}
				case TypedColFloat64:
					if node.Kind() != document.Number {
						return ErrTableVRS1Schema
					}
					f, ok := node.Float64()
					if !ok {
						return ErrTableVRS1Schema
					}
					floats[i] = append(floats[i], f)
				case TypedColBool:
					if node.Kind() != document.Bool {
						return ErrTableVRS1Schema
					}
					b, ok := node.Bool()
					if !ok {
						return ErrTableVRS1Schema
					}
					bools[i] = append(bools[i], b)
				case TypedColText:
					if node.Kind() != document.String {
						return ErrTableVRS1Schema
					}
					var raw []byte
					if cleanRaw, clean := node.StringBytes(); clean {
						raw = cleanRaw
					} else {
						var ok bool
						unescBuf, ok = node.AppendText(unescBuf[:0])
						if !ok {
							return ErrTableVRS1Schema
						}
						raw = unescBuf
					}
					off := len(textArena)
					if uint64(off)+uint64(len(raw)) > math.MaxUint32 || uint64(rowCount) > math.MaxUint32 {
						return ErrTableVRS1Schema
					}
					textArena = append(textArena, raw...)
					textSpans = append(textSpans, vrs1TextSpan{col: uint32(i), row: uint32(rowCount), off: uint32(off), n: uint32(len(raw))})
					texts[i] = append(texts[i], nil)
				}
			}
			rowCount++
			return nil
		})
		sc.unescBuf = unescBuf
		sc.textArena = textArena
		sc.textSpans = textSpans
		if err != nil {
			return nil, err
		}
	}

	// Materialize borrowed text spans after textArena stops growing.
	for _, sp := range textSpans {
		texts[sp.col][sp.row] = textArena[sp.off : sp.off+sp.n]
	}

	// Pack per-column NULL bitmaps and VRT1ColumnInputs.
	inputs := sc.inputs
	nb := (rowCount + 7) / 8
	for i, c := range schema.cols {
		var bm []byte
		if sc.hasNull[i] {
			if sc.nullStride < nb {
				sc.ensureNullStride(nb)
			}
			base := i * sc.nullStride
			bm = sc.nullArena[base : base+nb]
		}
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColumnKind(c.kind), Nulls: bm, Ints: ints[i]}
		case TypedColFloat64:
			inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColFloat64, Nulls: bm, Floats: floats[i]}
		case TypedColBool:
			inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColBool, Nulls: bm, Bools: bools[i]}
		case TypedColText:
			inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColText, Nulls: bm, Texts: texts[i]}
		}
	}

	rawStripe, err := storeio.EncodeCompactVRT1StripeInto(nil, schema.stripe, rowCount, inputs, &sc.stripeScratch)
	if err != nil {
		return nil, err
	}
	built, err := finalizeTableVRS1Index(snapshotIdentityOf(s), schema, pkCol, rawStripe)
	if err != nil {
		return nil, err
	}
	if trackKeys && built.PKCol >= 0 {
		built.baseKeyKind = keyTracker.result()
	}
	return built, nil
}
