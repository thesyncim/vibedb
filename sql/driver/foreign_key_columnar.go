package driver

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/orderedkey"
	"github.com/thesyncim/vibemem/memlife"
)

var columnarFKSpecPool = memlife.NewPool[columnarFKSpec](nil, nil)

type columnarFKMode uint8

const (
	fkMatchNone columnarFKMode = iota
	fkMatchInt64
	fkMatchFloat64
	fkMatchBool
	fkMatchBytes
	fkMatchOrderedKey
)

type columnarFKSpec struct {
	count    int
	projLen  int
	projBuf  [store.MaxIndexColumns]int
	compPos  [store.MaxIndexColumns]int
	compType [store.MaxIndexColumns]columnbatch.ColType
	compMode [store.MaxIndexColumns]columnarFKMode
	wantI64  [store.MaxIndexColumns]int64
	wantF64  [store.MaxIndexColumns]float64
	wantBool [store.MaxIndexColumns]bool
	wantStr  [store.MaxIndexColumns][]byte
	wantKey  [store.MaxIndexColumns][]byte
	keyBuf   [128]byte
	strBuf   [256]byte
	keyArena []byte
	strArena []byte
}

func (s *columnarFKSpec) bind(
	t *table,
	colPaths []string,
	perm []int,
	rawVals [][]byte,
) (bound bool, possible bool) {
	if t == nil || t.columnarSchema == nil || len(colPaths) == 0 || len(colPaths) > store.MaxIndexColumns {
		return false, true
	}
	if perm != nil && len(perm) != len(colPaths) {
		return false, true
	}
	if perm == nil && len(rawVals) != len(colPaths) {
		return false, true
	}
	proj := s.projBuf[:0]
	var phys [store.MaxIndexColumns]int
	s.count = len(colPaths)
	s.keyArena = s.keyBuf[:0]
	s.strArena = s.strBuf[:0]

	for i, path := range colPaths {
		name, ok := columnarFieldName(path)
		if !ok {
			return false, true
		}
		idx := t.columnarSchema.IndexOf(name)
		if idx < 0 || idx >= len(t.columnarSchema.Types) {
			return false, true
		}
		phys[i] = idx
		if !slices.Contains(proj, idx) {
			proj = append(proj, idx)
		}
		rawIdx := i
		if perm != nil {
			rawIdx = perm[i]
		}
		if rawIdx < 0 || rawIdx >= len(rawVals) {
			return false, true
		}
		raw := (vibejson.RawValue{Src: rawVals[rawIdx]}).TrimSpace().Src
		if len(raw) == 0 {
			return true, false
		}
		colType := t.columnarSchema.Types[idx]
		s.compType[i] = colType
		if !s.bindComponent(i, colType, raw) {
			return true, false
		}
	}
	slices.Sort(proj)
	s.projLen = len(proj)
	for i := range s.count {
		s.compPos[i] = slices.Index(s.projBuf[:s.projLen], phys[i])
	}
	return true, true
}

func (s *columnarFKSpec) bindComponent(i int, colType columnbatch.ColType, raw []byte) bool {
	switch colType {
	case columnbatch.TypeInt64:
		if !isJSONNumberStart(raw[0]) {
			return false
		}
		if iv, ok := parseExactInt64JSON(raw); ok {
			s.compMode[i] = fkMatchInt64
			s.wantI64[i] = iv
			return true
		}
		return s.bindOrderedComponent(i, raw)
	case columnbatch.TypeFloat64:
		if !isJSONNumberStart(raw[0]) {
			return false
		}
		f, err := strconv.ParseFloat(byteview.String(raw), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return false
		}
		if f == 0 {
			f = 0
		}
		s.compMode[i] = fkMatchFloat64
		s.wantF64[i] = f
		return true
	case columnbatch.TypeBool:
		if bytes.Equal(raw, []byte("true")) {
			s.compMode[i] = fkMatchBool
			s.wantBool[i] = true
			return true
		}
		if bytes.Equal(raw, []byte("false")) {
			s.compMode[i] = fkMatchBool
			s.wantBool[i] = false
			return true
		}
		return false
	case columnbatch.TypeBytes:
		if raw[0] != '"' {
			return false
		}
		if inner, clean := unescapedJSONStringInner(raw); clean {
			s.compMode[i] = fkMatchBytes
			s.wantStr[i] = inner
			return true
		}
		if len(raw) < 2 || raw[len(raw)-1] != '"' {
			return false
		}
		inner := raw[1 : len(raw)-1]
		if err := validateJSONStringEscapes(inner); err != nil {
			return false
		}
		start := len(s.strArena)
		s.strArena = vibejson.AppendDecodedJSONString(s.strArena, inner)
		s.compMode[i] = fkMatchBytes
		s.wantStr[i] = s.strArena[start:]
		return true
	case columnbatch.TypeDecimal, columnbatch.TypeDynamic:
		return s.bindOrderedComponent(i, raw)
	default:
		return false
	}
}

func (s *columnarFKSpec) bindOrderedComponent(i int, raw []byte) bool {
	start := len(s.keyArena)
	var ok bool
	s.keyArena, ok = appendOrderedScalarFromRaw(s.keyArena, raw)
	if !ok {
		return false
	}
	s.compMode[i] = fkMatchOrderedKey
	s.wantKey[i] = s.keyArena[start:]
	return true
}

func isJSONNumberStart(c byte) bool {
	return c == '-' || (c >= '0' && c <= '9')
}

func (s *columnarFKSpec) matchBatchRow(
	b *columnbatch.Batch,
	row int,
	dictUse *[store.MaxIndexColumns]bool,
	dictWant *[store.MaxIndexColumns]uint32,
	tmpNum *[32]byte,
	tmpKey *[128]byte,
) bool {
	for i := range s.count {
		col := &b.Cols[s.compPos[i]]
		if col.HasNulls() && col.IsNull(row) {
			return false
		}
		switch s.compMode[i] {
		case fkMatchInt64:
			if col.Type != columnbatch.TypeInt64 || col.I64[row] != s.wantI64[i] {
				return false
			}
		case fkMatchFloat64:
			if col.Type != columnbatch.TypeFloat64 || col.F64[row] != s.wantF64[i] {
				return false
			}
		case fkMatchBool:
			if col.Type != columnbatch.TypeBool || col.Bool(row) != s.wantBool[i] {
				return false
			}
		case fkMatchBytes:
			if col.Type != columnbatch.TypeBytes {
				return false
			}
			if dictUse[i] {
				if col.DictCodes[row] != dictWant[i] {
					return false
				}
			} else if !bytes.Equal(col.Bytes(row), s.wantStr[i]) {
				return false
			}
		case fkMatchOrderedKey:
			if !matchOrderedColumnCell(col, row, s.wantKey[i], tmpNum, tmpKey) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func matchOrderedColumnCell(
	col *columnbatch.Column,
	row int,
	want []byte,
	tmpNum *[32]byte,
	tmpKey *[128]byte,
) bool {
	switch col.Type {
	case columnbatch.TypeInt64:
		k := orderedkey.AppendInt64Ascending(tmpKey[:0], col.I64[row])
		return bytes.Equal(k, want)
	case columnbatch.TypeDecimal:
		num := appendColumnarScaledInt64(tmpNum[:0], col.I64[row], int(col.Scale))
		k, ok := orderedkey.AppendNumber(tmpKey[:0], num, orderedkey.Ascending)
		return ok && bytes.Equal(k, want)
	case columnbatch.TypeDynamic:
		kind := columnbatch.DynamicKind(col.Kinds[row])
		word := col.Words[row]
		switch kind {
		case columnbatch.DynBool:
			k, ok := orderedkey.AppendBool(tmpKey[:0], word != 0, orderedkey.Ascending)
			return ok && bytes.Equal(k, want)
		case columnbatch.DynInt64:
			k := orderedkey.AppendInt64Ascending(tmpKey[:0], int64(word))
			return bytes.Equal(k, want)
		case columnbatch.DynFloat64:
			f := math.Float64frombits(word)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return false
			}
			num := strconv.AppendFloat(tmpNum[:0], f, 'g', -1, 64)
			k, ok := orderedkey.AppendNumber(tmpKey[:0], num, orderedkey.Ascending)
			return ok && bytes.Equal(k, want)
		case columnbatch.DynBytes:
			off, length := columnbatch.UnpackRef(word)
			k, ok := orderedkey.AppendString(tmpKey[:0], col.Arena[off:off+length], orderedkey.Ascending)
			return ok && bytes.Equal(k, want)
		case columnbatch.DynJSON:
			off, length := columnbatch.UnpackRef(word)
			raw := col.Arena[off : off+length]
			k, ok := appendOrderedScalarFromRaw(tmpKey[:0], raw)
			return ok && bytes.Equal(k, want)
		default:
			return false
		}
	default:
		return false
	}
}

func (s *columnarFKSpec) prepareBatchDicts(
	b *columnbatch.Batch,
	dictUse *[store.MaxIndexColumns]bool,
	dictWant *[store.MaxIndexColumns]uint32,
) bool {
	for i := range s.count {
		dictUse[i] = false
		if s.compMode[i] != fkMatchBytes {
			continue
		}
		col := &b.Cols[s.compPos[i]]
		if col.Type != columnbatch.TypeBytes || !col.HasDict() || len(col.DictRefs) == 0 {
			continue
		}
		target := s.wantStr[i]
		found := false
		for c := range len(col.DictRefs) {
			if bytes.Equal(col.DictBytes(uint32(c)), target) {
				dictUse[i] = true
				dictWant[i] = uint32(c)
				found = true
				break
			}
		}
		if !found {
			// Dictionary batch-skip: no row in this batch can match target.
			return false
		}
	}
	return true
}

func (p *fkMutationPlan) scanColumnarFKChildren(
	ctx context.Context, childName string, t *table, snap *durable.Snapshot,
	fk foreignKeyMeta, parent [][]byte, childPtrs []vibejson.CompiledPointer, targetTuple []byte,
	existsOnly bool, matched *[]fkMatchedRow,
) error {
	if snap == nil || snap.Len() == 0 {
		return nil
	}
	needKey := !existsOnly || p.tableEditsLen(childName) > 0 || p.txPendingCount(childName) > 0
	spec := &p.scratch.fkColSpec
	bound, possible := spec.bind(t, fk.Columns, nil, parent)
	if bound && !possible {
		return nil
	}
	if !bound {
		return p.scanColumnarFKChildrenFallback(ctx, childName, snap, childPtrs, targetTuple, existsOnly, needKey, matched)
	}
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	var keys *durable.ColumnarKeys
	if needKey {
		keys = &p.scratch.columnarKeys
		keys.Reset()
		defer keys.Reset()
	}
	var fullBatch *columnbatch.Batch
	var docPool *[512]byte
	var doc []byte
	defer func() {
		if fullBatch != nil {
			columnbatch.PutBatch(fullBatch)
		}
		if docPool != nil {
			columnarJournalBuffers.Put(docPool)
		}
	}()
	var dictUse [store.MaxIndexColumns]bool
	var dictWant [store.MaxIndexColumns]uint32
	var tmpNum [32]byte
	var tmpKey [128]byte

	startMatched := len(*matched)
	err := snap.ScanColumnarKeysInto(spec.projBuf[:spec.projLen], batch, keys, func(b *columnbatch.Batch) error {
		if b.Rows == 0 || !spec.prepareBatchDicts(b, &dictUse, &dictWant) {
			return nil
		}
		for row := range b.Rows {
			if row&63 == 0 {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
			}
			if !spec.matchBatchRow(b, row, &dictUse, &dictWant, &tmpNum, &tmpKey) {
				continue
			}
			if !needKey {
				return errFKMatch
			}
			key := keys.Keys[row]
			if p.isKeyShadowed(childName, byteview.String(key)) {
				continue
			}
			if existsOnly {
				return errFKMatch
			}
			if fullBatch == nil {
				fullBatch = columnbatch.GetBatch()
				docPool = columnarJournalBuffers.Get()
				doc = docPool[:0]
			}
			found, err := snap.GetColumnarInto(key, nil, fullBatch)
			if err != nil {
				return err
			}
			if !found || fullBatch.Rows == 0 {
				continue
			}
			doc = appendColumnarBatchRowJSON(doc[:0], fullBatch, 0)
			*matched = p.appendMatchRow(*matched, key, bytes.Clone(doc))
		}
		return nil
	})
	if errors.Is(err, durable.ErrColumnarLeafMismatch) {
		*matched = (*matched)[:startMatched]
		return p.scanColumnarFKChildrenFallback(ctx, childName, snap, childPtrs, targetTuple, existsOnly, needKey, matched)
	}
	return err
}

func (p *fkMutationPlan) scanColumnarFKChildrenFallback(
	ctx context.Context, childName string, snap *durable.Snapshot,
	childPtrs []vibejson.CompiledPointer, targetTuple []byte,
	existsOnly, needKey bool, matched *[]fkMatchedRow,
) error {
	startMatched := len(*matched)
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	var keys *durable.ColumnarKeys
	if needKey {
		keys = &p.scratch.columnarKeys
		keys.Reset()
		defer keys.Reset()
	}
	buf := columnarJournalBuffers.Get()
	defer columnarJournalBuffers.Put(buf)
	doc := buf[:0]
	var rawBuf [store.MaxIndexColumns][]byte
	var tupleBuf [128]byte
	err := snap.ScanColumnarKeysInto(nil, batch, keys, func(b *columnbatch.Batch) error {
		for row := range b.Rows {
			if row&63 == 0 {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
			}
			doc = appendColumnarBatchRowJSON(doc[:0], b, row)
			ok, err := fkDocMatchesTuple(doc, childPtrs, nil, targetTuple, rawBuf[:0], tupleBuf[:0])
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			if !needKey {
				return errFKMatch
			}
			key := keys.Keys[row]
			if p.isKeyShadowed(childName, byteview.String(key)) {
				continue
			}
			if existsOnly {
				return errFKMatch
			}
			*matched = p.appendMatchRow(*matched, key, bytes.Clone(doc))
		}
		return nil
	})
	if !errors.Is(err, durable.ErrColumnarLeafMismatch) {
		return err
	}
	*matched = (*matched)[:startMatched]
	return snap.RangeDocuments(func(key, rowDoc []byte) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		ok, mErr := fkDocMatchesTuple(rowDoc, childPtrs, nil, targetTuple, rawBuf[:0], tupleBuf[:0])
		if mErr != nil || !ok {
			return mErr
		}
		if !needKey {
			return errFKMatch
		}
		if p.isKeyShadowed(childName, byteview.String(key)) {
			return nil
		}
		if existsOnly {
			return errFKMatch
		}
		*matched = p.appendMatchRow(*matched, key, bytes.Clone(rowDoc))
		return nil
	})
}

func columnarTupleExistsInSnapshot(
	ctx context.Context,
	tbl *table,
	snap *durable.Snapshot,
	colPaths []string,
	perm []int,
	rawVals [][]byte,
	skipKey func(key []byte) bool,
) (found bool, handled bool, err error) {
	if snap == nil || snap.Len() == 0 {
		return false, true, nil
	}
	spec := columnarFKSpecPool.Get()
	defer columnarFKSpecPool.Put(spec)
	bound, possible := spec.bind(tbl, colPaths, perm, rawVals)
	if bound && !possible {
		return false, true, nil
	}
	if !bound {
		return false, false, nil
	}
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	var keys *durable.ColumnarKeys
	var keyBuf durable.ColumnarKeys
	if skipKey != nil {
		keys = &keyBuf
		defer keyBuf.Reset()
	}
	var dictUse [store.MaxIndexColumns]bool
	var dictWant [store.MaxIndexColumns]uint32
	var tmpNum [32]byte
	var tmpKey [128]byte

	scanErr := snap.ScanColumnarKeysInto(spec.projBuf[:spec.projLen], batch, keys, func(b *columnbatch.Batch) error {
		if b.Rows == 0 || !spec.prepareBatchDicts(b, &dictUse, &dictWant) {
			return nil
		}
		for row := range b.Rows {
			if ctx != nil && row&63 == 0 {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
			}
			if !spec.matchBatchRow(b, row, &dictUse, &dictWant, &tmpNum, &tmpKey) {
				continue
			}
			if skipKey != nil && skipKey(keys.Keys[row]) {
				continue
			}
			found = true
			return errFKMatch
		}
		return nil
	})
	if scanErr != nil && !errors.Is(scanErr, errFKMatch) {
		if errors.Is(scanErr, durable.ErrColumnarLeafMismatch) {
			return false, false, nil
		}
		return false, true, scanErr
	}
	return found, true, nil
}
