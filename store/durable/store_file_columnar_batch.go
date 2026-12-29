package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibemem/memlife"
)

// IsColumnar reports whether this table encodes its primary leaves using
// the native "VCSB" typed columnar leaf format.
func (c *Table) IsColumnar() bool {
	return c.isColumnar()
}

func (c *Table) isColumnar() bool {
	return c != nil && len(c.options.ColumnarCols) > 0
}

func appendColumnarNull(col *columnbatch.Column) {
	if col.Type == columnbatch.TypeDynamic {
		col.AppendDynamicNull()
		return
	}
	col.AppendNull()
}

func appendColumnarNode(col *columnbatch.Column, node vibejson.Node, textBuf []byte) ([]byte, error) {
	if node.Kind() == document.Null {
		appendColumnarNull(col)
		return textBuf, nil
	}
	switch col.Type {
	case columnbatch.TypeInt64:
		if node.Kind() != document.Number {
			return textBuf, fmt.Errorf("vibedb: columnar int64 column %q got non-number", col.Name)
		}
		v, ok := node.Int64()
		if !ok {
			return textBuf, fmt.Errorf("vibedb: columnar int64 column %q value out of int64 range", col.Name)
		}
		col.AppendInt64(v)
	case columnbatch.TypeFloat64:
		if node.Kind() != document.Number {
			return textBuf, fmt.Errorf("vibedb: columnar float64 column %q got non-number", col.Name)
		}
		f, ok := node.Float64()
		if !ok {
			return textBuf, fmt.Errorf("vibedb: columnar float64 column %q value out of float64 range", col.Name)
		}
		col.AppendFloat64(f)
	case columnbatch.TypeBool:
		if node.Kind() != document.Bool {
			return textBuf, fmt.Errorf("vibedb: columnar bool column %q got non-bool", col.Name)
		}
		b, ok := node.Bool()
		if !ok {
			return textBuf, fmt.Errorf("vibedb: columnar bool column %q invalid bool", col.Name)
		}
		col.AppendBool(b)
	case columnbatch.TypeBytes:
		if node.Kind() != document.String {
			return textBuf, fmt.Errorf("vibedb: columnar string column %q got non-string", col.Name)
		}
		if raw, clean := node.StringBytes(); clean {
			if len(raw) > columnbatch.MaxCellLen {
				return textBuf, fmt.Errorf(
					"vibedb: columnar string column %q value of %d bytes exceeds the %d-byte cell limit: %w",
					col.Name, len(raw), columnbatch.MaxCellLen, ErrDocumentTooLarge,
				)
			}
			col.AppendBytesForEncoding(raw)
			return textBuf, nil
		}
		var ok bool
		textBuf, ok = node.AppendText(textBuf[:0])
		if !ok {
			return textBuf, fmt.Errorf("vibedb: columnar string column %q decode failed", col.Name)
		}
		if len(textBuf) > columnbatch.MaxCellLen {
			return textBuf, fmt.Errorf(
				"vibedb: columnar string column %q value of %d bytes exceeds the %d-byte cell limit: %w",
				col.Name, len(textBuf), columnbatch.MaxCellLen, ErrDocumentTooLarge,
			)
		}
		col.AppendBytesForEncoding(textBuf)
	case columnbatch.TypeDynamic:
		raw := node.Raw().Src
		if len(raw) > columnbatch.MaxCellLen {
			return textBuf, fmt.Errorf(
				"vibedb: columnar dynamic column %q value of %d bytes exceeds the %d-byte cell limit: %w",
				col.Name, len(raw), columnbatch.MaxCellLen, ErrDocumentTooLarge,
			)
		}
		col.AppendDynamicJSON(raw)
	default:
		return textBuf, fmt.Errorf("vibedb: unsupported columnar type %v", col.Type)
	}
	return textBuf, nil
}

func appendJSONDocumentToColumnarBatch(
	batch *columnbatch.Batch,
	cols []columnbatch.ColSpec,
	doc []byte,
	textBuf []byte,
) ([]byte, error) {
	// A small flat row fits in stack scratch. Wide and nested values
	// still use the general parser without a column count restriction.
	var entries [16]vibejson.IndexEntry
	idx, err := vibejson.BuildIndex(doc, entries[:])
	var root vibejson.Node
	if errors.Is(err, document.ErrIndexFull) {
		parsed, parseErr := vibejson.ParseOptions(doc, vibejson.Options{ZeroCopy: true})
		if parseErr != nil {
			return textBuf, fmt.Errorf("vibedb: parse columnar row: %w", parseErr)
		}
		root = parsed.Node()
	} else if err != nil {
		return textBuf, fmt.Errorf("vibedb: parse columnar row: %w", err)
	} else {
		root = idx.Root()
	}
	if root.Kind() != document.Object {
		return textBuf, errors.New("vibedb: columnar row must be a JSON object")
	}
	for ci, spec := range cols {
		col := &batch.Cols[ci]
		field, ok := root.Get(spec.Name)
		if !ok || field.Kind() == document.Null {
			appendColumnarNull(col)
			continue
		}
		textBuf, err = appendColumnarNode(col, field, textBuf)
		if err != nil {
			return textBuf, err
		}
	}
	batch.Rows++
	return textBuf, nil
}

func appendColumnarJSONString[S ~[]byte | ~string](dst []byte, raw S) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		if i > start {
			dst = append(dst, raw[start:i]...)
		}
		switch c {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			const hex = "0123456789abcdef"
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
		}
		start = i + 1
	}
	if start < len(raw) {
		dst = append(dst, raw[start:]...)
	}
	return append(dst, '"')
}

func appendColumnarScaledInt64(dst []byte, v int64, scale int) []byte {
	if scale <= 0 {
		return strconv.AppendInt(dst, v, 10)
	}
	if v < 0 {
		dst = append(dst, '-')
		v = -v
	}
	var digits [24]byte
	s := strconv.AppendUint(digits[:0], uint64(v), 10)
	if len(s) <= scale {
		dst = append(dst, '0', '.')
		for i := 0; i < scale-len(s); i++ {
			dst = append(dst, '0')
		}
		return append(dst, s...)
	}
	split := len(s) - scale
	dst = append(dst, s[:split]...)
	dst = append(dst, '.')
	return append(dst, s[split:]...)
}

func appendColumnarBatchRowJSON(dst []byte, b *columnbatch.Batch, row int) []byte {
	dst = append(dst, '{')
	for ci := range b.Cols {
		col := &b.Cols[ci]
		if ci > 0 {
			dst = append(dst, ',')
		}
		dst = appendColumnarJSONString(dst, col.Name)
		dst = append(dst, ':')
		if col.IsNull(row) {
			dst = append(dst, "null"...)
			continue
		}
		switch col.Type {
		case columnbatch.TypeInt64:
			dst = strconv.AppendInt(dst, col.I64[row], 10)
		case columnbatch.TypeFloat64:
			f := col.F64[row]
			if math.IsNaN(f) || math.IsInf(f, 0) {
				dst = append(dst, "null"...)
			} else {
				dst = pginput.AppendFloat8(dst, f)
			}
		case columnbatch.TypeBool:
			if col.Bool(row) {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case columnbatch.TypeDecimal:
			dst = appendColumnarScaledInt64(dst, col.I64[row], int(col.Scale))
		case columnbatch.TypeBytes:
			dst = appendColumnarJSONString(dst, col.Bytes(row))
		case columnbatch.TypeDynamic:
			kind := columnbatch.DynamicKind(col.Kinds[row])
			word := col.Words[row]
			switch kind {
			case columnbatch.DynNull:
				dst = append(dst, "null"...)
			case columnbatch.DynBool:
				if word != 0 {
					dst = append(dst, "true"...)
				} else {
					dst = append(dst, "false"...)
				}
			case columnbatch.DynInt64:
				dst = strconv.AppendInt(dst, int64(word), 10)
			case columnbatch.DynFloat64:
				f := math.Float64frombits(word)
				if math.IsNaN(f) || math.IsInf(f, 0) {
					dst = append(dst, "null"...)
				} else {
					dst = strconv.AppendFloat(dst, f, 'g', -1, 64)
				}
			case columnbatch.DynBytes:
				off, length := columnbatch.UnpackRef(word)
				dst = appendColumnarJSONString(dst, col.Arena[off:off+length])
			case columnbatch.DynJSON:
				off, length := columnbatch.UnpackRef(word)
				raw := col.Arena[off : off+length]
				if len(raw) == 0 {
					dst = append(dst, "null"...)
				} else {
					dst = append(dst, raw...)
				}
			default:
				dst = append(dst, "null"...)
			}
		default:
			dst = append(dst, "null"...)
		}
	}
	dst = append(dst, '}')
	return dst
}

func (c *Table) appendColumnarLeafValue(
	dst []byte,
	lease *storeio.PageLease,
	storeID [16]byte,
	bucket storeio.BucketID,
	keyBytes []byte,
	admission ReadAdmission,
) ([]byte, bool, error) {
	view, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
		lease.Header(), lease.Payload(), storeID, bucket,
	)
	if !ok {
		return dst, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	rowIdx, found := view.FindKey(keyBytes)
	if !found {
		return dst, false, nil
	}
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	if err := view.DecodeRowProjectedInto(batch, rowIdx, nil); err != nil {
		return dst, false, err
	}
	if admission != nil {
		var scratch [ReadAdmissionScratchBytes]byte
		encoded := appendColumnarBatchRowJSON(scratch[:0], batch, 0)
		if !admission.AdmitRead(len(encoded)) {
			return dst, false, ErrReadNotAdmitted
		}
		return append(dst, encoded...), true, nil
	}
	return appendColumnarBatchRowJSON(dst, batch, 0), true, nil
}

func columnarLeafContains(
	lease *storeio.PageLease,
	storeID [16]byte,
	bucket storeio.BucketID,
	key []byte,
) (bool, error) {
	view, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
		lease.Header(), lease.Payload(), storeID, bucket,
	)
	if !ok {
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	_, found := view.FindKey(key)
	return found, nil
}

func (c *Table) decodeColumnarLeafRecords(
	lease *storeio.PageLease,
	bucket storeio.BucketID,
) ([]storeio.CommonPrimaryLeafRecord, error) {
	cls := storeio.PrimaryLeafClassPayload(lease.Payload())
	switch cls {
	case storeio.CommonPrimaryLeafCompact:
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), lease.Payload(), c.storeID, bucket,
		)
		if !ok {
			return nil, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if stripe.Len() != 0 {
			return nil, ErrColumnarLeafMismatch
		}
		return nil, nil
	case storeio.CommonPrimaryLeafColumnar:
		view, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
			lease.Header(), lease.Payload(), c.storeID, bucket,
		)
		if !ok {
			return nil, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if view.Len() == 0 {
			return nil, nil
		}
		keys, _, kOK := view.DecodeKeysInto(nil, nil)
		if !kOK {
			return nil, storeio.ErrCommonPrimaryLeafCorrupt
		}
		batch := columnbatch.GetBatch()
		defer columnbatch.PutBatch(batch)
		if err := view.DecodeInto(batch); err != nil {
			return nil, err
		}
		records := make([]storeio.CommonPrimaryLeafRecord, len(keys))
		var valArena []byte
		starts := make([]int, len(keys))
		ends := make([]int, len(keys))
		for i := range keys {
			starts[i] = len(valArena)
			valArena = appendColumnarBatchRowJSON(valArena, batch, i)
			ends[i] = len(valArena)
		}
		for i := range keys {
			records[i] = storeio.CommonPrimaryLeafRecord{
				Key:   keys[i],
				Value: storeio.CommonPrimaryLeafValue{Inline: valArena[starts[i]:ends[i]:ends[i]]},
			}
		}
		return records, nil
	default:
		return nil, storeio.ErrCommonPrimaryLeafCorrupt
	}
}

// A leaf merge owns all key views until the image or split key is copied.
// Share scratch across tables without retaining borrowed mutation keys.
type columnarMergeScratch struct {
	builder          storeio.ColumnarPrimaryLeafBuilder
	existing, merged [][]byte
	arena            []byte
}

var columnarMerges = memlife.NewPool[columnarMergeScratch](nil, (*columnarMergeScratch).reset)

func (s *columnarMergeScratch) reset() bool {
	s.existing = memlife.ResetSlice(s.existing[:cap(s.existing)], storeio.ColumnarPrimaryLeafMaxRows)
	s.merged = memlife.ResetSlice(s.merged[:cap(s.merged)], 2*storeio.ColumnarPrimaryLeafMaxRows)
	s.arena = memlife.ReuseBytes(s.arena, 2*storeio.CommonPrimaryLeafMaxExtentBytes)
	s.builder.ResetScratch()
	return true
}

func (c *Table) decodeColumnarBatchSource(leafLease *storeio.PageLease, bucket storeio.BucketID, scratch *columnarMergeScratch, existingBatch *columnbatch.Batch) error {
	cls := storeio.PrimaryLeafClassPayload(leafLease.Payload())
	switch cls {
	case storeio.CommonPrimaryLeafCompact:
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			leafLease.Header(), leafLease.Payload(), c.storeID, bucket,
		)
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		if stripe.Len() != 0 {
			return ErrColumnarLeafMismatch
		}
	case storeio.CommonPrimaryLeafColumnar:
		view, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
			leafLease.Header(), leafLease.Payload(), c.storeID, bucket,
		)
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		if view.Len() > 0 {
			var kOK bool
			scratch.existing, scratch.arena, kOK = view.DecodeKeysInto(scratch.existing, scratch.arena)
			if !kOK {
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			if err := view.DecodeInto(existingBatch); err != nil {
				return err
			}
		}
	default:
		return storeio.ErrCommonPrimaryLeafCorrupt
	}

	return nil
}

// A structural split redistributes the published rows before retrying the
// mutation batch. Keep their typed values separate from the pending JSON.
type columnarSplitRows struct {
	scratch      *columnarMergeScratch
	source, work *columnbatch.Batch
	records      []storeio.CommonPrimaryLeafRecord
}

var splitRowsPool = memlife.NewPool[columnarSplitRows](nil, (*columnarSplitRows).reset)

func (s *columnarSplitRows) reset() bool {
	s.records = memlife.ResetSlice(s.records[:cap(s.records)], storeio.ColumnarPrimaryLeafMaxRows)
	columnarMerges.Put(s.scratch)
	columnbatch.PutBatch(s.source)
	columnbatch.PutBatch(s.work)
	s.scratch, s.source, s.work = nil, nil, nil
	return true
}

func (c *Table) loadColumnarSplit(s *columnarSplitRows, lease *storeio.PageLease, bucket storeio.BucketID) error {
	s.scratch = columnarMerges.Get()
	s.source, s.work = columnbatch.GetBatch(), columnbatch.GetBatch()
	if err := c.decodeColumnarBatchSource(lease, bucket, s.scratch, s.source); err != nil {
		return err
	}
	keys := s.scratch.existing
	if cap(s.records) < len(keys) {
		s.records = make([]storeio.CommonPrimaryLeafRecord, len(keys))
	}
	s.records = s.records[:len(keys)]
	for i, key := range keys {
		s.records[i].Key = key
	}
	return nil
}

// fit copies unchanged rows directly from the decoded leaf. The merge
// preserves key order and supplies an inline document for every mutation.
func (s *columnarSplitRows) fit(c *Table, rows []storeio.CommonPrimaryLeafRecord, generation uint64, bucket storeio.BucketID) (int, error) {
	if len(rows) > storeio.ColumnarPrimaryLeafMaxRows {
		return 0, storeio.ErrCommonPrimaryLeafFull
	}
	cols := c.options.ColumnarCols
	batch := s.work
	batch.ResetSchema(cols...)
	sc := s.scratch
	if cap(sc.merged) < len(rows) {
		sc.merged = make([][]byte, len(rows))
	}
	keys := sc.merged[:len(rows)]
	sc.merged = sc.merged[:max(len(sc.merged), len(rows))]
	var text []byte
	at := -1
	for i, row := range rows {
		keys[i] = row.Key
		if row.Value.Inline != nil {
			var err error
			text, err = appendJSONDocumentToColumnarBatch(batch, cols, row.Value.Inline, text)
			if err != nil {
				return 0, err
			}
			continue
		}
		if at < 0 {
			at = primaryBatchTopologyLowerBound(s.records, 0, row.Key)
		}
		for at < len(s.records) && bytes.Compare(s.records[at].Key, row.Key) < 0 {
			at++
		}
		if at == len(s.records) || !bytes.Equal(s.records[at].Key, row.Key) {
			return 0, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if err := batch.AppendRowForEncoding(s.source, at); err != nil {
			return 0, err
		}
		at++
	}
	image, err := storeio.EncodeBestColumnarPrimaryLeaf(
		c.primaryLeafScratch,
		storeio.CommonPrimaryLeafHeader{StoreID: c.storeID, Generation: generation, Bucket: bucket},
		keys, batch, &sc.builder,
	)
	return len(image), err
}
