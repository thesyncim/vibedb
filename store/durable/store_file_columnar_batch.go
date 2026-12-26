package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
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
	for i := 0; i < len(raw); i++ {
		c := raw[i]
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
			if c < 0x20 {
				const hex = "0123456789abcdef"
				dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
			} else {
				dst = append(dst, c)
			}
		}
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

var columnarMerges = sync.Pool{New: func() any { return new(columnarMergeScratch) }}

func (s *columnarMergeScratch) release() {
	clear(s.existing)
	clear(s.merged)
	s.existing, s.merged = s.existing[:0], s.merged[:0]
	if cap(s.arena) > 2*storeio.CommonPrimaryLeafMaxExtentBytes {
		s.arena = nil
	}
	s.builder.ResetScratch()
	columnarMerges.Put(s)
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

var splitRowsPool = sync.Pool{New: func() any { return new(columnarSplitRows) }}

func (s *columnarSplitRows) release() {
	clear(s.records)
	s.scratch.release()
	columnbatch.PutBatch(s.source)
	columnbatch.PutBatch(s.work)
	s.scratch, s.source, s.work = nil, nil, nil
	splitRowsPool.Put(s)
}

func (c *Table) loadColumnarSplit(s *columnarSplitRows, lease *storeio.PageLease, bucket storeio.BucketID) error {
	s.scratch = columnarMerges.Get().(*columnarMergeScratch)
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

func (c *Table) buildColumnarPrimaryBatchLeaf(
	baseGen uint64,
	leaf *primaryBatchLeaf,
	leafLease *storeio.PageLease,
) ([]byte, error) {
	leaf.tailAppendOnly = false
	leaf.stableSlots = false

	scratch := columnarMerges.Get().(*columnarMergeScratch)
	defer scratch.release()
	existingBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(existingBatch)
	// A single increasing key can reuse the admitted compressed prefix.
	// A full leaf falls through to the normal split-key selection path.
	if leaf.mutationEnd-leaf.mutationAt == 1 && !c.batchPrimaryMutations[leaf.mutationAt].remove {
		handled, err := c.appendColumnarBatchTail(baseGen, leaf, leafLease, existingBatch, &scratch.builder)
		if handled || err != nil {
			return nil, err
		}
	}
	if err := c.decodeColumnarBatchSource(leafLease, leaf.resident.Bucket, scratch, existingBatch); err != nil {
		return nil, err
	}
	existingKeys := scratch.existing

	cols := c.options.ColumnarCols
	needed := min(storeio.ColumnarPrimaryLeafMaxRows, len(existingKeys)+(leaf.mutationEnd-leaf.mutationAt))
	var textBuf []byte
	applied := 0
	ei := 0
	mi := leaf.mutationAt
	var mergedKeys [][]byte
	mergedBatch := existingBatch
	// Mutations are sorted. When the first key follows the entire leaf,
	// append directly to private decoder storage. Keep dictionary and
	// variable-width columns on the normalizing merge path.
	if len(existingKeys) > 0 && mi < leaf.mutationEnd &&
		bytes.Compare(existingKeys[len(existingKeys)-1], c.batchPrimaryMutations[mi].key) < 0 &&
		canExtendColumnarBatch(existingBatch, cols, len(existingKeys)) {
		ei = len(existingKeys)
		mergedKeys = slices.Grow(existingKeys, needed-ei)
		// release must clear borrowed mutation keys even on an early split.
		scratch.existing = mergedKeys[:needed]
	} else {
		mergedBatch = columnbatch.GetBatch()
		defer columnbatch.PutBatch(mergedBatch)
		mergedBatch.ResetSchema(cols...)
		if cap(scratch.merged) < needed {
			scratch.merged = make([][]byte, min(storeio.ColumnarPrimaryLeafMaxRows, max(needed, 2*cap(scratch.merged))))
		}
		scratch.merged = scratch.merged[:needed]
		mergedKeys = scratch.merged[:0]
	}
	for ei < len(existingKeys) || mi < leaf.mutationEnd {
		// Split before appending beyond the typed batch. A trailing
		// delete that consumes no output row can still finish in place.
		if len(mergedKeys) == storeio.ColumnarPrimaryLeafMaxRows {
			nextIsDelete := mi < leaf.mutationEnd && c.batchPrimaryMutations[mi].remove &&
				(ei == len(existingKeys) || bytes.Compare(c.batchPrimaryMutations[mi].key, existingKeys[ei]) <= 0)
			if !nextIsDelete {
				c.primaryLeafSplitRequired.Add(1)
				return bytes.Clone(mergedKeys[len(mergedKeys)/2]), errBatchLeafFull
			}
		}
		cmp := 1
		if mi >= leaf.mutationEnd {
			cmp = -1
		} else if ei < len(existingKeys) {
			cmp = bytes.Compare(existingKeys[ei], c.batchPrimaryMutations[mi].key)
		}
		if cmp < 0 {
			mergedKeys = append(mergedKeys, existingKeys[ei])
			if err := mergedBatch.AppendRowForEncoding(existingBatch, ei); err != nil {
				return nil, err
			}
			ei++
			continue
		}
		mut := &c.batchPrimaryMutations[mi]
		if cmp == 0 {
			mut.found = true
			applied++
			ei++
		} else {
			mut.found = false
			if !mut.remove {
				applied++
			}
		}
		if !mut.remove {
			mergedKeys = append(mergedKeys, mut.key)
			var encErr error
			textBuf, encErr = appendJSONDocumentToColumnarBatch(mergedBatch, cols, mut.value, textBuf)
			if encErr != nil {
				return nil, encErr
			}
		}
		mi++
	}

	leaf.initialLen = len(existingKeys)
	leaf.applied = applied
	if applied == 0 {
		leaf.skip = true
		return nil, nil
	}
	leaf.docDelta = len(mergedKeys) - len(existingKeys)
	leaf.finalLen = len(mergedKeys)
	leaf.frameGen = baseGen + 1
	image, err := storeio.EncodeBestColumnarPrimaryLeaf(
		c.primaryLeafScratch,
		storeio.CommonPrimaryLeafHeader{
			StoreID: c.storeID, Generation: leaf.frameGen, Bucket: leaf.resident.Bucket,
		},
		mergedKeys, mergedBatch, &scratch.builder,
	)
	if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		if len(mergedKeys) < 2 {
			return nil, ErrDocumentTooLarge
		}
		c.primaryLeafSplitRequired.Add(1)
		return append([]byte(nil), mergedKeys[len(mergedKeys)/2]...), errors.Join(
			ErrPrimaryLeafSplitRequired, err,
		)
	}
	if err != nil {
		return nil, err
	}
	leaf.imageOffset = len(c.batchPrimaryLeafArena)
	c.batchPrimaryLeafArena = append(c.batchPrimaryLeafArena, image...)
	leaf.imageLength = len(c.batchPrimaryLeafArena) - leaf.imageOffset
	return nil, nil
}

func (c *Table) appendColumnarBatchTail(
	baseGen uint64, leaf *primaryBatchLeaf, lease *storeio.PageLease,
	batch *columnbatch.Batch, builder *storeio.ColumnarPrimaryLeafBuilder,
) (bool, error) {
	// Variable-width encodings need normalization. Decline before decoding
	// so they pay for only the ordinary merge.
	for _, spec := range c.options.ColumnarCols {
		switch spec.Type {
		case columnbatch.TypeBool, columnbatch.TypeFloat64, columnbatch.TypeInt64, columnbatch.TypeDecimal:
		default:
			return false, nil
		}
	}
	bucket := leaf.resident.Bucket
	if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafColumnar {
		return false, nil
	}
	view, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(lease.Header(), lease.Payload(), c.storeID, bucket)
	if !ok {
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	n := view.Len()
	if n == 0 || n >= storeio.ColumnarPrimaryLeafMaxRows {
		return false, nil
	}
	mut := &c.batchPrimaryMutations[leaf.mutationAt]
	var buf [storeio.CommonPrimaryLeafMaxKeyBytes]byte
	last, ok := view.AppendKey(buf[:0], n-1)
	if !ok {
		return false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if bytes.Compare(mut.key, last) <= 0 {
		return false, nil
	}
	if err := view.DecodeInto(batch); err != nil {
		return false, err
	}
	cols := c.options.ColumnarCols
	if !canExtendColumnarBatch(batch, cols, n) {
		return false, nil
	}
	if _, err := appendJSONDocumentToColumnarBatch(batch, cols, mut.value, nil); err != nil {
		return false, err
	}
	image, err := view.EncodeAppended(c.primaryLeafScratch, storeio.CommonPrimaryLeafHeader{StoreID: c.storeID, Generation: baseGen + 1, Bucket: bucket}, mut.key, batch, builder)
	if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	mut.found = false
	leaf.initialLen, leaf.finalLen = n, n+1
	leaf.applied, leaf.docDelta = 1, 1
	leaf.frameGen = baseGen + 1
	leaf.imageOffset = len(c.batchPrimaryLeafArena)
	c.batchPrimaryLeafArena = append(c.batchPrimaryLeafArena, image...)
	leaf.imageLength = len(image)
	return true, nil
}

func (c *Table) fitColumnarStructuralLeaf(
	generation uint64,
	bucket storeio.BucketID,
	rows []storeio.CommonPrimaryLeafRecord,
) (int, error) {
	if len(rows) > storeio.ColumnarPrimaryLeafMaxRows {
		return 0, errors.Join(ErrPrimaryLeafSplitRequired, storeio.ErrCommonPrimaryLeafFull)
	}
	cols := c.options.ColumnarCols
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	batch.ResetSchema(cols...)
	var keysStack [64][]byte
	var keys [][]byte
	if len(rows) <= len(keysStack) {
		keys = keysStack[:len(rows)]
	} else {
		keys = make([][]byte, len(rows))
	}
	var textBuf []byte
	for i := range rows {
		keys[i] = rows[i].Key
		var err error
		textBuf, err = appendJSONDocumentToColumnarBatch(batch, cols, rows[i].Value.Inline, textBuf)
		if err != nil {
			return 0, err
		}
	}
	var builder storeio.ColumnarPrimaryLeafBuilder
	image, err := storeio.EncodeBestColumnarPrimaryLeaf(
		c.primaryLeafScratch,
		storeio.CommonPrimaryLeafHeader{
			StoreID: c.storeID, Generation: generation, Bucket: bucket,
		},
		keys, batch, &builder,
	)
	if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
		return 0, errors.Join(ErrPrimaryLeafSplitRequired, storeio.ErrCommonPrimaryLeafFull)
	}
	if err != nil {
		return 0, err
	}
	return len(image), nil
}

func (c *Table) planColumnarPrimaryBatchTopologyCuts(
	split *columnarSplitRows, baseRows, prospective []storeio.CommonPrimaryLeafRecord,
) ([][]byte, [][]byte, error) {
	unionKeys := make([][]byte, 0, len(baseRows)+len(prospective))
	bi, pi := 0, 0
	for bi < len(baseRows) || pi < len(prospective) {
		if pi >= len(prospective) {
			unionKeys = append(unionKeys, baseRows[bi].Key)
			bi++
			continue
		}
		if bi >= len(baseRows) {
			unionKeys = append(unionKeys, prospective[pi].Key)
			pi++
			continue
		}
		cmp := bytes.Compare(baseRows[bi].Key, prospective[pi].Key)
		switch {
		case cmp < 0:
			unionKeys = append(unionKeys, baseRows[bi].Key)
			bi++
		case cmp == 0:
			unionKeys = append(unionKeys, baseRows[bi].Key)
			bi++
			pi++
		default:
			unionKeys = append(unionKeys, prospective[pi].Key)
			pi++
		}
	}
	if len(prospective) < 2 {
		return nil, unionKeys, nil
	}

	fits := func(chunk []storeio.CommonPrimaryLeafRecord) (bool, error) {
		_, err := split.fit(c, chunk, 1, 0)
		if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return true, nil
	}

	var cuts [][]byte
	// size is about how many bytes chunk takes, or 0. A chunk that is clearly
	// too large is split without encoding it.
	var partition func(chunk []storeio.CommonPrimaryLeafRecord, size int) error
	partition = func(chunk []storeio.CommonPrimaryLeafRecord, size int) error {
		if size <= storeio.ColumnarPrimaryLeafMaxPayload*5/4 {
			ok, err := fits(chunk)
			if ok || err != nil {
				return err
			}
			size = split.scratch.builder.Size()
		}
		if len(chunk) < 2 {
			return ErrDocumentTooLarge
		}
		mid := len(chunk) / 2
		if err := partition(chunk[:mid], size/2); err != nil {
			return err
		}
		cuts = append(cuts, chunk[mid].Key)
		return partition(chunk[mid:], size/2)
	}

	mid := len(prospective) / 2
	if err := partition(prospective[:mid], 0); err != nil {
		if errors.Is(err, ErrDocumentTooLarge) {
			return nil, unionKeys, nil
		}
		return nil, nil, err
	}
	cuts = append(cuts, prospective[mid].Key)
	if err := partition(prospective[mid:], 0); err != nil {
		if errors.Is(err, ErrDocumentTooLarge) {
			return nil, unionKeys, nil
		}
		return nil, nil, err
	}
	return cuts, unionKeys, nil
}

func appendColumnarPrefixUpperBound(dst, prefix []byte) ([]byte, bool) {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] != 0xff {
			dst = append(dst, prefix[:i+1]...)
			dst[len(dst)-1]++
			return dst, true
		}
	}
	return nil, false
}

func (c *Table) rangeColumnarPrimaryGraphBuffer(
	state *fileStoreState,
	generation uint64,
	lower, upper, prefix, scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) || fn == nil {
		return scratch, nil
	}
	if generation == 0 {
		generation = state.root.Generation
	}
	effLower := lower
	effUpper := upper
	if len(prefix) != 0 {
		if len(effLower) == 0 || bytes.Compare(prefix, effLower) > 0 {
			effLower = prefix
		}
		var pUpperBuf [64]byte
		if pUpper, ok := appendColumnarPrefixUpperBound(pUpperBuf[:0], prefix); ok {
			if len(effUpper) == 0 || bytes.Compare(pUpper, effUpper) < 0 {
				effUpper = pUpper
			}
		}
	}
	if len(effLower) != 0 && len(effUpper) != 0 && bytes.Compare(effLower, effUpper) >= 0 {
		return scratch, nil
	}

	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	var (
		keys     [][]byte
		keyArena []byte
	)
	stopErr := errors.New("columnar range stop")

	visitLeafLease := func(lease *storeio.PageLease, bucket storeio.BucketID) error {
		payload := lease.Payload()
		cls := storeio.PrimaryLeafClassPayload(payload)
		if cls == storeio.CommonPrimaryLeafCompact {
			stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
				lease.Header(), payload, c.storeID, bucket,
			)
			if !ok {
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			if stripe.Len() == 0 {
				return nil
			}
			return ErrColumnarLeafMismatch
		}
		if cls != storeio.CommonPrimaryLeafColumnar {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		view, ok := storeio.AdmittedCachedColumnarPrimaryLeaf(
			lease.Header(), payload, c.storeID, bucket,
		)
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		if view.Len() == 0 {
			return nil
		}
		if view.IsWide() {
			totalRows := view.Len()
			hasStripeOv := view.HasStripeOverflow()
			hasKeysOv := view.HasKeysOverflow()
			var stripe []byte
			if hasStripeOv {
				var sErr error
				stripe, sErr = c.readColumnarOverflowChainInto(nil, view.StripeOverflowHead(), view.StripeTotalBytes(), state)
				if sErr != nil {
					return sErr
				}
			} else {
				stripe = view.InlineStripe()
			}
			if hasKeysOv {
				keyBuf, kErr := c.readColumnarOverflowChainInto(nil, view.KeyOverflowHead(), view.KeyBlockTotalBytes(), state)
				if kErr != nil {
					return kErr
				}
				var kOK bool
				keys, keyArena, kOK = storeio.DecodeKeyBlockInto(keyBuf, totalRows, keys[:0], keyArena[:0])
				if !kOK {
					return storeio.ErrCommonPrimaryLeafCorrupt
				}
			} else {
				var kOK bool
				keys, keyArena, kOK = view.DecodeKeysInto(keys[:0], keyArena[:0])
				if !kOK {
					return storeio.ErrCommonPrimaryLeafCorrupt
				}
			}
			start := 0
			if len(effLower) != 0 {
				lo, hi := 0, len(keys)
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					if bytes.Compare(keys[mid], effLower) < 0 {
						lo = mid + 1
					} else {
						hi = mid
					}
				}
				start = lo
			}
			if start >= len(keys) {
				return nil
			}
			if len(effUpper) != 0 && bytes.Compare(keys[start], effUpper) >= 0 {
				return stopErr
			}
			for off := start; off < totalRows; off += columnbatch.MaxBatchRows {
				chunkRows := min(columnbatch.MaxBatchRows, totalRows-off)
				if err := columnbatch.DecodeWideStripeChunkInto(batch, stripe, off, chunkRows, nil); err != nil {
					return err
				}
				for i := 0; i < chunkRows; i++ {
					k := keys[off+i]
					if len(effUpper) != 0 && bytes.Compare(k, effUpper) >= 0 {
						return stopErr
					}
					if len(prefix) != 0 && !bytes.HasPrefix(k, prefix) {
						return stopErr
					}
					scratch = appendColumnarBatchRowJSON(scratch[:0], batch, i)
					if err := fn(k, scratch); err != nil {
						return err
					}
				}
			}
			return nil
		}
		var kOK bool
		keys, keyArena, kOK = view.DecodeKeysInto(keys[:0], keyArena[:0])
		if !kOK {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		start := 0
		if len(effLower) != 0 {
			lo, hi := 0, len(keys)
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if bytes.Compare(keys[mid], effLower) < 0 {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			start = lo
		}
		if start >= len(keys) {
			return nil
		}
		if len(effUpper) != 0 && bytes.Compare(keys[start], effUpper) >= 0 {
			return stopErr
		}
		if err := view.DecodeInto(batch); err != nil {
			return err
		}
		for i := start; i < len(keys); i++ {
			k := keys[i]
			if len(effUpper) != 0 && bytes.Compare(k, effUpper) >= 0 {
				return stopErr
			}
			if len(prefix) != 0 && !bytes.HasPrefix(k, prefix) {
				return stopErr
			}
			scratch = appendColumnarBatchRowJSON(scratch[:0], batch, i)
			if err := fn(k, scratch); err != nil {
				return err
			}
		}
		return nil
	}

	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.PrimaryRoot.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}

	if router := c.primaryRouter.Load(); router != nil && router.Generation() == generation && router.Len() > 0 {
		n := router.Len()
		startRank := 0
		if len(effLower) != 0 {
			startRoute, ok := router.Route(effLower)
			if !ok {
				return scratch, storeio.ErrSegmentedTabletRouterCorrupt
			}
			startRank = startRoute.Rank()
		}
		for rank := startRank; rank < n; rank++ {
			route, ok := router.RouteAtRank(rank)
			if !ok {
				return scratch, storeio.ErrSegmentedTabletRouterCorrupt
			}
			if len(effUpper) != 0 {
				_, floor, floorOK := router.ResolveBucketFloor(route.Bucket)
				if floorOK && len(floor) > 0 && bytes.Compare(floor, effUpper) >= 0 {
					break
				}
			}
			if route.Ref.Generation <= generation {
				lease, err := router.AcquireLeaf(c.cache, route)
				if err != nil {
					return scratch, err
				}
				visitErr := visitLeafLease(&lease, route.Bucket)
				lease.Release()
				if errors.Is(visitErr, stopErr) {
					return scratch, nil
				}
				if visitErr != nil {
					return scratch, visitErr
				}
				continue
			}
			_, floor, floorOK := router.ResolveBucketFloor(route.Bucket)
			if !floorOK {
				return scratch, storeio.ErrSegmentedTabletRouterCorrupt
			}
			rootedRoute, err := c.routeKeyInPrimaryRoot(state.root.PrimaryRoot, catBounds, floor)
			if err != nil {
				return scratch, err
			}
			lease, err := c.cache.Acquire(rootedRoute.Ref)
			if err != nil {
				return scratch, err
			}
			visitErr := visitLeafLease(&lease, rootedRoute.Bucket)
			lease.Release()
			if errors.Is(visitErr, stopErr) {
				return scratch, nil
			}
			if visitErr != nil {
				return scratch, visitErr
			}
		}
		return scratch, nil
	}

	err := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return err
		}
		visitErr := visitLeafLease(&lease, route.Bucket)
		lease.Release()
		return visitErr
	})
	if errors.Is(err, stopErr) {
		return scratch, nil
	}
	return scratch, err
}

func canExtendColumnarBatch(b *columnbatch.Batch, cols []columnbatch.ColSpec, rows int) bool {
	if b.Rows != rows || b.HasSel || len(b.Cols) != len(cols) {
		return false
	}
	for i, spec := range cols {
		col := &b.Cols[i]
		if col.Rows != rows || col.Type != spec.Type {
			return false
		}
		switch spec.Type {
		case columnbatch.TypeBool, columnbatch.TypeFloat64, columnbatch.TypeInt64:
		case columnbatch.TypeDecimal:
			if col.Scale != spec.Scale {
				return false
			}
		default:
			return false
		}
	}
	return true
}
