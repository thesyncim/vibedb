package columnbatch

// AppendFrom appends row from src into c. c and src must share the same ColType.
func (c *Column) AppendFrom(src *Column, row int) error {
	if src == nil || row < 0 || row >= src.Rows || c.Type != src.Type {
		return ErrInvalidColumn
	}
	if c.Rows >= MaxBatchRows {
		return ErrBoundsExceeded
	}
	if src.IsNull(row) {
		c.AppendNull()
		return nil
	}
	switch c.Type {
	case TypeInt64, TypeDecimal:
		c.AppendInt64(src.I64[row])
	case TypeFloat64:
		c.AppendFloat64(src.F64[row])
	case TypeBool:
		c.AppendBool(src.Bool(row))
	case TypeBytes:
		c.AppendBytes(src.Bytes(row))
	case TypeDynamic:
		switch src.DynamicKindAt(row) {
		case DynNull:
			c.AppendNull()
		case DynBool:
			c.AppendDynamicBool(src.DynamicBool(row))
		case DynInt64:
			c.AppendDynamicInt64(src.DynamicInt64(row))
		case DynFloat64:
			c.AppendDynamicFloat64(src.DynamicFloat64(row))
		case DynBytes:
			c.AppendDynamicBytes(src.DynamicBytes(row))
		case DynJSON:
			c.AppendDynamicJSON(src.DynamicBytes(row))
		default:
			return ErrInvalidColumn
		}
	default:
		return ErrInvalidColumn
	}
	return nil
}

// AppendRowFrom appends row from src into b. b must already be initialized with
// the same column count and types as src. Validation is performed upfront so an
// error never leaves b partially mutated.
func (b *Batch) AppendRowFrom(src *Batch, row int) error {
	return b.appendRowFrom(src, row, false)
}

// AppendRowForEncoding copies a typed row into encoder scratch. Equal byte
// cells may share an arena range within the destination.
func (b *Batch) AppendRowForEncoding(src *Batch, row int) error {
	return b.appendRowFrom(src, row, true)
}

func (b *Batch) appendRowFrom(src *Batch, row int, encoding bool) error {
	if b == nil || src == nil || row < 0 || row >= src.Rows || len(b.Cols) != len(src.Cols) {
		return ErrInvalidBatch
	}
	if b.Rows >= MaxBatchRows {
		return ErrBoundsExceeded
	}
	for i := range b.Cols {
		if b.Cols[i].Type != src.Cols[i].Type || row >= src.Cols[i].Rows {
			return ErrInvalidColumn
		}
		if b.Cols[i].Rows >= MaxBatchRows {
			return ErrBoundsExceeded
		}
		if src.Cols[i].Type == TypeDynamic && !src.Cols[i].IsNull(row) {
			if !src.Cols[i].DynamicKindAt(row).Valid() {
				return ErrInvalidColumn
			}
		}
	}
	for i := range b.Cols {
		if encoding && src.Cols[i].Type == TypeBytes && !src.Cols[i].IsNull(row) {
			b.Cols[i].AppendBytesForEncoding(src.Cols[i].Bytes(row))
			continue
		}
		if err := b.Cols[i].AppendFrom(&src.Cols[i], row); err != nil {
			return err
		}
	}
	b.Rows++
	return nil
}

// ExtractRowInto resets dst to b's schema and copies a single row into dst.
func (b *Batch) ExtractRowInto(dst *Batch, row int) error {
	if b == nil || dst == nil || row < 0 || row >= b.Rows {
		return ErrInvalidBatch
	}
	dst.ResetSchemaFrom(b)
	return dst.AppendRowFrom(b, row)
}

// SliceRowsInto resets dst to b's schema and copies rows [start, end) into dst.
func (b *Batch) SliceRowsInto(dst *Batch, start, end int) error {
	if b == nil || dst == nil || b == dst || start < 0 || end < start || end > b.Rows {
		return ErrInvalidBatch
	}
	n := end - start
	if n > MaxBatchRows {
		return ErrBoundsExceeded
	}
	dst.ResetSchemaFrom(b)
	if n == 0 {
		return nil
	}
	if n == 1 {
		return dst.AppendRowFrom(b, start)
	}
	for i := range b.Cols {
		if err := dst.Cols[i].copyRange(&b.Cols[i], start, end); err != nil {
			dst.Reset()
			return err
		}
	}
	dst.Rows = n
	return nil
}

// Fixed-width vectors can move as a contiguous range. Use AppendFrom for
// nullable columns to canonicalize null payloads, and for variable-width
// cells to relocate references into the destination's own arena.
func (c *Column) copyRange(src *Column, start, end int) error {
	if end > src.Rows {
		return ErrInvalidColumn
	}
	if !src.HasNulls() {
		switch src.Type {
		case TypeInt64, TypeDecimal:
			if len(src.I64) < end {
				return ErrInvalidColumn
			}
			c.I64 = append(c.I64, src.I64[start:end]...)
		case TypeFloat64:
			if len(src.F64) < end {
				return ErrInvalidColumn
			}
			c.F64 = append(c.F64, src.F64[start:end]...)
		case TypeBool:
			if len(src.Bools) < NullWords(end) {
				return ErrInvalidColumn
			}
			c.Bools = appendBitRange(c.Bools, src.Bools, start, end)
		default:
			return c.copyCells(src, start, end)
		}
		c.Rows = end - start
		c.Nulls = append(c.Nulls, make([]uint64, NullWords(c.Rows))...)
		return nil
	}
	return c.copyCells(src, start, end)
}

func (c *Column) copyCells(src *Column, start, end int) error {
	for r := start; r < end; r++ {
		if err := c.AppendFrom(src, r); err != nil {
			return err
		}
	}
	return nil
}

// Rebase a physical boolean window to bit zero. Never copy padding bits
// into the next row appended to a reused batch.
func appendBitRange(dst, src []uint64, start, end int) []uint64 {
	shift := uint(start) & 63
	words := src[start>>6 : NullWords(end)]
	n := end - start
	if shift == 0 {
		dst = append(dst, words...)
	} else {
		for i := 0; i < NullWords(n); i++ {
			v := words[i] >> shift
			if i+1 < len(words) {
				v |= words[i+1] << (64 - shift)
			}
			dst = append(dst, v)
		}
	}
	if tail := uint(n) & 63; tail != 0 {
		dst[len(dst)-1] &= (uint64(1) << tail) - 1
	}
	return dst
}

// WideBatch holds up to MaxWideStripeRows rows across multiple Columns for
// cold columnar extent encoding via EncodeWideStripe. Standard Batch remains
// capped at MaxBatchRows (4096) for L1/L2 cache residency and uint16 selection vectors.
type WideBatch struct {
	Cols []Column
	Rows int
}

// Reset clears row counts on all columns while retaining backing capacities.
func (w *WideBatch) Reset() {
	w.Rows = 0
	for i := range w.Cols {
		w.Cols[i].detachView()
		w.Cols[i].Reset()
	}
}

// ResetSchema configures w to match specs while reusing column buffers.
func (w *WideBatch) ResetSchema(specs ...ColSpec) {
	w.Rows = 0
	n := len(specs)
	if cap(w.Cols) >= n {
		w.Cols = w.Cols[:n]
	} else {
		old := w.Cols
		w.Cols = make([]Column, n)
		copy(w.Cols, old)
	}
	for i, spec := range specs {
		w.Cols[i].Init(spec)
	}
}

// ViewInt64Wide configures c as a zero-copy TypeInt64 view of up to MaxWideStripeRows.
func (c *Column) ViewInt64Wide(vals []int64, nulls []uint64, hasNulls bool) {
	if len(vals) > MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.Type = TypeInt64
	c.Scale = 0
	c.Rows = len(vals)
	c.I64 = vals[:len(vals):len(vals)]
	c.Nulls = nulls[:len(nulls):len(nulls)]
	c.hasNulls = hasNulls
	c.borrowed = true
}

// ViewFloat64Wide configures c as a zero-copy TypeFloat64 view of up to MaxWideStripeRows.
func (c *Column) ViewFloat64Wide(vals []float64, nulls []uint64, hasNulls bool) {
	if len(vals) > MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.Type = TypeFloat64
	c.Scale = 0
	c.Rows = len(vals)
	c.F64 = vals[:len(vals):len(vals)]
	c.Nulls = nulls[:len(nulls):len(nulls)]
	c.hasNulls = hasNulls
	c.borrowed = true
}

// ViewBoolWide configures c as a zero-copy TypeBool view of up to MaxWideStripeRows.
func (c *Column) ViewBoolWide(bools []uint64, rows int, nulls []uint64, hasNulls bool) {
	if rows < 0 || rows > MaxWideStripeRows || len(bools) < NullWords(rows) {
		panic("columnbatch: wide stripe bool view invalid")
	}
	c.Type = TypeBool
	c.Scale = 0
	c.Rows = rows
	c.Bools = bools[:len(bools):len(bools)]
	c.Nulls = nulls[:len(nulls):len(nulls)]
	c.hasNulls = hasNulls
	c.borrowed = true
}

// ViewBytesWide configures c as a zero-copy TypeBytes view of up to MaxWideStripeRows.
func (c *Column) ViewBytesWide(refs []uint64, arena []byte, nulls []uint64, hasNulls bool) {
	if len(refs) > MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.Type = TypeBytes
	c.Scale = 0
	c.Rows = len(refs)
	c.Refs = refs[:len(refs):len(refs)]
	c.Arena = arena[:len(arena):len(arena)]
	c.Nulls = nulls[:len(nulls):len(nulls)]
	c.hasNulls = hasNulls
	c.borrowed = true
}

// AppendWideNull appends a NULL entry up to MaxWideStripeRows.
func (c *Column) AppendWideNull() {
	row := c.Rows
	if row >= MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.growNullBit(row)
	c.Nulls[row>>6] |= uint64(1) << (uint(row) & 63)
	c.hasNulls = true
	switch c.Type {
	case TypeInt64, TypeDecimal:
		c.I64 = append(c.I64, 0)
	case TypeFloat64:
		c.F64 = append(c.F64, 0)
	case TypeBool:
		c.growBoolBit(row)
		c.Bools[row>>6] &^= uint64(1) << (uint(row) & 63)
	case TypeBytes:
		c.Refs = append(c.Refs, 0)
	case TypeDynamic:
		c.Kinds = append(c.Kinds, uint8(DynNull))
		c.Words = append(c.Words, 0)
	}
	c.Rows++
}

// AppendWideInt64 appends a non-null int64 value up to MaxWideStripeRows.
func (c *Column) AppendWideInt64(v int64) {
	row := c.Rows
	if row >= MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.growNullBit(row)
	c.I64 = append(c.I64, v)
	c.Rows++
}

// AppendWideFloat64 appends a non-null float64 value up to MaxWideStripeRows.
func (c *Column) AppendWideFloat64(v float64) {
	row := c.Rows
	if row >= MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.growNullBit(row)
	c.F64 = append(c.F64, v)
	c.Rows++
}

// AppendWideBool appends a non-null bool value up to MaxWideStripeRows.
func (c *Column) AppendWideBool(v bool) {
	row := c.Rows
	if row >= MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.growNullBit(row)
	c.growBoolBit(row)
	bit := uint64(1) << (uint(row) & 63)
	if v {
		c.Bools[row>>6] |= bit
	} else {
		c.Bools[row>>6] &^= bit
	}
	c.Rows++
}

// AppendWideBytes appends a non-null byte slice up to MaxWideStripeRows.
func (c *Column) AppendWideBytes(v []byte) {
	row := c.Rows
	if row >= MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	if len(v) > MaxCellLen {
		panic("columnbatch: cell exceeds MaxCellLen")
	}
	c.growNullBit(row)
	off := len(c.Arena)
	c.Arena = append(c.Arena, v...)
	c.Refs = append(c.Refs, PackRef(off, len(v)))
	c.Rows++
}

// AppendWideString appends a non-null string up to MaxWideStripeRows.
func (c *Column) AppendWideString(s string) {
	row := c.Rows
	if row >= MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	if len(s) > MaxCellLen {
		panic("columnbatch: cell exceeds MaxCellLen")
	}
	c.growNullBit(row)
	off := len(c.Arena)
	c.Arena = append(c.Arena, s...)
	c.Refs = append(c.Refs, PackRef(off, len(s)))
	c.Rows++
}
