// Package colview defines a pure, zero-allocation, typed columnar slice view
// contract shared across VibeDB's in-memory and durable execution paths.
//
// All accessors are bounds-checked, 32-bit safe, and designed to mid-stack
// inline without interface dispatch when callers hold concrete ColView or
// TableView values. Null bitmaps follow VibeDB's execution convention: bit
// (row & 63) of nulls[row>>6] is 1 when row is NULL and 0 when non-NULL; an
// empty bitmap denotes a column with no NULL values.
package colview

import "errors"

// ColKind identifies the physical typed representation of a column view.
type ColKind uint8

const (
	// ColInvalid marks an unset or out-of-range column descriptor.
	ColInvalid ColKind = iota
	// ColInt64 stores signed 64-bit integers (including encoded timestamps).
	ColInt64
	// ColFloat64 stores IEEE-754 float64 values.
	ColFloat64
	// ColBool stores boolean values.
	ColBool
	// ColDictText stores UTF-8 text via uint32 dictionary codes and byte slices.
	ColDictText
)

// String returns the canonical short name for k.
func (k ColKind) String() string {
	switch k {
	case ColInt64:
		return "int64"
	case ColFloat64:
		return "float64"
	case ColBool:
		return "bool"
	case ColDictText:
		return "dict_text"
	default:
		return "invalid"
	}
}

var (
	// ErrInvalidShape reports a negative row count or a column whose typed slice
	// is shorter than its declared RowCount.
	ErrInvalidShape = errors.New("colview: invalid column or table shape")
	// ErrInvalidNullBitmap reports a non-empty null bitmap too short for RowCount.
	ErrInvalidNullBitmap = errors.New("colview: null bitmap shorter than row count")
	// ErrInvalidKind reports an unrecognized or unsupported ColKind.
	ErrInvalidKind = errors.New("colview: invalid column kind")
)

// NullBitmapWords returns the number of uint64 words required to hold rows null
// bits without overflowing on 32-bit platforms.
func NullBitmapWords(rows int) int {
	if rows <= 0 {
		return 0
	}
	words := rows >> 6
	if rows&63 != 0 {
		words++
	}
	return words
}

// IsNullBit reports whether row is flagged NULL in bitmap nulls (bit == 1).
// An empty bitmap means no rows are NULL. Out-of-range rows return false.
func IsNullBit(nulls []uint64, row int) bool {
	if len(nulls) == 0 || row < 0 {
		return false
	}
	word := row >> 6
	if word >= len(nulls) {
		return false
	}
	return (nulls[word] & (uint64(1) << uint(row&63))) != 0
}

// HasAnyNull reports whether any bit in [0, rows) is set in bitmap nulls.
func HasAnyNull(nulls []uint64, rows int) bool {
	if len(nulls) == 0 || rows <= 0 {
		return false
	}
	full := rows >> 6
	if full > len(nulls) {
		full = len(nulls)
	}
	for i := range full {
		if nulls[i] != 0 {
			return true
		}
	}
	rem := rows & 63
	if rem != 0 && full < len(nulls) {
		mask := (uint64(1) << uint(rem)) - 1
		return (nulls[full] & mask) != 0
	}
	return false
}

// TableReader is the zero-allocation read contract implemented by immutable
// columnar snapshots (including striped in-memory tables and materialized
// TableView batches).
type TableReader interface {
	Len() int
	NumCols() int
	Kind(col int) ColKind
	ColName(col int) string
	IsNull(col, row int) bool
	Int64(col, row int) (int64, bool)
	Float64(col, row int) (float64, bool)
	Bool(col, row int) (bool, bool)
	DictBytes(col, row int) ([]byte, bool)
}

// ColView is a non-owning, typed view over a single materialized column batch.
// Passing ColView by value performs zero heap allocations.
type ColView struct {
	Name      string
	Kind      ColKind
	RowCount  int
	Ints      []int64
	Floats    []float64
	Bools     []bool
	DictCodes []uint32
	Dict      [][]byte
	Nulls     []uint64
}

// Len returns the declared row count of the column view.
func (c ColView) Len() int { return c.RowCount }

// NullBitmap returns the column's null bitmap (bit == 1 means NULL), or nil if
// the column has no NULL bitmap attached.
func (c ColView) NullBitmap() []uint64 { return c.Nulls }

// IsNull reports whether row is NULL (or out of bounds) in c.
func (c ColView) IsNull(row int) bool {
	if row < 0 || row >= c.RowCount {
		return true
	}
	return len(c.Nulls) > row>>6 && c.Nulls[row>>6]&(1<<uint(row&63)) != 0
}

// Int64 returns the int64 value at row and true if c is a ColInt64 column, row
// is in bounds, and the cell is non-NULL.
func (c ColView) Int64(row int) (int64, bool) {
	if c.Kind != ColInt64 || uint(row) >= uint(len(c.Ints)) || row >= c.RowCount {
		return 0, false
	}
	if len(c.Nulls) > row>>6 && c.Nulls[row>>6]&(1<<uint(row&63)) != 0 {
		return 0, false
	}
	return c.Ints[row], true
}

// Float64 returns the float64 value at row and true if c is a ColFloat64
// column, row is in bounds, and the cell is non-NULL.
func (c ColView) Float64(row int) (float64, bool) {
	if c.Kind != ColFloat64 || uint(row) >= uint(len(c.Floats)) || row >= c.RowCount {
		return 0, false
	}
	if len(c.Nulls) > row>>6 && c.Nulls[row>>6]&(1<<uint(row&63)) != 0 {
		return 0, false
	}
	return c.Floats[row], true
}

// Bool returns the bool value at row and true if c is a ColBool column, row is
// in bounds, and the cell is non-NULL.
func (c ColView) Bool(row int) (bool, bool) {
	if c.Kind != ColBool || uint(row) >= uint(len(c.Bools)) || row >= c.RowCount {
		return false, false
	}
	if len(c.Nulls) > row>>6 && c.Nulls[row>>6]&(1<<uint(row&63)) != 0 {
		return false, false
	}
	return c.Bools[row], true
}

// DictBytes returns a zero-copy byte slice for the dictionary-encoded cell at
// row and true if c is ColDictText, row is in bounds, non-NULL, and the code
// references a valid dictionary entry.
func (c ColView) DictBytes(row int) ([]byte, bool) {
	if c.Kind != ColDictText || uint(row) >= uint(len(c.DictCodes)) || row >= c.RowCount {
		return nil, false
	}
	if len(c.Nulls) > row>>6 && c.Nulls[row>>6]&(1<<uint(row&63)) != 0 {
		return nil, false
	}
	code := uint(c.DictCodes[row])
	if code >= uint(len(c.Dict)) {
		return nil, false
	}
	return c.Dict[code], true
}

// Validate checks that c has a valid kind, non-negative length, sufficient
// typed slice backing, and a null bitmap large enough when present.
func (c ColView) Validate() error {
	if c.RowCount < 0 {
		return ErrInvalidShape
	}
	if len(c.Nulls) > 0 && len(c.Nulls) < NullBitmapWords(c.RowCount) {
		return ErrInvalidNullBitmap
	}
	switch c.Kind {
	case ColInt64:
		if len(c.Ints) < c.RowCount {
			return ErrInvalidShape
		}
	case ColFloat64:
		if len(c.Floats) < c.RowCount {
			return ErrInvalidShape
		}
	case ColBool:
		if len(c.Bools) < c.RowCount {
			return ErrInvalidShape
		}
	case ColDictText:
		if len(c.DictCodes) < c.RowCount {
			return ErrInvalidShape
		}
	default:
		return ErrInvalidKind
	}
	return nil
}

// TableView is a non-owning, zero-allocation typed columnar batch view over a
// caller-owned slice of ColView descriptors. It satisfies TableReader.
type TableView struct {
	cols []ColView
	rows int
}

var _ TableReader = TableView{}

// NewTableView wraps cols and row count rows without copying or allocating.
func NewTableView(cols []ColView, rows int) TableView {
	return TableView{cols: cols, rows: rows}
}

// Len returns the number of rows in t.
func (t TableView) Len() int { return t.rows }

// NumCols returns the number of columns in t.
func (t TableView) NumCols() int { return len(t.cols) }

// Kind returns the ColKind of column col, or ColInvalid if out of bounds.
func (t TableView) Kind(col int) ColKind {
	if col < 0 || col >= len(t.cols) {
		return ColInvalid
	}
	return t.cols[col].Kind
}

// Col returns the ColView at index col and true if col is in bounds.
func (t TableView) Col(col int) (ColView, bool) {
	if col < 0 || col >= len(t.cols) {
		return ColView{}, false
	}
	return t.cols[col], true
}

// ColName returns the name of column col, or "" if out of bounds.
func (t TableView) ColName(col int) string {
	if col < 0 || col >= len(t.cols) {
		return ""
	}
	return t.cols[col].Name
}

// FindCol returns the index of the first column named name, or -1 if absent.
func (t TableView) FindCol(name string) int {
	for i := range t.cols {
		if t.cols[i].Name == name {
			return i
		}
	}
	return -1
}

// NullBitmap returns the null bitmap for column col, or nil if absent or out
// of bounds.
func (t TableView) NullBitmap(col int) []uint64 {
	if col < 0 || col >= len(t.cols) {
		return nil
	}
	return t.cols[col].Nulls
}

// IsNull reports whether (col, row) is NULL or out of bounds.
func (t TableView) IsNull(col, row int) bool {
	if uint(col) >= uint(len(t.cols)) || row < 0 || row >= t.rows {
		return true
	}
	c := &t.cols[col]
	return row >= c.RowCount || (len(c.Nulls) > row>>6 && c.Nulls[row>>6]&(1<<uint(row&63)) != 0)
}

// Int64 returns the int64 value at (col, row) and true if non-NULL and valid.
func (t TableView) Int64(col, row int) (int64, bool) {
	if uint(col) >= uint(len(t.cols)) {
		return 0, false
	}
	c := &t.cols[col]
	if c.Kind != ColInt64 || uint(row) >= uint(len(c.Ints)) || row >= t.rows || row >= c.RowCount {
		return 0, false
	}
	if len(c.Nulls) > row>>6 && c.Nulls[row>>6]&(1<<uint(row&63)) != 0 {
		return 0, false
	}
	return c.Ints[row], true
}

// Float64 returns the float64 value at (col, row) and true if non-NULL and valid.
func (t TableView) Float64(col, row int) (float64, bool) {
	if uint(col) >= uint(len(t.cols)) {
		return 0, false
	}
	c := &t.cols[col]
	if c.Kind != ColFloat64 || uint(row) >= uint(len(c.Floats)) || row >= t.rows || row >= c.RowCount {
		return 0, false
	}
	if len(c.Nulls) > row>>6 && c.Nulls[row>>6]&(1<<uint(row&63)) != 0 {
		return 0, false
	}
	return c.Floats[row], true
}

// Bool returns the bool value at (col, row) and true if non-NULL and valid.
func (t TableView) Bool(col, row int) (bool, bool) {
	if uint(col) >= uint(len(t.cols)) {
		return false, false
	}
	c := &t.cols[col]
	if c.Kind != ColBool || uint(row) >= uint(len(c.Bools)) || row >= t.rows || row >= c.RowCount {
		return false, false
	}
	if len(c.Nulls) > row>>6 && c.Nulls[row>>6]&(1<<uint(row&63)) != 0 {
		return false, false
	}
	return c.Bools[row], true
}

// DictBytes returns a zero-copy byte slice at (col, row) and true if non-NULL
// and valid.
func (t TableView) DictBytes(col, row int) ([]byte, bool) {
	if uint(col) >= uint(len(t.cols)) {
		return nil, false
	}
	c := &t.cols[col]
	if c.Kind != ColDictText || uint(row) >= uint(len(c.DictCodes)) || row >= t.rows || row >= c.RowCount {
		return nil, false
	}
	if len(c.Nulls) > row>>6 && c.Nulls[row>>6]&(1<<uint(row&63)) != 0 {
		return nil, false
	}
	code := uint(c.DictCodes[row])
	if code >= uint(len(c.Dict)) {
		return nil, false
	}
	return c.Dict[code], true
}

// Int64Slice returns the raw backing slice trimmed to t.Len() for a ColInt64
// column, or (nil, false) when out of bounds or mismatched.
func (t TableView) Int64Slice(col int) ([]int64, bool) {
	if col < 0 || col >= len(t.cols) || t.rows < 0 {
		return nil, false
	}
	c := t.cols[col]
	if c.Kind != ColInt64 || len(c.Ints) < t.rows {
		return nil, false
	}
	return c.Ints[:t.rows], true
}

// Float64Slice returns the raw backing slice trimmed to t.Len() for a
// ColFloat64 column, or (nil, false) when out of bounds or mismatched.
func (t TableView) Float64Slice(col int) ([]float64, bool) {
	if col < 0 || col >= len(t.cols) || t.rows < 0 {
		return nil, false
	}
	c := t.cols[col]
	if c.Kind != ColFloat64 || len(c.Floats) < t.rows {
		return nil, false
	}
	return c.Floats[:t.rows], true
}

// BoolSlice returns the raw backing slice trimmed to t.Len() for a ColBool
// column, or (nil, false) when out of bounds or mismatched.
func (t TableView) BoolSlice(col int) ([]bool, bool) {
	if col < 0 || col >= len(t.cols) || t.rows < 0 {
		return nil, false
	}
	c := t.cols[col]
	if c.Kind != ColBool || len(c.Bools) < t.rows {
		return nil, false
	}
	return c.Bools[:t.rows], true
}

// Validate checks that every column matches t.rows and passes ColView.Validate.
func (t TableView) Validate() error {
	if t.rows < 0 {
		return ErrInvalidShape
	}
	for i := range t.cols {
		c := t.cols[i]
		if c.RowCount != t.rows {
			return ErrInvalidShape
		}
		if err := c.Validate(); err != nil {
			return err
		}
	}
	return nil
}
