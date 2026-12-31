package query

import (
	"errors"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb-ext/fixpoint"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	DefaultApplyRows         = fixpoint.DefaultApplyRows
	DefaultApplyBytes        = fixpoint.DefaultApplyBytes
	DefaultApplyCacheEntries = fixpoint.DefaultApplyCacheEntries
	DefaultApplyCacheBytes   = fixpoint.DefaultApplyCacheBytes
)

var (
	ErrApplyConfig           = fixpoint.ErrApplyConfig
	ErrApplyProgram          = fixpoint.ErrApplyProgram
	ErrApplySource           = fixpoint.ErrApplySource
	ErrApplyInUse            = fixpoint.ErrApplyInUse
	ErrApplyBinderInactive   = fixpoint.ErrApplyBinderInactive
	ErrApplyAppenderInactive = fixpoint.ErrApplyAppenderInactive
	ErrApplyParameterCount   = fixpoint.ErrApplyParameterCount
	ErrApplyRightArity       = fixpoint.ErrApplyRightArity
	ErrApplyRows             = fixpoint.ErrApplyRows
	ErrApplyBytes            = fixpoint.ErrApplyBytes
	ErrApplyCacheBudget      = fixpoint.ErrApplyCacheBudget
	ErrApplySize             = fixpoint.ErrApplySize
)

type ApplyJoinKind = fixpoint.ApplyJoinKind

const (
	ApplyCross = fixpoint.ApplyCross
	ApplyLeft  = fixpoint.ApplyLeft
	ApplyOuter = fixpoint.ApplyOuter
)

type ApplyMemoization = fixpoint.ApplyMemoization

const (
	ApplyMemoizationNone  = fixpoint.ApplyMemoizationNone
	ApplyMemoizationExact = fixpoint.ApplyMemoizationExact
)

type ApplyOptions struct {
	Kind             ApplyJoinKind
	RightColumns     int
	ParameterColumns int
	Memoization      ApplyMemoization
	MaxRows          int
	MaxBytes         int64
	MaxCacheEntries  int
	MaxCacheBytes    int64
	Cancel           *CancelFlag
}

type ApplySource interface {
	Rows() int
	Columns() int
	Cell(row, column int) Cell
}

type ApplyProgram interface {
	Bind(ApplyLeftRow, *ApplyParameterBinder) error
	Right(ApplyParameters, *ApplyRightAppender) error
}

type (
	ApplyParameterCountError = fixpoint.ApplyParameterCountError
	ApplyRightArityError     = fixpoint.ApplyRightArityError
	ApplyRowBudgetError      = fixpoint.ApplyRowBudgetError
	ApplyByteBudgetError     = fixpoint.ApplyByteBudgetError
	ApplyCacheBudgetError    = fixpoint.ApplyCacheBudgetError
)

func toFixpointCell(c Cell) fixpoint.Cell {
	switch c.kind {
	case TypeNull:
		if c.flag&cellMissing != 0 {
			return fixpoint.MissingCell()
		}
		return fixpoint.NullCell()
	case TypeBool:
		return fixpoint.BoolCell(c.flag&cellTrue != 0)
	case TypeNumber:
		if c.flag&cellInteger != 0 {
			return fixpoint.NumberIntCell(int64(c.word), c.raw)
		}
		if len(c.raw) == 0 {
			var buf [32]byte
			return fixpoint.NumberCell(c.AppendJSON(buf[:0]))
		}
		return fixpoint.NumberCell(c.raw)
	case TypeString:
		return fixpoint.StringRawCell(c.text, c.raw)
	case TypeJSON:
		return fixpoint.JSONCell(c.raw)
	default:
		return fixpoint.NullCell()
	}
}

func fromFixpointCell(c fixpoint.Cell) Cell {
	switch c.ValueKind() {
	case fixpoint.TypeNull:
		flag := cellFlag(0)
		if c.IsMissing() {
			flag = cellMissing
		}
		return Cell{kind: TypeNull, flag: flag, raw: nullBytes}
	case fixpoint.TypeBool:
		raw := c.Raw()
		if len(raw) > 0 && raw[0] == 't' {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
		}
		return Cell{kind: TypeBool, raw: falseBytes}
	case fixpoint.TypeNumber:
		raw := c.Raw()
		if len(raw) == 0 {
			var buf [32]byte
			b := c.AppendJSON(buf[:0])
			if v, err := strconv.ParseInt(byteview.String(b), 10, 64); err == nil {
				return Cell{kind: TypeNumber, word: uint64(v), flag: cellInteger}
			}
			if f, err := strconv.ParseFloat(byteview.String(b), 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
				return Cell{kind: TypeNumber, word: math.Float64bits(f)}
			}
			return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: append([]byte(nil), b...)}
		}
		if v, err := strconv.ParseInt(byteview.String(raw), 10, 64); err == nil && raw[0] != '+' {
			return Cell{kind: TypeNumber, word: uint64(v), flag: cellInteger | cellNumberRaw, raw: raw}
		}
		return Cell{kind: TypeNumber, flag: cellNumberRaw, raw: raw}
	case fixpoint.TypeString:
		text, _ := c.Text()
		return Cell{kind: TypeString, text: text, raw: c.Raw()}
	case fixpoint.TypeJSON:
		return Cell{kind: TypeJSON, raw: c.Raw()}
	default:
		return Cell{kind: TypeNull, raw: nullBytes}
	}
}

func mapFixpointErr(err error) error {
	if errors.Is(err, fixpoint.ErrCanceled) {
		return ErrCanceled
	}
	return err
}

// ApplyKernel is a reusable single-owner physical CROSS/LEFT APPLY executor
// backed by vibedb-ext/fixpoint.
type ApplyKernel struct {
	inner       fixpoint.ApplyKernel
	srcAdapter  applySourceAdapter
	progAdapter applyProgramAdapter
	innerCancel *fixpoint.CancelFlag
	rowBuf      []fixpoint.Cell
	leftBuf     []Cell
	paramBuf    []Cell
	binder      ApplyParameterBinder
	appender    ApplyRightAppender
}

type applySourceAdapter struct {
	src ApplySource
}

func (a *applySourceAdapter) Rows() int    { return a.src.Rows() }
func (a *applySourceAdapter) Columns() int { return a.src.Columns() }
func (a *applySourceAdapter) Cell(row, col int) fixpoint.Cell {
	return toFixpointCell(a.src.Cell(row, col))
}

type applyProgramAdapter struct {
	kernel *ApplyKernel
	prog   ApplyProgram
}

func (a *applyProgramAdapter) Bind(left fixpoint.ApplyLeftRow, binder *fixpoint.ApplyParameterBinder) error {
	k := a.kernel
	n := left.Columns()
	if cap(k.leftBuf) < n {
		k.leftBuf = make([]Cell, n)
	} else {
		k.leftBuf = k.leftBuf[:n]
	}
	for i := range n {
		k.leftBuf[i] = fromFixpointCell(left.Cell(i))
	}
	k.binder.inner = binder
	k.binder.kernel = k
	defer func() {
		k.binder.inner = nil
		k.binder.kernel = nil
	}()
	return a.prog.Bind(ApplyLeftRow{cells: k.leftBuf}, &k.binder)
}

func (a *applyProgramAdapter) Right(params fixpoint.ApplyParameters, out *fixpoint.ApplyRightAppender) error {
	k := a.kernel
	n := params.Columns()
	if cap(k.paramBuf) < n {
		k.paramBuf = make([]Cell, n)
	} else {
		k.paramBuf = k.paramBuf[:n]
	}
	for i := range n {
		k.paramBuf[i] = fromFixpointCell(params.Cell(i))
	}
	k.appender.inner = out
	k.appender.kernel = k
	defer func() {
		k.appender.inner = nil
		k.appender.kernel = nil
	}()
	return a.prog.Right(ApplyParameters{cells: k.paramBuf}, &k.appender)
}

// Run executes a lateral physical relation in deterministic left-major order.
func (k *ApplyKernel) Run(source ApplySource, program ApplyProgram, options ApplyOptions) (ApplyResult, error) {
	if k == nil {
		return ApplyResult{}, ErrApplyConfig
	}
	var src fixpoint.ApplySource
	if source != nil {
		k.srcAdapter.src = source
		src = &k.srcAdapter
	}
	var prog fixpoint.ApplyProgram
	if program != nil {
		k.progAdapter.kernel = k
		k.progAdapter.prog = program
		prog = &k.progAdapter
	}
	var cancel *fixpoint.CancelFlag
	if options.Cancel != nil {
		if k.innerCancel == nil || k.innerCancel.Canceled() {
			k.innerCancel = new(fixpoint.CancelFlag)
		}
		cancel = k.innerCancel
		if options.Cancel.Canceled() {
			cancel.Cancel()
		}
	}
	k.binder.queryCancel = options.Cancel
	k.binder.innerCancel = cancel
	k.appender.queryCancel = options.Cancel
	k.appender.innerCancel = cancel
	res, err := k.inner.Run(src, prog, fixpoint.ApplyOptions{
		Kind:             options.Kind,
		RightColumns:     options.RightColumns,
		ParameterColumns: options.ParameterColumns,
		Memoization:      options.Memoization,
		MaxRows:          options.MaxRows,
		MaxBytes:         options.MaxBytes,
		MaxCacheEntries:  options.MaxCacheEntries,
		MaxCacheBytes:    options.MaxCacheBytes,
		Cancel:           cancel,
	})
	if err != nil {
		return ApplyResult{}, mapFixpointErr(err)
	}
	return ApplyResult{inner: res}, nil
}

// Release drops all high-water storage retained by k.
func (k *ApplyKernel) Release() {
	if k == nil {
		return
	}
	k.inner.Release()
	k.srcAdapter = applySourceAdapter{}
	k.progAdapter = applyProgramAdapter{}
	k.innerCancel = nil
	k.rowBuf = nil
	k.leftBuf = nil
	k.paramBuf = nil
	k.binder = ApplyParameterBinder{}
	k.appender = ApplyRightAppender{}
}

// ApplyLeftRow is the current left tuple passed to Bind.
type ApplyLeftRow struct{ cells []Cell }

func (r ApplyLeftRow) Columns() int      { return len(r.cells) }
func (r ApplyLeftRow) Cell(col int) Cell { return applyTupleCell(r.cells, col) }
func (r ApplyLeftRow) Missing(col int) bool {
	return col >= 0 && col < len(r.cells) && r.cells[col].kind == TypeNull && r.cells[col].flag&cellMissing != 0
}

// ApplyParameters is the immutable positional tuple passed to Right.
type ApplyParameters struct{ cells []Cell }

func (p ApplyParameters) Columns() int      { return len(p.cells) }
func (p ApplyParameters) Cell(col int) Cell { return applyTupleCell(p.cells, col) }
func (p ApplyParameters) Missing(col int) bool {
	return col >= 0 && col < len(p.cells) && p.cells[col].kind == TypeNull && p.cells[col].flag&cellMissing != 0
}

func applyTupleCell(cells []Cell, column int) Cell {
	if column < 0 || column >= len(cells) {
		return nullCell()
	}
	return cells[column]
}

// ApplyParameterBinder collects positional parameters during Bind.
type ApplyParameterBinder struct {
	inner       *fixpoint.ApplyParameterBinder
	kernel      *ApplyKernel
	queryCancel *CancelFlag
	innerCancel *fixpoint.CancelFlag
}

func (b *ApplyParameterBinder) Append(cell Cell) error {
	if b == nil || b.inner == nil {
		return ErrApplyBinderInactive
	}
	if err := b.checkCancel(); err != nil {
		return err
	}
	return mapFixpointErr(b.inner.Append(toFixpointCell(cell)))
}

func (b *ApplyParameterBinder) Checkpoint() error {
	if b == nil || b.inner == nil {
		return ErrApplyBinderInactive
	}
	if err := b.checkCancel(); err != nil {
		return err
	}
	return mapFixpointErr(b.inner.Checkpoint())
}

func (b *ApplyParameterBinder) checkCancel() error {
	if err := b.queryCancel.err(); err != nil {
		if b.innerCancel != nil {
			b.innerCancel.Cancel()
		}
		return err
	}
	return nil
}

// ApplyRightAppender collects right-side rows during Right.
type ApplyRightAppender struct {
	inner       *fixpoint.ApplyRightAppender
	kernel      *ApplyKernel
	queryCancel *CancelFlag
	innerCancel *fixpoint.CancelFlag
}

func (a *ApplyRightAppender) AppendRow(row []Cell) error {
	if a == nil || a.inner == nil {
		return ErrApplyAppenderInactive
	}
	if err := a.checkCancel(); err != nil {
		return err
	}
	k := a.kernel
	if cap(k.rowBuf) < len(row) {
		k.rowBuf = make([]fixpoint.Cell, len(row))
	} else {
		k.rowBuf = k.rowBuf[:len(row)]
	}
	for i, c := range row {
		k.rowBuf[i] = toFixpointCell(c)
	}
	return mapFixpointErr(a.inner.AppendRow(k.rowBuf))
}

func (a *ApplyRightAppender) Checkpoint() error {
	if a == nil || a.inner == nil {
		return ErrApplyAppenderInactive
	}
	if err := a.checkCancel(); err != nil {
		return err
	}
	return mapFixpointErr(a.inner.Checkpoint())
}

func (a *ApplyRightAppender) checkCancel() error {
	if err := a.queryCancel.err(); err != nil {
		if a.innerCancel != nil {
			a.innerCancel.Cancel()
		}
		return err
	}
	return nil
}

// ApplyResult is a borrowed view of the completed APPLY relation.
type ApplyResult struct {
	inner fixpoint.ApplyResult
}

func (r ApplyResult) Rows() int                 { return r.inner.Rows() }
func (r ApplyResult) Columns() int              { return r.inner.Columns() }
func (r ApplyResult) Missing(row, col int) bool { return r.inner.Missing(row, col) }
func (r ApplyResult) Cell(row, col int) Cell    { return fromFixpointCell(r.inner.Cell(row, col)) }
