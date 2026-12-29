package query

import (
	"errors"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/thesyncim/vibedb-ext/fixpoint"
)

const (
	DefaultRecursiveIterations = fixpoint.DefaultRecursiveIterations
	DefaultRecursiveRows       = fixpoint.DefaultRecursiveRows
	DefaultRecursiveBytes      = fixpoint.DefaultRecursiveBytes
)

var (
	ErrRecursiveConfig           = fixpoint.ErrRecursiveConfig
	ErrRecursiveProgram          = fixpoint.ErrRecursiveProgram
	ErrRecursiveInUse            = fixpoint.ErrRecursiveInUse
	ErrRecursiveAppenderInactive = fixpoint.ErrRecursiveAppenderInactive
	ErrRecursiveArity            = fixpoint.ErrRecursiveArity
	ErrRecursiveDepth            = fixpoint.ErrRecursiveDepth
	ErrRecursiveRows             = fixpoint.ErrRecursiveRows
	ErrRecursiveBytes            = fixpoint.ErrRecursiveBytes
	ErrRecursiveSize             = fixpoint.ErrRecursiveSize
)

// RecursiveUnionMode selects the admission rule between the anchor and
// recursive terms. Both modes preserve first-production order.
type RecursiveUnionMode = fixpoint.RecursiveUnionMode

const (
	RecursiveUnionAll      = fixpoint.RecursiveUnionAll
	RecursiveUnionDistinct = fixpoint.RecursiveUnionDistinct
)

func recursiveUnionModeValid(m RecursiveUnionMode) bool {
	return m == RecursiveUnionAll || m == RecursiveUnionDistinct
}

func normalizeBudgetLimit[T ~int | ~int64](domain, field string, value, defaultValue T, wrapErr error) (T, error) {
	if value == 0 {
		return defaultValue, nil
	}
	if value < -1 {
		return 0, fmt.Errorf("query: %s %s must be -1, zero, or positive, got %d: %w", domain, field, value, wrapErr)
	}
	return value, nil
}

func reserveRecursiveSlice[T any](slice []T, need int) ([]T, error) {
	if need < 0 {
		return slice, ErrRecursiveSize
	}
	if cap(slice) >= need {
		return slice, nil
	}
	capacity := cap(slice)
	if capacity < 8 {
		capacity = 8
	}
	for capacity < need {
		if capacity > math.MaxInt/2 {
			capacity = need
			break
		}
		capacity *= 2
	}
	if capacity < need {
		return slice, ErrRecursiveSize
	}
	next := make([]T, len(slice), capacity)
	copy(next, slice)
	return next, nil
}

type (
	RecursiveArityError      = fixpoint.RecursiveArityError
	RecursiveDepthError      = fixpoint.RecursiveDepthError
	RecursiveRowBudgetError  = fixpoint.RecursiveRowBudgetError
	RecursiveByteBudgetError = fixpoint.RecursiveByteBudgetError
	recursiveFixpointOptions = fixpoint.RecursiveFixpointConfig
)

func normalizeRecursiveFixpointOptions(options RecursiveFixpointOptions) (recursiveFixpointOptions, error) {
	return fixpoint.NormalizeRecursiveFixpointOptions(fixpoint.RecursiveFixpointOptions{
		Columns:       options.Columns,
		Union:         options.Union,
		MaxIterations: options.MaxIterations,
		MaxRows:       options.MaxRows,
		MaxBytes:      options.MaxBytes,
	})
}

// RecursiveFixpointProgram is the lowering-neutral boundary of the physical
// recursive operator.
type RecursiveFixpointProgram interface {
	Anchor(*RecursiveAppender) error
	Step(RecursiveDelta, *RecursiveAppender) error
}

// RecursiveFixpointOptions configures one execution of a RecursiveFixpoint.
type RecursiveFixpointOptions struct {
	Columns       int
	Union         RecursiveUnionMode
	MaxIterations int
	MaxRows       int
	MaxBytes      int64
	Cancel        *CancelFlag
}

type recursiveProgramAdapter struct {
	program  RecursiveFixpointProgram
	qCancel  *CancelFlag
	fpCancel *fixpoint.CancelFlag
	rowBuf   []fixpoint.Cell
	appender RecursiveAppender
}

func (a *recursiveProgramAdapter) Anchor(out *fixpoint.RecursiveAppender) error {
	if a.qCancel != nil && a.qCancel.Canceled() {
		a.fpCancel.Cancel()
		return fixpoint.ErrCanceled
	}
	a.appender.inner = out
	a.appender.adapter = a
	err := a.program.Anchor(&a.appender)
	a.appender.inner = nil
	a.appender.adapter = nil
	return err
}

func (a *recursiveProgramAdapter) Step(delta fixpoint.RecursiveDelta, out *fixpoint.RecursiveAppender) error {
	if a.qCancel != nil && a.qCancel.Canceled() {
		a.fpCancel.Cancel()
		return fixpoint.ErrCanceled
	}
	a.appender.inner = out
	a.appender.adapter = a
	err := a.program.Step(RecursiveDelta{inner: delta}, &a.appender)
	a.appender.inner = nil
	a.appender.adapter = nil
	return err
}

// RecursiveFixpoint is a reusable, single-owner physical semi-naive fixpoint
// executor backed by github.com/thesyncim/vibedb-ext/fixpoint.
type RecursiveFixpoint struct {
	inner    fixpoint.RecursiveFixpoint
	active   atomic.Bool
	adapter  recursiveProgramAdapter
	fpCancel fixpoint.CancelFlag
}

// Run evaluates program to fixpoint under options.
func (f *RecursiveFixpoint) Run(
	program RecursiveFixpointProgram,
	options RecursiveFixpointOptions,
) (RecursiveResult, error) {
	return f.run(program, options, -1)
}

func (f *RecursiveFixpoint) run(
	program RecursiveFixpointProgram,
	options RecursiveFixpointOptions,
	stopAfterRows int,
) (RecursiveResult, error) {
	if f == nil {
		return RecursiveResult{}, ErrRecursiveConfig
	}
	if !f.active.CompareAndSwap(false, true) {
		return RecursiveResult{}, ErrRecursiveInUse
	}
	defer f.active.Store(false)
	if err := options.Cancel.err(); err != nil {
		return RecursiveResult{}, err
	}
	var fpCancel *fixpoint.CancelFlag
	if options.Cancel != nil {
		f.fpCancel = fixpoint.CancelFlag{}
		if options.Cancel.Canceled() {
			f.fpCancel.Cancel()
		}
		fpCancel = &f.fpCancel
	}
	var prog fixpoint.RecursiveFixpointProgram
	if program != nil {
		f.adapter.program = program
		f.adapter.qCancel = options.Cancel
		f.adapter.fpCancel = fpCancel
		prog = &f.adapter
	}
	res, err := f.inner.RunStopAfter(prog, fixpoint.RecursiveFixpointOptions{
		Columns:       options.Columns,
		Union:         options.Union,
		MaxIterations: options.MaxIterations,
		MaxRows:       options.MaxRows,
		MaxBytes:      options.MaxBytes,
		Cancel:        fpCancel,
	}, stopAfterRows)
	f.adapter.program = nil
	f.adapter.qCancel = nil
	f.adapter.fpCancel = nil
	if err != nil {
		if errors.Is(err, fixpoint.ErrCanceled) {
			return RecursiveResult{}, ErrCanceled
		}
		return RecursiveResult{}, mapFixpointErr(err)
	}
	return RecursiveResult{inner: res}, nil
}

// retainedBytes returns the byte footprint currently retained by f.
func (f *RecursiveFixpoint) retainedBytes() int64 {
	if f == nil {
		return 0
	}
	return f.inner.RetainedBytes()
}

// setMaxBytes updates the active byte limit during execution.
func (f *RecursiveFixpoint) setMaxBytes(limit int64) {
	if f == nil {
		return
	}
	f.inner.SetMaxBytes(limit)
}

// reset clears execution state while retaining warmed capacity.
func (f *RecursiveFixpoint) reset() {
	if f == nil {
		return
	}
	f.inner.Reset()
}

// Release drops all high-water storage retained by f.
func (f *RecursiveFixpoint) Release() {
	if f == nil {
		return
	}
	f.inner.Release()
	f.adapter = recursiveProgramAdapter{}
}

func (f *RecursiveFixpoint) resultCellsCap() int   { return f.inner.ResultCellsCap() }
func (f *RecursiveFixpoint) resultDataCap() int    { return f.inner.ResultDataCap() }
func (f *RecursiveFixpoint) resultEndsCap() int    { return f.inner.ResultEndsCap() }
func (f *RecursiveFixpoint) workingCellsCap() int  { return f.inner.WorkingCellsCap() }
func (f *RecursiveFixpoint) identitySlotsCap() int { return f.inner.IdentitySlotsCap() }

// RecursiveAppender admits rows during one synchronous Anchor or Step call.
type RecursiveAppender struct {
	inner   *fixpoint.RecursiveAppender
	adapter *recursiveProgramAdapter
}

// Iteration returns the active iteration number (0 for Anchor).
func (a *RecursiveAppender) Iteration() int {
	if a == nil || a.inner == nil {
		return 0
	}
	return a.inner.Iteration()
}

// Checkpoint verifies cooperative cancellation.
func (a *RecursiveAppender) Checkpoint() error {
	if a == nil || a.inner == nil {
		return ErrRecursiveAppenderInactive
	}
	if a.adapter != nil && a.adapter.qCancel != nil && a.adapter.qCancel.Canceled() {
		if a.adapter.fpCancel != nil {
			a.adapter.fpCancel.Cancel()
		}
		return ErrCanceled
	}
	return mapFixpointErr(a.inner.Checkpoint())
}

// AppendRow copies row into the active fixpoint level.
func (a *RecursiveAppender) AppendRow(row []Cell) error {
	if a == nil || a.inner == nil || a.adapter == nil {
		return ErrRecursiveAppenderInactive
	}
	if a.adapter.qCancel != nil && a.adapter.qCancel.Canceled() {
		if a.adapter.fpCancel != nil {
			a.adapter.fpCancel.Cancel()
		}
		return ErrCanceled
	}
	buf := a.adapter.rowBuf
	if cap(buf) < len(row) {
		buf = make([]fixpoint.Cell, len(row))
	} else {
		buf = buf[:len(row)]
	}
	for i, c := range row {
		buf[i] = toFixpointCell(c)
	}
	a.adapter.rowBuf = buf
	return mapFixpointErr(a.inner.AppendRow(buf))
}

// RecursiveDelta is a read-only view of the previous breadth-first level.
type RecursiveDelta struct {
	inner fixpoint.RecursiveDelta
}

func (d RecursiveDelta) Rows() int             { return d.inner.Rows() }
func (d RecursiveDelta) Columns() int          { return d.inner.Columns() }
func (d RecursiveDelta) Iteration() int        { return d.inner.Iteration() }
func (d RecursiveDelta) Cell(r, c int) Cell    { return fromFixpointCell(d.inner.Cell(r, c)) }
func (d RecursiveDelta) Missing(r, c int) bool { return d.inner.Missing(r, c) }

// RecursiveResult is the complete breadth-first fixpoint result.
type RecursiveResult struct {
	inner fixpoint.RecursiveResult
}

func (r RecursiveResult) Rows() int             { return r.inner.Rows() }
func (r RecursiveResult) Columns() int          { return r.inner.Columns() }
func (r RecursiveResult) Iterations() int       { return r.inner.Iterations() }
func (r RecursiveResult) Cell(rIdx, c int) Cell { return fromFixpointCell(r.inner.Cell(rIdx, c)) }
func (r RecursiveResult) Missing(rIdx, c int) bool {
	return r.inner.Missing(rIdx, c)
}
