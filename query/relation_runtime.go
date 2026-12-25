package query

import (
	"errors"
	"fmt"
	"math"
	"unsafe"
)

// The defaults of limits that a statement has only on request. Arithmetic on
// them stays far from overflow.
const (
	NoByteLimit int64 = 1 << 56
	noRowLimit        = math.MaxInt / 4
)

// DefaultIntermediateBytes is the statement-wide logical storage allowance
// for relation-valued subplans. It is deliberately independent of ResultBytes:
// the latter bounds rows returned to the caller, while this bound covers rows
// that exist only while one relational operator feeds another.
const DefaultIntermediateBytes = NoByteLimit

// maxRetainedOperatorSlabBytes bounds idle backing slices retained across
// executions on prepared statement operators (extAgg, distinctOn, relationJoin)
// so a one-off spike query never pins megabytes on an idle prepared Statement
// while steady-state workloads stay 0 allocs/op.
const maxRetainedOperatorSlabBytes int64 = 256 << 10

const (
	extKeySlotBytes     = int64(unsafe.Sizeof(extKeySlot{}))
	extAggStateBytes    = int64(unsafe.Sizeof(extAggState{}))
	extAggStrNodeBytes  = int64(unsafe.Sizeof(extAggStrNode{}))
	extAggElemNodeBytes = int64(unsafe.Sizeof(extAggElemNode{}))
	int32Bytes          = int64(unsafe.Sizeof(int32(0)))
	uint32Bytes         = int64(unsafe.Sizeof(uint32(0)))
	uint64Bytes         = int64(unsafe.Sizeof(uint64(0)))
	int64Bytes          = int64(unsafe.Sizeof(int64(0)))
)

func resetOrDropSlice[T any](s []T, elemBytes int64) []T {
	if int64(cap(s))*elemBytes > maxRetainedOperatorSlabBytes {
		return nil
	}
	return s[:0]
}

func clearOrDropSlice[T any](s []T, elemBytes int64) []T {
	if int64(cap(s))*elemBytes > maxRetainedOperatorSlabBytes {
		return nil
	}
	clear(s)
	return s[:0]
}

// ErrIntermediateBudget is matched by [IntermediateBudgetError].
var ErrIntermediateBudget = errors.New("query: intermediate relation budget exceeded")

// IntermediateBudgetError reports a relation-valued subplan that could not be
// materialized inside ExecOptions.IntermediateBytes. The executor returns the
// error before growing the rejected spool.
type IntermediateBudgetError struct {
	Resource string
	Bytes    int64
	Limit    int64
}

func (e *IntermediateBudgetError) Error() string {
	return fmt.Sprintf(
		"query: %s needs %d bytes, exceeding the statement intermediate limit of %d: %v",
		e.Resource, e.Bytes, e.Limit, ErrIntermediateBudget,
	)
}

func (e *IntermediateBudgetError) Unwrap() error { return ErrIntermediateBudget }

// statementFrame owns accounts shared by every nested relation in one SQL
// statement. It is intentionally separate from Exec: nested Statements retain
// distinct warm workspaces, but none receives a fresh intermediate allowance.
type statementFrame struct {
	intermediate intermediateBudget
	// epoch identifies one top-level execution. Correlated children use it to
	// lower authored parameters once for the whole lexical APPLY tree rather than
	// once per outer row.
	epoch uint64
	// args is the top-level binding. CTE definitions retain absolute placeholder
	// ranges even when reached through a later definition or predicate subquery.
	// The slice is borrowed for one synchronous RunInto call.
	args []any
}

type intermediateBudget struct {
	limit int64
	used  int64
	// node charges peak live intermediate bytes to the statement's node
	// reservation ([ExecOptions.Memory]) so intermediate workspaces cannot
	// bypass the node query share.
	node ownedNodeAccount
}

func newStatementFrame(options ExecOptions) (*statementFrame, error) {
	frame := new(statementFrame)
	if err := frame.begin(options); err != nil {
		return nil, err
	}
	return frame, nil
}

func (f *statementFrame) begin(options ExecOptions) error {
	limit, err := normalizeIntermediateBytes(options)
	if err != nil {
		return err
	}
	f.intermediate.limit = limit
	f.intermediate.used = 0
	f.intermediate.node.bind(options.Memory)
	f.epoch++
	if f.epoch == 0 {
		f.epoch = 1
	}
	return nil
}

func normalizeIntermediateBytes(options ExecOptions) (int64, error) {
	bytes := options.IntermediateBytes
	switch {
	case bytes < -1:
		return 0, fmt.Errorf(
			"query: IntermediateBytes must be -1, zero, or positive, got %d",
			bytes,
		)
	case bytes == 0:
		return DefaultIntermediateBytes, nil
	default:
		return bytes, nil
	}
}

func (b *intermediateBudget) remaining() int64 {
	if b == nil || b.limit < 0 {
		return -1
	}
	return max(b.limit-b.used, 0)
}

func (b *intermediateBudget) reserve(resource string, bytes int64) error {
	if b == nil || bytes <= 0 {
		return nil
	}
	required := saturatedBytes(b.used, bytes)
	if b.limit >= 0 && required > b.limit {
		return &IntermediateBudgetError{
			Resource: resource,
			Bytes:    required,
			Limit:    b.limit,
		}
	}
	if err := b.node.charge(required); err != nil {
		return err
	}
	b.used = required
	return nil
}

func (b *intermediateBudget) release(bytes int64) {
	if b == nil || bytes <= 0 {
		return
	}
	if bytes >= b.used {
		b.used = 0
		return
	}
	b.used -= bytes
}

// predicateValuesRetainedBytes accounts the owned scalar slots and interface
// vector a predicate subquery keeps while the outer plan is compiled and run.
// payload is decoded string or exact non-integer number storage copied out of
// the child Result. The count is checked before either backing slice grows.
func predicateValuesRetainedBytes(known int, payload int64) int64 {
	if known < 0 || payload < 0 {
		return math.MaxInt64
	}
	perValue := int64(unsafe.Sizeof(subqueryScalar{})) +
		int64(unsafe.Sizeof(any(nil)))
	return saturatedBytes(
		saturatedProduct(int64(known), perValue), payload,
	)
}
