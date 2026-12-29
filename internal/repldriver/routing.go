package repldriver

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rowkey"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

// Ensure ClusterKeyspaceWidth stays equal to distribution.KeyspaceWidth.
const (
	_ uint = ClusterKeyspaceWidth - distribution.KeyspaceWidth
	_ uint = distribution.KeyspaceWidth - ClusterKeyspaceWidth
)

// PlacementBinding is the runtime routing context for one placed table: its
// static placement, the distribution spec, the mapper and manifest that route
// the distribution, the admission policy, and the compiled shard-key pointers
// that extract post-coercion values from a document. It is immutable after
// construction and safe to share; each execution supplies its own Router.
type PlacementBinding struct {
	Placement distribution.TablePlacement
	Spec      distribution.DistributionSpec
	Mapper    distribution.Mapper
	Native    *distribution.NativeMapper
	Manifest  *distribution.Manifest
	Policy    distribution.RoutePolicy
	Pointers  []vibejson.CompiledPointer
}

// NewPlacementBinding assembles the runtime binding for table from a validated
// cluster configuration, reporting false when the table is unplaced. It compiles
// one shard-key pointer per placement column and selects the frozen native
// mapper for the distribution's arity. The zero-value RoutePolicy is fail-closed
// (targeted routes only), the correct default for current single-shard writes.
func NewPlacementBinding(cfg distribution.ClusterConfig, table string) (PlacementBinding, bool, error) {
	placement, ok := cfg.Placement(table)
	if !ok {
		return PlacementBinding{}, false, nil
	}
	spec, ok := cfg.Spec(placement.Distribution)
	if !ok {
		return PlacementBinding{}, false, fmt.Errorf(
			"vibedb: table %q references unknown distribution %q", table, placement.Distribution)
	}
	manifest, ok := cfg.Manifest(placement.Distribution)
	if !ok {
		return PlacementBinding{}, false, fmt.Errorf(
			"vibedb: distribution %q has no manifest", placement.Distribution)
	}
	if spec.MapperVersion != distribution.NativeMapperVersion {
		return PlacementBinding{}, false, fmt.Errorf(
			"vibedb: distribution %q requires unsupported mapper version %d",
			placement.Distribution, spec.MapperVersion)
	}
	if spec.Arity < 1 || spec.Arity > distribution.KeyspaceWidth {
		return PlacementBinding{}, false, fmt.Errorf(
			"vibedb: distribution %q has arity %d outside 1..%d",
			placement.Distribution, spec.Arity, distribution.KeyspaceWidth)
	}
	if len(placement.Columns) != spec.Arity {
		return PlacementBinding{}, false, fmt.Errorf(
			"vibedb: table %q lists %d shard-key columns but distribution %q has arity %d",
			table, len(placement.Columns), placement.Distribution, spec.Arity)
	}
	pointers := make([]vibejson.CompiledPointer, len(placement.Columns))
	for i, col := range placement.Columns {
		p, err := vibejson.CompilePointer(col)
		if err != nil {
			return PlacementBinding{}, false, fmt.Errorf("vibedb: compile shard-key path %q: %w", col, err)
		}
		pointers[i] = p
	}
	native := distribution.NewNativeMapperWithBucketBits(spec.Arity, spec.EffectiveBucketBits())
	return PlacementBinding{
		Placement: placement,
		Spec:      spec,
		Mapper:    native,
		Native:    native,
		Manifest:  manifest,
		Pointers:  pointers,
	}, true, nil
}

// ValidateShardKeyLocality enforces the uniqueness-locality invariant for a
// placed table: every primary or local unique key must contain every shard-key
// column, so per-shard uniqueness remains global uniqueness. Pointer spellings
// are compared directly, matching the driver's column identity. It returns
// ErrShardKeyNotLocal on violation, failing closed.
func ValidateShardKeyLocality(table string, shardColumns, primaryKeys []string) error {
	if KeyContainsShardColumns(primaryKeys, shardColumns) {
		return nil
	}
	return fmt.Errorf(
		"%w: table %q primary key %v does not contain shard-key columns %v",
		ErrShardKeyNotLocal, table, primaryKeys, shardColumns)
}

// KeyContainsShardColumns reports whether every shard-key column appears in the
// unique key's column list, both as JSON-pointer spellings.
func KeyContainsShardColumns(keyColumns, shardColumns []string) bool {
	for _, sc := range shardColumns {
		found := false
		for _, kc := range keyColumns {
			if sc == kc {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// BoundConstraintProgram pairs a PlacementBinding with its immutable
// ConstraintProgram for single-table write routing.
type BoundConstraintProgram struct {
	binding *PlacementBinding
	shared  *ConstraintProgram
}

// ConstraintProgram is the immutable, execution-independent routing program
// compiled from a SQL predicate and an ordered placement key. It records only
// equality and membership predicates that can safely narrow shard routing;
// Bind supplies typed parameters later and produces ordinal constraints without
// reparsing SQL. The program borrows the parsed AST and remains valid for the
// same lifetime as that AST.
type ConstraintProgram struct {
	slots   []predicateSlot
	boolean *booleanConstraintProgram
}

type predicateSlot struct {
	constraints []shardConstraint
}

type shardConstraint struct {
	operands   []sqlast.Operand
	unbindable bool
}

// CompileBoundConstraintProgram walks a WHERE tree once, matching each conjunct
// leaf against binding's shard-key columns and recording the equality and
// membership predicates per ordinal.
func (binding *PlacementBinding) CompileBoundConstraintProgram(where *sqlast.Expr) *BoundConstraintProgram {
	return &BoundConstraintProgram{
		binding: binding,
		shared:  CompileConstraintProgram(binding.Placement.Columns, where),
	}
}

// CompileConstraintProgram compiles the plan-time half of shard routing for
// placementColumns and where. placementColumns are canonical JSON-pointer
// spellings in shard-key ordinal order. The returned program is immutable and
// safe for concurrent Bind calls.
func CompileConstraintProgram(placementColumns []string, where *sqlast.Expr) *ConstraintProgram {
	prog := &ConstraintProgram{slots: make([]predicateSlot, len(placementColumns))}
	prog.boolean = compileBooleanConstraints(placementColumns, where)
	if prog.boolean == nil {
		prog.discover(where, placementColumns)
	}
	return prog
}

func (p *ConstraintProgram) discover(where *sqlast.Expr, placementColumns []string) {
	if containsRuntimeSQLPathComparison(where) {
		return
	}
	p.discoverResolved(where, placementColumns)
}

func (p *ConstraintProgram) discoverResolved(where *sqlast.Expr, placementColumns []string) {
	if where == nil {
		return
	}
	if value, known := sqlast.BooleanPredicateConstant(where); known {
		if !value {
			// The empty membership annihilates each placement-key domain. Keep
			// ordinary binding for sibling constraints and their argument checks.
			for i := range p.slots {
				p.slots[i].constraints = append(p.slots[i].constraints, shardConstraint{})
			}
		}
		return
	}
	if where.Kind == sqlast.ExprAnd {
		for _, kid := range where.Kids {
			p.discoverResolved(kid, placementColumns)
		}
		return
	}
	if path, value, ok := sqlast.NullSafeEqualityPathOperand(where); ok {
		if ordinal, matches := matchPlacementColumn(path, placementColumns); matches {
			p.slots[ordinal].constraints = append(p.slots[ordinal].constraints, shardConstraint{operands: []sqlast.Operand{value}})
		}
		return
	}
	ordinal, ok := matchPlacementColumn(where.Path, placementColumns)
	if !ok {
		return
	}
	switch where.Kind {
	case sqlast.ExprCompare:
		if where.Op != sqlast.OpEq {
			return
		}
		if where.Subquery != nil || where.RightPath != nil {
			p.slots[ordinal].constraints = append(
				p.slots[ordinal].constraints, shardConstraint{unbindable: true})
			return
		}
		p.slots[ordinal].constraints = append(
			p.slots[ordinal].constraints, shardConstraint{operands: []sqlast.Operand{where.Value}})
	case sqlast.ExprIn:
		if where.Negated {
			return
		}
		if where.Subquery != nil {
			p.slots[ordinal].constraints = append(
				p.slots[ordinal].constraints, shardConstraint{unbindable: true})
			return
		}
		p.slots[ordinal].constraints = append(
			p.slots[ordinal].constraints, shardConstraint{operands: where.List})
	}
}

func matchPlacementColumn(path *sqlast.PathExpr, placementColumns []string) (int, bool) {
	if path == nil || path.Source != 0 {
		return 0, false
	}
	var scratch [128]byte
	spelling := byteview.String(path.AppendPointer(scratch[:0]))
	for i, col := range placementColumns {
		if spelling == col {
			return i, true
		}
	}
	return 0, false
}

var constraintBuilderPool = memlife.NewPool[distribution.ConstraintBuilder](distribution.NewConstraintBuilder, func(b *distribution.ConstraintBuilder) bool {
	// Reset alone leaves borrowed scalar strings in the builder's private arrays.
	*b = distribution.ConstraintBuilder{}
	return true
})

// ConstraintBindScratch holds caller-owned reusable staging buffers for
// [ConstraintProgram.BindInto]. Slices and string views inside the returned
// [distribution.BoundConstraints] borrow from scratch and from any []byte
// elements in args until the next BindInto call on the same scratch.
type ConstraintBindScratch struct {
	constraints distribution.BoundConstraints
	scalars     []distribution.Scalar
	opScratch   []distribution.Scalar
	numBuf      []byte
	builder     *distribution.ConstraintBuilder
}

var constraintBindScratchPool = memlife.NewPool[ConstraintBindScratch](func() *ConstraintBindScratch {
	return &ConstraintBindScratch{
		constraints: make(distribution.BoundConstraints, 0, 4),
		scalars:     make([]distribution.Scalar, 0, 4),
		opScratch:   make([]distribution.Scalar, 0, 4),
		numBuf:      make([]byte, 0, 128),
	}
}, func(s *ConstraintBindScratch) bool { s.Reset(); return true })

// Reset clears borrowed references in s and drops oversized buffers so s can be
// safely retained in a pool across requests.
func (s *ConstraintBindScratch) Reset() {
	if s == nil {
		return
	}
	s.constraints = memlife.ResetSlice(s.constraints[:cap(s.constraints)], 1024)
	s.scalars = memlife.ResetSlice(s.scalars[:cap(s.scalars)], 1024)
	s.opScratch = memlife.ResetSlice(s.opScratch[:cap(s.opScratch)], 256)
	s.numBuf = memlife.ReuseBytes(s.numBuf, 4096)
	s.builder = nil
}

// Reserve ensures s has capacity for at least constraints and scalars entries
// without reallocating during subsequent BindAppend calls.
func (s *ConstraintBindScratch) Reserve(constraints, scalars int) {
	if s == nil {
		return
	}
	if cap(s.constraints) < constraints {
		next := make(distribution.BoundConstraints, len(s.constraints), constraints)
		copy(next, s.constraints)
		s.constraints = next
	}
	if cap(s.scalars) < scalars {
		next := make([]distribution.Scalar, len(s.scalars), scalars)
		copy(next, s.scalars)
		s.scalars = next
	}
}

// BindInto converts the discovered predicates to distribution.BoundConstraints
// for one set of typed arguments, writing into caller-owned scratch so
// steady-state single-equality binds execute with zero heap allocations.
func (p *ConstraintProgram) BindInto(scratch *ConstraintBindScratch, args []any) (distribution.BoundConstraints, error) {
	if scratch == nil {
		return p.Bind(args)
	}
	if p.boolean != nil {
		return p.boolean.bind(args)
	}
	scratch.constraints = scratch.constraints[:0]
	scratch.scalars = scratch.scalars[:0]
	scratch.numBuf = scratch.numBuf[:0]
	return p.BindAppend(scratch, args)
}

// BindAppend is like BindInto, but appends its BoundConstraints, Scalars, and
// formatted numbers into scratch without overwriting slices returned by earlier
// BindAppend calls on the same scratch.
func (p *ConstraintProgram) BindAppend(scratch *ConstraintBindScratch, args []any) (distribution.BoundConstraints, error) {
	if scratch == nil {
		return p.Bind(args)
	}
	if p.boolean != nil {
		return p.boolean.bind(args)
	}
	nSlots := len(p.slots)
	cStart := len(scratch.constraints)
	if need := cStart + nSlots; cap(scratch.constraints) < need {
		grow := max(cap(scratch.constraints)*2, need)
		next := make(distribution.BoundConstraints, need, grow)
		copy(next, scratch.constraints)
		scratch.constraints = next
	} else {
		scratch.constraints = scratch.constraints[:need]
	}
	cons := scratch.constraints[cStart : cStart+nSlots : cStart+nSlots]
	if need := len(scratch.scalars) + nSlots; cap(scratch.scalars) < need {
		grow := max(cap(scratch.scalars)*2, need)
		next := make([]distribution.Scalar, len(scratch.scalars), grow)
		copy(next, scratch.scalars)
		scratch.scalars = next
	}
	return p.bindSlotsInto(cons, args, scratch, true)
}

func (p *ConstraintProgram) bindSlotsInto(
	cons distribution.BoundConstraints,
	args []any,
	scratch *ConstraintBindScratch,
	reuseSingle bool,
) (distribution.BoundConstraints, error) {
	for i := range p.slots {
		slot := &p.slots[i]
		if len(slot.constraints) == 0 {
			cons[i] = distribution.UnknownDomain()
			continue
		}
		if len(slot.constraints) == 1 && !slot.constraints[0].unbindable && len(slot.constraints[0].operands) == 1 {
			value, err := operandValue(slot.constraints[0].operands[0], args)
			if err != nil {
				return nil, err
			}
			if value == nil {
				cons[i] = distribution.EmptyDomain()
				continue
			}
			scalar, ok, err := scalarFromValueScratch(value, &scratch.numBuf, reuseSingle)
			if err != nil {
				return nil, err
			}
			if !ok {
				cons[i] = distribution.UnknownDomain()
				continue
			}
			if reuseSingle {
				idx := len(scratch.scalars)
				scratch.scalars = append(scratch.scalars, scalar)
				cons[i] = distribution.ValueDomain{
					Kind:   distribution.DomainFinite,
					Values: scratch.scalars[idx : idx+1 : idx+1],
				}
			} else {
				cons[i] = distribution.ValueDomain{
					Kind:   distribution.DomainFinite,
					Values: []distribution.Scalar{scalar},
				}
			}
			continue
		}
		if scratch.builder == nil {
			scratch.builder = distribution.NewConstraintBuilder()
		}
		scratch.builder.Reset()
		for _, c := range slot.constraints {
			if c.unbindable {
				scratch.builder.AddUnbindable()
				continue
			}
			scalars, unbindable, err := bindOperandScalarsScratch(c.operands, args, scratch.opScratch[:0], &scratch.numBuf, reuseSingle)
			if err != nil {
				scratch.builder.Reset()
				return nil, err
			}
			scratch.opScratch = scalars
			if unbindable {
				scratch.builder.AddUnbindable()
				continue
			}
			if err := scratch.builder.AddMembership(scalars); err != nil {
				scratch.builder.Reset()
				return nil, err
			}
		}
		cons[i] = scratch.builder.Domain()
	}
	return cons, nil
}

// Bind converts the discovered predicates to distribution.BoundConstraints for
// one set of typed arguments.
func (p *ConstraintProgram) Bind(args []any) (distribution.BoundConstraints, error) {
	if p.boolean != nil {
		return p.boolean.bind(args)
	}
	scratch := constraintBindScratchPool.Get()
	defer constraintBindScratchPool.Put(scratch)
	cons := make(distribution.BoundConstraints, len(p.slots))
	return p.bindSlotsInto(cons, args, scratch, false)
}

// Bind binds args against the underlying ConstraintProgram.
func (p *BoundConstraintProgram) Bind(args []any) (distribution.BoundConstraints, error) {
	return p.shared.Bind(args)
}

// Route binds args and resolves the placed statement to an immutable route using
// the caller-owned router. It is the route-after-bind entry point.
func (p *BoundConstraintProgram) Route(router *distribution.Router, args []any) (distribution.Route, error) {
	scratch := constraintBindScratchPool.Get()
	defer constraintBindScratchPool.Put(scratch)
	cons, err := p.shared.BindInto(scratch, args)
	if err != nil {
		return distribution.Route{}, err
	}
	return router.Route(cons, p.binding.Mapper, p.binding.Manifest, p.binding.Policy)
}

func bindOperandScalars(operands []sqlast.Operand, args []any, dst []distribution.Scalar) ([]distribution.Scalar, bool, error) {
	return bindOperandScalarsScratch(operands, args, dst, nil, false)
}

func bindOperandScalarsScratch(
	operands []sqlast.Operand,
	args []any,
	dst []distribution.Scalar,
	numBuf *[]byte,
	borrowBytes bool,
) ([]distribution.Scalar, bool, error) {
	for _, operand := range operands {
		value, err := operandValue(operand, args)
		if err != nil {
			return dst, false, err
		}
		if value == nil {
			continue
		}
		scalar, ok, err := scalarFromValueScratch(value, numBuf, borrowBytes)
		if err != nil {
			return dst, false, err
		}
		if !ok {
			return dst, true, nil
		}
		dst = append(dst, scalar)
	}
	return dst, false, nil
}

func scalarFromValue(value any) (distribution.Scalar, bool, error) {
	return scalarFromValueScratch(value, nil, false)
}

func scalarFromValueScratch(value any, numBuf *[]byte, borrowBytes bool) (distribution.Scalar, bool, error) {
	switch v := value.(type) {
	case string:
		return distribution.NewString(v), true, nil
	case []byte:
		if borrowBytes {
			return distribution.NewString(byteview.String(v)), true, nil
		}
		return distribution.NewString(string(v)), true, nil
	case vibejson.RawValue:
		spelling, ok := v.NumberBytes()
		if !ok {
			return distribution.Scalar{}, false, errors.New("raw routing scalar is not a JSON number")
		}
		return numberScalar(byteview.String(spelling))
	case *string:
		if v == nil {
			return distribution.Scalar{}, false, nil
		}
		return distribution.NewString(*v), true, nil
	case query.Number:
		return numberScalar(string(v))
	case *query.Number:
		if v == nil {
			return distribution.Scalar{}, false, nil
		}
		return numberScalar(string(*v))
	case int:
		return formatIntNumberScalar(int64(v), numBuf)
	case int8:
		return formatIntNumberScalar(int64(v), numBuf)
	case int16:
		return formatIntNumberScalar(int64(v), numBuf)
	case int32:
		return formatIntNumberScalar(int64(v), numBuf)
	case int64:
		return formatIntNumberScalar(v, numBuf)
	case *int64:
		if v == nil {
			return distribution.Scalar{}, false, nil
		}
		return formatIntNumberScalar(*v, numBuf)
	case uint:
		return formatUintNumberScalar(uint64(v), numBuf)
	case uint8:
		return formatUintNumberScalar(uint64(v), numBuf)
	case uint16:
		return formatUintNumberScalar(uint64(v), numBuf)
	case uint32:
		return formatUintNumberScalar(uint64(v), numBuf)
	case uint64:
		return formatUintNumberScalar(v, numBuf)
	case float32:
		return formatFloatNumberScalar(float64(v), numBuf)
	case float64:
		return formatFloatNumberScalar(v, numBuf)
	case *float64:
		if v == nil {
			return distribution.Scalar{}, false, nil
		}
		return formatFloatNumberScalar(*v, numBuf)
	default:
		// bool, *bool, and any non-scalar value are not placement scalars.
		return distribution.Scalar{}, false, nil
	}
}

func formatIntNumberScalar(v int64, numBuf *[]byte) (distribution.Scalar, bool, error) {
	if numBuf == nil {
		return numberScalar(strconv.FormatInt(v, 10))
	}
	start := len(*numBuf)
	*numBuf = strconv.AppendInt(*numBuf, v, 10)
	return numberScalar(byteview.String((*numBuf)[start:]))
}

func formatUintNumberScalar(v uint64, numBuf *[]byte) (distribution.Scalar, bool, error) {
	if numBuf == nil {
		return numberScalar(strconv.FormatUint(v, 10))
	}
	start := len(*numBuf)
	*numBuf = strconv.AppendUint(*numBuf, v, 10)
	return numberScalar(byteview.String((*numBuf)[start:]))
}

func formatFloatNumberScalar(v float64, numBuf *[]byte) (distribution.Scalar, bool, error) {
	if numBuf == nil {
		return numberScalar(strconv.FormatFloat(v, 'g', -1, 64))
	}
	start := len(*numBuf)
	*numBuf = strconv.AppendFloat(*numBuf, v, 'g', -1, 64)
	return numberScalar(byteview.String((*numBuf)[start:]))
}

func numberScalar(spelling string) (distribution.Scalar, bool, error) {
	s, err := distribution.NewNumber(spelling)
	if err != nil {
		return distribution.Scalar{}, false, err
	}
	return s, true, nil
}

// DocumentShardKey extracts the post-coercion shard-key scalars from a built
// insert or replacement document, one per placement column.
func DocumentShardKey(
	document []byte,
	binding *PlacementBinding,
	dst []distribution.Scalar,
	textScratch []byte,
) ([]distribution.Scalar, []byte, error) {
	dst = dst[:0]
	textScratch = textScratch[:0]
	for i, ptr := range binding.Pointers {
		value, found, err := ptr.GetRaw(document)
		if err != nil {
			return dst, textScratch, fmt.Errorf("vibedb: invalid JSON document: %w", err)
		}
		column := binding.Placement.Columns[i]
		if !found || value.IsNull() {
			return dst, textScratch, rowkey.NotNull(column, found)
		}
		switch value.Kind() {
		case jsondoc.String:
			if text, ok := value.StringBytes(); ok {
				dst = append(dst, distribution.NewString(byteview.String(text)))
				break
			}
			if cap(textScratch) < len(document) {
				textScratch = make([]byte, 0, len(document))
			}
			start := len(textScratch)
			var ok bool
			textScratch, ok, err = value.AppendText(textScratch)
			if err != nil {
				return dst, textScratch, fmt.Errorf(
					"vibedb: shard-key column %q has an invalid JSON string: %w", column, err)
			}
			if !ok {
				return dst, textScratch, fmt.Errorf(
					"vibedb: shard-key column %q has an invalid JSON string", column)
			}
			dst = append(dst, distribution.NewString(
				byteview.String(textScratch[start:]),
			))
		case jsondoc.Number:
			number, ok := value.NumberBytes()
			if !ok {
				return dst, textScratch, fmt.Errorf(
					"vibedb: shard-key column %q is not a valid JSON number", column)
			}
			scalar, err := distribution.NewNumber(byteview.String(number))
			if err != nil {
				return dst, textScratch, fmt.Errorf("vibedb: shard-key column %q: %w", column, err)
			}
			dst = append(dst, scalar)
		default:
			return dst, textScratch, fmt.Errorf(
				"vibedb: shard-key column %q must be a JSON string or number", column)
		}
	}
	return dst, textScratch, nil
}

// RouteShardKey routes one full shard key (one scalar per placement column) to
// its fenced leader target.
func (binding *PlacementBinding) RouteShardKey(key []distribution.Scalar) (distribution.Target, error) {
	if binding == nil || binding.Native == nil || binding.Manifest == nil {
		return distribution.Target{}, errors.New(
			"vibedb: incomplete placed-table routing binding",
		)
	}
	point, err := binding.Native.PointFor(key)
	if err != nil {
		return distribution.Target{}, err
	}
	target, ok := binding.Manifest.ResolvePointTarget(point)
	if !ok {
		return distribution.Target{}, fmt.Errorf(
			"%w: full shard key maps outside the active manifest",
			ErrCrossShardWrite,
		)
	}
	return target, nil
}

// InsertPreflightState tracks the fenced leader target across rows of a
// placed INSERT batch with zero heap allocations on the warm path.
type InsertPreflightState struct {
	Key    [distribution.KeyspaceWidth]distribution.Scalar
	Text   []byte
	Target distribution.Target
	Set    bool
}

// Add routes document for row and fails closed if it targets a different shard
// or fencing epoch than row 0.
func (s *InsertPreflightState) Add(
	binding *PlacementBinding,
	document []byte,
	row int,
) error {
	key, text, err := DocumentShardKey(
		document, binding, s.Key[:0], s.Text,
	)
	s.Text = text
	if err != nil {
		return err
	}
	target, err := binding.RouteShardKey(key)
	if err != nil {
		return err
	}
	if !s.Set {
		s.Target = target
		s.Set = true
		return nil
	}
	if target.Shard != s.Target.Shard ||
		target.AllocationGeneration != s.Target.AllocationGeneration ||
		target.Endpoint != s.Target.Endpoint ||
		target.OwnershipEpoch != s.Target.OwnershipEpoch ||
		target.Role != s.Target.Role {
		return fmt.Errorf(
			"%w: row %d routes to a different shard than row 0",
			ErrCrossShardWrite, row,
		)
	}
	return nil
}

// InsertPreflight routes every row of an insert to its physical shard, mapping
// all rows before any dispatch, and returns the single target route.
func (binding *PlacementBinding) InsertPreflight(documents [][]byte) (distribution.Route, error) {
	var state InsertPreflightState
	for idx, document := range documents {
		if err := state.Add(binding, document, idx); err != nil {
			return distribution.Route{}, err
		}
	}
	if !state.Set {
		return distribution.Route{Kind: distribution.RouteEmpty}, nil
	}
	return distribution.Route{
		Kind:           distribution.RouteSingle,
		Distribution:   binding.Manifest.Distribution(),
		RoutingVersion: binding.Manifest.Version(),
		Targets:        []distribution.Target{state.Target},
	}, nil
}

// SingleShardRoute binds a placed update or delete predicate and requires it to
// resolve to exactly one physical shard.
func (prog *BoundConstraintProgram) SingleShardRoute(router *distribution.Router, args []any) (distribution.Route, error) {
	route, err := prog.Route(router, args)
	if err != nil {
		if errors.Is(err, distribution.ErrScatterRejected) {
			return distribution.Route{}, fmt.Errorf(
				"%w: predicate does not resolve to a single shard", ErrScatterWrite)
		}
		return distribution.Route{}, err
	}
	switch route.Kind {
	case distribution.RouteSingle, distribution.RouteEmpty:
		return route, nil
	default:
		return distribution.Route{}, fmt.Errorf(
			"%w: predicate resolves to a %s route", ErrScatterWrite, route.Kind)
	}
}

// CheckShardKeyImmutable verifies a whole-document UPDATE's replacement routes
// to the same shard the update targets.
func (binding *PlacementBinding) CheckShardKeyImmutable(router *distribution.Router, target distribution.Route, replacement []byte) error {
	_, err := binding.CheckShardKeyImmutableInto(router, target, replacement, nil)
	return err
}

// CheckShardKeyImmutableInto is CheckShardKeyImmutable with caller-owned text
// scratch.
func (binding *PlacementBinding) CheckShardKeyImmutableInto(
	router *distribution.Router,
	target distribution.Route,
	replacement []byte,
	textScratch []byte,
) ([]byte, error) {
	if target.Kind == distribution.RouteEmpty {
		return textScratch, nil
	}
	var scratch [distribution.KeyspaceWidth]distribution.Scalar
	key, textScratch, err := DocumentShardKey(
		replacement, binding, scratch[:0], textScratch,
	)
	if err != nil {
		return textScratch, err
	}
	routed, err := binding.RouteShardKey(key)
	if err != nil {
		return textScratch, err
	}
	if len(target.Targets) != 1 || target.Targets[0].Shard != routed.Shard ||
		target.Targets[0].AllocationGeneration != routed.AllocationGeneration ||
		target.Targets[0].Endpoint != routed.Endpoint ||
		target.Targets[0].OwnershipEpoch != routed.OwnershipEpoch ||
		target.Targets[0].Role != routed.Role {
		return textScratch, fmt.Errorf(
			"%w: replacement document routes to a different shard", ErrShardKeyImmutable)
	}
	return textScratch, nil
}

// SameShardSet reports whether two routes select the same physical shards.
func SameShardSet(a, b distribution.Route) bool {
	if len(a.Targets) != len(b.Targets) {
		return false
	}
	for i := range a.Targets {
		if a.Targets[i].Shard != b.Targets[i].Shard ||
			a.Targets[i].AllocationGeneration != b.Targets[i].AllocationGeneration {
			return false
		}
	}
	return true
}
