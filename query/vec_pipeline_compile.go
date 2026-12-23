package query

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/exprjit"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// ErrVecPipelineUnsupported reports a SQL construct that cannot be lowered
// directly into UniversalVecVM bytecode.
var ErrVecPipelineUnsupported = errors.New("query: unsupported expression in vectorized pipeline")

// VecPipelineJoinOp identifies the join execution strategy chosen by the CBO.
type VecPipelineJoinOp uint8

const (
	VecJoinNone VecPipelineJoinOp = iota
	VecJoinCodeDomain
	VecJoinAdaptiveDirect
	VecJoinAdaptiveHashBloom
)

func (op VecPipelineJoinOp) String() string {
	switch op {
	case VecJoinCodeDomain:
		return "CodeDomainJoin"
	case VecJoinAdaptiveDirect:
		return "AdaptiveJoin(Direct)"
	case VecJoinAdaptiveHashBloom:
		return "AdaptiveJoin(HashBloom)"
	default:
		return "None"
	}
}

// VecPipelineAggOp identifies the aggregation operator chosen by the pipeline.
type VecPipelineAggOp uint8

const (
	VecAggNone VecPipelineAggOp = iota
	VecAggScalarCountSum
	VecAggDirectCode
)

func (op VecPipelineAggOp) String() string {
	switch op {
	case VecAggScalarCountSum:
		return "ScalarAgg(COUNT/SUM/MIN/MAX)"
	case VecAggDirectCode:
		return "DirectCodeAgg"
	default:
		return "None"
	}
}

// VecPipelineScanOp identifies the leaf scan operator chosen by the pipeline.
type VecPipelineScanOp uint8

const (
	VecScanVecVM VecPipelineScanOp = iota
	VecScanCompressedLike
)

func (op VecPipelineScanOp) String() string {
	switch op {
	case VecScanCompressedLike:
		return "CompressedLike(FSST)"
	default:
		return "UniversalVecVM"
	}
}

// VecPipelineCol describes one physical input column bound to a UVecBatch slot.
type VecPipelineCol struct {
	Name   string
	ColIdx int
	Type   UVecType
}

// VecPipelineSchema maps SQL column names to UVecBatch column slots and types.
type VecPipelineSchema struct {
	Cols []VecPipelineCol
}

func (s VecPipelineSchema) lookup(name string) (VecPipelineCol, bool) {
	for _, c := range s.Cols {
		if strings.EqualFold(c.Name, name) {
			return c, true
		}
	}
	return VecPipelineCol{}, false
}

// VecPipelineOptions configures AST rewriting, LEO feedback, and CBO choices.
type VecPipelineOptions struct {
	DisableOrExistsUnion bool
	LEO                  *LEOFeedbackTable
	TableID              uint64
	MutationEpoch        uint64
	BaseRowEstimate      float64
	GroupDomainHint      int // >0 enables DirectCodeAgg when <= DirectCodeMax
	HasCodeDomainJoin    bool
	HasAdaptiveJoin      bool
	AdaptiveThreshold    int
	HasCompressedLike    bool
	AggOnly              bool
	TopK                 int
	Order                OrderSpec
	DisableJIT           bool
	JITExec              *TieredExprExecutor
}

// VecPipelineFeatures records which SQL constructs were compiled directly into
// vectorized bytecode (used for structured EXPLAIN and zero-cliff auditing).
type VecPipelineFeatures struct {
	HasCoalesce bool
	HasCase     bool
	HasLower    bool
	HasNE       bool
	HasLike     bool
	HasIn       bool
	HasArith    bool
}

// VecPipelinePlan is an immutable compiled physical plan composing
// RewriteComplexQueryAST, LEO/CBO operator selection, UniversalVecVM bytecode,
// CodeDomainJoin / AdaptiveJoinExec, DirectCodeAgg, CompressedLike, and TopK.
// Safe for concurrent reads; each goroutine supplies its own VecPipelineScratch.
type VecPipelinePlan struct {
	Rewritten    *sqlast.SelectStmt
	RewriteStats ComplexRewriteStats
	AntiJoins    []AntiJoinSpec

	PredProg *UVecProgram
	CondReg  int // -1 when unfiltered
	Features VecPipelineFeatures

	ScanOp      VecPipelineScanOp
	JoinOp      VecPipelineJoinOp
	AggOp       VecPipelineAggOp
	GroupHint   int
	TopK        int
	Order       OrderSpec
	EstRows     float64
	LEOAdjusted bool
	LEOKey      LEOKey
	LEOTable    *LEOFeedbackTable
	MutEpoch    uint64

	JITProg         *exprjit.Program
	JITCols         [exprjit.MaxCols]int
	JITNumCols      int
	JITGroupCol     int
	JITHasValueExpr bool
	JITExec         *TieredExprExecutor
	JITReason       string
}

// Explain returns a structured multi-line EXPLAIN plan string.
func (p *VecPipelinePlan) Explain() string {
	return string(p.ExplainInto(nil))
}

// ExplainInto appends a structured EXPLAIN plan into dst (0 allocs warm).
func (p *VecPipelinePlan) ExplainInto(dst []byte) []byte {
	if p == nil {
		return append(dst, "VecPipeline(<nil>)\n"...)
	}
	dst = append(dst, "VecPipeline("...)
	dst = append(dst, "est_rows="...)
	dst = strconv.AppendFloat(dst, p.EstRows, 'f', 1, 64)
	if p.LEOAdjusted {
		dst = append(dst, " leo=applied"...)
	}
	dst = append(dst, ")\n"...)

	dst = append(dst, "  Rewrites: bool_folds="...)
	dst = strconv.AppendInt(dst, int64(p.RewriteStats.BoolFolds), 10)
	dst = append(dst, " common_factor="...)
	dst = strconv.AppendInt(dst, int64(p.RewriteStats.CommonFactorExtractions), 10)
	dst = append(dst, " scalar_folds="...)
	dst = strconv.AppendInt(dst, int64(p.RewriteStats.RedundantScalarFolds), 10)
	dst = append(dst, " anti_joins="...)
	dst = strconv.AppendInt(dst, int64(len(p.AntiJoins)), 10)
	dst = append(dst, '\n')

	dst = append(dst, "  Scan: "...)
	dst = append(dst, p.ScanOp.String()...)
	if p.PredProg != nil {
		dst = append(dst, " instrs="...)
		dst = strconv.AppendInt(dst, int64(len(p.PredProg.Instrs)), 10)
		dst = append(dst, " regs="...)
		dst = strconv.AppendInt(dst, int64(p.PredProg.NumRegs), 10)
	}
	dst = p.appendFeatures(dst)
	if p.JITProg != nil {
		if exprjit.NativeJITSupported() {
			dst = append(dst, " exprjit=tier2(sink="...)
		} else {
			dst = append(dst, " exprjit=fallback-nojit(sink="...)
		}
		dst = append(dst, jitSinkName(p.JITProg.Sink)...)
		dst = append(dst, ",nodes="...)
		dst = strconv.AppendInt(dst, int64(len(p.JITProg.Nodes)), 10)
		dst = append(dst, ')')
	} else if p.JITReason != "" {
		dst = append(dst, " exprjit=fallback("...)
		dst = append(dst, p.JITReason...)
		dst = append(dst, ')')
	}
	dst = append(dst, '\n')

	if p.JoinOp != VecJoinNone {
		dst = append(dst, "  Join: "...)
		dst = append(dst, p.JoinOp.String()...)
		dst = append(dst, '\n')
	}
	if p.AggOp != VecAggNone {
		dst = append(dst, "  Agg: "...)
		dst = append(dst, p.AggOp.String()...)
		if p.AggOp == VecAggDirectCode && p.GroupHint > 0 {
			dst = append(dst, " domain="...)
			dst = strconv.AppendInt(dst, int64(p.GroupHint), 10)
		}
		dst = append(dst, '\n')
	}
	if p.TopK > 0 {
		dst = append(dst, "  TopK: k="...)
		dst = strconv.AppendInt(dst, int64(p.TopK), 10)
		if p.Order.Desc {
			dst = append(dst, " dir=DESC"...)
		} else {
			dst = append(dst, " dir=ASC"...)
		}
		if p.Order.NullsLast {
			dst = append(dst, " nulls=LAST"...)
		} else {
			dst = append(dst, " nulls=FIRST"...)
		}
		dst = append(dst, '\n')
	}
	return dst
}

func (p *VecPipelinePlan) appendFeatures(dst []byte) []byte {
	f := p.Features
	if !f.HasCoalesce && !f.HasCase && !f.HasLower && !f.HasNE && !f.HasLike && !f.HasIn && !f.HasArith {
		return dst
	}
	dst = append(dst, " ops=["...)
	first := true
	add := func(ok bool, name string) {
		if !ok {
			return
		}
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = append(dst, name...)
	}
	add(f.HasCoalesce, "COALESCE")
	add(f.HasCase, "CASE")
	add(f.HasLower, "LOWER")
	add(f.HasNE, "NE")
	add(f.HasLike, "LIKE")
	add(f.HasIn, "IN")
	add(f.HasArith, "ARITH")
	dst = append(dst, ']')
	return dst
}

// CompileVecPipeline runs AST rewriting, CBO/LEO estimation, and lowers
// WHERE predicates (including COALESCE, CASE, LOWER, !=, LIKE, ILIKE, IN,
// BETWEEN, IS NULL, and arithmetic) into UniversalVecVM bytecode.
func CompileVecPipeline(
	stmt *sqlast.SelectStmt,
	schema VecPipelineSchema,
	opts VecPipelineOptions,
	rewriteSc *ComplexRewriteScratch,
) (*VecPipelinePlan, error) {
	if stmt == nil {
		return nil, ErrVecPipelineUnsupported
	}
	rw := RewriteComplexQueryAST(stmt, ComplexRewriteOptions{
		DisableOrExistsUnion: opts.DisableOrExistsUnion,
	}, rewriteSc)

	order := opts.Order
	if !order.Desc && !order.NullsLast && !order.TieBreakAsc {
		order = DefaultRecencyOrder()
	}

	plan := &VecPipelinePlan{
		Rewritten:    rw.Stmt,
		RewriteStats: rw.Stats,
		AntiJoins:    rw.AntiJoins,
		CondReg:      -1,
		ScanOp:       VecScanVecVM,
		TopK:         opts.TopK,
		Order:        order,
		EstRows:      opts.BaseRowEstimate,
		LEOTable:     opts.LEO,
		MutEpoch:     opts.MutationEpoch,
	}

	// Compile WHERE predicate tree into UniversalVecVM bytecode.
	if rw.Stmt.Where != nil {
		c := uvecCompiler{
			schema:   schema,
			prog:     &UVecProgram{},
			features: &plan.Features,
			colRegs:  make(map[int]int),
		}
		condReg, err := c.compileExpr(rw.Stmt.Where)
		if err != nil {
			return nil, err
		}
		c.prog.NumRegs = c.nextReg
		plan.PredProg = c.prog
		plan.CondReg = condReg
	}

	// CBO: optional LEO feedback adjustment.
	if opts.LEO != nil && opts.BaseRowEstimate > 0 {
		var predShape uint64
		if plan.PredProg != nil {
			predShape = uint64(len(plan.PredProg.Instrs))<<8 | uint64(plan.FeaturesMask())
		}
		joinCount := max(0, len(rw.Stmt.From)-1)
		key := MakeLEOKey(opts.TableID, uint64(len(schema.Cols)), predShape, uint64(joinCount))
		plan.LEOKey = key
		if adj, ok := opts.LEO.AdjustEstimate(key, opts.MutationEpoch, opts.BaseRowEstimate); ok {
			plan.EstRows = adj
			plan.LEOAdjusted = true
		}
	}

	// CBO: operator selection (zero cliff).
	if opts.HasCompressedLike && plan.Features.HasLike && !plan.Features.HasCoalesce && !plan.Features.HasCase {
		plan.ScanOp = VecScanCompressedLike
	}
	if opts.HasCodeDomainJoin {
		plan.JoinOp = VecJoinCodeDomain
	} else if opts.HasAdaptiveJoin {
		thresh := opts.AdaptiveThreshold
		if thresh <= 0 {
			thresh = 4096
		}
		if plan.EstRows > 0 && plan.EstRows <= float64(thresh) {
			plan.JoinOp = VecJoinAdaptiveDirect
		} else {
			plan.JoinOp = VecJoinAdaptiveHashBloom
		}
	}
	if opts.GroupDomainHint > 0 && opts.GroupDomainHint <= DirectCodeMax {
		plan.AggOp = VecAggDirectCode
		plan.GroupHint = opts.GroupDomainHint
	} else if opts.AggOnly || len(rw.Stmt.GroupBy) == 0 {
		plan.AggOp = VecAggScalarCountSum
	}
	attachVecPipelineJIT(plan, schema, opts)
	return plan, nil
}

// FeaturesMask returns a compact bitmask of active vectorized operators.
func (p *VecPipelinePlan) FeaturesMask() uint8 {
	var m uint8
	if p.Features.HasCoalesce {
		m |= 1 << 0
	}
	if p.Features.HasCase {
		m |= 1 << 1
	}
	if p.Features.HasLower {
		m |= 1 << 2
	}
	if p.Features.HasNE {
		m |= 1 << 3
	}
	if p.Features.HasLike {
		m |= 1 << 4
	}
	if p.Features.HasIn {
		m |= 1 << 5
	}
	if p.Features.HasArith {
		m |= 1 << 6
	}
	return m
}

// --- AST -> UVecProgram compiler --------------------------------------------

type uvecCompiler struct {
	schema   VecPipelineSchema
	prog     *UVecProgram
	features *VecPipelineFeatures
	nextReg  int
	colRegs  map[int]int
}

func (c *uvecCompiler) allocReg() int {
	r := c.nextReg
	c.nextReg++
	return r
}

func (c *uvecCompiler) emit(ins UVecInstr) int {
	if ins.Dst == 0 && ins.Op != 0 {
		// Caller allocates Dst explicitly.
	}
	c.prog.Instrs = append(c.prog.Instrs, ins)
	return ins.Dst
}

func (c *uvecCompiler) loadPath(p *sqlast.PathExpr) (int, UVecType, error) {
	if p == nil || len(p.Segments) == 0 {
		return 0, 0, fmt.Errorf("%w: empty path", ErrVecPipelineUnsupported)
	}
	name := p.Segments[len(p.Segments)-1].Key
	col, ok := c.schema.lookup(name)
	if !ok {
		return 0, 0, fmt.Errorf("%w: unknown column %q", ErrVecPipelineUnsupported, name)
	}
	if reg, seen := c.colRegs[col.ColIdx]; seen {
		return reg, col.Type, nil
	}
	reg := c.allocReg()
	c.emit(UVecInstr{Op: UVecOpLoadCol, Kind: col.Type, Dst: reg, A: col.ColIdx})
	c.colRegs[col.ColIdx] = reg
	return reg, col.Type, nil
}

func (c *uvecCompiler) loadOperand(op sqlast.Operand, hint UVecType) (int, UVecType, error) {
	switch op.Kind {
	case sqlast.OperandNull:
		reg := c.allocReg()
		if hint == 0 {
			hint = UVecTypeInt64
		}
		c.emit(UVecInstr{Op: UVecOpConstNull, Kind: hint, Dst: reg})
		return reg, hint, nil
	case sqlast.OperandBool:
		reg := c.allocReg()
		var v int64
		if op.Bool {
			v = 1
		}
		c.emit(UVecInstr{Op: UVecOpConstInt, Kind: UVecTypeBool, Dst: reg, ImmI64: v})
		return reg, UVecTypeBool, nil
	case sqlast.OperandString:
		litID := c.prog.AddStrLit(op.Text)
		reg := c.allocReg()
		c.emit(UVecInstr{Op: UVecOpConstString, Kind: UVecTypeString, Dst: reg, ImmLitID: litID})
		return reg, UVecTypeString, nil
	case sqlast.OperandNumber:
		if v, err := strconv.ParseInt(op.Text, 10, 64); err == nil && hint != UVecTypeFloat64 {
			reg := c.allocReg()
			c.emit(UVecInstr{Op: UVecOpConstInt, Kind: UVecTypeInt64, Dst: reg, ImmI64: v})
			return reg, UVecTypeInt64, nil
		}
		fv, err := strconv.ParseFloat(op.Text, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("%w: bad number %q", ErrVecPipelineUnsupported, op.Text)
		}
		reg := c.allocReg()
		c.emit(UVecInstr{Op: UVecOpConstFloat, Kind: UVecTypeFloat64, Dst: reg, ImmF64: fv})
		return reg, UVecTypeFloat64, nil
	default:
		return 0, 0, fmt.Errorf("%w: operand kind %d", ErrVecPipelineUnsupported, op.Kind)
	}
}

func simpleLikePrefix(pat string) (string, bool) {
	if len(pat) < 2 || pat[len(pat)-1] != '%' {
		return "", false
	}
	body := pat[:len(pat)-1]
	for i := range len(body) {
		switch body[i] {
		case '%', '_', '\\':
			return "", false
		}
	}
	return body, true
}

func sqlCmpToUVec(op sqlast.CmpOp) UVecOp {
	switch op {
	case sqlast.OpEq:
		return UVecOpEq
	case sqlast.OpNe:
		return UVecOpNE
	case sqlast.OpLt:
		return UVecOpLT
	case sqlast.OpLe:
		return UVecOpLE
	case sqlast.OpGt:
		return UVecOpGT
	case sqlast.OpGe:
		return UVecOpGE
	default:
		return UVecOpEq
	}
}

func (c *uvecCompiler) compileExprLeft(e *sqlast.Expr, hint UVecType) (int, UVecType, error) {
	if e.Path != nil {
		return c.loadPath(e.Path)
	}
	if e.ScalarLeft != nil {
		return c.compileScalar(e.ScalarLeft, hint)
	}
	return 0, 0, fmt.Errorf("%w: empty left operand", ErrVecPipelineUnsupported)
}

func (c *uvecCompiler) compileExpr(e *sqlast.Expr) (int, error) {
	switch e.Kind {
	case sqlast.ExprConstant:
		reg := c.allocReg()
		var v int64
		if e.Value.Bool {
			v = 1
		}
		c.emit(UVecInstr{Op: UVecOpConstInt, Kind: UVecTypeBool, Dst: reg, ImmI64: v})
		return reg, nil

	case sqlast.ExprNot:
		if len(e.Kids) != 1 {
			return 0, ErrVecPipelineUnsupported
		}
		a, err := c.compileExpr(e.Kids[0])
		if err != nil {
			return 0, err
		}
		dst := c.allocReg()
		return c.emit(UVecInstr{Op: UVecOpNot, Kind: UVecTypeBool, Dst: dst, A: a}), nil

	case sqlast.ExprAnd, sqlast.ExprOr:
		if len(e.Kids) == 0 {
			return 0, ErrVecPipelineUnsupported
		}
		acc, err := c.compileExpr(e.Kids[0])
		if err != nil {
			return 0, err
		}
		op := UVecOpAnd
		if e.Kind == sqlast.ExprOr {
			op = UVecOpOr
		}
		for i := 1; i < len(e.Kids); i++ {
			b, err := c.compileExpr(e.Kids[i])
			if err != nil {
				return 0, err
			}
			dst := c.allocReg()
			acc = c.emit(UVecInstr{Op: op, Kind: UVecTypeBool, Dst: dst, A: acc, B: b})
		}
		return acc, nil

	case sqlast.ExprIsNull:
		a, _, err := c.compileExprLeft(e, 0)
		if err != nil {
			return 0, err
		}
		op := UVecOpIsNull
		if e.Negated {
			op = UVecOpIsNotNull
		}
		dst := c.allocReg()
		return c.emit(UVecInstr{Op: op, Kind: UVecTypeBool, Dst: dst, A: a}), nil

	case sqlast.ExprScalarIsNull:
		a, _, err := c.compileScalar(e.ScalarLeft, 0)
		if err != nil {
			return 0, err
		}
		op := UVecOpIsNull
		if e.Negated {
			op = UVecOpIsNotNull
		}
		dst := c.allocReg()
		return c.emit(UVecInstr{Op: op, Kind: UVecTypeBool, Dst: dst, A: a}), nil

	case sqlast.ExprCompare:
		a, ak, err := c.compileExprLeft(e, 0)
		if err != nil {
			return 0, err
		}
		var b int
		if e.RightPath != nil {
			b, _, err = c.loadPath(e.RightPath)
		} else {
			b, _, err = c.loadOperand(e.Value, ak)
		}
		if err != nil {
			return 0, err
		}
		if e.Op == sqlast.OpNe {
			c.features.HasNE = true
		}
		dst := c.allocReg()
		return c.emit(UVecInstr{Op: sqlCmpToUVec(e.Op), Kind: UVecTypeBool, Dst: dst, A: a, B: b}), nil

	case sqlast.ExprScalarCompare:
		a, ak, err := c.compileScalar(e.ScalarLeft, 0)
		if err != nil {
			return 0, err
		}
		b, _, err := c.compileScalar(e.ScalarRight, ak)
		if err != nil {
			return 0, err
		}
		if e.Op == sqlast.OpNe {
			c.features.HasNE = true
		}
		dst := c.allocReg()
		return c.emit(UVecInstr{Op: sqlCmpToUVec(e.Op), Kind: UVecTypeBool, Dst: dst, A: a, B: b}), nil

	case sqlast.ExprBetween:
		if len(e.List) != 2 {
			return 0, ErrVecPipelineUnsupported
		}
		a, ak, err := c.compileExprLeft(e, 0)
		if err != nil {
			return 0, err
		}
		lo, _, err := c.loadOperand(e.List[0], ak)
		if err != nil {
			return 0, err
		}
		hi, _, err := c.loadOperand(e.List[1], ak)
		if err != nil {
			return 0, err
		}
		r1 := c.allocReg()
		c.emit(UVecInstr{Op: UVecOpGE, Kind: UVecTypeBool, Dst: r1, A: a, B: lo})
		r2 := c.allocReg()
		c.emit(UVecInstr{Op: UVecOpLE, Kind: UVecTypeBool, Dst: r2, A: a, B: hi})
		andR := c.allocReg()
		c.emit(UVecInstr{Op: UVecOpAnd, Kind: UVecTypeBool, Dst: andR, A: r1, B: r2})
		if e.Negated {
			notR := c.allocReg()
			return c.emit(UVecInstr{Op: UVecOpNot, Kind: UVecTypeBool, Dst: notR, A: andR}), nil
		}
		return andR, nil

	case sqlast.ExprLike:
		a, _, err := c.compileExprLeft(e, UVecTypeString)
		if err != nil {
			return 0, err
		}
		pat := e.Value.Text
		if e.Insensitive {
			c.features.HasLower = true
			lowR := c.allocReg()
			a = c.emit(UVecInstr{Op: UVecOpLowerASCII, Kind: UVecTypeString, Dst: lowR, A: a})
			pat = strings.ToLower(pat)
		}
		c.features.HasLike = true
		dst := c.allocReg()
		var res int
		if pfx, ok := simpleLikePrefix(pat); ok {
			litID := c.prog.AddStrLit(pfx)
			res = c.emit(UVecInstr{Op: UVecOpStartsWith, Kind: UVecTypeBool, Dst: dst, A: a, ImmLitID: litID})
		} else {
			patID := c.prog.AddLike(pat)
			res = c.emit(UVecInstr{Op: UVecOpLike, Kind: UVecTypeBool, Dst: dst, A: a, ImmLitID: patID})
		}
		if e.Negated {
			notR := c.allocReg()
			return c.emit(UVecInstr{Op: UVecOpNot, Kind: UVecTypeBool, Dst: notR, A: res}), nil
		}
		return res, nil

	case sqlast.ExprIn:
		c.features.HasIn = true
		a, ak, err := c.compileExprLeft(e, 0)
		if err != nil {
			return 0, err
		}
		dst := c.allocReg()
		if ak == UVecTypeString {
			var vals []string
			hasNull := false
			for _, it := range e.List {
				if it.Kind == sqlast.OperandNull {
					hasNull = true
				} else if it.Kind == sqlast.OperandString {
					vals = append(vals, it.Text)
				} else {
					return 0, ErrVecPipelineUnsupported
				}
			}
			id := c.prog.AddInString(vals, hasNull)
			res := c.emit(UVecInstr{Op: UVecOpInString, Kind: UVecTypeBool, Dst: dst, A: a, ImmLitID: id})
			if e.Negated {
				notR := c.allocReg()
				return c.emit(UVecInstr{Op: UVecOpNot, Kind: UVecTypeBool, Dst: notR, A: res}), nil
			}
			return res, nil
		}
		var vals []int64
		hasNull := false
		for _, it := range e.List {
			if it.Kind == sqlast.OperandNull {
				hasNull = true
			} else if it.Kind == sqlast.OperandNumber {
				v, err := strconv.ParseInt(it.Text, 10, 64)
				if err != nil {
					return 0, ErrVecPipelineUnsupported
				}
				vals = append(vals, v)
			} else {
				return 0, ErrVecPipelineUnsupported
			}
		}
		id := c.prog.AddInInt64(vals, hasNull)
		res := c.emit(UVecInstr{Op: UVecOpInInt64, Kind: UVecTypeBool, Dst: dst, A: a, ImmLitID: id})
		if e.Negated {
			notR := c.allocReg()
			return c.emit(UVecInstr{Op: UVecOpNot, Kind: UVecTypeBool, Dst: notR, A: res}), nil
		}
		return res, nil

	default:
		return 0, fmt.Errorf("%w: expr kind %d", ErrVecPipelineUnsupported, e.Kind)
	}
}

func (c *uvecCompiler) compileScalar(s *sqlast.ScalarExpr, hint UVecType) (int, UVecType, error) {
	if s == nil {
		return 0, 0, ErrVecPipelineUnsupported
	}
	switch s.Kind {
	case sqlast.ScalarPath:
		return c.loadPath(s.Path)
	case sqlast.ScalarLiteral:
		return c.loadOperand(s.Value, hint)
	case sqlast.ScalarNull:
		return c.loadOperand(sqlast.Operand{Kind: sqlast.OperandNull}, hint)
	case sqlast.ScalarBinary:
		if s.Op == sqlast.ScalarCoalesce {
			c.features.HasCoalesce = true
			a, ak, err := c.compileScalar(s.Left, hint)
			if err != nil {
				return 0, 0, err
			}
			b, _, err := c.compileScalar(s.Right, ak)
			if err != nil {
				return 0, 0, err
			}
			dst := c.allocReg()
			return c.emit(UVecInstr{Op: UVecOpCoalesce, Kind: ak, Dst: dst, A: a, B: b}), ak, nil
		}
		c.features.HasArith = true
		a, ak, err := c.compileScalar(s.Left, hint)
		if err != nil {
			return 0, 0, err
		}
		b, _, err := c.compileScalar(s.Right, ak)
		if err != nil {
			return 0, 0, err
		}
		var op UVecOp
		switch s.Op {
		case sqlast.ScalarAdd:
			op = UVecOpAdd
		case sqlast.ScalarSubtract:
			op = UVecOpSub
		case sqlast.ScalarMultiply:
			op = UVecOpMul
		case sqlast.ScalarDivide:
			op = UVecOpDiv
		case sqlast.ScalarModulo:
			op = UVecOpMod
		default:
			return 0, 0, fmt.Errorf("%w: scalar binary op %d", ErrVecPipelineUnsupported, s.Op)
		}
		dst := c.allocReg()
		return c.emit(UVecInstr{Op: op, Kind: ak, Dst: dst, A: a, B: b}), ak, nil

	case sqlast.ScalarFunc:
		if strings.EqualFold(s.Value.Text, "LOWER") && len(s.Whens) == 1 {
			c.features.HasLower = true
			arg, _, err := c.compileScalar(s.Whens[0].Result, UVecTypeString)
			if err != nil {
				return 0, 0, err
			}
			dst := c.allocReg()
			return c.emit(UVecInstr{Op: UVecOpLowerASCII, Kind: UVecTypeString, Dst: dst, A: arg}), UVecTypeString, nil
		}
		return 0, 0, fmt.Errorf("%w: scalar func %q", ErrVecPipelineUnsupported, s.Value.Text)

	case sqlast.ScalarCase:
		c.features.HasCase = true
		var cur int
		var curK UVecType
		var err error
		if s.Else != nil {
			cur, curK, err = c.compileScalar(s.Else, hint)
		} else {
			cur, curK, err = c.loadOperand(sqlast.Operand{Kind: sqlast.OperandNull}, hint)
		}
		if err != nil {
			return 0, 0, err
		}
		// Fold CASE WHEN arms bottom-up so the first matching arm wins.
		for i := len(s.Whens) - 1; i >= 0; i-- {
			w := s.Whens[i]
			if w.Predicate == nil || w.Result == nil {
				return 0, 0, ErrVecPipelineUnsupported
			}
			condR, err := c.compileExpr(w.Predicate)
			if err != nil {
				return 0, 0, err
			}
			resR, rk, err := c.compileScalar(w.Result, curK)
			if err != nil {
				return 0, 0, err
			}
			if curK == 0 {
				curK = rk
			}
			dst := c.allocReg()
			cur = c.emit(UVecInstr{Op: UVecOpCaseWhen, Kind: curK, Dst: dst, A: resR, B: cur, C: condR})
		}
		return cur, curK, nil

	default:
		return 0, 0, fmt.Errorf("%w: scalar kind %d", ErrVecPipelineUnsupported, s.Kind)
	}
}
