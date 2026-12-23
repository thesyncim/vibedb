package query

// UVecType identifies the physical column type of a UVecReg.
type UVecType uint8

const (
	UVecTypeInt64 UVecType = iota + 1
	UVecTypeFloat64
	UVecTypeString
	UVecTypeDate      // days since 1970-01-01 stored in I64
	UVecTypeTimestamp // UTC unix microseconds stored in I64
	UVecTypeBool      // 0 or 1 stored in I64
)

// UVecNullMask is a 128-byte pointer-free NULL bitmap (1 bit = row is NULL/UNKNOWN).
type UVecNullMask [UVecNullWords]uint64

func (m *UVecNullMask) SetNull(row int)     { m[row>>6] |= uint64(1) << uint(row&63) }
func (m *UVecNullMask) SetValid(row int)    { m[row>>6] &^= uint64(1) << uint(row&63) }
func (m *UVecNullMask) IsNull(row int) bool { return (m[row>>6]>>(uint(row)&63))&1 != 0 }
func (m *UVecNullMask) ClearAll()           { *m = UVecNullMask{} }
func (m *UVecNullMask) SetAll() {
	for i := range m {
		m[i] = ^uint64(0)
	}
}

// UVecReg is a single 1,024-row vectorized column register (100% noscan).
type UVecReg struct {
	Kind UVecType
	I64  [UVecBatchRows]int64
	F64  [UVecBatchRows]float64
	Str  [UVecBatchRows]VecStringView
	Null UVecNullMask
}

// UVecOp identifies one bytecode instruction inside a UVecProgram.
type UVecOp uint8

const (
	UVecOpLoadCol UVecOp = iota + 1
	UVecOpConstInt
	UVecOpConstFloat
	UVecOpConstString
	UVecOpConstNull

	UVecOpAdd
	UVecOpSub
	UVecOpMul
	UVecOpDiv
	UVecOpMod

	UVecOpEq
	UVecOpNE
	UVecOpLT
	UVecOpLE
	UVecOpGT
	UVecOpGE

	UVecOpAnd
	UVecOpOr
	UVecOpNot
	UVecOpIsNull
	UVecOpIsNotNull

	UVecOpCaseWhen
	UVecOpCoalesce
	UVecOpInInt64
	UVecOpInString

	UVecOpLike
	UVecOpStartsWith
	UVecOpLowerASCII
	UVecOpSubstr

	UVecOpDateTrunc
	UVecOpExtract
)

func uvecCmpToVecCmp(op UVecOp) VecCmpOp {
	switch op {
	case UVecOpEq:
		return VecCmpEQ
	case UVecOpNE:
		return VecCmpNE
	case UVecOpLT:
		return VecCmpLT
	case UVecOpLE:
		return VecCmpLE
	case UVecOpGT:
		return VecCmpGT
	case UVecOpGE:
		return VecCmpGE
	default:
		return VecCmpEQ
	}
}

// UVecInstr is one bytecode instruction operating on 1,024-row registers.
type UVecInstr struct {
	Op       UVecOp
	Kind     UVecType
	Unit     UVecTimeUnit
	Dst      int
	A        int
	B        int
	C        int
	ImmI64   int64
	ImmF64   float64
	ImmLitID int
	HasNull  bool
}

// UVecInIntSet stores a compact pre-built IN integer set (with exact SQL NULL tracking).
type UVecInIntSet struct {
	Values  []int64
	HasNull bool
}

// UVecInStrSet stores a compact pre-built IN GermanString set (with exact SQL NULL tracking).
type UVecInStrSet struct {
	Values  []VecStringView
	Arena   []byte
	HasNull bool
}

// UVecProgram holds an immutable compiled sequence of vectorized instructions.
type UVecProgram struct {
	NumRegs   int
	Instrs    []UVecInstr
	StrLits   []VecStringView
	LitArena  []byte
	LikePats  []uvecCompiledLike
	InIntSets []UVecInIntSet
	InStrSets []UVecInStrSet
}

// AddStrLit appends a string literal into p and returns its ID.
func (p *UVecProgram) AddStrLit(s string) int {
	id := len(p.StrLits)
	p.StrLits = append(p.StrLits, MakeVecStringView(s, &p.LitArena))
	return id
}

// AddLike compiles a SQL LIKE pattern into p and returns its ID.
func (p *UVecProgram) AddLike(pattern string) int {
	id := len(p.LikePats)
	p.LikePats = append(p.LikePats, uvecCompileLike(pattern))
	return id
}

// AddInInt64 registers an IN (int64...) literal set (with optional NULL member).
func (p *UVecProgram) AddInInt64(vals []int64, hasNull bool) int {
	cp := make([]int64, len(vals))
	copy(cp, vals)
	id := len(p.InIntSets)
	p.InIntSets = append(p.InIntSets, UVecInIntSet{Values: cp, HasNull: hasNull})
	return id
}

// AddInString registers an IN (string...) literal set (with optional NULL member).
func (p *UVecProgram) AddInString(vals []string, hasNull bool) int {
	set := UVecInStrSet{HasNull: hasNull, Values: make([]VecStringView, len(vals))}
	for i, s := range vals {
		set.Values[i] = MakeVecStringView(s, &set.Arena)
	}
	id := len(p.InStrSets)
	p.InStrSets = append(p.InStrSets, set)
	return id
}

// UVecBatch supplies up to 1,024 input rows to UniversalVecVM.
type UVecBatch struct {
	Rows     int
	Cols     []UVecReg
	StrArena []byte
}
