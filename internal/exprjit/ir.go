package exprjit

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/cespare/xxhash/v2"
)

const (
	// MaxOps bounds the number of SSA nodes in one expression DAG.
	MaxOps = 128
	// MaxCols bounds the number of input int64 columns referenced by a program.
	MaxCols = 8
	// MaxBitsets bounds the number of multi-bitmap slots probed by OpBitsetSlot.
	MaxBitsets = 8
	// MaxGroups bounds the cardinality of SinkGroupCodeSum hash-free code tables.
	MaxGroups = 65536
	// MorselRows is the chunk size executed per native entry so Go safepoints
	// and async preemption remain responsive.
	MorselRows = 16384

	// DefaultCodeCacheBytes bounds total executable pages retained by a CodeCache (4 MiB).
	DefaultCodeCacheBytes = 4 << 20
)

var (
	// ErrInvalidIR reports a malformed, non-DAG, ill-typed, or out-of-bounds IR program.
	ErrInvalidIR = errors.New("exprjit: invalid expression IR")
	// ErrVerifyRejected reports machine code rejected by the static instruction verifier.
	ErrVerifyRejected = errors.New("exprjit: native code rejected by static verifier")
	// ErrBounds reports input/output slice lengths smaller than required for execution.
	ErrBounds = errors.New("exprjit: buffer bounds check failed")
	// ErrUnsupported reports a platform, build tag, or runtime without executable mmap.
	ErrUnsupported = errors.New("exprjit: native JIT unavailable")
	// ErrCacheClosed reports use of a closed CodeCache.
	ErrCacheClosed = errors.New("exprjit: code cache is closed")
)

// ValueType is the static type of an SSA node in a Program.
type ValueType uint8

const (
	TypeInvalid ValueType = iota
	TypeInt64
	TypeBool
	TypeFloat64
)

// Op identifies one pure scalar DAG opcode.
type Op uint8

const (
	OpInvalid Op = iota
	OpColRef
	OpConstI64
	OpAdd
	OpSub
	OpMul
	OpBitAnd
	OpBitOr
	OpBitXor
	OpShl
	OpShr
	OpNeg
	OpAbs
	OpEq
	OpNe
	OpLt
	OpLe
	OpGt
	OpGe
	OpBetween
	OpAnd
	OpOr
	OpNot
	OpSelect   // branchless CASE WHEN A THEN B ELSE C END
	OpCoalesce // returns A if non-null, else B
	OpIsNull
	OpIsNotNull
	OpMin2
	OpMax2
	OpDivConst     // Granlund-Montgomery signed magic division by Imm (Imm != 0)
	OpModConst     // x - (x / Imm) * Imm using signed magic division (Imm != 0)
	OpInBitset64   // branchless uint64(A - Imm) < 64 && ((Mask >> uint64(A - Imm)) & 1) != 0
	OpBitsetLookup // bounds-checked semi-join bitmap probe on EvalInput.Bitset
	OpF64ColRef
	OpF64Const
	OpF64Add
	OpF64Sub
	OpF64Mul
	OpF64Div
	OpF64Neg
	OpF64Abs
	OpF64Eq
	OpF64Ne
	OpF64Lt
	OpF64Le
	OpF64Gt
	OpF64Ge
	OpI64ToF64
	OpPrefixEq       // 8-byte big-endian prefix equality: uint64(A) == uint64(B)
	OpPrefixLt       // 8-byte big-endian prefix unsigned less-than: uint64(A) < uint64(B)
	OpHashMix64      // SplitMix64 bijective 64-bit hash mix
	OpNullIf         // NULLIF(A, B): NULL if both non-null and A == B, else A
	OpIsDistinctFrom // A IS DISTINCT FROM B (NULL-safe, always non-null bool)
	OpF64Between     // float64 A >= B && A <= C (IEEE-754 ordered, strict 3VL)
	OpF64Min2        // float64 min(A, B): if A <= B { A } else { B }
	OpF64Max2        // float64 max(A, B): if A >= B { A } else { B }
	OpF64Sqrt        // float64 hardware sqrt(A) (IEEE-754)
	OpF64Select      // branchless float64 CASE WHEN A THEN B ELSE C END
	OpF64Coalesce    // float64 COALESCE(A, B)
	OpF64IsNull      // float64 A IS NULL (always non-null bool)
	OpF64IsNotNull   // float64 A IS NOT NULL (always non-null bool)
	OpF64ToI64Trunc  // float64 -> int64 NaN/Inf/overflow-safe truncation
	OpBitsetSlot     // bounds-checked multi-bitmap probe on EvalInput.Bitsets[Imm] (Imm in 0..7)
	opMax
)

// SinkKind selects how evaluated rows are reduced or materialized.
type SinkKind uint8

const (
	SinkInvalid SinkKind = iota
	SinkCount
	SinkSumI64
	SinkMinMaxSumCount
	SinkFilterIndices
	SinkGroupCodeSum
	SinkGroupMinMaxSumCount
	SinkSumF64
	SinkMinMaxSumCountF64
	SinkGroupCodeSumF64
	SinkHashGroupSum  // arbitrary-cardinality power-of-2 open-addressed hash table
	SinkProjectI64    // materialize int64 ValueNode into OutI64 + optional OutNulls
	SinkProjectF64    // materialize float64 ValueNode into OutF64 + optional OutNulls
	SinkFilterBitmask // materialize passing FilterNode rows into packed OutBitmask
	SinkTopKF64       // inline min-heap keeping top-K highest float64 scores (ties: lowest row index)
	sinkMax
)

// NullRule classifies an opcode's SQL 3-valued NULL propagation behavior.
type NullRule uint8

const (
	// NullStrict propagates NULL if any operand is NULL.
	NullStrict NullRule = iota
	// NullNever always produces a non-NULL result (e.g. constants, IS NULL, IS DISTINCT FROM).
	NullNever
	// NullSpecial implements non-strict 3VL rules (AND, OR, SELECT, COALESCE, NULLIF).
	NullSpecial
)

// OpMeta is the single source of truth describing one SSA opcode.
// Consulted by verify.go, opt.go, doc checks, and TestAllBackendsCoverAllOpsAndSinks.
type OpMeta struct {
	Name         string
	Arity        uint8
	ArgTypes     [3]ValueType // TypeInvalid means polymorphic (checked by VerifyIR)
	RetType      ValueType    // TypeInvalid means polymorphic (inherits operand type)
	Pure         bool
	Commutative  bool
	NullRule     NullRule
	SIMDEligible bool
	FPEligible   bool
}

// SinkMeta is the single source of truth describing one SinkKind.
type SinkMeta struct {
	Name       string
	NeedsValue bool
	ValueType  ValueType // TypeInvalid if ValueNode must be -1
	NeedsGroup bool
	NeedsF64   bool
}

var opMeta = [opMax]OpMeta{
	OpColRef:         {Name: "ColRef", Arity: 0, RetType: TypeInt64, Pure: true, NullRule: NullSpecial, SIMDEligible: true},
	OpConstI64:       {Name: "ConstI64", Arity: 0, RetType: TypeInt64, Pure: true, NullRule: NullNever, SIMDEligible: true},
	OpAdd:            {Name: "Add", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeInt64, Pure: true, Commutative: true, NullRule: NullStrict, SIMDEligible: true},
	OpSub:            {Name: "Sub", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeInt64, Pure: true, NullRule: NullStrict, SIMDEligible: true},
	OpMul:            {Name: "Mul", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeInt64, Pure: true, Commutative: true, NullRule: NullStrict},
	OpBitAnd:         {Name: "BitAnd", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeInt64, Pure: true, Commutative: true, NullRule: NullStrict, SIMDEligible: true},
	OpBitOr:          {Name: "BitOr", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeInt64, Pure: true, Commutative: true, NullRule: NullStrict, SIMDEligible: true},
	OpBitXor:         {Name: "BitXor", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeInt64, Pure: true, Commutative: true, NullRule: NullStrict, SIMDEligible: true},
	OpShl:            {Name: "Shl", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeInt64, Pure: true, NullRule: NullStrict},
	OpShr:            {Name: "Shr", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeInt64, Pure: true, NullRule: NullStrict},
	OpNeg:            {Name: "Neg", Arity: 1, ArgTypes: [3]ValueType{TypeInt64}, RetType: TypeInt64, Pure: true, NullRule: NullStrict},
	OpAbs:            {Name: "Abs", Arity: 1, ArgTypes: [3]ValueType{TypeInt64}, RetType: TypeInt64, Pure: true, NullRule: NullStrict},
	OpEq:             {Name: "Eq", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeBool, Pure: true, Commutative: true, NullRule: NullStrict, SIMDEligible: true},
	OpNe:             {Name: "Ne", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeBool, Pure: true, Commutative: true, NullRule: NullStrict, SIMDEligible: true},
	OpLt:             {Name: "Lt", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeBool, Pure: true, NullRule: NullStrict, SIMDEligible: true},
	OpLe:             {Name: "Le", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeBool, Pure: true, NullRule: NullStrict, SIMDEligible: true},
	OpGt:             {Name: "Gt", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeBool, Pure: true, NullRule: NullStrict, SIMDEligible: true},
	OpGe:             {Name: "Ge", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeBool, Pure: true, NullRule: NullStrict, SIMDEligible: true},
	OpBetween:        {Name: "Between", Arity: 3, ArgTypes: [3]ValueType{TypeInt64, TypeInt64, TypeInt64}, RetType: TypeBool, Pure: true, NullRule: NullStrict, SIMDEligible: true},
	OpAnd:            {Name: "And", Arity: 2, ArgTypes: [3]ValueType{TypeBool, TypeBool}, RetType: TypeBool, Pure: true, Commutative: true, NullRule: NullSpecial, SIMDEligible: true},
	OpOr:             {Name: "Or", Arity: 2, ArgTypes: [3]ValueType{TypeBool, TypeBool}, RetType: TypeBool, Pure: true, Commutative: true, NullRule: NullSpecial, SIMDEligible: true},
	OpNot:            {Name: "Not", Arity: 1, ArgTypes: [3]ValueType{TypeBool}, RetType: TypeBool, Pure: true, NullRule: NullStrict, SIMDEligible: true},
	OpSelect:         {Name: "Select", Arity: 3, ArgTypes: [3]ValueType{TypeBool, TypeInvalid, TypeInvalid}, RetType: TypeInvalid, Pure: true, NullRule: NullSpecial},
	OpCoalesce:       {Name: "Coalesce", Arity: 2, ArgTypes: [3]ValueType{TypeInvalid, TypeInvalid}, RetType: TypeInvalid, Pure: true, NullRule: NullSpecial},
	OpIsNull:         {Name: "IsNull", Arity: 1, ArgTypes: [3]ValueType{TypeInvalid}, RetType: TypeBool, Pure: true, NullRule: NullNever},
	OpIsNotNull:      {Name: "IsNotNull", Arity: 1, ArgTypes: [3]ValueType{TypeInvalid}, RetType: TypeBool, Pure: true, NullRule: NullNever},
	OpMin2:           {Name: "Min2", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeInt64, Pure: true, Commutative: true, NullRule: NullStrict},
	OpMax2:           {Name: "Max2", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeInt64, Pure: true, Commutative: true, NullRule: NullStrict},
	OpDivConst:       {Name: "DivConst", Arity: 1, ArgTypes: [3]ValueType{TypeInt64}, RetType: TypeInt64, Pure: true, NullRule: NullStrict},
	OpModConst:       {Name: "ModConst", Arity: 1, ArgTypes: [3]ValueType{TypeInt64}, RetType: TypeInt64, Pure: true, NullRule: NullStrict},
	OpInBitset64:     {Name: "InBitset64", Arity: 1, ArgTypes: [3]ValueType{TypeInt64}, RetType: TypeBool, Pure: true, NullRule: NullStrict, SIMDEligible: true},
	OpBitsetLookup:   {Name: "BitsetLookup", Arity: 1, ArgTypes: [3]ValueType{TypeInt64}, RetType: TypeBool, Pure: true, NullRule: NullStrict},
	OpF64ColRef:      {Name: "F64ColRef", Arity: 0, RetType: TypeFloat64, Pure: true, NullRule: NullSpecial, SIMDEligible: true, FPEligible: true},
	OpF64Const:       {Name: "F64Const", Arity: 0, RetType: TypeFloat64, Pure: true, NullRule: NullNever, SIMDEligible: true, FPEligible: true},
	OpF64Add:         {Name: "F64Add", Arity: 2, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64}, RetType: TypeFloat64, Pure: true, Commutative: true, NullRule: NullStrict, SIMDEligible: true, FPEligible: true},
	OpF64Sub:         {Name: "F64Sub", Arity: 2, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64}, RetType: TypeFloat64, Pure: true, NullRule: NullStrict, SIMDEligible: true, FPEligible: true},
	OpF64Mul:         {Name: "F64Mul", Arity: 2, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64}, RetType: TypeFloat64, Pure: true, Commutative: true, NullRule: NullStrict, SIMDEligible: true, FPEligible: true},
	OpF64Div:         {Name: "F64Div", Arity: 2, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64}, RetType: TypeFloat64, Pure: true, NullRule: NullStrict, SIMDEligible: true, FPEligible: true},
	OpF64Neg:         {Name: "F64Neg", Arity: 1, ArgTypes: [3]ValueType{TypeFloat64}, RetType: TypeFloat64, Pure: true, NullRule: NullStrict, SIMDEligible: true, FPEligible: true},
	OpF64Abs:         {Name: "F64Abs", Arity: 1, ArgTypes: [3]ValueType{TypeFloat64}, RetType: TypeFloat64, Pure: true, NullRule: NullStrict, SIMDEligible: true, FPEligible: true},
	OpF64Eq:          {Name: "F64Eq", Arity: 2, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64}, RetType: TypeBool, Pure: true, Commutative: true, NullRule: NullStrict, SIMDEligible: true, FPEligible: true},
	OpF64Ne:          {Name: "F64Ne", Arity: 2, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64}, RetType: TypeBool, Pure: true, Commutative: true, NullRule: NullStrict, SIMDEligible: true, FPEligible: true},
	OpF64Lt:          {Name: "F64Lt", Arity: 2, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64}, RetType: TypeBool, Pure: true, NullRule: NullStrict, SIMDEligible: true, FPEligible: true},
	OpF64Le:          {Name: "F64Le", Arity: 2, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64}, RetType: TypeBool, Pure: true, NullRule: NullStrict, SIMDEligible: true, FPEligible: true},
	OpF64Gt:          {Name: "F64Gt", Arity: 2, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64}, RetType: TypeBool, Pure: true, NullRule: NullStrict, SIMDEligible: true, FPEligible: true},
	OpF64Ge:          {Name: "F64Ge", Arity: 2, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64}, RetType: TypeBool, Pure: true, NullRule: NullStrict, SIMDEligible: true, FPEligible: true},
	OpI64ToF64:       {Name: "I64ToF64", Arity: 1, ArgTypes: [3]ValueType{TypeInt64}, RetType: TypeFloat64, Pure: true, NullRule: NullStrict, FPEligible: true},
	OpPrefixEq:       {Name: "PrefixEq", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeBool, Pure: true, Commutative: true, NullRule: NullStrict},
	OpPrefixLt:       {Name: "PrefixLt", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeBool, Pure: true, NullRule: NullStrict},
	OpHashMix64:      {Name: "HashMix64", Arity: 1, ArgTypes: [3]ValueType{TypeInt64}, RetType: TypeInt64, Pure: true, NullRule: NullStrict},
	OpNullIf:         {Name: "NullIf", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeInt64, Pure: true, NullRule: NullSpecial},
	OpIsDistinctFrom: {Name: "IsDistinctFrom", Arity: 2, ArgTypes: [3]ValueType{TypeInt64, TypeInt64}, RetType: TypeBool, Pure: true, Commutative: true, NullRule: NullNever},
	OpF64Between:     {Name: "F64Between", Arity: 3, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64, TypeFloat64}, RetType: TypeBool, Pure: true, NullRule: NullStrict, FPEligible: true},
	OpF64Min2:        {Name: "F64Min2", Arity: 2, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64}, RetType: TypeFloat64, Pure: true, NullRule: NullStrict, FPEligible: true},
	OpF64Max2:        {Name: "F64Max2", Arity: 2, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64}, RetType: TypeFloat64, Pure: true, NullRule: NullStrict, FPEligible: true},
	OpF64Sqrt:        {Name: "F64Sqrt", Arity: 1, ArgTypes: [3]ValueType{TypeFloat64}, RetType: TypeFloat64, Pure: true, NullRule: NullStrict, FPEligible: true},
	OpF64Select:      {Name: "F64Select", Arity: 3, ArgTypes: [3]ValueType{TypeBool, TypeFloat64, TypeFloat64}, RetType: TypeFloat64, Pure: true, NullRule: NullSpecial, FPEligible: true},
	OpF64Coalesce:    {Name: "F64Coalesce", Arity: 2, ArgTypes: [3]ValueType{TypeFloat64, TypeFloat64}, RetType: TypeFloat64, Pure: true, NullRule: NullSpecial, FPEligible: true},
	OpF64IsNull:      {Name: "F64IsNull", Arity: 1, ArgTypes: [3]ValueType{TypeFloat64}, RetType: TypeBool, Pure: true, NullRule: NullNever, FPEligible: true},
	OpF64IsNotNull:   {Name: "F64IsNotNull", Arity: 1, ArgTypes: [3]ValueType{TypeFloat64}, RetType: TypeBool, Pure: true, NullRule: NullNever, FPEligible: true},
	OpF64ToI64Trunc:  {Name: "F64ToI64Trunc", Arity: 1, ArgTypes: [3]ValueType{TypeFloat64}, RetType: TypeInt64, Pure: true, NullRule: NullStrict, FPEligible: true},
	OpBitsetSlot:     {Name: "BitsetSlot", Arity: 1, ArgTypes: [3]ValueType{TypeInt64}, RetType: TypeBool, Pure: true, NullRule: NullStrict},
}

var sinkMeta = [sinkMax]SinkMeta{
	SinkCount:               {Name: "Count", NeedsValue: false, ValueType: TypeInvalid},
	SinkSumI64:              {Name: "SumI64", NeedsValue: true, ValueType: TypeInt64},
	SinkMinMaxSumCount:      {Name: "MinMaxSumCount", NeedsValue: true, ValueType: TypeInt64},
	SinkFilterIndices:       {Name: "FilterIndices", NeedsValue: false, ValueType: TypeInvalid},
	SinkGroupCodeSum:        {Name: "GroupCodeSum", NeedsValue: true, ValueType: TypeInt64, NeedsGroup: true},
	SinkGroupMinMaxSumCount: {Name: "GroupMinMaxSumCount", NeedsValue: true, ValueType: TypeInt64, NeedsGroup: true},
	SinkSumF64:              {Name: "SumF64", NeedsValue: true, ValueType: TypeFloat64, NeedsF64: true},
	SinkMinMaxSumCountF64:   {Name: "MinMaxSumCountF64", NeedsValue: true, ValueType: TypeFloat64, NeedsF64: true},
	SinkGroupCodeSumF64:     {Name: "GroupCodeSumF64", NeedsValue: true, ValueType: TypeFloat64, NeedsGroup: true, NeedsF64: true},
	SinkHashGroupSum:        {Name: "HashGroupSum", NeedsValue: true, ValueType: TypeInt64, NeedsGroup: true},
	SinkProjectI64:          {Name: "ProjectI64", NeedsValue: true, ValueType: TypeInt64},
	SinkProjectF64:          {Name: "ProjectF64", NeedsValue: true, ValueType: TypeFloat64, NeedsF64: true},
	SinkFilterBitmask:       {Name: "FilterBitmask", NeedsValue: false, ValueType: TypeInvalid},
	SinkTopKF64:             {Name: "TopKF64", NeedsValue: true, ValueType: TypeFloat64, NeedsF64: true},
}

// LookupOpMeta returns declarative metadata for op.
func LookupOpMeta(op Op) (OpMeta, bool) {
	if op <= OpInvalid || op >= opMax {
		return OpMeta{}, false
	}
	m := opMeta[op]
	return m, m.Name != ""
}

// LookupSinkMeta returns declarative metadata for s.
func LookupSinkMeta(s SinkKind) (SinkMeta, bool) {
	if s <= SinkInvalid || s >= sinkMax {
		return SinkMeta{}, false
	}
	m := sinkMeta[s]
	return m, m.Name != ""
}

// Node is one SSA instruction in topological DAG order (A, B, C < node index).
type Node struct {
	Op   Op
	Col  uint8  // OpColRef column index (0..MaxCols-1)
	Imm  int64  // OpConstI64 immediate value, or OpInBitset64 base
	Mask uint64 // OpInBitset64 64-bit membership mask (bit k = base + k)
	A    int32  // first operand node index (-1 if unused)
	B    int32  // second operand node index (-1 if unused)
	C    int32  // third operand node index (-1 if unused)
}

// Program describes a pure leaf expression DAG and its aggregation/filter sink.
// Node indices must be strictly topological (every operand < its user).
type Program struct {
	Nodes      []Node
	NumCols    int
	FilterNode int      // -1 means all rows pass
	ValueNode  int      // -1 if unused (e.g. SinkCount / SinkFilterIndices)
	GroupCol   int      // column index for SinkGroupCodeSum (-1 if unused)
	MaxGroups  int      // 1..MaxGroups for SinkGroupCodeSum
	Sink       SinkKind // reduction or output sink
}

// EvalInput supplies borrowed columnar buffers and optional output slices.
// Lengths are verified before every call (both interpreted and native).
type EvalInput struct {
	RowCount        int
	RowBase         int
	Cols            [MaxCols][]int64
	F64Cols         [MaxCols][]float64   // optional float64 columns for OpF64ColRef
	ColNulls        [MaxCols][]uint64    // optional LSB-first 64-bit word null masks (1 = NULL)
	Bitset          []uint64             // read-only semi-join bitmap for OpBitsetLookup
	BitsetBits      uint64               // logical bit length (0 => len(Bitset)*64)
	Bitsets         [MaxBitsets][]uint64 // read-only posting bitmaps for OpBitsetSlot
	BitsetSlotsBits [MaxBitsets]uint64   // logical bit lengths per slot (0 => len(Bitsets[s])*64)
	OutIndices      []uint32             // required for SinkFilterIndices (len >= RowCount)
	GroupSums       []int64              // required for SinkGroupCodeSum / SinkGroupMinMaxSumCount / SinkGroupCodeSumF64 (float64 bits)
	GroupCounts     []uint64             // required for SinkGroupCodeSum / SinkGroupMinMaxSumCount / SinkGroupCodeSumF64
	GroupMins       []int64              // required for SinkGroupMinMaxSumCount
	GroupMaxs       []int64              // required for SinkGroupMinMaxSumCount
	HashKeys        []int64              // power-of-2 flat table for SinkHashGroupSum
	HashSums        []int64              // power-of-2 sums for SinkHashGroupSum
	HashCounts      []uint64             // power-of-2 counts (0 = empty sentinel, no reserved key!)
	OutI64          []int64              // output column for SinkProjectI64 (len >= RowCount)
	OutF64          []float64            // output column for SinkProjectF64 (len >= RowCount)
	OutNulls        []uint64             // optional LSB-first null bitmap for SinkProjectI64/F64
	OutBitmask      []uint64             // packed LSB-first selection bitmask for SinkFilterBitmask
	TopK            int                  // maximum retained rows for SinkTopKF64
	OutTopKIdx      []int32              // min-heap row indices for SinkTopKF64 (len >= TopK)
	OutTopKScore    []float64            // min-heap float64 scores for SinkTopKF64 (len >= TopK)
}

// EvalResult receives scalar aggregate outputs or written index count.
type EvalResult struct {
	Count        uint64
	Sum          int64
	Min          int64
	Max          int64
	SumF64       float64
	MinF64       float64
	MaxF64       float64
	HasMin       bool
	HashOverflow bool
}

// batchArgs matches the fixed ABI layout shared by emit_arm64.go, emit_amd64.go,
// and exec_unix.go. Every field is 8-byte aligned and contains zero Go pointers.
type batchArgs struct {
	RowCount        uint64              // offset 0
	RowBase         uint64              // offset 8
	Cols            [MaxCols]uintptr    // offset 16 (64 B)
	ColNulls        [MaxCols]uintptr    // offset 80 (64 B)
	OutCount        uint64              // offset 144
	OutSum          int64               // offset 152
	OutMin          int64               // offset 160
	OutMax          int64               // offset 168
	OutIndices      uintptr             // offset 176
	GroupSums       uintptr             // offset 184
	GroupCounts     uintptr             // offset 192
	MaxGroups       uint64              // offset 200
	Spill           uintptr             // offset 208
	NullFlagPtr     uintptr             // offset 216 (optional [MaxOps]uint64? unused when bitmask)
	ColHasNull      uint64              // offset 224 (bit c = 1 iff ColNulls[c] != 0)
	HasMin          uint64              // offset 232 (1 iff OutMin/OutMax initialized)
	GroupMins       uintptr             // offset 240
	GroupMaxs       uintptr             // offset 248
	BitsetPtr       uintptr             // offset 256 (read-only semi-join bitmap)
	BitsetBits      uint64              // offset 264 (bounds limit in bits)
	F64Cols         [MaxCols]uintptr    // offset 272 (64 B)
	HashKeysPtr     uintptr             // offset 336 (SinkHashGroupSum)
	HashSumsPtr     uintptr             // offset 344 (SinkHashGroupSum)
	HashCountsPtr   uintptr             // offset 352 (SinkHashGroupSum)
	HashCap         uint64              // offset 360 (power of 2)
	HashOverflow    uint64              // offset 368 (1 if table full)
	OutI64Ptr       uintptr             // offset 376 (SinkProjectI64)
	OutF64Ptr       uintptr             // offset 384 (SinkProjectF64)
	OutNullsPtr     uintptr             // offset 392 (optional SinkProjectI64/F64 null bitmap)
	OutBitmaskPtr   uintptr             // offset 400 (SinkFilterBitmask)
	BitsetSlotsPtr  [MaxBitsets]uintptr // offset 408 (64 B, OpBitsetSlot)
	BitsetSlotsBits [MaxBitsets]uint64  // offset 472 (64 B, OpBitsetSlot)
}

const (
	offRowCount        = 0
	offRowBase         = 8
	offCols            = 16
	offColNulls        = 80
	offOutCount        = 144
	offOutSum          = 152
	offOutMin          = 160
	offOutMax          = 168
	offOutIndices      = 176
	offGroupSums       = 184
	offGroupCounts     = 192
	offMaxGroups       = 200
	offSpill           = 208
	offColHasNull      = 224
	offHasMin          = 232
	offGroupMins       = 240
	offGroupMaxs       = 248
	offBitsetPtr       = 256
	offBitsetBits      = 264
	offF64Cols         = 272
	offHashKeysPtr     = 336
	offHashSumsPtr     = 344
	offHashCountsPtr   = 352
	offHashCap         = 360
	offHashOverflow    = 368
	offOutI64Ptr       = 376
	offOutF64Ptr       = 384
	offOutNullsPtr     = 392
	offOutBitmaskPtr   = 400
	offBitsetSlotsPtr  = 408
	offBitsetSlotsBits = 472
	batchArgsSize      = 536
)

// Fingerprint returns a canonical 64-bit xxHash64 digest of the IR program.
func (p *Program) Fingerprint() uint64 {
	if p == nil {
		return 0
	}
	var buf [32]byte
	var d xxhash.Digest
	d.Reset()
	binary.LittleEndian.PutUint32(buf[0:4], uint32(p.NumCols))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(p.FilterNode))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(p.ValueNode))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(p.GroupCol))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(p.MaxGroups))
	buf[20] = byte(p.Sink)
	binary.LittleEndian.PutUint32(buf[24:28], uint32(len(p.Nodes)))
	_, _ = d.Write(buf[:28])
	for i := range p.Nodes {
		n := &p.Nodes[i]
		buf[0] = byte(n.Op)
		buf[1] = n.Col
		binary.LittleEndian.PutUint32(buf[4:8], uint32(n.A))
		binary.LittleEndian.PutUint32(buf[8:12], uint32(n.B))
		binary.LittleEndian.PutUint32(buf[12:16], uint32(n.C))
		binary.LittleEndian.PutUint64(buf[16:24], uint64(n.Imm))
		binary.LittleEndian.PutUint64(buf[24:32], n.Mask)
		_, _ = d.Write(buf[:32])
	}
	return d.Sum64()
}

// CheckBounds validates caller-owned slices against the program before execution.
func (p *Program) CheckBounds(in *EvalInput) error {
	if p == nil || in == nil {
		return ErrBounds
	}
	if in.RowCount < 0 {
		return ErrBounds
	}
	if in.RowCount == 0 {
		return nil
	}
	needWords := (in.RowCount + 63) >> 6
	var f64Mask uint8
	var slotMask uint8
	usesBitset := false
	for i := range p.Nodes {
		switch p.Nodes[i].Op {
		case OpF64ColRef:
			f64Mask |= 1 << p.Nodes[i].Col
		case OpBitsetLookup:
			usesBitset = true
		case OpBitsetSlot:
			s := p.Nodes[i].Imm
			if s < 0 || s >= MaxBitsets {
				return ErrInvalidIR
			}
			slotMask |= 1 << uint8(s)
		}
	}
	for c := range p.NumCols {
		if (f64Mask & (1 << uint8(c))) != 0 {
			if len(in.F64Cols[c]) < in.RowCount {
				return ErrBounds
			}
		} else if len(in.Cols[c]) < in.RowCount {
			return ErrBounds
		}
		if len(in.ColNulls[c]) > 0 && len(in.ColNulls[c]) < needWords {
			return ErrBounds
		}
	}
	if usesBitset && in.BitsetBits > uint64(len(in.Bitset))*64 {
		return ErrBounds
	}
	if slotMask != 0 {
		for s := range MaxBitsets {
			if (slotMask&(1<<uint8(s))) != 0 && in.BitsetSlotsBits[s] > uint64(len(in.Bitsets[s]))*64 {
				return ErrBounds
			}
		}
	}
	switch p.Sink {
	case SinkFilterIndices:
		if len(in.OutIndices) < in.RowCount {
			return ErrBounds
		}
	case SinkGroupCodeSum, SinkGroupCodeSumF64:
		if p.GroupCol < 0 || p.GroupCol >= p.NumCols ||
			len(in.Cols[p.GroupCol]) < in.RowCount ||
			len(in.GroupSums) < p.MaxGroups || len(in.GroupCounts) < p.MaxGroups {
			return ErrBounds
		}
	case SinkGroupMinMaxSumCount:
		if p.GroupCol < 0 || p.GroupCol >= p.NumCols ||
			len(in.Cols[p.GroupCol]) < in.RowCount ||
			len(in.GroupSums) < p.MaxGroups || len(in.GroupCounts) < p.MaxGroups ||
			len(in.GroupMins) < p.MaxGroups || len(in.GroupMaxs) < p.MaxGroups {
			return ErrBounds
		}
	case SinkHashGroupSum:
		hc := len(in.HashKeys)
		if hc == 0 || (hc&(hc-1)) != 0 ||
			len(in.HashSums) < hc || len(in.HashCounts) < hc ||
			p.GroupCol < 0 || p.GroupCol >= p.NumCols ||
			len(in.Cols[p.GroupCol]) < in.RowCount {
			return ErrBounds
		}
	case SinkProjectI64:
		if len(in.OutI64) < in.RowCount || (len(in.OutNulls) > 0 && len(in.OutNulls) < needWords) {
			return ErrBounds
		}
	case SinkProjectF64:
		if len(in.OutF64) < in.RowCount || (len(in.OutNulls) > 0 && len(in.OutNulls) < needWords) {
			return ErrBounds
		}
	case SinkFilterBitmask:
		if len(in.OutBitmask) < needWords {
			return ErrBounds
		}
	case SinkTopKF64:
		if in.TopK < 0 || (in.TopK > 0 && (len(in.OutTopKIdx) < in.TopK || len(in.OutTopKScore) < in.TopK)) {
			return ErrBounds
		}
	}
	return nil
}

// ColRef returns a column-load node.
func ColRef(col uint8) Node { return Node{Op: OpColRef, Col: col, A: -1, B: -1, C: -1} }

// ConstI64 returns an int64 literal node.
func ConstI64(v int64) Node { return Node{Op: OpConstI64, Imm: v, A: -1, B: -1, C: -1} }

// Unary returns a 1-operand DAG node.
func Unary(op Op, a int32) Node { return Node{Op: op, A: a, B: -1, C: -1} }

// Binary returns a 2-operand DAG node.
func Binary(op Op, a, b int32) Node { return Node{Op: op, A: a, B: b, C: -1} }

// Ternary returns a 3-operand DAG node (OpBetween, OpSelect).
func Ternary(op Op, a, b, c int32) Node { return Node{Op: op, A: a, B: b, C: c} }

// InBitset64 returns a branchless 64-bit membership test node matching
// uint64(a - base) < 64 && ((mask >> uint64(a - base)) & 1) != 0.
func InBitset64(a int32, base int64, mask uint64) Node {
	return Node{Op: OpInBitset64, A: a, B: -1, C: -1, Imm: base, Mask: mask}
}

// BitsetLookup returns a bounds-checked semi-join bitmap probe node on EvalInput.Bitset.
func BitsetLookup(a int32) Node {
	return Node{Op: OpBitsetLookup, A: a, B: -1, C: -1}
}

// BitsetSlot returns a bounds-checked multi-bitmap probe node on EvalInput.Bitsets[slot].
func BitsetSlot(slot uint8, a int32) Node {
	return Node{Op: OpBitsetSlot, Imm: int64(slot), A: a, B: -1, C: -1}
}

// F64ColRef returns a float64 column-load node.
func F64ColRef(col uint8) Node {
	return Node{Op: OpF64ColRef, Col: col, A: -1, B: -1, C: -1}
}

// F64Const returns a float64 literal node storing IEEE-754 bits in Imm.
func F64Const(v float64) Node {
	return Node{Op: OpF64Const, Imm: int64(math.Float64bits(v)), A: -1, B: -1, C: -1}
}

// HashMix64 computes the canonical bijective SplitMix64 hash mix matching OpHashMix64.
func HashMix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// EncodePrefixBE packs up to the first 8 bytes of s into a big-endian uint64
// (stored as int64) for exact unsigned lexicographical prefix comparison.
func EncodePrefixBE(s string) int64 {
	var b [8]byte
	copy(b[:], s)
	return int64(binary.BigEndian.Uint64(b[:]))
}

// F64ToI64Trunc converts x to int64 by truncating toward zero with Go/PG-safe
// saturation: NaN -> 0, x >= 2^63 -> MaxInt64, x <= -2^63 -> MinInt64.
// Matches ARM64 FCVTZS and guarded AMD64 VCVTTSD2SI / RV64D FCVT.L.D bit-for-bit.
func F64ToI64Trunc(x float64) int64 {
	if math.IsNaN(x) {
		return 0
	}
	if x >= 9223372036854775808.0 {
		return math.MaxInt64
	}
	if x <= -9223372036854775808.0 {
		return math.MinInt64
	}
	return int64(x)
}
