package exprjit

import "fmt"

// VerifiedProgram holds a statically verified IR program and inferred node types.
type VerifiedProgram struct {
	Program    Program
	Types      []ValueType
	UsedCol    uint8 // bitmask of referenced columns
	F64ColMask uint8 // bitmask of float64 columns referenced by OpF64ColRef
	UsesF64    bool
	UsesBitset bool
	FP         uint64
}

// VerifyIR performs static eBPF-style validation on p: strict topological DAG
// ordering (src < dst), bounds on ops/cols/groups, static type checking across
// all operands and sink roots, and reachability bounds.
func VerifyIR(p *Program) (*VerifiedProgram, error) {
	if p == nil {
		return nil, fmt.Errorf("%w: nil program", ErrInvalidIR)
	}
	if p.NumCols < 0 || p.NumCols > MaxCols {
		return nil, fmt.Errorf("%w: NumCols %d out of [0,%d]", ErrInvalidIR, p.NumCols, MaxCols)
	}
	if len(p.Nodes) == 0 || len(p.Nodes) > MaxOps {
		return nil, fmt.Errorf("%w: node count %d out of [1,%d]", ErrInvalidIR, len(p.Nodes), MaxOps)
	}
	if p.Sink <= SinkInvalid || p.Sink >= sinkMax {
		return nil, fmt.Errorf("%w: invalid sink %d", ErrInvalidIR, p.Sink)
	}

	types := make([]ValueType, len(p.Nodes))
	var usedCols uint8
	var f64Cols uint8
	usesF64 := false
	usesBitset := false
	checkRef := func(idx int32, limit int, want ValueType) error {
		if idx < 0 || int(idx) >= limit {
			return fmt.Errorf("%w: operand %d violates DAG order at node %d", ErrInvalidIR, idx, limit)
		}
		if want != TypeInvalid && types[idx] != want {
			return fmt.Errorf("%w: node %d operand %d has type %d, want %d", ErrInvalidIR, limit, idx, types[idx], want)
		}
		return nil
	}

	for i, n := range p.Nodes {
		switch n.Op {
		case OpColRef:
			if int(n.Col) >= p.NumCols {
				return nil, fmt.Errorf("%w: node %d Col %d >= NumCols %d", ErrInvalidIR, i, n.Col, p.NumCols)
			}
			usedCols |= 1 << n.Col
			types[i] = TypeInt64
		case OpConstI64:
			types[i] = TypeInt64
		case OpNeg, OpAbs:
			if err := checkRef(n.A, i, TypeInt64); err != nil {
				return nil, err
			}
			types[i] = TypeInt64
		case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
			if err := checkRef(n.A, i, TypeInt64); err != nil {
				return nil, err
			}
			if err := checkRef(n.B, i, TypeInt64); err != nil {
				return nil, err
			}
			types[i] = TypeInt64
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
			if err := checkRef(n.A, i, TypeInt64); err != nil {
				return nil, err
			}
			if err := checkRef(n.B, i, TypeInt64); err != nil {
				return nil, err
			}
			types[i] = TypeBool
		case OpBetween:
			if err := checkRef(n.A, i, TypeInt64); err != nil {
				return nil, err
			}
			if err := checkRef(n.B, i, TypeInt64); err != nil {
				return nil, err
			}
			if err := checkRef(n.C, i, TypeInt64); err != nil {
				return nil, err
			}
			types[i] = TypeBool
		case OpNot:
			if err := checkRef(n.A, i, TypeBool); err != nil {
				return nil, err
			}
			types[i] = TypeBool
		case OpAnd, OpOr:
			if err := checkRef(n.A, i, TypeBool); err != nil {
				return nil, err
			}
			if err := checkRef(n.B, i, TypeBool); err != nil {
				return nil, err
			}
			types[i] = TypeBool
		case OpSelect:
			if err := checkRef(n.A, i, TypeBool); err != nil {
				return nil, err
			}
			if err := checkRef(n.B, i, TypeInvalid); err != nil {
				return nil, err
			}
			if err := checkRef(n.C, i, types[n.B]); err != nil {
				return nil, err
			}
			types[i] = types[n.B]
		case OpCoalesce:
			if err := checkRef(n.A, i, TypeInvalid); err != nil {
				return nil, err
			}
			if err := checkRef(n.B, i, types[n.A]); err != nil {
				return nil, err
			}
			types[i] = types[n.A]
		case OpIsNull, OpIsNotNull:
			if err := checkRef(n.A, i, TypeInvalid); err != nil {
				return nil, err
			}
			types[i] = TypeBool
		case OpMin2, OpMax2:
			if err := checkRef(n.A, i, TypeInt64); err != nil {
				return nil, err
			}
			if err := checkRef(n.B, i, TypeInt64); err != nil {
				return nil, err
			}
			types[i] = TypeInt64
		case OpDivConst, OpModConst:
			if n.Imm == 0 {
				return nil, fmt.Errorf("%w: node %d division/modulo by zero", ErrInvalidIR, i)
			}
			if err := checkRef(n.A, i, TypeInt64); err != nil {
				return nil, err
			}
			types[i] = TypeInt64
		case OpInBitset64:
			if err := checkRef(n.A, i, TypeInt64); err != nil {
				return nil, err
			}
			types[i] = TypeBool
		case OpBitsetLookup:
			if err := checkRef(n.A, i, TypeInt64); err != nil {
				return nil, err
			}
			usesBitset = true
			types[i] = TypeBool
		case OpF64ColRef:
			if int(n.Col) >= p.NumCols {
				return nil, fmt.Errorf("%w: node %d F64 Col %d >= NumCols %d", ErrInvalidIR, i, n.Col, p.NumCols)
			}
			if (usedCols&(1<<n.Col)) != 0 && (f64Cols&(1<<n.Col)) == 0 {
				return nil, fmt.Errorf("%w: node %d column %d used as both int64 and float64", ErrInvalidIR, i, n.Col)
			}
			usedCols |= 1 << n.Col
			f64Cols |= 1 << n.Col
			usesF64 = true
			types[i] = TypeFloat64
		case OpF64Const:
			usesF64 = true
			types[i] = TypeFloat64
		case OpF64Neg, OpF64Abs:
			if err := checkRef(n.A, i, TypeFloat64); err != nil {
				return nil, err
			}
			usesF64 = true
			types[i] = TypeFloat64
		case OpF64Add, OpF64Sub, OpF64Mul, OpF64Div:
			if err := checkRef(n.A, i, TypeFloat64); err != nil {
				return nil, err
			}
			if err := checkRef(n.B, i, TypeFloat64); err != nil {
				return nil, err
			}
			usesF64 = true
			types[i] = TypeFloat64
		case OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge:
			if err := checkRef(n.A, i, TypeFloat64); err != nil {
				return nil, err
			}
			if err := checkRef(n.B, i, TypeFloat64); err != nil {
				return nil, err
			}
			usesF64 = true
			types[i] = TypeBool
		case OpI64ToF64:
			if err := checkRef(n.A, i, TypeInt64); err != nil {
				return nil, err
			}
			usesF64 = true
			types[i] = TypeFloat64
		case OpPrefixEq, OpPrefixLt:
			if err := checkRef(n.A, i, TypeInt64); err != nil {
				return nil, err
			}
			if err := checkRef(n.B, i, TypeInt64); err != nil {
				return nil, err
			}
			types[i] = TypeBool
		case OpHashMix64:
			if err := checkRef(n.A, i, TypeInt64); err != nil {
				return nil, err
			}
			types[i] = TypeInt64
		default:
			return nil, fmt.Errorf("%w: node %d invalid op %d", ErrInvalidIR, i, n.Op)
		}
	}

	if p.FilterNode != -1 {
		if err := checkRef(int32(p.FilterNode), len(p.Nodes), TypeBool); err != nil {
			return nil, fmt.Errorf("%w: filter root invalid: %v", ErrInvalidIR, err)
		}
	}
	switch p.Sink {
	case SinkCount, SinkFilterIndices:
		if p.ValueNode != -1 {
			return nil, fmt.Errorf("%w: sink %d must have ValueNode == -1", ErrInvalidIR, p.Sink)
		}
	case SinkSumI64, SinkMinMaxSumCount:
		if err := checkRef(int32(p.ValueNode), len(p.Nodes), TypeInt64); err != nil {
			return nil, fmt.Errorf("%w: value root invalid: %v", ErrInvalidIR, err)
		}
	case SinkGroupCodeSum, SinkGroupMinMaxSumCount:
		if err := checkRef(int32(p.ValueNode), len(p.Nodes), TypeInt64); err != nil {
			return nil, fmt.Errorf("%w: group-agg value root invalid: %v", ErrInvalidIR, err)
		}
		if p.GroupCol < 0 || p.GroupCol >= p.NumCols {
			return nil, fmt.Errorf("%w: GroupCol %d out of [0,%d)", ErrInvalidIR, p.GroupCol, p.NumCols)
		}
		if p.MaxGroups <= 0 || p.MaxGroups > MaxGroups {
			return nil, fmt.Errorf("%w: MaxGroups %d out of [1,%d]", ErrInvalidIR, p.MaxGroups, MaxGroups)
		}
		if (f64Cols & (1 << uint8(p.GroupCol))) != 0 {
			return nil, fmt.Errorf("%w: GroupCol %d cannot be a float64 column", ErrInvalidIR, p.GroupCol)
		}
		usedCols |= 1 << uint8(p.GroupCol)
	case SinkSumF64, SinkMinMaxSumCountF64:
		usesF64 = true
		if err := checkRef(int32(p.ValueNode), len(p.Nodes), TypeFloat64); err != nil {
			return nil, fmt.Errorf("%w: f64 value root invalid: %v", ErrInvalidIR, err)
		}
	case SinkGroupCodeSumF64:
		usesF64 = true
		if err := checkRef(int32(p.ValueNode), len(p.Nodes), TypeFloat64); err != nil {
			return nil, fmt.Errorf("%w: f64 group-agg value root invalid: %v", ErrInvalidIR, err)
		}
		if p.GroupCol < 0 || p.GroupCol >= p.NumCols {
			return nil, fmt.Errorf("%w: GroupCol %d out of [0,%d)", ErrInvalidIR, p.GroupCol, p.NumCols)
		}
		if p.MaxGroups <= 0 || p.MaxGroups > MaxGroups {
			return nil, fmt.Errorf("%w: MaxGroups %d out of [1,%d]", ErrInvalidIR, p.MaxGroups, MaxGroups)
		}
		if (f64Cols & (1 << uint8(p.GroupCol))) != 0 {
			return nil, fmt.Errorf("%w: GroupCol %d cannot be a float64 column", ErrInvalidIR, p.GroupCol)
		}
		usedCols |= 1 << uint8(p.GroupCol)
	case SinkHashGroupSum:
		if err := checkRef(int32(p.ValueNode), len(p.Nodes), TypeInt64); err != nil {
			return nil, fmt.Errorf("%w: hash-group value root invalid: %v", ErrInvalidIR, err)
		}
		if p.GroupCol < 0 || p.GroupCol >= p.NumCols {
			return nil, fmt.Errorf("%w: GroupCol %d out of [0,%d)", ErrInvalidIR, p.GroupCol, p.NumCols)
		}
		if (f64Cols & (1 << uint8(p.GroupCol))) != 0 {
			return nil, fmt.Errorf("%w: GroupCol %d cannot be a float64 column", ErrInvalidIR, p.GroupCol)
		}
		usedCols |= 1 << uint8(p.GroupCol)
	}

	cloned := *p
	cloned.Nodes = make([]Node, len(p.Nodes))
	copy(cloned.Nodes, p.Nodes)
	return &VerifiedProgram{
		Program:    cloned,
		Types:      types,
		UsedCol:    usedCols,
		F64ColMask: f64Cols,
		UsesF64:    usesF64,
		UsesBitset: usesBitset,
		FP:         cloned.Fingerprint(),
	}, nil
}
