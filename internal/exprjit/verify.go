package exprjit

import "fmt"

// VerifiedProgram holds a statically verified IR program and inferred node types.
type VerifiedProgram struct {
	Program        Program
	Types          []ValueType
	UsedCol        uint8 // bitmask of referenced columns
	F64ColMask     uint8 // bitmask of float64 columns referenced by OpF64ColRef
	UsesF64        bool
	UsesBitset     bool
	BitsetSlotMask uint8 // bit s = 1 iff OpBitsetSlot references slot s
	FP             uint64
}

// VerifyIR performs static eBPF-style validation on p driven directly by the
// declarative opMeta and sinkMeta tables: strict topological DAG ordering
// (src < dst), bounds on ops/cols/groups, static type checking across all
// operands and sink roots, and zero drift from metadata definitions.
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
	sm, ok := LookupSinkMeta(p.Sink)
	if !ok {
		return nil, fmt.Errorf("%w: invalid sink %d", ErrInvalidIR, p.Sink)
	}

	types := make([]ValueType, len(p.Nodes))
	var usedCols uint8
	var f64Cols uint8
	usesF64 := sm.NeedsF64
	usesBitset := false
	var bitsetSlotMask uint8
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
		m, ok := LookupOpMeta(n.Op)
		if !ok {
			return nil, fmt.Errorf("%w: node %d invalid op %d", ErrInvalidIR, i, n.Op)
		}
		if m.FPEligible {
			usesF64 = true
		}

		// Generic metadata-driven arity & operand type validation.
		args := [3]int32{n.A, n.B, n.C}
		for a := range int(m.Arity) {
			if err := checkRef(args[a], i, m.ArgTypes[a]); err != nil {
				return nil, err
			}
		}

		// Special per-op constraints that cannot be expressed as a fixed triple.
		switch n.Op {
		case OpColRef:
			if int(n.Col) >= p.NumCols {
				return nil, fmt.Errorf("%w: node %d Col %d >= NumCols %d", ErrInvalidIR, i, n.Col, p.NumCols)
			}
			if (f64Cols & (1 << n.Col)) != 0 {
				return nil, fmt.Errorf("%w: node %d column %d used as both int64 and float64", ErrInvalidIR, i, n.Col)
			}
			usedCols |= 1 << n.Col
		case OpF64ColRef:
			if int(n.Col) >= p.NumCols {
				return nil, fmt.Errorf("%w: node %d F64 Col %d >= NumCols %d", ErrInvalidIR, i, n.Col, p.NumCols)
			}
			if (usedCols&(1<<n.Col)) != 0 && (f64Cols&(1<<n.Col)) == 0 {
				return nil, fmt.Errorf("%w: node %d column %d used as both int64 and float64", ErrInvalidIR, i, n.Col)
			}
			usedCols |= 1 << n.Col
			f64Cols |= 1 << n.Col
		case OpSelect:
			if err := checkRef(n.C, i, types[n.B]); err != nil {
				return nil, err
			}
			types[i] = types[n.B]
			continue
		case OpCoalesce:
			if err := checkRef(n.B, i, types[n.A]); err != nil {
				return nil, err
			}
			types[i] = types[n.A]
			continue
		case OpDivConst, OpModConst:
			if n.Imm == 0 {
				return nil, fmt.Errorf("%w: node %d division/modulo by zero", ErrInvalidIR, i)
			}
		case OpBitsetLookup:
			usesBitset = true
		case OpBitsetSlot:
			if n.Imm < 0 || n.Imm >= MaxBitsets {
				return nil, fmt.Errorf("%w: node %d bitset slot %d out of [0,%d)", ErrInvalidIR, i, n.Imm, MaxBitsets)
			}
			bitsetSlotMask |= 1 << uint8(n.Imm)
		}

		types[i] = m.RetType
	}

	if p.FilterNode != -1 {
		if err := checkRef(int32(p.FilterNode), len(p.Nodes), TypeBool); err != nil {
			return nil, fmt.Errorf("%w: filter root invalid: %v", ErrInvalidIR, err)
		}
	}

	if !sm.NeedsValue {
		if p.ValueNode != -1 {
			return nil, fmt.Errorf("%w: sink %s must have ValueNode == -1", ErrInvalidIR, sm.Name)
		}
	} else {
		if err := checkRef(int32(p.ValueNode), len(p.Nodes), sm.ValueType); err != nil {
			return nil, fmt.Errorf("%w: sink %s value root invalid: %v", ErrInvalidIR, sm.Name, err)
		}
	}

	if sm.NeedsGroup {
		if p.GroupCol < 0 || p.GroupCol >= p.NumCols {
			return nil, fmt.Errorf("%w: GroupCol %d out of [0,%d)", ErrInvalidIR, p.GroupCol, p.NumCols)
		}
		if p.Sink != SinkHashGroupSum && (p.MaxGroups <= 0 || p.MaxGroups > MaxGroups) {
			return nil, fmt.Errorf("%w: MaxGroups %d out of [1,%d]", ErrInvalidIR, p.MaxGroups, MaxGroups)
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
		Program:        cloned,
		Types:          types,
		UsedCol:        usedCols,
		F64ColMask:     f64Cols,
		UsesF64:        usesF64,
		UsesBitset:     usesBitset,
		BitsetSlotMask: bitsetSlotMask,
		FP:             cloned.Fingerprint(),
	}, nil
}
