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
	var vp VerifiedProgram
	if err := p.verify(&vp, true); err != nil {
		return nil, err
	}
	vp.Program = p.clone()
	vp.FP = vp.Program.Fingerprint()
	return &vp, nil
}

func (p *Program) clone() Program {
	// Copy only the scalar fields. Assigning *p first would make the
	// optimizer's temporary node array escape even after replacing Nodes.
	out := Program{
		Nodes:      make([]Node, len(p.Nodes)),
		NumCols:    p.NumCols,
		FilterNode: p.FilterNode,
		ValueNode:  p.ValueNode,
		GroupCol:   p.GroupCol,
		MaxGroups:  p.MaxGroups,
		Sink:       p.Sink,
	}
	copy(out.Nodes, p.Nodes)
	return out
}

// verify is the shared validation pass for owned programs and wire frames.
// With a nil destination it validates only. Wire calls skip retained types
// and formatting diagnostics so even malformed frames need no allocation.
func (p *Program) verify(vp *VerifiedProgram, detailed bool) error {
	if p == nil {
		if !detailed {
			return ErrInvalidIR
		}
		return fmt.Errorf("%w: nil program", ErrInvalidIR)
	}
	if p.NumCols < 0 || p.NumCols > MaxCols {
		if !detailed {
			return ErrInvalidIR
		}
		return fmt.Errorf("%w: NumCols %d out of [0,%d]", ErrInvalidIR, p.NumCols, MaxCols)
	}
	if len(p.Nodes) == 0 || len(p.Nodes) > MaxOps {
		if !detailed {
			return ErrInvalidIR
		}
		return fmt.Errorf("%w: node count %d out of [1,%d]", ErrInvalidIR, len(p.Nodes), MaxOps)
	}
	sm, ok := LookupSinkMeta(p.Sink)
	if !ok {
		if !detailed {
			return ErrInvalidIR
		}
		return fmt.Errorf("%w: invalid sink %d", ErrInvalidIR, p.Sink)
	}

	var types [MaxOps]ValueType
	var usedCols uint8
	var f64Cols uint8
	usesF64 := sm.NeedsF64
	usesBitset := false
	var bitsetSlotMask uint8
	validRef := func(idx, limit int, want ValueType) bool {
		return idx >= 0 && idx < limit && (want == TypeInvalid || types[idx] == want)
	}
	badRef := func(idx, limit int, want ValueType) error {
		if !detailed {
			return ErrInvalidIR
		}
		if idx < 0 || idx >= limit {
			return fmt.Errorf("%w: operand %d violates DAG order at node %d", ErrInvalidIR, idx, limit)
		}
		return fmt.Errorf("%w: node %d operand %d has type %d, want %d", ErrInvalidIR, limit, idx, types[idx], want)
	}

	for i := range p.Nodes {
		n := &p.Nodes[i]
		m, ok := LookupOpMeta(n.Op)
		if !ok {
			if !detailed {
				return ErrInvalidIR
			}
			return fmt.Errorf("%w: node %d invalid op %d", ErrInvalidIR, i, n.Op)
		}
		if m.FPEligible {
			usesF64 = true
		}

		// Generic metadata-driven arity & operand type validation.
		args := [3]int32{n.A, n.B, n.C}
		for a := range int(m.Arity) {
			if !validRef(int(args[a]), i, m.ArgTypes[a]) {
				return badRef(int(args[a]), i, m.ArgTypes[a])
			}
		}

		// Special per-op constraints that cannot be expressed as a fixed triple.
		switch n.Op {
		case OpColRef, OpF64ColRef:
			if int(n.Col) >= p.NumCols {
				if !detailed {
					return ErrInvalidIR
				}
				return fmt.Errorf("%w: node %d Col %d >= NumCols %d", ErrInvalidIR, i, n.Col, p.NumCols)
			}
			mask := uint8(1) << n.Col
			isF64 := n.Op == OpF64ColRef
			if usedCols&mask != 0 && (f64Cols&mask != 0) != isF64 {
				if !detailed {
					return ErrInvalidIR
				}
				return fmt.Errorf("%w: node %d column %d used as both int64 and float64", ErrInvalidIR, i, n.Col)
			}
			usedCols |= mask
			if isF64 {
				f64Cols |= mask
			}
		case OpSelect:
			if !validRef(int(n.C), i, types[n.B]) {
				return badRef(int(n.C), i, types[n.B])
			}
			types[i] = types[n.B]
			continue
		case OpCoalesce:
			if !validRef(int(n.B), i, types[n.A]) {
				return badRef(int(n.B), i, types[n.A])
			}
			types[i] = types[n.A]
			continue
		case OpDivConst, OpModConst:
			if n.Imm == 0 {
				if !detailed {
					return ErrInvalidIR
				}
				return fmt.Errorf("%w: node %d division/modulo by zero", ErrInvalidIR, i)
			}
		case OpBitsetLookup:
			usesBitset = true
		case OpBitsetSlot:
			if n.Imm < 0 || n.Imm >= MaxBitsets {
				if !detailed {
					return ErrInvalidIR
				}
				return fmt.Errorf("%w: node %d bitset slot %d out of [0,%d)", ErrInvalidIR, i, n.Imm, MaxBitsets)
			}
			bitsetSlotMask |= 1 << uint8(n.Imm)
		}

		types[i] = m.RetType
	}

	if p.FilterNode != -1 && !validRef(p.FilterNode, len(p.Nodes), TypeBool) {
		if !detailed {
			return ErrInvalidIR
		}
		return fmt.Errorf("%w: filter root invalid: %v", ErrInvalidIR, badRef(p.FilterNode, len(p.Nodes), TypeBool))
	}
	if !sm.NeedsValue && p.ValueNode != -1 {
		if !detailed {
			return ErrInvalidIR
		}
		return fmt.Errorf("%w: sink %s must have ValueNode == -1", ErrInvalidIR, sm.Name)
	}
	if sm.NeedsValue && !validRef(p.ValueNode, len(p.Nodes), sm.ValueType) {
		if !detailed {
			return ErrInvalidIR
		}
		return fmt.Errorf("%w: sink %s value root invalid: %v", ErrInvalidIR, sm.Name, badRef(p.ValueNode, len(p.Nodes), sm.ValueType))
	}

	if sm.NeedsGroup {
		if p.GroupCol < 0 || p.GroupCol >= p.NumCols {
			if !detailed {
				return ErrInvalidIR
			}
			return fmt.Errorf("%w: GroupCol %d out of [0,%d)", ErrInvalidIR, p.GroupCol, p.NumCols)
		}
		if p.Sink != SinkHashGroupSum && (p.MaxGroups <= 0 || p.MaxGroups > MaxGroups) {
			if !detailed {
				return ErrInvalidIR
			}
			return fmt.Errorf("%w: MaxGroups %d out of [1,%d]", ErrInvalidIR, p.MaxGroups, MaxGroups)
		}
		if (f64Cols & (1 << uint8(p.GroupCol))) != 0 {
			if !detailed {
				return ErrInvalidIR
			}
			return fmt.Errorf("%w: GroupCol %d cannot be a float64 column", ErrInvalidIR, p.GroupCol)
		}
		usedCols |= 1 << uint8(p.GroupCol)
	}

	if vp == nil {
		return nil
	}
	if detailed {
		vp.Types = make([]ValueType, len(p.Nodes))
		copy(vp.Types, types[:len(p.Nodes)])
	}
	vp.UsedCol = usedCols
	vp.F64ColMask = f64Cols
	vp.UsesF64 = usesF64
	vp.UsesBitset = usesBitset
	vp.BitsetSlotMask = bitsetSlotMask
	return nil
}
