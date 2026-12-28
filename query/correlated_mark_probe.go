package query

func (b *markBinding) matches(cols [][]scalar, row int, scratch *evalScratch) bool {
	if scratch.err != nil {
		return false
	}
	hash, addressable := b.hashOuter(cols, row, scratch)
	group := markEmpty
	if addressable {
		group = b.findOuterGroup(hash, cols, row, scratch)
	}
	switch b.plan.kind {
	case correlatedMarkExists:
		return group != markEmpty
	case correlatedMarkNotExists:
		return group == markEmpty
	case correlatedMarkIn:
		if group == markEmpty {
			return false
		}
		probe := cols[b.plan.probe][row]
		if probe.kind == kindNull {
			return false
		}
		if err := b.validateValueDomains(b.groups[group].valueKinds, probe, Eq); err != nil {
			scratch.parkError(err)
			return false
		}
		hash, ok := b.valueHashProbe(group, probe, scratch)
		return ok && b.hasValueProbe(group, hash, probe, scratch)
	case correlatedMarkNotIn:
		if group == markEmpty {
			// Equality correlation makes the child empty for every NULL/missing
			// outer key. SQL NULL NOT IN (empty) is TRUE.
			return true
		}
		probe := cols[b.plan.probe][row]
		if probe.kind == kindNull {
			return false
		}
		if err := b.validateValueDomains(b.groups[group].valueKinds, probe, Eq); err != nil {
			scratch.parkError(err)
			return false
		}
		if b.groups[group].hasNull {
			return false
		}
		hash, ok := b.valueHashProbe(group, probe, scratch)
		return ok && !b.hasValueProbe(group, hash, probe, scratch)
	default: // correlatedMarkScalar
		if group == markEmpty {
			return false
		}
		g := &b.groups[group]
		probe := cols[b.plan.probe][row]
		// PostgreSQL resolves the comparison operator before executing the
		// scalar-subquery cardinality check. In this runtime-typed surface that
		// means every live projected domain must be compatible with a live probe
		// before 21000 can win. NULL remains neutral, while compatible multi-row
		// groups still report cardinality before NULL can short-circuit.
		if probe.kind != kindNull {
			if err := b.validateValueDomains(
				g.valueKinds, probe, b.plan.authoredOp,
			); err != nil {
				scratch.parkError(err)
				return false
			}
		}
		// Cardinality is a property of authored rows, not distinct projected
		// values. It is checked before either operand can short-circuit on NULL,
		// but only after this outer row actually addressed the group.
		if g.rows > 1 {
			scratch.parkError(correlatedMarkCardinalityError)
			return false
		}
		if probe.kind == kindNull || g.first.kind() == kindNull {
			return false
		}
		first := b.scalarOf(g.first)
		if _, err := compareSQLPathScalars(
			b.plan.valuePos, probe, b.plan.authoredOp, first,
		); err != nil {
			scratch.parkError(err)
			return false
		}
		return evalCmp(probe, b.plan.op, first)
	}
}

func (b *markBinding) validateValueDomains(kinds uint8, probe scalar, op Op) error {
	for kind := kindBool; kind <= kindContainer; kind++ {
		if kinds&(uint8(1)<<uint8(kind)) == 0 {
			continue
		}
		if _, err := compareSQLPathScalars(
			b.plan.valuePos, probe, op, scalar{kind: kind},
		); err != nil {
			return err
		}
	}
	return nil
}
