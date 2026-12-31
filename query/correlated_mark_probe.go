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
	case correlatedMarkIn, correlatedMarkNotIn:
		anti := b.plan.kind == correlatedMarkNotIn
		if group == markEmpty {
			// Equality correlation leaves the child empty for NULL/missing outer
			// keys; SQL NULL NOT IN (empty) is TRUE.
			return anti
		}
		probe := cols[b.plan.probe][row]
		if probe.kind == kindNull {
			return false
		}
		if err := validateMarkDomainMask(b.plan.valueSem, b.groups[group].valueKinds, b.plan.valuePos, probe, Eq, true); err != nil {
			scratch.parkError(err)
			return false
		}
		if anti && b.groups[group].hasNull {
			return false
		}
		vh, ok := b.valueHashProbe(group, probe, scratch)
		if !ok {
			return false
		}
		found := b.hasValueProbe(group, vh, probe, scratch)
		return found != anti
	default: // correlatedMarkScalar
		if group == markEmpty {
			return false
		}
		g := &b.groups[group]
		probe := cols[b.plan.probe][row]
		// Resolve the comparison operator before checking cardinality so live
		// domain errors beat 21000 while NULL remains neutral.
		if probe.kind != kindNull {
			if err := validateMarkDomainMask(b.plan.valueSem, g.valueKinds, b.plan.valuePos, probe, b.plan.authoredOp, true); err != nil {
				scratch.parkError(err)
				return false
			}
		}
		if g.rows > 1 {
			scratch.parkError(correlatedMarkCardinalityError)
			return false
		}
		if probe.kind == kindNull || g.first.kind() == kindNull {
			return false
		}
		first := b.scalarOf(g.first)
		if _, err := compareSQLPathScalarsSemantic(b.plan.valueSem, b.plan.valuePos, probe, b.plan.authoredOp, first); err != nil {
			scratch.parkError(err)
			return false
		}
		return evalCmpSemantic(b.plan.valueSem, probe, b.plan.op, first)
	}
}
