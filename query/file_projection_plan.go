package query

// fileProjectionEligible admits only predicates whose leaves consume
// classified scalar cells. Raw containment and join/mark leaves require the
// complete document or an execution binding, so admitting them here would
// silently change either their error or NULL semantics.
func (p *compiledPredicate) fileProjectionEligible() bool {
	if p == nil {
		return true
	}
	switch p.kind {
	case predCmp, predCmpBound, predCmpPath,
		predCorrelationKnown, predIn, predLike, predRegex, predExists,
		predIsNull, predIsString:
		return true
	case predAnd, predOr, predNot:
		for _, kid := range p.kids {
			if !kid.fileProjectionEligible() {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// fileProjectionBase proves the deliberately narrow query shape for the
// storage-native primary projector. A bound predicate path certifies that the
// range already contains the complete WHERE result; an unbound range uses the
// existing compiled predicate over the decoded filter prefix.
func (p *plan) fileProjectionBase(
	span *FileRangeSource,
	ordered bool,
) (covered bool, ok bool) {
	if p == nil || span == nil || !ordered || span.orderedPath == "" ||
		p.grouped || p.hasAggregate || len(p.joins) != 0 ||
		len(p.marks) != 0 || p.requiresSQLDomainScan() {
		return false, false
	}
	if p.hasLimit {
		if p.limit <= 0 || len(p.order) != 1 || p.order[0].dir != Asc ||
			p.order[0].value < 0 || p.order[0].value >= len(p.valuePaths) ||
			p.valuePaths[p.order[0].value].indexPath() != span.orderedPath {
			return false, false
		}
	} else if len(p.order) != 0 || span.predicatePath == "" || len(span.lower) == 0 || len(span.upper) == 0 {
		return false, false
	}
	covered = span.predicatePath != ""
	if covered && span.predicatePath != span.orderedPath {
		return false, false
	}
	if !covered && !p.where.fileProjectionEligible() {
		return false, false
	}
	for _, column := range p.columns {
		// Aggregates, semantic-only columns, COUNT(*), and synthetic
		// cardinality columns have no direct scalar field to decode.
		if column.agg != aggNone || column.value < 0 ||
			column.value >= len(p.valuePaths) {
			return false, false
		}
		path := p.valuePaths[column.value]
		if path.join != joinPathOuter {
			return false, false
		}
		canonical := path.indexPath()
		// The storage projection lane is scalar-only. The empty pointer and
		// root pointer can name a whole document/container, so let the generic
		// reader preserve its exact semantics for those paths.
		if canonical == "" || canonical == "/" {
			return false, false
		}
	}
	for _, ordinal := range p.filterCols {
		if ordinal < 0 || ordinal >= len(p.valuePaths) ||
			p.valuePaths[ordinal].join != joinPathOuter {
			return false, false
		}
		canonical := p.valuePaths[ordinal].indexPath()
		if canonical == "" || canonical == "/" {
			return false, false
		}
	}
	return covered, len(p.columns) != 0
}

// fileProjectionFieldCount counts the deduplicated storage slots: residual
// filter columns form the prefix, followed by output columns not already in
// that prefix. Covered ranges omit filter-only columns entirely.
func (p *plan) fileProjectionFieldCount(
	span *FileRangeSource,
	ordered bool,
) (int, bool) {
	covered, ok := p.fileProjectionBase(span, ordered)
	if !ok {
		return 0, false
	}
	count := 0
	if !covered {
		count = len(p.filterCols)
	}
	for columnIndex, column := range p.columns {
		seen := false
		if !covered {
			for _, ordinal := range p.filterCols {
				if ordinal == column.value {
					seen = true
					break
				}
			}
		}
		if !seen {
			for previous := 0; previous < columnIndex; previous++ {
				if p.columns[previous].value == column.value {
					seen = true
					break
				}
			}
		}
		if !seen {
			count++
		}
	}
	return count, count > 0
}

// fileProjectionSpec fills the storage path order and maps result columns to
// those slots. It performs the same proof as fileProjectionFieldCount without
// allocating a temporary registry.
func (p *plan) fileProjectionSpec(
	paths []string,
	ordinals []int,
	outputs []int,
	span *FileRangeSource,
	ordered bool,
) (filterCount int, ok bool) {
	covered, ok := p.fileProjectionBase(span, ordered)
	if !ok {
		return 0, false
	}
	fieldCount, ok := p.fileProjectionFieldCount(span, ordered)
	if !ok || cap(paths) < fieldCount || cap(ordinals) < fieldCount ||
		cap(outputs) < len(p.columns) {
		return 0, false
	}
	paths = paths[:fieldCount]
	ordinals = ordinals[:fieldCount]
	outputs = outputs[:len(p.columns)]
	at := 0
	if !covered {
		for _, ordinal := range p.filterCols {
			ordinals[at] = ordinal
			paths[at] = p.valuePaths[ordinal].indexPath()
			at++
		}
		filterCount = at
	}
	for column, planColumn := range p.columns {
		duplicate := -1
		for previous := 0; previous < column; previous++ {
			if p.columns[previous].value == planColumn.value {
				duplicate = previous
				break
			}
		}
		if duplicate >= 0 {
			// A repeated output path shares the first output column's owned
			// Cell. Keep the storage field unique while preserving duplicate
			// result columns in their original order.
			outputs[column] = -duplicate - 1
			continue
		}
		field := -1
		for candidate := 0; candidate < at; candidate++ {
			if ordinals[candidate] == planColumn.value {
				field = candidate
				break
			}
		}
		if field < 0 {
			field = at
			ordinals[at] = planColumn.value
			paths[at] = p.valuePaths[planColumn.value].indexPath()
			at++
		}
		outputs[column] = field
	}
	return filterCount, at == fieldCount
}
