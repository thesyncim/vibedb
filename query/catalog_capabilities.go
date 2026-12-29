package query

import sqlast "github.com/thesyncim/vibedb-ext/sql"

// statementCatalogCapabilities is cold prepared-plan metadata used by storage
// adapters before execution. It is derived from the already-owned statement
// graph instead of copied into every wrapper, keeping ordinary Statements free
// of another feature sidecar and making wrapper propagation exact by identity.
type statementCatalogCapabilities struct {
	requires bool
	direct   bool
	blocked  bool
	joins    int
}

const maxStatementCatalogCapabilityDepth = 256

func (s *Statement) catalogCapabilities(depth int) statementCatalogCapabilities {
	if s == nil {
		return statementCatalogCapabilities{}
	}
	if set := s.setSQL(); set != nil {
		return set.catalogCapabilities(depth)
	}
	if s.distinctOn != nil {
		if depth >= maxStatementCatalogCapabilityDepth {
			return statementCatalogCapabilities{requires: s.requiresCatalog}
		}
		return s.distinctOn.input.catalogCapabilities(depth + 1)
	}
	if s.extAgg != nil {
		if depth >= maxStatementCatalogCapabilityDepth {
			return statementCatalogCapabilities{requires: s.requiresCatalog}
		}
		return s.extAgg.input.catalogCapabilities(depth + 1)
	}
	if window := s.window(); window != nil {
		if depth >= maxStatementCatalogCapabilityDepth {
			return statementCatalogCapabilities{requires: s.requiresCatalog}
		}
		return window.input.catalogCapabilities(depth + 1)
	}

	capabilities := statementCatalogCapabilities{
		requires: s.requiresCatalog,
		joins:    s.numDecorrelatedExists(),
		direct:   s.hasDecorrelatedExists(),
	}
	if s.tree != nil && len(s.tree.From) > 1 {
		capabilities.joins += len(s.tree.From) - 1
		if s.relationJoin() == nil {
			if !s.hasDecorrelatedExists() && selectSupportsDirectFileTinJoin(s.tree, s.swapLegacyJoin) {
				// Durable TIN-driven 2-table joins execute directly over the
				// coherent durable catalog cut via runFileTinJoined, pushing
				// ==> and ORDER BY SCORE() DESC LIMIT K down to the driving
				// table's TinBuild without copying tables into a heap builder.
				capabilities.direct = true
			} else {
				// The legacy physical join may fan out. Its durable executor
				// intentionally supports semi-joins only, so any wrapper containing
				// this operator must retain the driver's coherent heap adapter.
				capabilities.blocked = true
			}
		}
	}
	if s.relationJoin() != nil {
		// The generalized relation pipeline owns and routes every operand from
		// the coherent durable catalog supplied by its caller.
		capabilities.direct = true
	}
	if depth >= maxStatementCatalogCapabilityDepth || s.nested == nil {
		return capabilities
	}

	merge := func(child *Statement) {
		childCapabilities := child.catalogCapabilities(depth + 1)
		capabilities.requires = capabilities.requires || childCapabilities.requires
		capabilities.joins += childCapabilities.joins
		capabilities.direct = capabilities.direct || childCapabilities.direct
		capabilities.blocked = capabilities.blocked || childCapabilities.blocked
	}

	for i := range s.nested.subqueries {
		merge(s.nested.subqueries[i].stmt)
	}
	if scalar := s.scalarStatement(); scalar != nil && scalar.subqueries != nil {
		for i := range scalar.subqueries.entries {
			child := scalar.subqueries.entries[i].stmt
			if child == nil {
				continue
			}
			if child.Table() != "" || child.RequiresCatalog() {
				capabilities.requires = true
				capabilities.direct = true
			}
			merge(child)
		}
	}
	if derived := s.derived(); derived != nil && derived.stmt != nil {
		merge(derived.stmt)
	}
	if reference := s.cteReference(); reference != nil && reference.def != nil {
		merge(reference.def.stmt)
	}
	if join := s.relationJoin(); join != nil {
		for i := range join.operands {
			operand := &join.operands[i]
			merge(operand.stmt)
			if operand.cte != nil && operand.cte.def != nil {
				merge(operand.cte.def.stmt)
			}
		}
	}
	// A statement that reads through a catalog for any reason, such as an
	// uncorrelated subquery, reads the durable one.
	capabilities.direct = (capabilities.direct || capabilities.requires) && !capabilities.blocked
	return capabilities
}

func (set *statementSetSQL) catalogCapabilities(
	_ int,
) statementCatalogCapabilities {
	if set == nil {
		return statementCatalogCapabilities{}
	}
	return statementCatalogCapabilities{
		requires: set.requiresCatalog,
		direct:   set.directCatalog,
		blocked:  set.directBlocked,
		joins:    set.joins,
	}
}

// UsesFullText reports whether the statement's WHERE holds a ==> predicate.
// A primary-key point read then supplies the table's durable snapshot with
// [Source.WithFullTextSnapshot] so the search parses against its tin index.
func (s *Statement) UsesFullText() bool {
	return s != nil && s.tree != nil && countSelectExprMatches(s.tree.Where) > 0
}

// UsesFullText reports whether the filter of an UPDATE or DELETE reads a
// full-text index.
func (d *DMLStatement) UsesFullText() bool {
	tree := d.Tree()
	if tree == nil {
		return false
	}
	var filter *sqlast.SelectStmt
	switch {
	case tree.Update != nil:
		filter = tree.Update.Filter
	case tree.Delete != nil:
		filter = tree.Delete.Filter
	}
	return filter != nil && countSelectExprMatches(filter.Where) > 0
}
