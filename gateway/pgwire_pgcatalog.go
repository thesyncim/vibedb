package gateway

import (
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// virtualPGCatalogDeps collects every non-CTE table referenced by tree
// and reports ok == true iff there is at least one table reference and
// every single one is a built-in pg_catalog virtual table.
func virtualPGCatalogDeps(tree *sqlast.SelectStmt) ([]string, bool) {
	if tree == nil {
		return nil, false
	}
	var cteNames bytemap.Set
	var lowerBuf [128]byte
	inlineCTEs := false
	if tree.With != nil && len(tree.With.CTEs) != 0 {
		if len(tree.With.CTEs) <= 16 {
			inlineCTEs = true
		} else {
			cteNames.Reserve(len(tree.With.CTEs))
			for _, cte := range tree.With.CTEs {
				cteNames.Add(appendLowerIdent(lowerBuf[:0], cte.Name))
			}
		}
	}
	isCTE := func(name string) bool {
		if inlineCTEs {
			for i := range tree.With.CTEs {
				if tree.With.CTEs[i].Name == name || strings.EqualFold(tree.With.CTEs[i].Name, name) {
					return true
				}
			}
			return false
		}
		return cteNames.Len() > 0 && cteNames.Has(appendLowerIdent(lowerBuf[:0], name))
	}
	var deps []string
	allVirtual := true
	var walkSelect func(s *sqlast.SelectStmt)
	var walkExpr func(e *sqlast.Expr)
	var walkScalar func(s *sqlast.ScalarExpr)
	walkScalar = func(s *sqlast.ScalarExpr) {
		if s == nil {
			return
		}
		walkScalar(s.Left)
		walkScalar(s.Right)
		walkScalar(s.Else)
		for i := range s.Whens {
			walkExpr(s.Whens[i].Predicate)
			walkScalar(s.Whens[i].Match)
			walkScalar(s.Whens[i].Result)
		}
	}
	walkExpr = func(e *sqlast.Expr) {
		if e == nil {
			return
		}
		walkScalar(e.ScalarLeft)
		walkScalar(e.ScalarRight)
		if e.Subquery != nil {
			walkSelect(e.Subquery)
		}
		for _, k := range e.Kids {
			walkExpr(k)
		}
	}
	walkSelect = func(s *sqlast.SelectStmt) {
		if s == nil || !allVirtual {
			return
		}
		if s.With != nil {
			for _, cte := range s.With.CTEs {
				walkSelect(cte.Query)
			}
		}
		if s.Set != nil {
			var walkSet func(n *sqlast.SetExpr)
			walkSet = func(n *sqlast.SetExpr) {
				if n == nil || !allVirtual {
					return
				}
				if n.Select != nil {
					walkSelect(n.Select)
				}
				walkSet(n.Left)
				walkSet(n.Right)
			}
			walkSet(s.Set.Root)
			return
		}
		for i := range s.From {
			rel := &s.From[i]
			switch rel.Kind {
			case sqlast.RelationTable:
				if isCTE(rel.Name) {
					continue
				}
				if !driver.IsVirtualPGCatalogTable(rel.Name) {
					allVirtual = false
					return
				}
				deps = append(deps, rel.Name)
			case sqlast.RelationDerived:
				walkSelect(rel.Query)
			}
			if rel.On != nil {
				walkExpr(rel.On.Expr)
			}
		}
		for i := range s.Columns {
			walkScalar(s.Columns[i].Scalar)
		}
		walkExpr(s.Where)
		walkExpr(s.Having)
	}
	walkSelect(tree)
	if !allVirtual || len(deps) == 0 {
		return nil, false
	}
	return deps, true
}

// filterGlobalIndexShadowProfiles removes internal global-index backing shadow
// relations (such as <table>__uq_<col>) from the user-visible table list so
// pg_class, pg_tables, and information_schema.* expose only declared user
// tables.
func (snapshot *Snapshot) filterGlobalIndexShadowProfiles(profiles []ReplicatedTableProfile) []ReplicatedTableProfile {
	if snapshot == nil || len(profiles) == 0 {
		return profiles
	}
	var shadow bytemap.Set
	for _, p := range profiles {
		indexes := snapshot.Indexes(p.Table)
		for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
			idx, ok := indexes.At(ordinal)
			if ok && idx.Global() && idx.Relation != "" {
				shadow.AddString(idx.Relation)
			}
		}
	}
	if shadow.Len() == 0 {
		return profiles
	}
	filtered := make([]ReplicatedTableProfile, 0, max(len(profiles)-shadow.Len(), 0))
	for _, p := range profiles {
		if shadow.HasString(p.Table) {
			continue
		}
		filtered = append(filtered, p)
	}
	return filtered
}
