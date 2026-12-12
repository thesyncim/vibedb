package gateway

import (
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// virtualPGCatalogDeps collects every non-CTE collection referenced by tree
// and reports ok == true iff there is at least one collection reference and
// every single one is a built-in pg_catalog virtual table.
func virtualPGCatalogDeps(tree *sqlast.SelectStmt) ([]string, bool) {
	if tree == nil {
		return nil, false
	}
	var cteNames map[string]struct{}
	if tree.With != nil && len(tree.With.CTEs) != 0 {
		cteNames = make(map[string]struct{}, len(tree.With.CTEs))
		for _, cte := range tree.With.CTEs {
			cteNames[strings.ToLower(cte.Name)] = struct{}{}
		}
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
			case sqlast.RelationCollection:
				if _, isCTE := cteNames[strings.ToLower(rel.Name)]; isCTE {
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
func filterGlobalIndexShadowProfiles(snapshot *Snapshot, profiles []ReplicatedTableProfile) []ReplicatedTableProfile {
	if snapshot == nil || len(profiles) == 0 {
		return profiles
	}
	var shadow map[string]struct{}
	for _, p := range profiles {
		indexes := snapshot.Indexes(p.Table)
		for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
			idx, ok := indexes.At(ordinal)
			if ok && idx.Global() && idx.Relation != "" {
				if shadow == nil {
					shadow = make(map[string]struct{}, 4)
				}
				shadow[idx.Relation] = struct{}{}
			}
		}
	}
	if len(shadow) == 0 {
		return profiles
	}
	filtered := make([]ReplicatedTableProfile, 0, len(profiles)-len(shadow))
	for _, p := range profiles {
		if _, isShadow := shadow[p.Table]; isShadow {
			continue
		}
		filtered = append(filtered, p)
	}
	return filtered
}
