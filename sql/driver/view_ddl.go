package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"sort"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

type preparedViewDDL struct {
	// Memory refresh plans borrow the source definition until the next DDL.
	refreshScratch *memoryRefresh
	refreshPlan    *stmt
	refreshEpoch   uint64
	source         string
	create         *sqlast.CreateViewStmt
	drop           *sqlast.DropViewStmt
	refresh        *sqlast.RefreshMaterializedViewStmt
	analyze        *sqlast.AnalyzeStmt
}

func (c *conn) prepareViewDDL(
	ctx context.Context,
	source string,
	tree *sqlast.Statement,
) (*preparedViewDDL, error) {
	prepared := &preparedViewDDL{source: source}
	switch tree.Kind {
	case sqlast.KindCreateView:
		if tree.CreateView == nil {
			return nil, fmt.Errorf("vibedb: invalid CREATE VIEW descriptor")
		}
		prepared.create = tree.CreateView
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return nil, err
		}
		catalogTables := c.db.tables
		catalogViews := c.db.catalog.Views
		if c.tx != nil && c.tx.ddl != nil {
			catalogTables = c.tx.effectiveTablesLocked()
			catalogViews = c.tx.views
		}
		if tree.CreateView.Materialized {
			if tree.CreateView.IfNotExists {
				if t, exists := catalogTables[tree.CreateView.Name]; exists && t.meta.isMaterializedView() {
					c.db.mu.RUnlock()
					return prepared, nil
				}
			}
			_, err := buildViewMeta(
				ctx, c.exec.Options.Cancel,
				tree.CreateView.Name,
				tree.CreateView.QuerySQL,
				tree.CreateView.Columns,
				catalogViews,
				catalogTables,
				tree.CreateView.QueryPos,
			)
			c.db.mu.RUnlock()
			if err != nil {
				return nil, err
			}
			return prepared, nil
		}
		if tree.CreateView.OrReplace {
			if t, exists := catalogTables[tree.CreateView.Name]; exists {
				c.db.mu.RUnlock()
				return nil, wrongCreateOrReplaceViewObjectType(
					tree.CreateView.Name, tree.CreateView.Pos, t,
				)
			}
			var effGraphs map[string]*propertyGraphMeta
			if c.tx != nil && c.tx.ddl != nil {
				effGraphs = c.tx.effectivePropertyGraphsLocked()
			} else {
				effGraphs = c.db.catalog.PropertyGraphs
			}
			if _, isGraph := effGraphs[tree.CreateView.Name]; isGraph {
				c.db.mu.RUnlock()
				return nil, wrongPropertyGraphObjectType("CREATE OR REPLACE VIEW", tree.CreateView.Name, tree.CreateView.Pos)
			}
		}
		_, err := buildViewMeta(
			ctx, c.exec.Options.Cancel,
			tree.CreateView.Name,
			tree.CreateView.QuerySQL,
			tree.CreateView.Columns,
			catalogViews,
			catalogTables,
			tree.CreateView.QueryPos,
		)
		c.db.mu.RUnlock()
		if err != nil {
			return nil, err
		}
	case sqlast.KindDropView:
		if tree.DropView == nil {
			return nil, fmt.Errorf("vibedb: invalid DROP VIEW descriptor")
		}
		prepared.drop = tree.DropView
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return nil, err
		}
		catalogTables := c.db.tables
		catalogViews := c.db.catalog.Views
		if c.tx != nil && c.tx.ddl != nil {
			catalogTables = c.tx.effectiveTablesLocked()
			catalogViews = c.tx.views
		}
		_, viewExists := catalogViews[tree.DropView.Name]
		tbl, tableExists := catalogTables[tree.DropView.Name]
		var effGraphs map[string]*propertyGraphMeta
		if c.tx != nil && c.tx.ddl != nil {
			effGraphs = c.tx.effectivePropertyGraphsLocked()
		} else {
			effGraphs = c.db.catalog.PropertyGraphs
		}
		_, graphExists := effGraphs[tree.DropView.Name]
		c.db.mu.RUnlock()
		if tree.DropView.Materialized {
			if graphExists {
				return nil, wrongPropertyGraphObjectType("DROP MATERIALIZED VIEW", tree.DropView.Name, tree.DropView.Pos)
			}
			if viewExists {
				return nil, wrongDropMaterializedViewObjectType(
					tree.DropView.Name, tree.DropView.Pos, "view",
				)
			}
			if tableExists && !tbl.meta.isMaterializedView() {
				return nil, wrongDropMaterializedViewObjectType(
					tree.DropView.Name, tree.DropView.Pos, "table",
				)
			}
			if !tableExists && !tree.DropView.IfExists {
				return nil, fmt.Errorf("%w: %q", ErrMaterializedViewNotFound, tree.DropView.Name)
			}
			return prepared, nil
		}
		if graphExists {
			return nil, wrongDropViewPropertyGraphObjectType(tree.DropView.Name, tree.DropView.Pos)
		}
		if tableExists {
			return nil, wrongDropViewObjectType(
				tree.DropView.Name, tree.DropView.Pos, tbl,
			)
		}
		if !viewExists && !tree.DropView.IfExists {
			return nil, fmt.Errorf("%w: %q", ErrViewNotFound, tree.DropView.Name)
		}
	case sqlast.KindRefreshMaterializedView:
		if tree.RefreshMaterializedView == nil {
			return nil, fmt.Errorf("vibedb: invalid REFRESH MATERIALIZED VIEW descriptor")
		}
		prepared.refresh = tree.RefreshMaterializedView
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return nil, err
		}
		catalogTables := c.db.tables
		catalogViews := c.db.catalog.Views
		if c.tx != nil && c.tx.ddl != nil {
			catalogTables = c.tx.effectiveTablesLocked()
			catalogViews = c.tx.views
		}
		_, viewExists := catalogViews[tree.RefreshMaterializedView.Name]
		tbl, tableExists := catalogTables[tree.RefreshMaterializedView.Name]
		c.db.mu.RUnlock()
		if viewExists {
			return nil, wrongRefreshMaterializedViewObjectType(
				tree.RefreshMaterializedView.Name, tree.RefreshMaterializedView.Pos, "view",
			)
		}
		if !tableExists {
			return nil, fmt.Errorf("%w: %q", ErrMaterializedViewNotFound, tree.RefreshMaterializedView.Name)
		}
		if !tbl.meta.isMaterializedView() {
			return nil, wrongRefreshMaterializedViewObjectType(
				tree.RefreshMaterializedView.Name, tree.RefreshMaterializedView.Pos, "table",
			)
		}
	case sqlast.KindAnalyze:
		if tree.AnalyzeStmt == nil {
			return nil, fmt.Errorf("vibedb: invalid ANALYZE descriptor")
		}
		prepared.analyze = tree.AnalyzeStmt
		if tree.AnalyzeStmt.Table != "" {
			if err := rlockContext(ctx, &c.db.mu); err != nil {
				return nil, err
			}
			_, viewExists := c.db.catalog.Views[tree.AnalyzeStmt.Table]
			tbl, tableExists := c.db.tables[tree.AnalyzeStmt.Table]
			var metaCopy *tableMeta
			if tableExists && tbl != nil {
				metaCopy = cloneTableMeta(tbl.meta)
			}
			c.db.mu.RUnlock()
			if viewExists {
				return nil, &wrongObjectTypeError{
					operation: "ANALYZE",
					name:      tree.AnalyzeStmt.Table,
					actual:    "view",
					expected:  "table",
					hint:      "ordinary views have no physical storage to analyze",
					pos:       tree.AnalyzeStmt.Pos,
				}
			}
			if !tableExists {
				return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.AnalyzeStmt.Table)
			}
			if err := validateAnalyzeColumns(tree.AnalyzeStmt.Table, metaCopy, tree.AnalyzeStmt.Columns); err != nil {
				return nil, err
			}
		}
	default:
		return nil, fmt.Errorf("vibedb: statement is not view DDL")
	}
	return prepared, nil
}

func (c *conn) execViewDDL(
	ctx context.Context,
	prepared *preparedViewDDL,
) (sqldriver.Result, error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	ctx = withCooperativeCancellation(ctx, c.exec.Options.Cancel)
	if prepared == nil {
		return nil, fmt.Errorf("vibedb: missing prepared view DDL")
	}
	if c.tx != nil {
		if prepared.analyze != nil {
			return nil, ErrDDLInTransaction
		}
		return c.tx.execViewDDL(ctx, prepared)
	}
	if prepared.create != nil && prepared.create.Materialized {
		return c.execCreateMaterializedView(ctx, prepared.create)
	}
	if prepared.refresh != nil {
		return c.execRefreshMaterializedView(ctx, prepared.refresh)
	}
	if prepared.analyze != nil {
		return c.execAnalyze(ctx, prepared.analyze)
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()
	if c.db.closed {
		return nil, sqldriver.ErrBadConn
	}
	if err := c.db.settleCatalogLocked(); err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if prepared.create != nil {
		return c.db.createViewLocked(ctx, c.exec.Options.Cancel, prepared.create)
	}
	if prepared.drop != nil && prepared.drop.Materialized {
		return c.db.dropMaterializedViewLocked(ctx, prepared.drop)
	}
	return c.db.dropViewLocked(ctx, prepared.drop)
}

func (d *database) createViewLocked(
	ctx context.Context,
	cancel *query.CancelFlag,
	definition *sqlast.CreateViewStmt,
) (sqldriver.Result, error) {
	name := definition.Name
	if err := validateCatalogTableName(name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE VIEW: %w", err)
	}
	if definition.OrReplace {
		if t, exists := d.tables[name]; exists {
			return nil, wrongCreateOrReplaceViewObjectType(name, definition.Pos, t)
		}
		oldMeta, replacing := d.catalog.Views[name]
		if !replacing {
			if err := checkCatalogViewCount(len(d.catalog.Views) + 1); err != nil {
				return nil, fmt.Errorf("vibedb: CREATE OR REPLACE VIEW %q: %w", name, err)
			}
		}
		meta, err := buildViewMeta(
			ctx, cancel, name, definition.QuerySQL, definition.Columns,
			d.catalog.Views, d.tables,
			definition.QueryPos,
		)
		if err != nil {
			return nil, err
		}
		var updatedDependents map[string]*viewMeta
		if replacing {
			updatedDependents, err = d.revalidateDependentViewsLocked(ctx, cancel, name, meta)
			if err = validateReplaceViewColumns(name, oldMeta.Outputs, meta.Outputs, err); err != nil {
				return nil, err
			}
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		previousPending := d.catalogWritePending
		saved := make(map[string]*viewMeta, 1+len(updatedDependents))
		if oldMeta, existed := d.catalog.Views[name]; existed {
			saved[name] = oldMeta
		}
		d.catalog.Views[name] = meta
		for depName, depMeta := range updatedDependents {
			saved[depName] = d.catalog.Views[depName]
			d.catalog.Views[depName] = depMeta
		}
		published, err := d.persistCatalogLocked()
		if err != nil {
			if !published {
				if _, existed := saved[name]; !existed {
					delete(d.catalog.Views, name)
				}
				for savedName, savedMeta := range saved {
					d.catalog.Views[savedName] = savedMeta
				}
				d.catalogWritePending = previousPending
			} else {
				d.advanceLayoutEpochLocked()
			}
			return nil, err
		}
		d.advanceLayoutEpochLocked()
		return result{}, nil
	}
	if _, exists := d.tables[name]; exists {
		return nil, fmt.Errorf("%w: relation %q is a table", ErrViewExists, name)
	}
	if _, exists := d.catalog.PropertyGraphs[name]; exists {
		return nil, fmt.Errorf("%w: relation %q is a property graph", ErrViewExists, name)
	}
	if _, exists := d.catalog.Views[name]; exists {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrViewExists, name)
	}
	if err := checkCatalogViewCount(len(d.catalog.Views) + 1); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE VIEW %q: %w", name, err)
	}
	meta, err := buildViewMeta(
		ctx, cancel, name, definition.QuerySQL, definition.Columns,
		d.catalog.Views, d.tables,
		definition.QueryPos,
	)
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	previousPending := d.catalogWritePending
	d.catalog.Views[name] = meta
	published, err := d.persistCatalogLocked()
	if err != nil {
		if !published {
			delete(d.catalog.Views, name)
			d.catalogWritePending = previousPending
		} else {
			d.advanceLayoutEpochLocked()
		}
		return nil, err
	}
	d.advanceLayoutEpochLocked()
	return result{}, nil
}

// revalidateDependentViewsLocked rebuilds every view that transitively depends
// on replacedName against candidateMeta so persisted ViewDependencies,
// TableDependencies, and Outputs stay consistent on reopen and any broken
// dependent view rejects the replacement before publication.
func (d *database) revalidateDependentViewsLocked(
	ctx context.Context,
	cancel *query.CancelFlag,
	replacedName string,
	candidateMeta *viewMeta,
) (map[string]*viewMeta, error) {
	// Collect transitive dependents via fixed-point expansion.
	affected := bytemap.NewSet(1)
	affected.Add(byteview.Bytes(replacedName))
	for {
		added := false
		for candidate, meta := range d.catalog.Views {
			if meta == nil || affected.Has(byteview.Bytes(candidate)) {
				continue
			}
			for _, dep := range meta.ViewDependencies {
				if affected.Has(byteview.Bytes(dep)) {
					affected.Add(byteview.Bytes(candidate))
					added = true
					break
				}
			}
		}
		if !added {
			break
		}
	}
	affected.Delete(byteview.Bytes(replacedName))
	if affected.Len() == 0 {
		return nil, nil
	}
	candidateViews := make(map[string]*viewMeta, len(d.catalog.Views))
	for k, v := range d.catalog.Views {
		candidateViews[k] = v
	}
	candidateViews[replacedName] = candidateMeta

	// Topological sort of affected views (dependency before dependent) with
	// deterministic lexicographical tie-breaking.
	inDegree := make(map[string]int, affected.Len())
	dependentsOf := make(map[string][]string, affected.Len())
	affected.Iterate(func(raw []byte) bool {
		inDegree[string(raw)] = 0
		return true
	})
	affected.Iterate(func(raw []byte) bool {
		depName := string(raw)
		meta := d.catalog.Views[depName]
		if meta == nil {
			return true
		}
		for _, dep := range meta.ViewDependencies {
			if affected.Has(byteview.Bytes(dep)) {
				inDegree[depName]++
				dependentsOf[dep] = append(dependentsOf[dep], depName)
			}
		}
		return true
	})
	ready := make([]string, 0, affected.Len())
	for depName, deg := range inDegree {
		if deg == 0 {
			ready = append(ready, depName)
		}
	}
	sort.Strings(ready)
	depNames := make([]string, 0, affected.Len())
	for len(ready) > 0 {
		curr := ready[0]
		ready = ready[1:]
		depNames = append(depNames, curr)
		for _, next := range dependentsOf[curr] {
			inDegree[next]--
			if inDegree[next] == 0 {
				ready = append(ready, next)
			}
		}
		sort.Strings(ready)
	}
	// Append any remaining nodes (defensive, cannot happen in a valid DAG).
	if len(depNames) < affected.Len() {
		var rem []string
		for depName, deg := range inDegree {
			if deg > 0 {
				rem = append(rem, depName)
			}
		}
		sort.Strings(rem)
		depNames = append(depNames, rem...)
	}

	updated := make(map[string]*viewMeta, len(depNames))
	for _, depName := range depNames {
		old := d.catalog.Views[depName]
		rebuilt, err := buildViewMeta(
			ctx, cancel, depName, old.Query, old.Columns,
			candidateViews, d.tables, 0,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"vibedb: cannot replace view %q because dependent view %q would become invalid: %w",
				replacedName, depName, err,
			)
		}
		candidateViews[depName] = rebuilt
		updated[depName] = rebuilt
	}
	return updated, nil
}

func (d *database) dropViewLocked(
	ctx context.Context,
	drop *sqlast.DropViewStmt,
) (sqldriver.Result, error) {
	if drop == nil {
		return nil, fmt.Errorf("vibedb: missing DROP VIEW descriptor")
	}
	meta, exists := d.catalog.Views[drop.Name]
	if !exists {
		if _, isGraph := d.catalog.PropertyGraphs[drop.Name]; isGraph {
			return nil, wrongDropViewPropertyGraphObjectType(drop.Name, drop.Pos)
		}
		if tbl, tableExists := d.tables[drop.Name]; tableExists {
			return nil, wrongDropViewObjectType(drop.Name, drop.Pos, tbl)
		}
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrViewNotFound, drop.Name)
	}
	if dependent := d.firstDependentViewLocked(drop.Name, true); dependent != "" {
		return nil, fmt.Errorf(
			"%w: view %q is required by view %q; DROP dependent views first",
			ErrDependentObjects, drop.Name, dependent,
		)
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	previousPending := d.catalogWritePending
	savedGrants := cloneCatalogGrants(d.catalog.Grants)
	grantsChanged := d.removeObjectGrantsLocked(drop.Name)
	delete(d.catalog.Views, drop.Name)
	published, err := d.persistCatalogLocked()
	if err != nil {
		if !published {
			if grantsChanged {
				d.catalog.Grants = savedGrants
			}
			d.catalog.Views[drop.Name] = meta
			d.catalogWritePending = previousPending
		} else {
			if grantsChanged {
				d.publishRBACSnapshotLocked()
			}
			d.advanceLayoutEpochLocked()
		}
		return nil, err
	}
	if grantsChanged {
		d.publishRBACSnapshotLocked()
	}
	d.advanceLayoutEpochLocked()
	return result{}, nil
}

// CheckViewReplaceColumns enforces PostgreSQL's CREATE OR REPLACE VIEW column
// rule: existing output columns may not be dropped or renamed, though new
// columns may be appended at the end (SQLSTATE 42P16).
func CheckViewReplaceColumns(viewName string, oldOutputs, newOutputs []string) error {
	if len(newOutputs) < len(oldOutputs) {
		return fmt.Errorf("%w: cannot drop columns from view %q", ErrInvalidTableDefinition, viewName)
	}
	for i, name := range oldOutputs {
		if newOutputs[i] != name {
			return fmt.Errorf("%w: cannot change name of view column %q to %q", ErrInvalidTableDefinition, name, newOutputs[i])
		}
	}
	return nil
}

func validateReplaceViewColumns(viewName string, oldOutputs, newOutputs []string, depErr error) error {
	colErr := CheckViewReplaceColumns(viewName, oldOutputs, newOutputs)
	if colErr != nil && depErr != nil {
		return fmt.Errorf("%w: %s", ErrInvalidTableDefinition, depErr.Error())
	}
	if colErr != nil {
		return colErr
	}
	return depErr
}

// dependentViews returns all ordinary views that transitively depend on root.
func dependentViews(views map[string]*viewMeta, root string, rootIsView bool) []string {
	var out []string
	var seen *bytemap.Set
	for candidate, meta := range views {
		if candidate == root || meta == nil {
			continue
		}
		deps := meta.TableDependencies
		if rootIsView {
			deps = meta.ViewDependencies
		}
		for _, dep := range deps {
			if dep == root {
				if seen == nil {
					seen = bytemap.NewSet(4)
				}
				seen.Add(byteview.Bytes(candidate))
				out = append(out, candidate)
				break
			}
		}
	}
	for head := 0; head < len(out); head++ {
		cur := out[head]
		for candidate, meta := range views {
			if candidate == root || meta == nil || (seen != nil && seen.Has(byteview.Bytes(candidate))) {
				continue
			}
			for _, dep := range meta.ViewDependencies {
				if dep == cur {
					if seen == nil {
						seen = bytemap.NewSet(4)
					}
					seen.Add(byteview.Bytes(candidate))
					out = append(out, candidate)
					break
				}
			}
		}
	}
	sort.Strings(out)
	return out
}

func (d *database) firstDependentViewLocked(name string, view bool) string {
	dependents := make([]string, 0, 1)
	for candidate, meta := range d.catalog.Views {
		if candidate == name || meta == nil {
			continue
		}
		dependencies := meta.TableDependencies
		if view {
			dependencies = meta.ViewDependencies
		}
		for _, dependency := range dependencies {
			if dependency == name {
				dependents = append(dependents, candidate)
				break
			}
		}
	}
	if len(dependents) == 0 {
		return ""
	}
	sort.Strings(dependents)
	return dependents[0]
}
