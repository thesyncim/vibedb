package driver

import (
	"cmp"
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"slices"
	"sort"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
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
				if t, exists := catalogTables.find(tree.CreateView.Name); exists && t.meta.isMaterializedView() {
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
			if t, exists := catalogTables.find(tree.CreateView.Name); exists {
				c.db.mu.RUnlock()
				return nil, wrongCreateOrReplaceViewObjectType(
					tree.CreateView.Name, tree.CreateView.Pos, t,
				)
			}
			effGraphs := c.db.catalog.PropertyGraphs
			if c.tx != nil && c.tx.ddl != nil {
				effGraphs = c.tx.effectivePropertyGraphsLocked()
			}
			if _, isGraph := effGraphs.find(tree.CreateView.Name); isGraph {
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
		_, viewExists := catalogViews.find(tree.DropView.Name)
		tbl, tableExists := catalogTables.find(tree.DropView.Name)
		effGraphs := c.db.catalog.PropertyGraphs
		if c.tx != nil && c.tx.ddl != nil {
			effGraphs = c.tx.effectivePropertyGraphsLocked()
		}
		_, graphExists := effGraphs.find(tree.DropView.Name)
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
		_, viewExists := catalogViews.find(tree.RefreshMaterializedView.Name)
		tbl, tableExists := catalogTables.find(tree.RefreshMaterializedView.Name)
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
			_, viewExists := c.db.catalog.Views.find(tree.AnalyzeStmt.Table)
			tbl, tableExists := c.db.tables.find(tree.AnalyzeStmt.Table)
			var metaCopy *tableMeta
			if tableExists && tbl != nil {
				metaCopy = tbl.meta.clone()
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
		if t, exists := d.tables.find(name); exists {
			return nil, wrongCreateOrReplaceViewObjectType(name, definition.Pos, t)
		}
		oldMeta, replacing := d.catalog.Views.find(name)
		if !replacing {
			if err := checkCatalogViewCount(d.catalog.Views.len() + 1); err != nil {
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
		var updatedDependents []namedMetaEntry[*viewMeta]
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
		var savedStack [8]namedMetaEntry[*viewMeta]
		saved := savedStack[:0]
		if 1+len(updatedDependents) > len(savedStack) {
			saved = make([]namedMetaEntry[*viewMeta], 0, 1+len(updatedDependents))
		}
		if oldMeta, existed := d.catalog.Views.find(name); existed {
			saved = append(saved, namedMetaEntry[*viewMeta]{name: name, val: oldMeta})
		}
		d.catalog.Views.set(name, meta)
		for _, dep := range updatedDependents {
			saved = append(saved, namedMetaEntry[*viewMeta]{name: dep.name, val: d.catalog.Views.get(dep.name)})
			d.catalog.Views.set(dep.name, dep.val)
		}
		published, err := d.persistCatalogLocked()
		if err != nil {
			if !published {
				if !replacing {
					d.catalog.Views.remove(name)
				}
				for _, sv := range saved {
					d.catalog.Views.set(sv.name, sv.val)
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
	if _, exists := d.tables.find(name); exists {
		return nil, fmt.Errorf("%w: relation %q is a table", ErrViewExists, name)
	}
	if _, exists := d.catalog.PropertyGraphs.find(name); exists {
		return nil, fmt.Errorf("%w: relation %q is a property graph", ErrViewExists, name)
	}
	if _, exists := d.catalog.Views.find(name); exists {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrViewExists, name)
	}
	if err := checkCatalogViewCount(d.catalog.Views.len() + 1); err != nil {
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
	d.catalog.Views.set(name, meta)
	published, err := d.persistCatalogLocked()
	if err != nil {
		if !published {
			d.catalog.Views.remove(name)
			d.catalogWritePending = previousPending
		} else {
			d.advanceLayoutEpochLocked()
		}
		return nil, err
	}
	d.advanceLayoutEpochLocked()
	return result{}, nil
}

type viewDepSortNode struct {
	name       string
	inDegree   int
	dependents []uint32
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
) ([]namedMetaEntry[*viewMeta], error) {
	// Collect transitive dependents via fixed-point expansion.
	// First pass finds direct dependents without allocating anything when none exist.
	var affIdx bytemap.Table[uint32]
	var nodes []viewDepSortNode
	for candidate, meta := range d.catalog.Views.all {
		if candidate == replacedName || meta == nil {
			continue
		}
		if slices.Contains(meta.ViewDependencies, replacedName) {
			affIdx.PutString(candidate, uint32(len(nodes)))
			nodes = append(nodes, viewDepSortNode{name: candidate})
		}
	}
	if len(nodes) == 0 {
		return nil, nil
	}
	for {
		added := false
		for candidate, meta := range d.catalog.Views.all {
			if candidate == replacedName || meta == nil || affIdx.HasString(candidate) {
				continue
			}
			for _, dep := range meta.ViewDependencies {
				if affIdx.HasString(dep) {
					affIdx.PutString(candidate, uint32(len(nodes)))
					nodes = append(nodes, viewDepSortNode{name: candidate})
					added = true
					break
				}
			}
		}
		if !added {
			break
		}
	}

	// Topological sort of affected views (dependency before dependent) with
	// deterministic lexicographical tie-breaking.
	nAffected := len(nodes)
	for i := range nodes {
		meta := d.catalog.Views.get(nodes[i].name)
		if meta == nil {
			continue
		}
		for _, dep := range meta.ViewDependencies {
			if depIdx, ok := affIdx.GetString(dep); ok {
				nodes[i].inDegree++
				nodes[depIdx].dependents = append(nodes[depIdx].dependents, uint32(i))
			}
		}
	}
	sortReady := func(ready []uint32) {
		slices.SortFunc(ready, func(a, b uint32) int {
			return cmp.Compare(nodes[a].name, nodes[b].name)
		})
	}
	ready := make([]uint32, 0, nAffected)
	for i := range nodes {
		if nodes[i].inDegree == 0 {
			ready = append(ready, uint32(i))
		}
	}
	sortReady(ready)
	order := make([]string, 0, nAffected)
	for len(ready) > 0 {
		curr := ready[0]
		ready = ready[1:]
		order = append(order, nodes[curr].name)
		for _, next := range nodes[curr].dependents {
			nodes[next].inDegree--
			if nodes[next].inDegree == 0 {
				ready = append(ready, next)
			}
		}
		sortReady(ready)
	}
	// Append any remaining nodes (defensive, cannot happen in a valid DAG).
	if len(order) < nAffected {
		rem := make([]uint32, 0, nAffected-len(order))
		for i := range nodes {
			if nodes[i].inDegree > 0 {
				rem = append(rem, uint32(i))
			}
		}
		sortReady(rem)
		for _, i := range rem {
			order = append(order, nodes[i].name)
		}
	}

	return rebuildDependentViews(ctx, cancel, replacedName, candidateMeta, d.catalog.Views, d.tables, order)
}

// Durable views use dependency order. Transactional and memory catalogs
// validate in name order so the first reported invalid view stays stable.
func rebuildDependentViews[T *table | *tempTable](
	ctx context.Context, cancel *query.CancelFlag, replacedName string, candidateMeta *viewMeta,
	views *nameTable[*viewMeta], tables *nameTable[T], order []string,
) ([]namedMetaEntry[*viewMeta], error) {
	if len(order) == 0 {
		return nil, nil
	}
	candidate := &viewOverlayResolver{base: views}
	candidate.entries = make([]namedMetaEntry[*viewMeta], 0, len(order)+1)
	candidate.set(replacedName, candidateMeta)
	for _, name := range order {
		old := views.get(name)
		rebuilt, err := buildViewMetaWithResolver(
			ctx, cancel, name, old.Query, old.Columns,
			candidate, candidate.lookup, tables, 0,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"vibedb: cannot replace view %q because dependent view %q would become invalid: %w",
				replacedName, name, err,
			)
		}
		candidate.set(name, rebuilt)
	}
	// The caller already has the replacement in slot zero.
	return candidate.entries[1:], nil
}

func (d *database) dropViewLocked(
	ctx context.Context,
	drop *sqlast.DropViewStmt,
) (sqldriver.Result, error) {
	if drop == nil {
		return nil, fmt.Errorf("vibedb: missing DROP VIEW descriptor")
	}
	meta, exists := d.catalog.Views.find(drop.Name)
	if !exists {
		if _, isGraph := d.catalog.PropertyGraphs.find(drop.Name); isGraph {
			return nil, wrongDropViewPropertyGraphObjectType(drop.Name, drop.Pos)
		}
		if tbl, tableExists := d.tables.find(drop.Name); tableExists {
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
	d.catalog.Views.remove(drop.Name)
	published, err := d.persistCatalogLocked()
	if err != nil {
		if !published {
			if grantsChanged {
				d.catalog.Grants = savedGrants
			}
			d.catalog.Views.set(drop.Name, meta)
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

// appendDependentViews appends all ordinary views that transitively depend on
// root to dst in sorted order and returns the extended slice.
func appendDependentViews(dst []string, views *nameTable[*viewMeta], root string, rootIsView bool) []string {
	if views.len() == 0 {
		return dst
	}
	start := len(dst)
	var seen bytemap.Set
	const setThreshold = 8
	contains := func(name string) bool {
		if seen.Len() != 0 {
			return seen.HasString(name)
		}
		return slices.Contains(dst[start:], name)
	}
	// Find direct dependencies first, then include any view that uses one
	// already found. A single pass can pick up an entire level of siblings.
	for {
		before := len(dst)
		for candidate, meta := range views.all {
			if candidate == root || meta == nil {
				continue
			}
			if before == start {
				deps := meta.TableDependencies
				if rootIsView {
					deps = meta.ViewDependencies
				}
				if !slices.Contains(deps, root) {
					continue
				}
			} else if contains(candidate) || !slices.ContainsFunc(meta.ViewDependencies, contains) {
				continue
			}
			dst = append(dst, candidate)
			if seen.Len() != 0 {
				seen.AddString(candidate)
			} else if len(dst)-start > setThreshold {
				seen.Reserve(len(dst) - start)
				for _, s := range dst[start:] {
					seen.AddString(s)
				}
			}
		}
		if before == len(dst) || len(dst)-start == views.len() {
			break
		}
	}
	sort.Strings(dst[start:])
	return dst
}

// dependentViews returns all ordinary views that transitively depend on root.
func dependentViews(views *nameTable[*viewMeta], root string, rootIsView bool) []string {
	return appendDependentViews(nil, views, root, rootIsView)
}

func firstDependentView(views *nameTable[*viewMeta], name string, isView bool) string {
	var best string
	for candidate, meta := range views.all {
		if candidate == name || meta == nil {
			continue
		}
		if best != "" && candidate >= best {
			continue
		}
		list := meta.TableDependencies
		if isView {
			list = meta.ViewDependencies
		}
		if slices.Contains(list, name) {
			best = candidate
		}
	}
	return best
}

func (d *database) firstDependentViewLocked(name string, view bool) string {
	return firstDependentView(d.catalog.Views, name, view)
}
