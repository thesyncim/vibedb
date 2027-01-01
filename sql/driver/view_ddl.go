package driver

import (
	"cmp"
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"slices"
	"sort"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibekit/bytemap"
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

func (c *conn) effectiveCatalogLocked() (*nameTable[*table], *nameTable[*viewMeta], *nameTable[*propertyGraphMeta]) {
	if c.tx != nil && c.tx.ddl != nil {
		return c.tx.effectiveTablesLocked(), c.tx.views, c.tx.effectivePropertyGraphsLocked()
	}
	return c.db.tables, c.db.catalog.Views, c.db.catalog.PropertyGraphs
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
		catalogTables, catalogViews, effGraphs := c.effectiveCatalogLocked()
		if tree.CreateView.Materialized {
			if tree.CreateView.IfNotExists {
				if t, exists := catalogTables.find(tree.CreateView.Name); exists && t.meta.isMaterializedView() {
					c.db.mu.RUnlock()
					return prepared, nil
				}
			}
		} else if tree.CreateView.OrReplace {
			if t, exists := catalogTables.find(tree.CreateView.Name); exists {
				c.db.mu.RUnlock()
				return nil, wrongCreateOrReplaceViewObjectType(
					tree.CreateView.Name, tree.CreateView.Pos, t,
				)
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
		catalogTables, catalogViews, effGraphs := c.effectiveCatalogLocked()
		if tree.DropView.Materialized {
			_, _, err := checkDropMatViewTarget(tree.DropView, catalogTables, catalogViews, effGraphs.get(tree.DropView.Name) != nil, isTableMatView)
			c.db.mu.RUnlock()
			if err != nil {
				return nil, err
			}
			return prepared, nil
		}
		_, err := checkDropViewTarget(tree.DropView, catalogTables, catalogViews, effGraphs.get(tree.DropView.Name) != nil, identityTable)
		c.db.mu.RUnlock()
		if err != nil {
			return nil, err
		}
	case sqlast.KindRefreshMaterializedView:
		if tree.RefreshMaterializedView == nil {
			return nil, fmt.Errorf("vibedb: invalid REFRESH MATERIALIZED VIEW descriptor")
		}
		prepared.refresh = tree.RefreshMaterializedView
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return nil, err
		}
		catalogTables, catalogViews, effGraphs := c.effectiveCatalogLocked()
		_, err := checkRefreshMatViewTarget(tree.RefreshMaterializedView, catalogTables, catalogViews, effGraphs.get(tree.RefreshMaterializedView.Name) != nil, isTableMatView)
		c.db.mu.RUnlock()
		if err != nil {
			return nil, err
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
			if err := validateAnalyzeTarget(tree.AnalyzeStmt.Table, tree.AnalyzeStmt.Pos, tree.AnalyzeStmt.Columns, viewExists, metaCopy, tableExists, false); err != nil {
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
	var oldMeta *viewMeta
	replacing := false
	if definition.OrReplace {
		if t, exists := d.tables.find(name); exists {
			return nil, wrongCreateOrReplaceViewObjectType(name, definition.Pos, t)
		}
		oldMeta, replacing = d.catalog.Views.find(name)
	} else {
		if _, exists := d.tables.find(name); exists {
			return nil, fmt.Errorf("%w: relation %q is a table", ErrViewExists, name)
		}
		if _, exists := d.catalog.PropertyGraphs.find(name); exists {
			return nil, fmt.Errorf("%w: relation %q is a property graph", ErrViewExists, name)
		}
		if _, exists := d.catalog.Sequences.find(name); exists {
			return nil, fmt.Errorf("%w: relation %q is a sequence", ErrViewExists, name)
		}
		if _, exists := d.catalog.Views.find(name); exists {
			if definition.IfNotExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrViewExists, name)
		}
	}
	if !replacing {
		if err := checkNewViewCount(definition.OrReplace, name, d.catalog.Views.len()+1); err != nil {
			return nil, err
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
	if replacing {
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
	meta := d.catalog.Views.get(drop.Name)
	exists, err := checkDropViewTarget(drop, d.tables, d.catalog.Views, d.catalog.PropertyGraphs.get(drop.Name) != nil, identityTable)
	if err != nil || !exists {
		return result{}, err
	}
	if dependent := firstDependentMatView(d.tables, drop.Name, true); dependent != "" {
		return nil, fmt.Errorf(
			"%w: view %q is required by materialized view %q; DROP dependent materialized views first",
			ErrDependentObjects, drop.Name, dependent,
		)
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

func firstDependentMatView(tables *nameTable[*table], name string, isView bool) string {
	if tables == nil {
		return ""
	}
	var best string
	for candidate, tbl := range tables.all {
		if tbl == nil || tbl.meta == nil || tbl.meta.MaterializedView == nil || candidate == name {
			continue
		}
		if best != "" && candidate >= best {
			continue
		}
		mv := tbl.meta.MaterializedView
		list := mv.TableDependencies
		if isView {
			list = mv.ViewDependencies
		}
		if slices.Contains(list, name) {
			best = candidate
		}
	}
	return best
}

func firstDependentMatViewLocked(t *tx, name string, isView bool) string {
	var best string
	t.forEachEffectiveTableLocked(func(candidate string, tbl *table) bool {
		if tbl == nil || tbl.meta == nil || tbl.meta.MaterializedView == nil || candidate == name {
			return true
		}
		if best != "" && candidate >= best {
			return true
		}
		mv := tbl.meta.MaterializedView
		list := mv.TableDependencies
		if isView {
			list = mv.ViewDependencies
		}
		if slices.Contains(list, name) {
			best = candidate
		}
		return true
	})
	return best
}

func checkViewsAndMatViewsForTableAlter(
	views *nameTable[*viewMeta],
	forEachTable func(func(name string, tbl *table) bool),
	tableName, verb, colPtr string,
) error {
	if colPtr == "" {
		if dep := firstDependentView(views, tableName, false); dep != "" {
			return fmt.Errorf("%w: cannot %s table %q because view %q depends on it", ErrDependentObjects, verb, tableName, dep)
		}
		var mvDep string
		forEachTable(func(candidate string, tbl *table) bool {
			if tbl == nil || tbl.meta == nil || tbl.meta.MaterializedView == nil || candidate == tableName {
				return true
			}
			if slices.Contains(tbl.meta.MaterializedView.TableDependencies, tableName) && (mvDep == "" || candidate < mvDep) {
				mvDep = candidate
			}
			return true
		})
		if mvDep != "" {
			return fmt.Errorf("%w: cannot %s table %q because materialized view %q depends on it", ErrDependentObjects, verb, tableName, mvDep)
		}
		return nil
	}
	colName, ok := unescapeTopLevelPointerKey(colPtr)
	if !ok {
		return nil
	}
	var viewDep string
	for candidate, meta := range views.all {
		if meta == nil || !slices.Contains(meta.TableDependencies, tableName) {
			continue
		}
		if viewDep != "" && candidate >= viewDep {
			continue
		}
		if viewQueryReferencesColumn(meta.Query, tableName, colName) {
			viewDep = candidate
		}
	}
	if viewDep != "" {
		return fmt.Errorf("%w: cannot %s column %q of table %q because view %q depends on it", ErrDependentObjects, verb, colName, tableName, viewDep)
	}
	var mvDep string
	forEachTable(func(candidate string, tbl *table) bool {
		if tbl == nil || tbl.meta == nil || tbl.meta.MaterializedView == nil || candidate == tableName {
			return true
		}
		if mvDep != "" && candidate >= mvDep {
			return true
		}
		mv := tbl.meta.MaterializedView
		if !slices.Contains(mv.TableDependencies, tableName) {
			return true
		}
		if viewQueryReferencesColumn(mv.Query, tableName, colName) {
			mvDep = candidate
		}
		return true
	})
	if mvDep != "" {
		return fmt.Errorf("%w: cannot %s column %q of table %q because materialized view %q depends on it", ErrDependentObjects, verb, colName, tableName, mvDep)
	}
	return nil
}

func viewQueryReferencesColumn(querySQL, tableName, colName string) bool {
	tree, err := sqlast.Parse(querySQL)
	if err != nil {
		return true
	}
	var visited []*sqlast.SelectStmt
	return selectReferencesColumn(tree, tableName, colName, &visited)
}

func selectReferencesColumn(st *sqlast.SelectStmt, tableName, colName string, visited *[]*sqlast.SelectStmt) bool {
	if st == nil || slices.Contains(*visited, st) {
		return false
	}
	*visited = append(*visited, st)
	if st.Set != nil && setExprReferencesColumn(st.Set.Root, tableName, colName, visited) {
		return true
	}
	for i := range st.From {
		ref := &st.From[i]
		if ref.Kind == sqlast.RelationDerived || ref.Kind == sqlast.RelationCTE {
			if selectReferencesColumn(ref.Query, tableName, colName, visited) {
				return true
			}
		}
		if on := ref.On; on != nil {
			if pathReferencesTableColumn(st, on.Left, tableName, colName) || pathReferencesTableColumn(st, on.Right, tableName, colName) {
				return true
			}
			for j := range on.Keys {
				if pathReferencesTableColumn(st, on.Keys[j].Left, tableName, colName) || pathReferencesTableColumn(st, on.Keys[j].Right, tableName, colName) {
					return true
				}
			}
			if on.Using && slices.Contains(on.UsingColumns, colName) {
				if ref.Kind == sqlast.RelationTable && ref.Name == tableName {
					return true
				}
				for j := range i {
					if st.From[j].Kind == sqlast.RelationTable && st.From[j].Name == tableName {
						return true
					}
				}
			}
		}
	}
	// Check bare SELECT-list paths (including wildcards * or alias.*),
	// aggregate ORDER BY paths, and window paths.
	for i := range st.Columns {
		col := &st.Columns[i]
		if p := col.Path; p != nil {
			if len(p.Segments) == 0 {
				if pathMatchesTable(st, p, tableName) {
					return true
				}
			} else if pathReferencesTableColumn(st, p, tableName, colName) {
				return true
			}
		}
		for j := range col.AggOrder {
			if pathReferencesTableColumn(st, col.AggOrder[j].Path, tableName, colName) {
				return true
			}
		}
		if w := col.Window; w != nil {
			if pathReferencesTableColumn(st, w.Argument, tableName, colName) {
				return true
			}
			for _, p := range w.Spec.PartitionBy {
				if pathReferencesTableColumn(st, p, tableName, colName) {
					return true
				}
			}
			for j := range w.Spec.OrderBy {
				if pathReferencesTableColumn(st, w.Spec.OrderBy[j].Path, tableName, colName) {
					return true
				}
			}
		}
	}
	for _, p := range st.GroupBy {
		if pathReferencesTableColumn(st, p, tableName, colName) {
			return true
		}
	}
	for i := range st.OrderBy {
		if pathReferencesTableColumn(st, st.OrderBy[i].Path, tableName, colName) {
			return true
		}
	}
	for i := range st.Windows {
		for _, p := range st.Windows[i].Spec.PartitionBy {
			if pathReferencesTableColumn(st, p, tableName, colName) {
				return true
			}
		}
		for j := range st.Windows[i].Spec.OrderBy {
			if pathReferencesTableColumn(st, st.Windows[i].Spec.OrderBy[j].Path, tableName, colName) {
				return true
			}
		}
	}
	found := false
	_ = sqlast.EachExpr(st, func(sc *sqlast.ScalarExpr) error {
		if !found && scalarReferencesTableColumn(st, sc, tableName, colName, visited) {
			found = true
		}
		return nil
	}, func(e *sqlast.Expr) error {
		if !found && exprReferencesTableColumn(st, e, tableName, colName, visited) {
			found = true
		}
		return nil
	})
	return found
}

func setExprReferencesColumn(expr *sqlast.SetExpr, tableName, colName string, visited *[]*sqlast.SelectStmt) bool {
	if expr == nil {
		return false
	}
	switch expr.Kind {
	case sqlast.SetSelectExpr, sqlast.SetTableExpr:
		return selectReferencesColumn(expr.Select, tableName, colName, visited)
	case sqlast.SetBinaryExpr:
		return setExprReferencesColumn(expr.Left, tableName, colName, visited) || setExprReferencesColumn(expr.Right, tableName, colName, visited)
	case sqlast.SetGroupExpr:
		return setExprReferencesColumn(expr.Child, tableName, colName, visited)
	default:
		return false
	}
}

func pathMatchesTable(st *sqlast.SelectStmt, p *sqlast.PathExpr, tableName string) bool {
	if p.Source >= 0 && p.Source < len(st.From) {
		ref := &st.From[p.Source]
		return ref.Kind == sqlast.RelationTable && ref.Name == tableName
	}
	for i := range st.From {
		if st.From[i].Kind == sqlast.RelationTable && st.From[i].Name == tableName {
			return true
		}
	}
	return false
}

func pathReferencesTableColumn(st *sqlast.SelectStmt, p *sqlast.PathExpr, tableName, colName string) bool {
	if p == nil || len(p.Segments) == 0 {
		return false
	}
	if p.MergedUsing != 0 {
		for i := range st.From {
			if st.From[i].Kind == sqlast.RelationTable && st.From[i].Name == tableName && !p.Segments[0].IsIndex && p.Segments[0].Key == colName {
				return true
			}
		}
		return false
	}
	if !pathMatchesTable(st, p, tableName) {
		return false
	}
	return !p.Segments[0].IsIndex && p.Segments[0].Key == colName
}

func exprReferencesTableColumn(st *sqlast.SelectStmt, e *sqlast.Expr, tableName, colName string, visited *[]*sqlast.SelectStmt) bool {
	if e == nil {
		return false
	}
	if pathReferencesTableColumn(st, e.Path, tableName, colName) || pathReferencesTableColumn(st, e.RightPath, tableName, colName) {
		return true
	}
	if e.Subquery != nil && selectReferencesColumn(e.Subquery, tableName, colName, visited) {
		return true
	}
	if scalarReferencesTableColumn(st, e.ScalarLeft, tableName, colName, visited) || scalarReferencesTableColumn(st, e.ScalarRight, tableName, colName, visited) {
		return true
	}
	for _, kid := range e.Kids {
		if exprReferencesTableColumn(st, kid, tableName, colName, visited) {
			return true
		}
	}
	return false
}

func scalarReferencesTableColumn(st *sqlast.SelectStmt, sc *sqlast.ScalarExpr, tableName, colName string, visited *[]*sqlast.SelectStmt) bool {
	if sc == nil {
		return false
	}
	if sc.Kind == sqlast.ScalarSubquery {
		return selectReferencesColumn(sc.Subquery(), tableName, colName, visited)
	}
	if sc.Kind == sqlast.ScalarPredicate {
		return exprReferencesTableColumn(st, sc.Predicate(), tableName, colName, visited)
	}
	if pathReferencesTableColumn(st, sc.Path, tableName, colName) {
		return true
	}
	if scalarReferencesTableColumn(st, sc.Left, tableName, colName, visited) ||
		scalarReferencesTableColumn(st, sc.Right, tableName, colName, visited) ||
		scalarReferencesTableColumn(st, sc.Else, tableName, colName, visited) {
		return true
	}
	for i := range sc.Whens {
		if exprReferencesTableColumn(st, sc.Whens[i].Predicate, tableName, colName, visited) ||
			scalarReferencesTableColumn(st, sc.Whens[i].Match, tableName, colName, visited) ||
			scalarReferencesTableColumn(st, sc.Whens[i].Result, tableName, colName, visited) {
			return true
		}
	}
	return false
}
