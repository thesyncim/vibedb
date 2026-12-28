package driver

import (
	"context"
	"database/sql/driver"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// Memory sessions are single-consumer. The view catalog is stable throughout
// preparation, but definitions can change before a prepared plan executes.
func (s *stmt) expandMemoryViews(ctx context.Context, src string) error {
	views := s.conn.temps.views
	if err := wrongViewTableTarget(s.tree, views); err != nil {
		return err
	}
	if err := rejectUnexpandedDMLViewReferences(src, s.tree, views); err != nil {
		return err
	}
	tree := s.tree.Select
	if s.tree.Kind == sqlast.KindInsert {
		tree = s.tree.Insert.Source
	}
	if tree == nil {
		return nil
	}
	deps, err := s.conn.expandPreparedViewsFromCatalog(ctx, src, tree, views)
	if err != nil {
		return err
	}
	if len(deps) != 0 {
		s.views = &preparedViewState{dependencies: deps}
	}
	return nil
}

func (s *stmt) validateMemoryViews(ctx context.Context) error {
	if target, ok := tableTargetRequiringBaseRelation(s.tree); ok && s.tree.Kind != sqlast.KindCreateIndex && s.tree.Kind != sqlast.KindDropIndex {
		if tbl, _, _ := s.conn.temps.lookup(target.name); tbl != nil && tbl.materialization != nil {
			return &wrongObjectTypeError{operation: target.operation, name: target.name, actual: "materialized view", expected: "table", hint: "use REFRESH or DROP MATERIALIZED VIEW", pos: target.pos}
		}
	}
	if s.views != nil {
		if err := s.validatePreparedViewDependencies(ctx); err != nil {
			return err
		}
	}
	if err := wrongMemoryPropertyGraphTableTarget(s.tree, s.conn.temps.propertyGraphs); err != nil {
		return err
	}
	views := s.conn.temps.views
	if views.len() == 0 || s.tree.Kind == sqlast.KindSelect {
		return nil
	}
	if err := wrongViewTableTarget(s.tree, views); err != nil {
		return err
	}
	return rejectReboundPreparedDMLViewReferences(s.tree, views)
}

func (tc *tempCatalog) checkMatViewDependents(name string, view bool) error {
	for _, tbl := range tc.tables.all {
		if def := tbl.materialization; def != nil && ((view && slices.Contains(def.ViewDependencies, name)) || (!view && slices.Contains(def.TableDependencies, name))) {
			return fmt.Errorf("%w: %q is required by materialized view %q", ErrDependentObjects, name, tbl.name)
		}
	}
	return nil
}

func (tc *tempCatalog) checkViewDependents(name string, view bool) error {
	if err := tc.checkMatViewDependents(name, view); err != nil {
		return err
	}
	if dep := firstDependentView(tc.views, name, view); dep != "" {
		return fmt.Errorf("%w: %q is required by view %q", ErrDependentObjects, name, dep)
	}
	return nil
}

func (c *conn) execMemoryView(ctx context.Context, ddl *preparedViewDDL) (driver.Result, error) {
	tc := c.temps
	if ddl.analyze != nil {
		return nil, c.analyzeMemoryTarget(ddl.analyze)
	}
	if refresh := ddl.refresh; refresh != nil {
		tbl := tc.tables.get(refresh.Name)
		if tc.views.get(refresh.Name) != nil {
			return nil, wrongRefreshMaterializedViewObjectType(refresh.Name, refresh.Pos, "view")
		}
		if tc.propertyGraphs.get(refresh.Name) != nil {
			return nil, wrongPropertyGraphObjectType("REFRESH MATERIALIZED VIEW", refresh.Name, refresh.Pos)
		}
		if tbl == nil {
			return nil, fmt.Errorf("%w: %q", ErrMaterializedViewNotFound, refresh.Name)
		}
		if tbl.materialization == nil {
			return nil, wrongRefreshMaterializedViewObjectType(refresh.Name, refresh.Pos, "table")
		}
		return c.publishMemoryMaterialization(ctx, ddl, tbl.name, tbl.materialization, refresh.WithNoData, tbl)
	}
	if drop := ddl.drop; drop != nil {
		if drop.Materialized {
			tbl := tc.tables.get(drop.Name)
			if tc.views.get(drop.Name) != nil {
				return nil, wrongDropMaterializedViewObjectType(drop.Name, drop.Pos, "view")
			}
			if tc.propertyGraphs.get(drop.Name) != nil {
				return nil, wrongPropertyGraphObjectType("DROP MATERIALIZED VIEW", drop.Name, drop.Pos)
			}
			if tbl == nil {
				if drop.IfExists {
					return result{}, nil
				}
				return nil, fmt.Errorf("%w: %q", ErrMaterializedViewNotFound, drop.Name)
			}
			if tbl.materialization == nil {
				return nil, wrongDropMaterializedViewObjectType(drop.Name, drop.Pos, "table")
			}
			if err := tc.checkViewDependents(drop.Name, false); err != nil {
				return nil, err
			}
			tc.tables.remove(drop.Name)
			tc.epoch++
			return result{}, nil
		}
		if tbl := tc.tables.get(drop.Name); tbl != nil {
			return nil, wrongDropViewObjectType(drop.Name, drop.Pos, tbl.asTableWrapper())
		}
		if tc.propertyGraphs.get(drop.Name) != nil {
			return nil, wrongDropViewPropertyGraphObjectType(drop.Name, drop.Pos)
		}
		if tc.views.get(drop.Name) == nil {
			if drop.IfExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrViewNotFound, drop.Name)
		}
		if err := tc.checkViewDependents(drop.Name, true); err != nil {
			return nil, err
		}
		tc.views.remove(drop.Name)
		tc.epoch++
		return result{}, nil
	}

	def := ddl.create
	name := def.Name
	if err := validateCatalogTableName(name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE VIEW: %w", err)
	}
	if def.Materialized && (tc.tables.get(name) != nil || tc.views.get(name) != nil || tc.sequences.get(name) != nil || tc.propertyGraphs.get(name) != nil) {
		if tbl := tc.tables.get(name); tbl != nil && tbl.materialization != nil && def.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrMaterializedViewExists, name)
	}
	if tbl := tc.tables.get(name); tbl != nil && def.OrReplace {
		return nil, wrongCreateOrReplaceViewObjectType(name, def.Pos, tbl.asTableWrapper())
	}
	if def.OrReplace && tc.propertyGraphs.get(name) != nil {
		return nil, wrongPropertyGraphObjectType("CREATE OR REPLACE VIEW", name, def.Pos)
	}
	if tc.tables.get(name) != nil || tc.sequences.get(name) != nil || tc.propertyGraphs.get(name) != nil {
		if tc.propertyGraphs.get(name) != nil {
			return nil, fmt.Errorf("%w: relation %q is a property graph", ErrViewExists, name)
		}
		return nil, fmt.Errorf("%w: relation %q already exists", ErrViewExists, name)
	}
	oldMeta, replacing := tc.views.find(name)
	if replacing && !def.OrReplace {
		if def.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrViewExists, name)
	}
	if !replacing {
		if err := checkCatalogViewCount(tc.views.len() + 1); err != nil {
			return nil, err
		}
	}

	meta, err := buildViewMeta(ctx, c.exec.Options.Cancel, name, def.QuerySQL, def.Columns, tc.views, tc.tables, def.QueryPos)
	if err != nil {
		return nil, err
	}
	for _, dep := range meta.TableDependencies {
		if tc.tables.get(dep).onCommit == sqlast.OnCommitDrop {
			return nil, fmt.Errorf("%w: table %q will be dropped on commit", ErrDependentObjects, dep)
		}
	}
	if def.Materialized {
		return c.publishMemoryMaterialization(ctx, ddl, name, meta, def.WithNoData, nil)
	}
	var dependents []namedMetaEntry[*viewMeta]
	if replacing {
		dependents, err = revalidateShadowDependentViews(ctx, c.exec.Options.Cancel, name, meta, tc.views, tc.tables)
		if err = validateReplaceViewColumns(name, oldMeta.Outputs, meta.Outputs, err); err != nil {
			return nil, err
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	// Immutable metadata pointers double as prepared-statement generations.
	// Publish only after every dependent definition validated successfully.
	if tc.views == nil {
		tc.views = newNameTable[*viewMeta](0)
	}
	tc.views.set(strings.Clone(name), meta)
	for _, dep := range dependents {
		tc.views.set(dep.name, dep.val)
	}
	tc.epoch++
	return result{}, nil
}

// Refresh builds an independent replacement. Until validation succeeds,
// readers and transaction snapshots retain the previous materialization.
func (c *conn) publishMemoryMaterialization(ctx context.Context, ddl *preparedViewDDL, name string, def *viewMeta, noData bool, old *tempTable) (driver.Result, error) {
	if ddl.refreshScratch == nil || ddl.refreshEpoch != c.temps.epoch {
		ddl.refreshScratch = &memoryRefresh{keys: make([][]byte, len(def.Outputs))}
		for i, col := range def.Outputs {
			ddl.refreshScratch.keys[i] = appendJSONString(nil, col)
		}
	}
	work := ddl.refreshScratch
	next := work.spare
	work.spare = nil
	if next == nil {
		next = &tempTable{name: name, materialization: def, meta: &tableMeta{MaterializedView: &materializedViewMeta{Query: def.Query, Columns: def.Columns, Outputs: def.Outputs}}, syntheticPK: true}
	}
	next.meta.MaterializedView.Populated = !noData
	if old != nil {
		next.meta.Indexes = old.meta.Indexes
	}
	count := 0
	if !noData {
		if ddl.refreshPlan == nil || ddl.refreshEpoch != c.temps.epoch {
			if ddl.refreshPlan != nil {
				_ = ddl.refreshPlan.Close()
				ddl.refreshPlan = nil
			}
			plan, err := c.prepareContext(ctx, def.Query)
			if err != nil {
				return nil, err
			}
			ddl.refreshPlan, ddl.refreshEpoch = plan, c.temps.epoch
		}
		var err error
		if count, err = work.fill(ctx, ddl.refreshPlan, next); err != nil {
			return nil, err
		}
	}
	next.rows.rewind(count)
	meta := next.meta
	if len(meta.Indexes) > 0 {
		if err := next.validateUniqueIndexOverDocs(meta.Indexes, &next.rows); err != nil {
			return nil, err
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if old != nil {
		if m := c.memory; m != nil && m.refreshing {
			if c.exec.Options.Cancel.Canceled() {
				return nil, query.ErrCanceled
			}
			if err := m.schemaJob.Publish(ctx, uint64(count)); err != nil {
				return nil, err
			}
		} else if err := dbjob.Publish(ctx, uint64(count)); err != nil {
			return nil, err
		}
	}
	if slices.ContainsFunc(c.temps.readSet, func(t query.NamedSnapshot) bool { return t.Name == name }) {
		c.temps.readSet = nil
	}
	c.temps.tables.set(name, next)
	// A refresh changes rows only. CREATE, DROP and transaction restore
	// change the schema epoch and force a fresh plan on the next execution.
	if old == nil {
		c.temps.epoch++
	}
	// Transaction snapshots share immutable document bytes. Recycle a
	// displaced table only outside transactions and within a small budget.
	if old != nil && !c.temps.inTx && old.reusableRefreshTable() {
		old.rows.heap = nil
		work.spare = old
	}
	return result{affected: int64(count)}, nil
}

// A prepared refresh alternates between the published rows and a private
// staging table. A failed refresh discards staging and leaves readers intact.
type memoryRefresh struct {
	keys  [][]byte
	spare *tempTable

	drain rowDrain
	conn  *conn
	into  *tempTable // while it fills
	row   int
	key   []byte
}

func (t *tempTable) reusableRefreshTable() bool {
	if cap(t.rows.order) > 4096 {
		return false
	}
	budget := 256 << 10
	for _, page := range t.rows.pages {
		budget -= cap(page.data)
		if budget < 0 {
			return false
		}
	}
	return true
}

func (w *memoryRefresh) fill(ctx context.Context, plan *stmt, t *tempTable) (int, error) {
	if len(plan.query.Columns()) != len(w.keys) {
		return 0, fmt.Errorf("vibedb: materialized view column count changed")
	}
	w.conn, w.into, w.row = plan.conn, t, 0
	defer func() { w.conn, w.into = nil, nil }()
	if err := w.drain.run(ctx, plan, w); err != nil {
		return 0, err
	}
	return w.row, nil
}

func (w *memoryRefresh) consume(cursor *query.Cursor) error {
	if m := w.conn.memory; m != nil && m.refreshing && m.stopRefresh.Load() {
		return context.Canceled
	}
	t := w.into
	if w.row == t.rows.count {
		w.key = appendMatViewRowKey(w.key[:0], uint64(w.row))
		t.rows.insert(string(w.key), appendMaterializedRow(nil, cursor, w.keys))
	} else {
		t.rows.replace(w.row, appendMaterializedRow(t.rows.value(t.rows.order[w.row])[:0], cursor, w.keys), true)
	}
	w.row++
	return nil
}

// Memory tables keep exact row counts, which the planner reads directly,
// so ANALYZE has no statistics to collect. It still checks its target and
// refuses what the file catalog refuses.
func (c *conn) analyzeMemoryTarget(analyze *sqlast.AnalyzeStmt) error {
	tc := c.temps
	if tc.inTx {
		return ErrDDLInTransaction
	}
	if analyze.Table == "" {
		return nil
	}
	if tc.views.get(analyze.Table) != nil {
		return &wrongObjectTypeError{
			operation: "ANALYZE",
			name:      analyze.Table,
			actual:    "view",
			expected:  "table",
			hint:      "ordinary views have no physical storage to analyze",
			pos:       analyze.Pos,
		}
	}
	tbl := tc.tables.get(analyze.Table)
	if tbl == nil {
		return fmt.Errorf("%w: %q", ErrTableNotFound, analyze.Table)
	}
	if tbl.meta.isUnpopulatedMatView() {
		return fmt.Errorf(
			"%w: %q; run REFRESH MATERIALIZED VIEW before ANALYZE",
			ErrMaterializedViewNotPopulated, analyze.Table,
		)
	}
	return validateAnalyzeColumns(analyze.Table, tbl.meta, analyze.Columns)
}
