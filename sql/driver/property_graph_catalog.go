package driver

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

func checkCatalogPropertyGraphCount(count int) error {
	if count > maxCatalogPropertyGraphs {
		return fmt.Errorf("%w: maximum is %d", ErrTooManyPropertyGraphs, maxCatalogPropertyGraphs)
	}
	return nil
}

func propertyGraphMetaFromDef(def SessionGraphDefinition) *propertyGraphMeta {
	alias, where := SplitPropertyGraphPredicate(def.Predicate)
	return &propertyGraphMeta{
		Vertices:  strings.Clone(def.Vertices),
		Edges:     strings.Clone(def.Edges),
		VertexKey: strings.Clone(def.VertexKey),
		EdgeKey:   strings.Clone(def.EdgeKey),
		Source:    strings.Clone(def.Source),
		Target:    strings.Clone(def.Target),
		EdgeAlias: strings.Clone(alias),
		EdgeWhere: strings.Clone(where),
	}
}

func propertyGraphDefFromMeta(name string, m *propertyGraphMeta) SessionGraphDefinition {
	return SessionGraphDefinition{
		Name:      strings.Clone(name),
		Vertices:  strings.Clone(m.Vertices),
		Edges:     strings.Clone(m.Edges),
		VertexKey: strings.Clone(m.VertexKey),
		EdgeKey:   strings.Clone(m.EdgeKey),
		Source:    strings.Clone(m.Source),
		Target:    strings.Clone(m.Target),
		Predicate: JoinPropertyGraphPredicate(m.EdgeAlias, m.EdgeWhere),
	}
}

func propertyGraphInfoFromMeta(name string, m *propertyGraphMeta) PropertyGraphInfo {
	return PropertyGraphInfo{
		Name:      name,
		Vertices:  m.Vertices,
		Edges:     m.Edges,
		VertexKey: m.VertexKey,
		EdgeKey:   m.EdgeKey,
		Source:    m.Source,
		Target:    m.Target,
		EdgeAlias: m.EdgeAlias,
		EdgeWhere: m.EdgeWhere,
	}
}

func cmpPropertyGraphInfoName(a, b PropertyGraphInfo) int {
	return cmp.Compare(a.Name, b.Name)
}

func appendSortedGraphInfos[T any](dst []PropertyGraphInfo, graphs *nameTable[*T], build func(string, *T) PropertyGraphInfo) []PropertyGraphInfo {
	if graphs.len() == 0 {
		return dst
	}
	start := len(dst)
	if cap(dst)-len(dst) < graphs.len() {
		dst = slices.Grow(dst, graphs.len())
	}
	for name, g := range graphs.all {
		if g == nil {
			continue
		}
		dst = append(dst, build(name, g))
	}
	slices.SortFunc(dst[start:], cmpPropertyGraphInfoName)
	return dst
}

func propertyGraphInfoFromGraph(name string, p *propertyGraph) PropertyGraphInfo {
	alias, where := SplitPropertyGraphPredicate(p.Predicate)
	return PropertyGraphInfo{
		Name:      name,
		Vertices:  p.Vertices,
		Edges:     p.Edges,
		VertexKey: p.VertexKey,
		EdgeKey:   p.EdgeKey,
		Source:    p.Source,
		Target:    p.Target,
		EdgeAlias: alias,
		EdgeWhere: where,
	}
}

func appendCatalogPropertyGraphInfos(dst []PropertyGraphInfo, graphs *nameTable[*propertyGraphMeta]) []PropertyGraphInfo {
	return appendSortedGraphInfos(dst, graphs, propertyGraphInfoFromMeta)
}

func appendPropertyGraphInfos(dst []PropertyGraphInfo, graphs *nameTable[*propertyGraph]) []PropertyGraphInfo {
	return appendSortedGraphInfos(dst, graphs, propertyGraphInfoFromGraph)
}

func compilePropertyGraphFromMeta(name string, meta *propertyGraphMeta) (*propertyGraph, error) {
	if meta == nil {
		return nil, fmt.Errorf("vibedb: SQL catalog property graph %q has null metadata", name)
	}
	if err := validatePropertyGraphName(name); err != nil {
		return nil, err
	}
	if meta.Vertices == "" || meta.Edges == "" || meta.Source == "" || meta.Target == "" {
		return nil, fmt.Errorf("vibedb: SQL catalog property graph %q has incomplete metadata", name)
	}
	if (meta.EdgeAlias == "") != (meta.EdgeWhere == "") {
		return nil, fmt.Errorf("vibedb: SQL catalog property graph %q has invalid edge predicate metadata", name)
	}
	return propertyGraphFromDefinition(propertyGraphDefFromMeta(name, meta))
}

func appendSortedGraphNames(dst []string, graphs *nameTable[*propertyGraphMeta], keep func(*propertyGraphMeta) bool) []string {
	for name, meta := range graphs.all {
		if meta != nil && (keep == nil || keep(meta)) {
			dst = append(dst, name)
		}
	}
	slices.Sort(dst)
	return dst
}

func (p *propertyGraph) checkTables(v, e *table, checkMatView, revalidating bool) (graphIndexes, error) {
	if v == nil || e == nil {
		if revalidating {
			return graphIndexes{}, fmt.Errorf("vibedb: SQL catalog property graph %q references missing table", p.Name)
		}
		return graphIndexes{}, ErrTableNotFound
	}
	if checkMatView && (v.meta.isMaterializedView() || e.meta.isMaterializedView()) {
		if revalidating {
			return graphIndexes{}, fmt.Errorf("vibedb: SQL catalog property graph %q cannot reference a materialized view", p.Name)
		}
		return graphIndexes{}, errors.New("vibedb: a property graph requires base tables, not materialized views")
	}
	if v.isColumnar() || e.isColumnar() {
		if revalidating {
			return graphIndexes{}, fmt.Errorf("vibedb: SQL catalog property graph %q requires row-store tables", p.Name)
		}
		return graphIndexes{}, errors.New("vibedb: session graph needs row-store tables")
	}
	indexes, err := p.check(v.meta, e.meta)
	if err != nil {
		if revalidating {
			return graphIndexes{}, fmt.Errorf("vibedb: SQL catalog property graph %q: %w", p.Name, err)
		}
		return graphIndexes{}, err
	}
	if indexes.source == "" {
		if revalidating {
			return graphIndexes{}, fmt.Errorf("vibedb: SQL catalog property graph %q requires an exact index on %s%s", p.Name, p.Edges, p.Source)
		}
		return graphIndexes{}, fmt.Errorf("vibedb: create an exact index on %s%s for outgoing edges", p.Edges, p.Source)
	}
	return indexes, nil
}

func (p *propertyGraph) validateTables(tables *nameTable[*table], revalidating bool) error {
	_, e := tables.get(p.Vertices), tables.get(p.Edges)
	if _, err := p.checkTables(tables.get(p.Vertices), e, true, revalidating); err != nil {
		return err
	}
	if err := validateGraphPredicateSchema(p.Predicate, e.meta.Schema); err != nil {
		if revalidating {
			return fmt.Errorf("vibedb: SQL catalog property graph %q: %w", p.Name, err)
		}
		return err
	}
	return nil
}

func (d *database) validatePropertyGraphCatalog() error {
	if d.catalog.PropertyGraphs.len() == 0 {
		return nil
	}
	if err := checkCatalogPropertyGraphCount(d.catalog.PropertyGraphs.len()); err != nil {
		return err
	}
	if d.propertyGraphs == nil {
		d.propertyGraphs = newNameTable[*propertyGraph](d.catalog.PropertyGraphs.len())
	}
	var stackNames [8]string
	names := stackNames[:0]
	if d.catalog.PropertyGraphs.len() > len(stackNames) {
		names = make([]string, 0, d.catalog.PropertyGraphs.len())
	}
	names = appendSortedGraphNames(names, d.catalog.PropertyGraphs, nil)
	for _, name := range names {
		meta := d.catalog.PropertyGraphs.get(name)
		if _, exists := d.tables.find(name); exists {
			return fmt.Errorf("vibedb: SQL catalog relation %q is both a table and a property graph", name)
		}
		if _, exists := d.catalog.Views.find(name); exists {
			return fmt.Errorf("vibedb: SQL catalog relation %q is both a view and a property graph", name)
		}
		if _, exists := d.catalog.Sequences.find(name); exists {
			return fmt.Errorf("vibedb: SQL catalog relation %q is both a sequence and a property graph", name)
		}
		p, err := compilePropertyGraphFromMeta(name, meta)
		if err != nil {
			return fmt.Errorf("vibedb: revalidate SQL catalog property graph %q: %w", name, err)
		}
		if err := p.validateTables(d.tables, true); err != nil {
			return err
		}
		d.propertyGraphs.set(name, p)
	}
	return nil
}

func (c *conn) hasPersistentPropertyGraphs() bool {
	if c.memory != nil {
		return c.temps != nil && c.temps.propertyGraphs.len() != 0
	}
	if c.tx != nil && c.tx.ddl != nil && c.tx.ddl.propertyGraphsCloned {
		return c.tx.propertyGraphs.len() != 0
	}
	if c.tx != nil && c.tx.layoutEpoch != nil {
		return c.tx.layoutEpoch.propertyGraphs.len() != 0
	}
	if c.db != nil {
		if epoch := c.db.layoutEpoch.Load(); epoch != nil {
			return epoch.propertyGraphs.len() != 0
		}
	}
	return false
}

func anyGraphName(string) bool { return true }

// lookupPersistentPropertyGraphFast resolves a persistent graph without taking
// db.mu on the common autocommit or non-DDL transaction path.
func (c *conn) lookupPersistentPropertyGraphFast(ctx context.Context, name string) (*propertyGraph, *compiledPersistentGraph, *catalogLayoutEpoch, error) {
	if c.memory != nil {
		if c.temps == nil {
			return nil, nil, nil, nil
		}
		return c.temps.propertyGraphs.get(name), nil, nil, nil
	}
	if c.db == nil || c.pointExecution() != nil {
		return nil, nil, nil, nil
	}
	if c.tx != nil && c.tx.ddl != nil && c.tx.ddl.propertyGraphsCloned {
		meta := c.tx.propertyGraphs.get(name)
		if meta == nil {
			return nil, nil, nil, nil
		}
		p, err := compilePropertyGraphFromMeta(name, meta)
		return p, nil, nil, err
	}
	var epoch *catalogLayoutEpoch
	if c.tx != nil && c.tx.layoutEpoch != nil {
		epoch = c.tx.layoutEpoch
	} else {
		epoch = c.db.layoutEpoch.Load()
	}
	if epoch != nil {
		if compiled := epoch.compiledPropertyGraph(name); compiled != nil {
			return compiled.graph, compiled, epoch, nil
		}
		if epoch.propertyGraphs.get(name) == nil {
			return nil, nil, nil, nil
		}
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, nil, nil, err
	}
	p := c.db.propertyGraphs.get(name)
	c.db.mu.RUnlock()
	return p, nil, nil, nil
}

func (c *conn) lookupPersistentPropertyGraph(ctx context.Context, name string) (*propertyGraph, error) {
	p, _, _, err := c.lookupPersistentPropertyGraphFast(ctx, name)
	return p, err
}

func (c *conn) attachSessionGraphsIfNeeded() *sessionGraphs {
	if g := c.sessionGraphs(); g != nil {
		return g
	}
	if !c.hasPersistentPropertyGraphs() {
		return nil
	}
	g := &sessionGraphs{conn: c}
	if c.exec.Options.Graph == nil {
		c.exec.Options.Graph = new(query.GraphBinding)
	}
	c.exec.Options.Graph.Catalog = g
	return g
}

// PropertyGraphs returns all persistent property graphs visible to this session.
func (s *Session) PropertyGraphs(ctx context.Context) ([]PropertyGraphInfo, error) {
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	c := s.conn
	if c.memory != nil {
		if c.temps == nil {
			return nil, nil
		}
		return appendPropertyGraphInfos(nil, c.temps.propertyGraphs), nil
	}
	if c.db == nil {
		return nil, nil
	}
	if c.tx != nil && c.tx.ddl != nil && c.tx.ddl.propertyGraphsCloned {
		return appendCatalogPropertyGraphInfos(nil, c.tx.propertyGraphs), nil
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.RUnlock()
	if c.db.closed {
		return nil, ErrDatabaseClosed
	}
	if c.tx != nil && c.tx.layoutEpoch != nil {
		return appendCatalogPropertyGraphInfos(nil, c.tx.layoutEpoch.propertyGraphs), nil
	}
	return appendCatalogPropertyGraphInfos(nil, c.db.catalog.PropertyGraphs), nil
}

func (c *conn) execPropertyGraphDDL(ctx context.Context, src string, tree *sqlast.Statement) (result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return result{}, err
	}
	if tree.Kind == sqlast.KindCreatePropertyGraph && tree.CreatePropertyGraph.Temporary {
		return c.execSessionGraph(ctx, tree)
	}
	if tree.Kind == sqlast.KindDropPropertyGraph && tree.DropPropertyGraph != nil {
		if g := c.sessionGraphs(); g != nil && g.names.get(tree.DropPropertyGraph.Name) != nil {
			if c.inActiveTx() {
				return result{}, errors.New("vibedb: declare or drop a session graph outside a transaction")
			}
			g.names.remove(tree.DropPropertyGraph.Name)
			if g.names.len() == 0 && !c.hasPersistentPropertyGraphs() {
				c.releaseSessionGraphs()
			}
			return result{}, nil
		}
	}
	if c.memory != nil {
		return c.execMemoryPropertyGraphDDL(ctx, src, tree)
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return result{}, err
	}
	if c.tx != nil {
		return c.tx.execPropertyGraphDDL(ctx, src, tree)
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return result{}, err
	}
	defer c.db.mu.Unlock()
	if c.db.closed {
		return result{}, errors.New("vibedb: database is closed")
	}
	if err := c.db.settleCatalogLocked(); err != nil {
		return result{}, err
	}
	if tree.Kind == sqlast.KindDropPropertyGraph {
		return c.db.dropPropertyGraphLocked(ctx, tree.DropPropertyGraph)
	}
	return c.db.createPropertyGraphLocked(ctx, src, tree.CreatePropertyGraph)
}

func (c *conn) execMemoryPropertyGraphDDL(ctx context.Context, src string, tree *sqlast.Statement) (result, error) {
	tc := c.temps
	if tc.inTx && tc.txReadOnly {
		return result{}, ErrReadOnlyTransaction
	}
	if drop := tree.DropPropertyGraph; drop != nil {
		var tblKind string
		if tbl := tc.tables.get(drop.Name); tbl != nil {
			tblKind = tbl.objectKind()
		}
		skip, err := checkDropPropertyGraph(drop, tblKind, tc.views.get(drop.Name) != nil, tc.sequences.get(drop.Name) != nil, tc.propertyGraphs.get(drop.Name) != nil)
		if err != nil || skip {
			return result{}, err
		}
		tc.beforeWrite()
		tc.propertyGraphs.remove(drop.Name)
		tc.epoch++
		return result{}, nil
	}
	d := tree.CreatePropertyGraph
	if d.IfNotExists && tc.propertyGraphs.get(d.Name) != nil {
		return result{}, nil
	}
	if err := tc.checkPropertyGraphNameAvailable(d.Name, d.Pos); err != nil {
		return result{}, err
	}
	if err := checkCatalogPropertyGraphCount(tc.propertyGraphs.len() + 1); err != nil {
		return result{}, err
	}
	p, err := newPropertyGraph(d, src)
	if err != nil {
		return result{}, err
	}
	v, e := tc.tables.get(p.Vertices), tc.tables.get(p.Edges)
	if v == nil || e == nil {
		return result{}, ErrTableNotFound
	}
	if v.materialization != nil || e.materialization != nil {
		return result{}, errors.New("vibedb: a property graph requires base tables, not materialized views")
	}
	if _, err := p.check(v.meta, e.meta); err != nil {
		return result{}, err
	}
	if err := validateGraphPredicateSchema(p.Predicate, e.meta.Schema); err != nil {
		return result{}, err
	}
	tc.beforeWrite()
	if tc.propertyGraphs == nil {
		tc.propertyGraphs = newNameTable[*propertyGraph](0)
	}
	tc.propertyGraphs.set(p.Name, p)
	tc.epoch++
	return result{}, nil
}

func (tc *tempCatalog) checkPropertyGraphNameAvailable(name string, pos int) error {
	return checkPropertyGraphNameConflict(name, tc.propertyGraphs.get(name) != nil, tc.tables.get(name) != nil || tc.views.get(name) != nil || tc.sequences.get(name) != nil)
}

func checkPropertyGraphNameConflict(name string, graphExists, otherExists bool) error {
	if graphExists {
		return fmt.Errorf("%w: %q", ErrPropertyGraphExists, name)
	}
	if otherExists {
		return fmt.Errorf("%w: relation %q already exists", ErrPropertyGraphExists, name)
	}
	return nil
}

func checkDropPropertyGraph(drop *sqlast.DropPropertyGraphStmt, tableKind string, isView, isSeq, graphExists bool) (skip bool, err error) {
	if tableKind != "" {
		return false, wrongDropPropertyGraphObjectType(drop.Name, drop.Pos, tableKind)
	}
	if isView {
		return false, wrongDropPropertyGraphObjectType(drop.Name, drop.Pos, "view")
	}
	if isSeq {
		return false, wrongDropPropertyGraphObjectType(drop.Name, drop.Pos, "sequence")
	}
	if !graphExists {
		if drop.IfExists {
			return true, nil
		}
		return false, fmt.Errorf("%w: %q", ErrPropertyGraphNotFound, drop.Name)
	}
	return false, nil
}

func (t *tempTable) objectKind() string {
	if t != nil && t.materialization != nil {
		return "materialized view"
	}
	return "table"
}

func (d *database) createPropertyGraphLocked(ctx context.Context, src string, stmt *sqlast.CreatePropertyGraphStmt) (result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return result{}, err
	}
	if stmt.IfNotExists && d.catalog.PropertyGraphs.get(stmt.Name) != nil {
		return result{}, nil
	}
	if _, gExists := d.catalog.PropertyGraphs.find(stmt.Name); true {
		_, tExists := d.tables.find(stmt.Name)
		_, vExists := d.catalog.Views.find(stmt.Name)
		_, sExists := d.catalog.Sequences.find(stmt.Name)
		if err := checkPropertyGraphNameConflict(stmt.Name, gExists, tExists || vExists || sExists); err != nil {
			return result{}, err
		}
	}
	if err := checkCatalogPropertyGraphCount(d.catalog.PropertyGraphs.len() + 1); err != nil {
		return result{}, err
	}
	p, err := newPropertyGraph(stmt, src)
	if err != nil {
		return result{}, err
	}
	if err := p.validateTables(d.tables, false); err != nil {
		return result{}, err
	}
	meta := propertyGraphMetaFromDef(p.SessionGraphDefinition)
	if d.catalog.PropertyGraphs == nil {
		d.catalog.PropertyGraphs = newNameTable[*propertyGraphMeta](0)
	}
	if d.propertyGraphs == nil {
		d.propertyGraphs = newNameTable[*propertyGraph](0)
	}
	d.catalog.PropertyGraphs.set(p.Name, meta)
	d.propertyGraphs.set(p.Name, p)
	d.catalogWritePending = true
	if _, err := d.persistCatalogLocked(); err != nil {
		if !d.catalogWritePending {
			d.advanceLayoutEpochLocked()
			return result{}, err
		}
		d.catalog.PropertyGraphs.remove(p.Name)
		d.propertyGraphs.remove(p.Name)
		d.catalogWritePending = false
		return result{}, err
	}
	d.advanceLayoutEpochLocked()
	return result{}, nil
}

func (d *database) dropPropertyGraphLocked(ctx context.Context, drop *sqlast.DropPropertyGraphStmt) (result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return result{}, err
	}
	var tblKind string
	if tbl, exists := d.tables.find(drop.Name); exists {
		tblKind = tbl.objectKind()
	}
	oldMeta, exists := d.catalog.PropertyGraphs.find(drop.Name)
	skip, err := checkDropPropertyGraph(drop, tblKind, d.catalog.Views.get(drop.Name) != nil, d.catalog.Sequences.get(drop.Name) != nil, exists)
	if err != nil || skip {
		return result{}, err
	}
	oldGraph := d.propertyGraphs.get(drop.Name)
	d.catalog.PropertyGraphs.remove(drop.Name)
	d.propertyGraphs.remove(drop.Name)
	d.catalogWritePending = true
	if _, err := d.persistCatalogLocked(); err != nil {
		if !d.catalogWritePending {
			d.advanceLayoutEpochLocked()
			return result{}, err
		}
		d.catalog.PropertyGraphs.set(drop.Name, oldMeta)
		if oldGraph != nil {
			d.propertyGraphs.set(drop.Name, oldGraph)
		}
		d.catalogWritePending = false
		return result{}, err
	}
	d.advanceLayoutEpochLocked()
	return result{}, nil
}

func firstDependentGraph[T any](graphs *nameTable[*T], tableName string, endpoints func(*T) (string, string)) string {
	var first string
	for name, g := range graphs.all {
		if g == nil {
			continue
		}
		v, e := endpoints(g)
		if (v == tableName || e == tableName) && (first == "" || name < first) {
			first = name
		}
	}
	return first
}

func firstDependentPropertyGraph(graphs *nameTable[*propertyGraphMeta], tableName string) string {
	return firstDependentGraph(graphs, tableName, func(m *propertyGraphMeta) (string, string) {
		return m.Vertices, m.Edges
	})
}

func firstDependentMemoryPropertyGraph(graphs *nameTable[*propertyGraph], tableName string) string {
	return firstDependentGraph(graphs, tableName, func(p *propertyGraph) (string, string) {
		return p.Vertices, p.Edges
	})
}

func (d *database) firstDependentPropertyGraphLocked(tableName string) string {
	return firstDependentPropertyGraph(d.catalog.PropertyGraphs, tableName)
}

// A cascade must roll back the catalog metadata and its compiled graph
// together if the catalog write fails before publication.
type droppedPropertyGraph struct {
	name  string
	meta  *propertyGraphMeta
	graph *propertyGraph
}

func (d *database) dropDependentPropertyGraphsLocked(tableName string) []droppedPropertyGraph {
	var inline [8]string
	names := appendSortedGraphNames(inline[:0], d.catalog.PropertyGraphs, func(meta *propertyGraphMeta) bool {
		return meta.Vertices == tableName || meta.Edges == tableName
	})
	if len(names) == 0 {
		return nil
	}
	dropped := make([]droppedPropertyGraph, len(names))
	for i, name := range names {
		dropped[i] = droppedPropertyGraph{name: name, meta: d.catalog.PropertyGraphs.get(name), graph: d.propertyGraphs.get(name)}
		d.catalog.PropertyGraphs.remove(name)
		d.propertyGraphs.remove(name)
	}
	return dropped
}

func (d *database) restorePropertyGraphsLocked(dropped []droppedPropertyGraph) {
	for _, item := range dropped {
		d.catalog.PropertyGraphs.set(item.name, item.meta)
		if item.graph != nil {
			d.propertyGraphs.set(item.name, item.graph)
		}
	}
}

func (d *database) checkDropIndexPropertyGraphLocked(tableName, indexName string) error {
	if d.catalog.PropertyGraphs.len() == 0 {
		return nil
	}
	edge := d.tables.get(tableName)
	if edge == nil || edge.meta == nil {
		return nil
	}
	var stackNames [8]string
	names := appendSortedGraphNames(stackNames[:0], d.catalog.PropertyGraphs, func(meta *propertyGraphMeta) bool {
		return meta.Edges == tableName
	})
	if len(names) == 0 {
		return nil
	}
	for _, name := range names {
		meta := d.catalog.PropertyGraphs.get(name)
		hasOther := false
		for _, idx := range edge.meta.Indexes {
			if idx.Name == indexName {
				continue
			}
			if idx.Method == "" && len(idx.Paths) == 1 && idx.Paths[0] == meta.Source {
				hasOther = true
				break
			}
		}
		if !hasOther {
			return fmt.Errorf("%w: cannot drop index %q on table %q because property graph %q requires an exact index on %s", ErrDependentObjects, indexName, tableName, name, meta.Source)
		}
	}
	return nil
}

func checkPropertyGraphsForTableAlter(
	graphs *nameTable[*propertyGraphMeta],
	tableName string,
	action sqlast.AlterTableAction,
	colPtr string,
	proposedMeta *tableMeta,
	otherMeta func(name string) *tableMeta,
	requireSourceIndex bool,
) error {
	if graphs.len() == 0 {
		return nil
	}
	var stackNames [8]string
	names := appendSortedGraphNames(stackNames[:0], graphs, func(meta *propertyGraphMeta) bool {
		return meta.Vertices == tableName || meta.Edges == tableName
	})
	if len(names) == 0 {
		return nil
	}
	for _, name := range names {
		meta := graphs.get(name)
		if action == sqlast.AlterRenameTable {
			return fmt.Errorf("%w: cannot rename table %q because property graph %q depends on it", ErrDependentObjects, tableName, name)
		}
		if meta.Edges == tableName && (action == sqlast.AlterDropColumn || action == sqlast.AlterRenameColumn) && meta.EdgeWhere != "" {
			if PredicateReferencesColumn(meta.EdgeAlias, meta.EdgeWhere, colPtr) {
				return fmt.Errorf("%w: cannot alter column %q of table %q because property graph %q predicate depends on it", ErrDependentObjects, strings.TrimPrefix(colPtr, "/"), tableName, name)
			}
		}
		vMeta, eMeta := proposedMeta, proposedMeta
		if meta.Vertices != tableName {
			vMeta = otherMeta(meta.Vertices)
		}
		if meta.Edges != tableName {
			eMeta = otherMeta(meta.Edges)
		}
		if vMeta == nil || eMeta == nil {
			continue
		}
		p := &propertyGraph{SessionGraphDefinition: propertyGraphDefFromMeta(name, meta)}
		indexes, err := p.check(vMeta, eMeta)
		if err != nil {
			return fmt.Errorf("%w: cannot alter table %q because property graph %q depends on it: %v", ErrDependentObjects, tableName, name, err)
		}
		if requireSourceIndex && indexes.source == "" {
			return fmt.Errorf("%w: cannot alter table %q because property graph %q requires an exact index on %s%s", ErrDependentObjects, tableName, name, meta.Edges, meta.Source)
		}
	}
	return nil
}

// PredicateReferencesColumn reports whether an edge WHERE predicate references
// the column identified by JSON pointer colPtr.
func PredicateReferencesColumn(alias, expr, colPtr string) bool {
	if expr == "" || colPtr == "" {
		return false
	}
	colName := columnNameFromPointer(colPtr)
	sql := buildGraphPredicateSQL(alias, expr)
	tree, err := sqlast.Parse(sql)
	if err != nil {
		return true
	}
	return exprReferencesColumn(tree.Where, colName)
}

func exprReferencesColumn(e *sqlast.Expr, colName string) bool {
	if e == nil {
		return false
	}
	if graphPathReferencesColumn(e.Path, colName) || graphPathReferencesColumn(e.RightPath, colName) {
		return true
	}
	for _, k := range e.Kids {
		if exprReferencesColumn(k, colName) {
			return true
		}
	}
	if e.ScalarLeft != nil && scalarExprReferencesColumn(e.ScalarLeft, colName) {
		return true
	}
	if e.ScalarRight != nil && scalarExprReferencesColumn(e.ScalarRight, colName) {
		return true
	}
	return false
}

func scalarExprReferencesColumn(s *sqlast.ScalarExpr, colName string) bool {
	if s == nil {
		return false
	}
	if graphPathReferencesColumn(s.Path, colName) {
		return true
	}
	if scalarExprReferencesColumn(s.Left, colName) || scalarExprReferencesColumn(s.Right, colName) || scalarExprReferencesColumn(s.Else, colName) {
		return true
	}
	for i := range s.Whens {
		if exprReferencesColumn(s.Whens[i].Predicate, colName) || scalarExprReferencesColumn(s.Whens[i].Match, colName) || scalarExprReferencesColumn(s.Whens[i].Result, colName) {
			return true
		}
	}
	return false
}

func graphPathReferencesColumn(p *sqlast.PathExpr, colName string) bool {
	if p == nil || len(p.Segments) == 0 {
		return false
	}
	if !p.Segments[0].IsIndex && p.Segments[0].Key == colName {
		return true
	}
	return len(p.Segments) >= 2 && !p.Segments[1].IsIndex && p.Segments[1].Key == colName
}

func wrongDropPropertyGraphObjectType(name string, pos int, actual string) error {
	hint := "use DROP TABLE to remove a table"
	switch actual {
	case "view":
		hint = "use DROP VIEW to remove a view"
	case "materialized view":
		hint = "use DROP MATERIALIZED VIEW to remove a materialized view"
	case "sequence":
		hint = "use DROP SEQUENCE to remove a sequence"
	}
	return &wrongObjectTypeError{
		operation: "DROP PROPERTY GRAPH",
		name:      name,
		actual:    actual,
		expected:  "property graph",
		hint:      hint,
		pos:       pos,
	}
}

func wrongPropertyGraphObjectType(operation, name string, pos int) error {
	return &wrongObjectTypeError{
		operation: operation,
		name:      name,
		actual:    "property graph",
		expected:  "table",
		hint:      "use DROP PROPERTY GRAPH to remove a property graph",
		pos:       pos,
	}
}

// tx property graph DDL mirrors view DDL inside transactions and savepoints.
func (t *tx) recordBasePropertyGraphLocked(name string) {
	ddl := t.ensureDDLState()
	rec := ddl.graphs.getOrAdd(name)
	if rec.flags&ddlGraphHasBase != 0 {
		return
	}
	rec.flags |= ddlGraphHasBase
	if t.layoutEpoch != nil {
		rec.base = t.layoutEpoch.propertyGraphs.get(name)
		return
	}
	rec.base = t.conn.db.catalog.PropertyGraphs.get(name)
}

func (t *tx) ensurePropertyGraphsClonedLocked() *nameTable[*propertyGraphMeta] {
	ddl := t.ensureDDLState()
	if ddl.propertyGraphsCloned {
		return t.propertyGraphs
	}
	base := t.conn.db.catalog.PropertyGraphs
	if t.layoutEpoch != nil {
		base = t.layoutEpoch.propertyGraphs
	}
	t.propertyGraphs = base.clone()
	if t.propertyGraphs == nil {
		t.propertyGraphs = newNameTable[*propertyGraphMeta](0)
	}
	ddl.propertyGraphsCloned = true
	return t.propertyGraphs
}

func (t *tx) effectivePropertyGraphsLocked() *nameTable[*propertyGraphMeta] {
	if t.ddl != nil && t.ddl.propertyGraphsCloned {
		return t.propertyGraphs
	}
	if t.layoutEpoch != nil {
		return t.layoutEpoch.propertyGraphs
	}
	return t.conn.db.catalog.PropertyGraphs
}

func (t *tx) execPropertyGraphDDL(ctx context.Context, src string, tree *sqlast.Statement) (result, error) {
	if t.refusesWrites() {
		return result{}, ErrReadOnlyTransaction
	}
	if err := contextCheckpoint(ctx); err != nil {
		return result{}, err
	}
	if err := lockContext(ctx, &t.conn.db.mu); err != nil {
		return result{}, err
	}
	defer t.conn.db.mu.Unlock()
	if t.conn.db.closed {
		return result{}, errors.New("vibedb: database is closed")
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		return result{}, err
	}
	effTables := t.effectiveTablesLocked()
	effGraphs := t.effectivePropertyGraphsLocked()
	effViews := t.views
	if t.ddl == nil || !t.ddl.viewsCloned {
		if t.layoutEpoch != nil {
			effViews = t.layoutEpoch.views
		} else {
			effViews = t.conn.db.catalog.Views
		}
	}
	if drop := tree.DropPropertyGraph; drop != nil {
		var tblKind string
		if tbl, exists := effTables.find(drop.Name); exists {
			tblKind = tbl.objectKind()
		}
		skip, err := checkDropPropertyGraph(drop, tblKind, effViews.get(drop.Name) != nil, t.effectiveSequenceExistsLocked(drop.Name), effGraphs.get(drop.Name) != nil)
		if err != nil || skip {
			return result{}, err
		}
		t.recordBasePropertyGraphLocked(drop.Name)
		graphs := t.ensurePropertyGraphsClonedLocked()
		graphs.remove(drop.Name)
		t.ddl.markGraphDropped(drop.Name)
		t.ddl.opCount++
		return result{}, nil
	}
	stmt := tree.CreatePropertyGraph
	if stmt.IfNotExists && effGraphs.get(stmt.Name) != nil {
		return result{}, nil
	}
	if err := checkPropertyGraphNameConflict(stmt.Name, effGraphs.get(stmt.Name) != nil, effTables.get(stmt.Name) != nil || effViews.get(stmt.Name) != nil || t.effectiveSequenceExistsLocked(stmt.Name)); err != nil {
		return result{}, err
	}
	if err := checkCatalogPropertyGraphCount(effGraphs.len() + 1); err != nil {
		return result{}, err
	}
	p, err := newPropertyGraph(stmt, src)
	if err != nil {
		return result{}, err
	}
	if err := p.validateTables(effTables, false); err != nil {
		return result{}, err
	}
	t.recordBasePropertyGraphLocked(p.Name)
	t.recordBaseTableLocked(p.Vertices)
	t.recordBaseTableLocked(p.Edges)
	graphs := t.ensurePropertyGraphsClonedLocked()
	graphs.set(p.Name, propertyGraphMetaFromDef(p.SessionGraphDefinition))
	t.ddl.markGraphCreated(p.Name)
	t.ddl.opCount++
	return result{}, nil
}
