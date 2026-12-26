package driver

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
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

func appendCatalogPropertyGraphInfos(dst []PropertyGraphInfo, graphs map[string]*propertyGraphMeta) []PropertyGraphInfo {
	if len(graphs) == 0 {
		return dst
	}
	start := len(dst)
	if cap(dst)-len(dst) < len(graphs) {
		dst = slices.Grow(dst, len(graphs))
	}
	for name, meta := range graphs {
		if meta == nil {
			continue
		}
		dst = append(dst, propertyGraphInfoFromMeta(name, meta))
	}
	slices.SortFunc(dst[start:], func(a, b PropertyGraphInfo) int { return cmp.Compare(a.Name, b.Name) })
	return dst
}

func appendPropertyGraphInfos(dst []PropertyGraphInfo, graphs map[string]*propertyGraph) []PropertyGraphInfo {
	if len(graphs) == 0 {
		return dst
	}
	start := len(dst)
	if cap(dst)-len(dst) < len(graphs) {
		dst = slices.Grow(dst, len(graphs))
	}
	for name, p := range graphs {
		if p == nil {
			continue
		}
		alias, where := SplitPropertyGraphPredicate(p.Predicate)
		dst = append(dst, PropertyGraphInfo{
			Name:      name,
			Vertices:  p.Vertices,
			Edges:     p.Edges,
			VertexKey: p.VertexKey,
			EdgeKey:   p.EdgeKey,
			Source:    p.Source,
			Target:    p.Target,
			EdgeAlias: alias,
			EdgeWhere: where,
		})
	}
	slices.SortFunc(dst[start:], func(a, b PropertyGraphInfo) int { return cmp.Compare(a.Name, b.Name) })
	return dst
}

func propertyGraphInfosFromMap(graphs map[string]*propertyGraph) []PropertyGraphInfo {
	return appendPropertyGraphInfos(nil, graphs)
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

func (d *database) validatePropertyGraphCatalog() error {
	if len(d.catalog.PropertyGraphs) == 0 {
		return nil
	}
	if err := checkCatalogPropertyGraphCount(len(d.catalog.PropertyGraphs)); err != nil {
		return err
	}
	if d.propertyGraphs == nil {
		d.propertyGraphs = make(map[string]*propertyGraph, len(d.catalog.PropertyGraphs))
	}
	var stackNames [8]string
	names := stackNames[:0]
	if len(d.catalog.PropertyGraphs) > len(stackNames) {
		names = make([]string, 0, len(d.catalog.PropertyGraphs))
	}
	for name := range d.catalog.PropertyGraphs {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		meta := d.catalog.PropertyGraphs[name]
		if _, exists := d.tables[name]; exists {
			return fmt.Errorf("vibedb: SQL catalog relation %q is both a table and a property graph", name)
		}
		if _, exists := d.catalog.Views[name]; exists {
			return fmt.Errorf("vibedb: SQL catalog relation %q is both a view and a property graph", name)
		}
		if _, exists := d.catalog.Sequences[name]; exists {
			return fmt.Errorf("vibedb: SQL catalog relation %q is both a sequence and a property graph", name)
		}
		p, err := compilePropertyGraphFromMeta(name, meta)
		if err != nil {
			return fmt.Errorf("vibedb: revalidate SQL catalog property graph %q: %w", name, err)
		}
		v, e := d.tables[p.Vertices], d.tables[p.Edges]
		if v == nil || e == nil {
			return fmt.Errorf("vibedb: SQL catalog property graph %q references missing table", name)
		}
		if v.meta.isMaterializedView() || e.meta.isMaterializedView() {
			return fmt.Errorf("vibedb: SQL catalog property graph %q cannot reference a materialized view", name)
		}
		if v.isColumnar() || e.isColumnar() {
			return fmt.Errorf("vibedb: SQL catalog property graph %q requires row-store tables", name)
		}
		indexes, err := p.check(v.meta, e.meta)
		if err != nil {
			return fmt.Errorf("vibedb: SQL catalog property graph %q: %w", name, err)
		}
		if indexes.source == "" {
			return fmt.Errorf("vibedb: SQL catalog property graph %q requires an exact index on %s%s", name, p.Edges, p.Source)
		}
		d.propertyGraphs[name] = p
	}
	return nil
}

func (c *conn) hasPersistentPropertyGraphs() bool {
	if c.memory != nil {
		return c.temps != nil && len(c.temps.propertyGraphs) != 0
	}
	if c.tx != nil && c.tx.ddl != nil && c.tx.ddl.propertyGraphsCloned {
		return len(c.tx.propertyGraphs) != 0
	}
	if c.tx != nil && c.tx.layoutEpoch != nil {
		return len(c.tx.layoutEpoch.propertyGraphs) != 0
	}
	if c.db != nil {
		if epoch := c.db.layoutEpoch.Load(); epoch != nil {
			return len(epoch.propertyGraphs) != 0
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
		return c.temps.propertyGraphs[name], nil, nil, nil
	}
	if c.db == nil || c.pointRead != nil {
		return nil, nil, nil, nil
	}
	if c.tx != nil && c.tx.ddl != nil && c.tx.ddl.propertyGraphsCloned {
		meta := c.tx.propertyGraphs[name]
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
		if compiled := epoch.compiledPropertyGraphs[name]; compiled != nil {
			return compiled.graph, compiled, epoch, nil
		}
		if epoch.propertyGraphs[name] == nil {
			return nil, nil, nil, nil
		}
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return nil, nil, nil, err
	}
	p := c.db.propertyGraphs[name]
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
		return propertyGraphInfosFromMap(c.temps.propertyGraphs), nil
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
		if g := c.sessionGraphs(); g != nil && g.names[tree.DropPropertyGraph.Name] != nil {
			if c.inActiveTx() {
				return result{}, errors.New("vibedb: declare or drop a session graph outside a transaction")
			}
			delete(g.names, tree.DropPropertyGraph.Name)
			if len(g.names) == 0 && !c.hasPersistentPropertyGraphs() {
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
		if tbl := tc.tables[drop.Name]; tbl != nil {
			return result{}, wrongDropPropertyGraphObjectType(drop.Name, drop.Pos, memoryTableObjectKind(tbl))
		}
		if tc.views[drop.Name] != nil {
			return result{}, wrongDropPropertyGraphObjectType(drop.Name, drop.Pos, "view")
		}
		if tc.sequences[drop.Name] != nil {
			return result{}, wrongDropPropertyGraphObjectType(drop.Name, drop.Pos, "sequence")
		}
		if tc.propertyGraphs[drop.Name] == nil {
			if drop.IfExists {
				return result{}, nil
			}
			return result{}, fmt.Errorf("%w: %q", ErrPropertyGraphNotFound, drop.Name)
		}
		tc.beforeWrite()
		delete(tc.propertyGraphs, drop.Name)
		tc.epoch++
		return result{}, nil
	}
	d := tree.CreatePropertyGraph
	if d.IfNotExists && tc.propertyGraphs[d.Name] != nil {
		return result{}, nil
	}
	if err := checkMemoryPropertyGraphNameAvailable(tc, d.Name, d.Pos); err != nil {
		return result{}, err
	}
	if err := checkCatalogPropertyGraphCount(len(tc.propertyGraphs) + 1); err != nil {
		return result{}, err
	}
	p, err := newPropertyGraph(d, src)
	if err != nil {
		return result{}, err
	}
	v, e := tc.tables[p.Vertices], tc.tables[p.Edges]
	if v == nil || e == nil {
		return result{}, ErrTableNotFound
	}
	if v.materialization != nil || e.materialization != nil {
		return result{}, errors.New("vibedb: a property graph requires base tables, not materialized views")
	}
	if _, err := p.check(v.meta, e.meta); err != nil {
		return result{}, err
	}
	tc.beforeWrite()
	if tc.propertyGraphs == nil {
		tc.propertyGraphs = make(map[string]*propertyGraph)
	}
	tc.propertyGraphs[p.Name] = p
	tc.epoch++
	return result{}, nil
}

func checkMemoryPropertyGraphNameAvailable(tc *tempCatalog, name string, pos int) error {
	if tc.propertyGraphs[name] != nil {
		return fmt.Errorf("%w: %q", ErrPropertyGraphExists, name)
	}
	if tc.tables[name] != nil || tc.views[name] != nil || tc.sequences[name] != nil {
		return fmt.Errorf("%w: relation %q already exists", ErrPropertyGraphExists, name)
	}
	return nil
}

func memoryTableObjectKind(t *tempTable) string {
	if t != nil && t.materialization != nil {
		return "materialized view"
	}
	return "table"
}

func (d *database) createPropertyGraphLocked(ctx context.Context, src string, stmt *sqlast.CreatePropertyGraphStmt) (result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return result{}, err
	}
	if stmt.IfNotExists && d.catalog.PropertyGraphs[stmt.Name] != nil {
		return result{}, nil
	}
	if _, exists := d.catalog.PropertyGraphs[stmt.Name]; exists {
		return result{}, fmt.Errorf("%w: %q", ErrPropertyGraphExists, stmt.Name)
	}
	if _, exists := d.tables[stmt.Name]; exists {
		return result{}, fmt.Errorf("%w: relation %q already exists", ErrPropertyGraphExists, stmt.Name)
	}
	if _, exists := d.catalog.Views[stmt.Name]; exists {
		return result{}, fmt.Errorf("%w: relation %q already exists", ErrPropertyGraphExists, stmt.Name)
	}
	if _, exists := d.catalog.Sequences[stmt.Name]; exists {
		return result{}, fmt.Errorf("%w: relation %q already exists", ErrPropertyGraphExists, stmt.Name)
	}
	if err := checkCatalogPropertyGraphCount(len(d.catalog.PropertyGraphs) + 1); err != nil {
		return result{}, err
	}
	p, err := newPropertyGraph(stmt, src)
	if err != nil {
		return result{}, err
	}
	v, e := d.tables[p.Vertices], d.tables[p.Edges]
	if v == nil || e == nil {
		return result{}, ErrTableNotFound
	}
	if v.meta.isMaterializedView() || e.meta.isMaterializedView() {
		return result{}, errors.New("vibedb: a property graph requires base tables, not materialized views")
	}
	if v.isColumnar() || e.isColumnar() {
		return result{}, errors.New("vibedb: session graph needs row-store tables")
	}
	indexes, err := p.check(v.meta, e.meta)
	if err != nil {
		return result{}, err
	}
	if indexes.source == "" {
		return result{}, fmt.Errorf("vibedb: create an exact index on %s%s for outgoing edges", p.Edges, p.Source)
	}
	meta := propertyGraphMetaFromDef(p.SessionGraphDefinition)
	if d.catalog.PropertyGraphs == nil {
		d.catalog.PropertyGraphs = make(map[string]*propertyGraphMeta)
	}
	if d.propertyGraphs == nil {
		d.propertyGraphs = make(map[string]*propertyGraph)
	}
	d.catalog.PropertyGraphs[p.Name] = meta
	d.propertyGraphs[p.Name] = p
	d.catalogWritePending = true
	if _, err := d.persistCatalogLocked(); err != nil {
		if !d.catalogWritePending {
			d.advanceLayoutEpochLocked()
			return result{}, err
		}
		delete(d.catalog.PropertyGraphs, p.Name)
		delete(d.propertyGraphs, p.Name)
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
	if tbl, exists := d.tables[drop.Name]; exists {
		return result{}, wrongDropPropertyGraphObjectType(drop.Name, drop.Pos, tableObjectKind(tbl))
	}
	if _, exists := d.catalog.Views[drop.Name]; exists {
		return result{}, wrongDropPropertyGraphObjectType(drop.Name, drop.Pos, "view")
	}
	if _, exists := d.catalog.Sequences[drop.Name]; exists {
		return result{}, wrongDropPropertyGraphObjectType(drop.Name, drop.Pos, "sequence")
	}
	oldMeta, exists := d.catalog.PropertyGraphs[drop.Name]
	if !exists {
		if drop.IfExists {
			return result{}, nil
		}
		return result{}, fmt.Errorf("%w: %q", ErrPropertyGraphNotFound, drop.Name)
	}
	oldGraph := d.propertyGraphs[drop.Name]
	delete(d.catalog.PropertyGraphs, drop.Name)
	delete(d.propertyGraphs, drop.Name)
	d.catalogWritePending = true
	if _, err := d.persistCatalogLocked(); err != nil {
		if !d.catalogWritePending {
			d.advanceLayoutEpochLocked()
			return result{}, err
		}
		d.catalog.PropertyGraphs[drop.Name] = oldMeta
		if oldGraph != nil {
			d.propertyGraphs[drop.Name] = oldGraph
		}
		d.catalogWritePending = false
		return result{}, err
	}
	d.advanceLayoutEpochLocked()
	return result{}, nil
}

func firstDependentPropertyGraph(graphs map[string]*propertyGraphMeta, tableName string) string {
	var first string
	for name, meta := range graphs {
		if meta == nil {
			continue
		}
		if meta.Vertices == tableName || meta.Edges == tableName {
			if first == "" || name < first {
				first = name
			}
		}
	}
	return first
}

func firstDependentMemoryPropertyGraph(graphs map[string]*propertyGraph, tableName string) string {
	var first string
	for name, p := range graphs {
		if p == nil {
			continue
		}
		if p.Vertices == tableName || p.Edges == tableName {
			if first == "" || name < first {
				first = name
			}
		}
	}
	return first
}

func (d *database) firstDependentPropertyGraphLocked(tableName string) string {
	return firstDependentPropertyGraph(d.catalog.PropertyGraphs, tableName)
}

func (d *database) dropDependentPropertyGraphsLocked(tableName string) ([]string, map[string]*propertyGraphMeta, map[string]*propertyGraph) {
	var stackDropped [8]string
	dropped := stackDropped[:0]
	for name, meta := range d.catalog.PropertyGraphs {
		if meta != nil && (meta.Vertices == tableName || meta.Edges == tableName) {
			dropped = append(dropped, name)
		}
	}
	if len(dropped) == 0 {
		return nil, nil, nil
	}
	slices.Sort(dropped)
	out := make([]string, len(dropped))
	copy(out, dropped)
	savedMeta := make(map[string]*propertyGraphMeta, len(out))
	savedGraph := make(map[string]*propertyGraph, len(out))
	for _, name := range out {
		savedMeta[name] = d.catalog.PropertyGraphs[name]
		savedGraph[name] = d.propertyGraphs[name]
		delete(d.catalog.PropertyGraphs, name)
		delete(d.propertyGraphs, name)
	}
	return out, savedMeta, savedGraph
}

func (d *database) checkDropIndexPropertyGraphLocked(tableName, indexName string) error {
	if len(d.catalog.PropertyGraphs) == 0 {
		return nil
	}
	edge := d.tables[tableName]
	if edge == nil || edge.meta == nil {
		return nil
	}
	var stackNames [8]string
	names := stackNames[:0]
	for name, meta := range d.catalog.PropertyGraphs {
		if meta != nil && meta.Edges == tableName {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil
	}
	sort.Strings(names)
	for _, name := range names {
		meta := d.catalog.PropertyGraphs[name]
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
	graphs map[string]*propertyGraphMeta,
	tableName string,
	action sqlast.AlterTableAction,
	colPtr string,
	proposedMeta *tableMeta,
	otherMeta func(name string) *tableMeta,
	requireSourceIndex bool,
) error {
	if len(graphs) == 0 {
		return nil
	}
	var stackNames [8]string
	names := stackNames[:0]
	for name, meta := range graphs {
		if meta != nil && (meta.Vertices == tableName || meta.Edges == tableName) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil
	}
	sort.Strings(names)
	for _, name := range names {
		meta := graphs[name]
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
	colName := strings.TrimPrefix(colPtr, "/")
	colName = strings.ReplaceAll(colName, "~1", "/")
	colName = strings.ReplaceAll(colName, "~0", "~")
	sql := "SELECT 1 FROM \"" + strings.ReplaceAll(alias, "\"", "\"\"") + "\" WHERE (" + expr + "\n)"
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
		rec.base = t.layoutEpoch.propertyGraphs[name]
		return
	}
	rec.base = t.conn.db.catalog.PropertyGraphs[name]
}

func (t *tx) ensurePropertyGraphsClonedLocked() map[string]*propertyGraphMeta {
	ddl := t.ensureDDLState()
	if ddl.propertyGraphsCloned {
		return t.propertyGraphs
	}
	base := t.conn.db.catalog.PropertyGraphs
	if t.layoutEpoch != nil {
		base = t.layoutEpoch.propertyGraphs
	}
	t.propertyGraphs = maps.Clone(base)
	if t.propertyGraphs == nil {
		t.propertyGraphs = make(map[string]*propertyGraphMeta)
	}
	ddl.propertyGraphsCloned = true
	return t.propertyGraphs
}

func (t *tx) effectivePropertyGraphsLocked() map[string]*propertyGraphMeta {
	if t.ddl != nil && t.ddl.propertyGraphsCloned {
		return t.propertyGraphs
	}
	if t.layoutEpoch != nil {
		return t.layoutEpoch.propertyGraphs
	}
	return t.conn.db.catalog.PropertyGraphs
}

func (t *tx) execPropertyGraphDDL(ctx context.Context, src string, tree *sqlast.Statement) (result, error) {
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
		if tbl, exists := effTables[drop.Name]; exists {
			return result{}, wrongDropPropertyGraphObjectType(drop.Name, drop.Pos, tableObjectKind(tbl))
		}
		if _, exists := effViews[drop.Name]; exists {
			return result{}, wrongDropPropertyGraphObjectType(drop.Name, drop.Pos, "view")
		}
		if t.effectiveSequenceExistsLocked(drop.Name) {
			return result{}, wrongDropPropertyGraphObjectType(drop.Name, drop.Pos, "sequence")
		}
		if effGraphs[drop.Name] == nil {
			if drop.IfExists {
				return result{}, nil
			}
			return result{}, fmt.Errorf("%w: %q", ErrPropertyGraphNotFound, drop.Name)
		}
		t.recordBasePropertyGraphLocked(drop.Name)
		graphs := t.ensurePropertyGraphsClonedLocked()
		delete(graphs, drop.Name)
		t.ddl.markGraphDropped(drop.Name)
		t.ddl.opCount++
		return result{}, nil
	}
	stmt := tree.CreatePropertyGraph
	if stmt.IfNotExists && effGraphs[stmt.Name] != nil {
		return result{}, nil
	}
	if _, exists := effGraphs[stmt.Name]; exists {
		return result{}, fmt.Errorf("%w: %q", ErrPropertyGraphExists, stmt.Name)
	}
	if _, exists := effTables[stmt.Name]; exists {
		return result{}, fmt.Errorf("%w: relation %q already exists", ErrPropertyGraphExists, stmt.Name)
	}
	if _, exists := effViews[stmt.Name]; exists {
		return result{}, fmt.Errorf("%w: relation %q already exists", ErrPropertyGraphExists, stmt.Name)
	}
	if t.effectiveSequenceExistsLocked(stmt.Name) {
		return result{}, fmt.Errorf("%w: relation %q already exists", ErrPropertyGraphExists, stmt.Name)
	}
	if err := checkCatalogPropertyGraphCount(len(effGraphs) + 1); err != nil {
		return result{}, err
	}
	p, err := newPropertyGraph(stmt, src)
	if err != nil {
		return result{}, err
	}
	v, e := effTables[p.Vertices], effTables[p.Edges]
	if v == nil || e == nil {
		return result{}, ErrTableNotFound
	}
	if v.meta.isMaterializedView() || e.meta.isMaterializedView() {
		return result{}, errors.New("vibedb: a property graph requires base tables, not materialized views")
	}
	if v.isColumnar() || e.isColumnar() {
		return result{}, errors.New("vibedb: session graph needs row-store tables")
	}
	indexes, err := p.check(v.meta, e.meta)
	if err != nil {
		return result{}, err
	}
	if indexes.source == "" {
		return result{}, fmt.Errorf("vibedb: create an exact index on %s%s for outgoing edges", p.Edges, p.Source)
	}
	t.recordBasePropertyGraphLocked(p.Name)
	t.recordBaseTableLocked(p.Vertices)
	t.recordBaseTableLocked(p.Edges)
	graphs := t.ensurePropertyGraphsClonedLocked()
	graphs[p.Name] = propertyGraphMetaFromDef(p.SessionGraphDefinition)
	t.ddl.markGraphCreated(p.Name)
	t.ddl.opCount++
	return result{}, nil
}
