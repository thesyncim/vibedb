package driver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

var (
	// ErrPropertyGraphExists reports a CREATE PROPERTY GRAPH for an existing name.
	ErrPropertyGraphExists = errors.New("vibedb: property graph already exists")
	// ErrPropertyGraphNotFound reports a DROP PROPERTY GRAPH for an absent name.
	ErrPropertyGraphNotFound = errors.New("vibedb: property graph not found")
	// ErrTooManyPropertyGraphs reports exceeding the catalog property graph limit.
	ErrTooManyPropertyGraphs = errors.New("vibedb: too many property graphs")
)

// PropertyGraphInfo describes one persistent property graph exposed through
// catalog inspection and pg_catalog.pg_class (relkind = 'g').
type PropertyGraphInfo struct {
	Name      string
	Vertices  string
	Edges     string
	VertexKey string
	EdgeKey   string
	Source    string
	Target    string
	EdgeAlias string
	EdgeWhere string
}

// A binding describes existing rows. It owns neither rows nor a second
// adjacency index. Keep one traversal workspace per interested connection.
// A propertyGraph is immutable after construction so persistent definitions
// can be shared safely across concurrent connections.
type propertyGraph struct {
	SessionGraphDefinition
	from, to vibejson.CompiledPointer
}

type sessionGraphs struct {
	conn           *conn
	names          map[string]*propertyGraph
	scalar         bool
	active         *propertyGraph
	work           graphWalk
	cachedGraph    *propertyGraph
	cachedMemEpoch uint64
	cachedV        *tempTable
	cachedE        *tempTable
	cachedIndexes  graphIndexes
}

func (c *conn) sessionGraphs() *sessionGraphs {
	if g := c.exec.Options.Graph; g != nil {
		s, _ := g.Catalog.(*sessionGraphs)
		return s
	}
	return nil
}

func (c *conn) releaseSessionGraphs() {
	if g := c.sessionGraphs(); g != nil {
		g.finish()
		g.cachedGraph, g.cachedV, g.cachedE = nil, nil, nil
		g.work.filter.release()
		g.work.index.Release()
		c.exec.Options.Graph.Catalog = nil
		if c.exec.Options.Graph.Reader == nil {
			c.exec.Options.Graph = nil
		}
	}
}

// A regular CREATE would promise persistence. Only TEMP opts in to this
// catalog. DROP resolves a session binding before any durable declaration.
func (c *conn) sessionGraphDDL(tree *sqlast.Statement) bool {
	switch tree.Kind {
	case sqlast.KindCreatePropertyGraph:
		return tree.CreatePropertyGraph.Temporary
	case sqlast.KindDropPropertyGraph:
		g := c.sessionGraphs()
		return g != nil && !tree.DropPropertyGraph.Cascade && g.names[tree.DropPropertyGraph.Name] != nil
	}
	return false
}

func (c *conn) execSessionGraph(ctx context.Context, tree *sqlast.Statement) (result, error) {
	if c.inActiveTx() {
		return result{}, errors.New("vibedb: declare or drop a session graph outside a transaction")
	}
	if err := contextCheckpoint(ctx); err != nil {
		return result{}, err
	}
	g := c.sessionGraphs()
	if drop := tree.DropPropertyGraph; drop != nil {
		if g == nil || g.names[drop.Name] == nil {
			if drop.IfExists {
				return result{}, nil
			}
			return result{}, fmt.Errorf("vibedb: unknown session graph %q", drop.Name)
		}
		delete(g.names, drop.Name)
		if len(g.names) == 0 && !c.hasPersistentPropertyGraphs() {
			c.releaseSessionGraphs()
		}
		return result{}, nil
	}
	d := tree.CreatePropertyGraph
	if g != nil && g.names[d.Name] != nil {
		if d.IfNotExists {
			return result{}, nil
		}
		return result{}, fmt.Errorf("vibedb: graph %q already exists", d.Name)
	}
	p, err := newPropertyGraph(d, "")
	if err != nil {
		return result{}, err
	}
	if g == nil {
		g = &sessionGraphs{conn: c, names: make(map[string]*propertyGraph)}
	} else if g.names == nil {
		g.names = make(map[string]*propertyGraph)
	}
	if err = g.pin(ctx, p, false); err != nil {
		return result{}, err
	}
	g.names[p.Name] = p
	if c.exec.Options.Graph == nil {
		c.exec.Options.Graph = new(query.GraphBinding)
	}
	c.exec.Options.Graph.Catalog = g
	return result{}, nil
}

// SessionGraphDefinition owns the graph name, table names and canonical
// field paths. It does not retain the parser or its SQL buffer.
type SessionGraphDefinition struct {
	Name, Vertices, Edges, VertexKey, EdgeKey, Source, Target, Predicate string
}

// DescribeSessionGraph validates the shared temporary table graph grammar. A
// gateway resolves these paths to ordinals without compiling document accessors.
func DescribeSessionGraph(d *sqlast.CreatePropertyGraphStmt) (SessionGraphDefinition, error) {
	if d == nil || !d.Temporary {
		return SessionGraphDefinition{}, errors.New("vibedb: a session graph requires one vertex table and one edge table without options")
	}
	return DescribePropertyGraph(d, "")
}

// DescribePropertyGraph validates both persistent and temporary property graph
// definitions and returns typed FeatureNotSupportedError (0A000) for SQL/PGQ
// clauses that are parsed but not executed.
func DescribePropertyGraph(d *sqlast.CreatePropertyGraphStmt, src string) (SessionGraphDefinition, error) {
	var def SessionGraphDefinition
	if d == nil {
		return def, sqlast.NewFeatureNotSupportedError(src, 0, "CREATE PROPERTY GRAPH requires one vertex table and one edge table")
	}
	if len(d.VertexTables) != 1 || len(d.EdgeTables) != 1 {
		return def, sqlast.NewFeatureNotSupportedError(src, d.Pos, "CREATE PROPERTY GRAPH requires one vertex table and one edge table")
	}
	if len(d.WithParams) != 0 {
		return def, sqlast.NewFeatureNotSupportedError(src, d.Pos, "CREATE PROPERTY GRAPH WITH options are not supported")
	}
	v, e := &d.VertexTables[0], &d.EdgeTables[0]
	if v.Where != nil {
		return def, sqlast.NewFeatureNotSupportedError(src, v.WherePos, "CREATE PROPERTY GRAPH vertex table WHERE filters are not supported")
	}
	if len(v.Labels) != 0 {
		return def, sqlast.NewFeatureNotSupportedError(src, v.Labels[0].Pos, "CREATE PROPERTY GRAPH LABEL and PROPERTIES clauses are not supported")
	}
	if len(e.Labels) != 0 {
		return def, sqlast.NewFeatureNotSupportedError(src, e.Labels[0].Pos, "CREATE PROPERTY GRAPH LABEL and PROPERTIES clauses are not supported")
	}
	if e.ValidFrom != "" {
		return def, sqlast.NewFeatureNotSupportedError(src, e.ValidFromPos, "CREATE PROPERTY GRAPH VALID FROM is not supported")
	}
	if len(v.Key) > 1 || len(e.Key) > 1 || len(e.Source.Key) != 1 || len(e.Destination.Key) != 1 {
		return def, sqlast.NewFeatureNotSupportedError(src, d.Pos, "CREATE PROPERTY GRAPH composite keys are not supported")
	}
	if err := validatePropertyGraphName(d.Name); err != nil {
		return def, err
	}
	vertexKey := v.Key
	for _, ep := range []*sqlast.PropertyGraphEndpoint{&e.Source, &e.Destination} {
		if len(ep.Columns) == 0 {
			continue
		}
		if len(ep.Columns) != 1 || len(vertexKey) > 0 && vertexKey[0] != ep.Columns[0] {
			return def, ErrInvalidForeignKey
		}
		vertexKey = ep.Columns
	}
	// Allocate one immutable block for the declaration. No path is retained
	// twice when both references spell out the same vertex key.
	size := len(d.Name) + len(v.Table) + len(e.Table)
	paths := [4][]string{vertexKey, e.Key, e.Source.Key, e.Destination.Key}
	for _, cols := range paths {
		if len(cols) != 0 {
			size += 1 + len(cols[0]) + strings.Count(cols[0], "~") + strings.Count(cols[0], "/")
		}
	}
	buf := make([]byte, 0, size)
	buf = append(buf, d.Name...)
	buf = append(buf, v.Table...)
	buf = append(buf, e.Table...)
	var ends [4]int
	for i, cols := range paths {
		if len(cols) != 0 {
			buf = appendUpdateColumnPointer(buf, cols[0])
		}
		ends[i] = len(buf)
	}
	owned := byteview.String(buf)
	vStart := len(d.Name)
	eStart := vStart + len(v.Table)
	pathStart := eStart + len(e.Table)
	var predicate string
	if e.Where != nil {
		predicate = JoinPropertyGraphPredicate(e.Alias, e.WhereSQL)
		if len(predicate) > maxCatalogPropertyGraphPredicateBytes {
			return def, fmt.Errorf("vibedb: property graph edge predicate exceeds %d bytes", maxCatalogPropertyGraphPredicateBytes)
		}
	}
	return SessionGraphDefinition{Predicate: predicate,
		Name: owned[:vStart], Vertices: owned[vStart:eStart], Edges: owned[eStart:pathStart],
		VertexKey: owned[pathStart:ends[0]], EdgeKey: owned[ends[0]:ends[1]],
		Source: owned[ends[1]:ends[2]], Target: owned[ends[2]:ends[3]],
	}, nil
}

func hasPrefixFoldVibeDB(s string) bool {
	const want = "vibedb_"
	if len(s) < len(want) {
		return false
	}
	for i := 0; i < len(want); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != want[i] {
			return false
		}
	}
	return true
}

func validatePropertyGraphName(name string) error {
	if name == "" {
		return errors.New("vibedb: property graph name must not be empty")
	}
	if !utf8.ValidString(name) {
		return errors.New("vibedb: property graph name must be valid UTF-8")
	}
	if len(name) > maxCatalogTableNameBytes {
		return fmt.Errorf("vibedb: property graph name exceeds %d bytes", maxCatalogTableNameBytes)
	}
	if isVirtualCatalogTable(name) {
		return fmt.Errorf("vibedb: property graph name %q conflicts with a system catalog relation", name)
	}
	if hasPrefixFoldVibeDB(name) {
		return fmt.Errorf("vibedb: property graph name %q uses reserved prefix vibedb_", name)
	}
	return nil
}

func propertyGraphFromDefinition(def SessionGraphDefinition) (*propertyGraph, error) {
	if err := ValidatePropertyGraphPredicate(def.Predicate); err != nil {
		return nil, err
	}
	p := &propertyGraph{SessionGraphDefinition: def}
	var err error
	if p.from, err = vibejson.CompilePointer(p.Source); err != nil {
		return nil, err
	}
	if p.to, err = vibejson.CompilePointer(p.Target); err != nil {
		return nil, err
	}
	return p, nil
}

func newPropertyGraph(d *sqlast.CreatePropertyGraphStmt, src string) (*propertyGraph, error) {
	def, err := DescribePropertyGraph(d, src)
	if err != nil {
		return nil, err
	}
	return propertyGraphFromDefinition(def)
}

func graphInteger(t *tableMeta, path string) bool {
	if t.Schema != nil {
		for _, f := range t.Schema.Fields {
			if f.Path == path {
				return store.SchemaType(f.Types) == store.SchemaInteger && f.Required
			}
		}
	}
	return false
}

// Recheck the shape on each execution. Savepoints replace memory tables and
// schema changes can replace indexes while the SQL statement remains prepared.
type graphIndexes struct {
	out, in        int
	source, target string
}

func (p *propertyGraph) check(v, e *tableMeta) (graphIndexes, error) {
	if len(tablePrimaryKeyPointers(v)) != 1 || len(tablePrimaryKeyPointers(e)) != 1 ||
		(p.VertexKey != "" && v.PrimaryKey != p.VertexKey) || (p.EdgeKey != "" && e.PrimaryKey != p.EdgeKey) ||
		!graphInteger(v, v.PrimaryKey) || !graphInteger(e, p.Source) || !graphInteger(e, p.Target) {
		return graphIndexes{}, errors.New("vibedb: expected primary keys and non-null integer graph endpoints")
	}
	out, in := -1, -1
	for i, fk := range e.ForeignKeys {
		if len(fk.Columns) == 1 && fk.RefTable == p.Vertices && len(fk.RefColumns) == 1 && fk.RefColumns[0] == v.PrimaryKey {
			if fk.Columns[0] == p.Source {
				out = i
			}
			if fk.Columns[0] == p.Target {
				in = i
			}
		}
	}
	if out < 0 || in < 0 {
		return graphIndexes{}, fmt.Errorf("%w: both graph endpoints must reference the vertex primary key", ErrInvalidForeignKey)
	}
	indexes := graphIndexes{out: out, in: in}
	for _, idx := range e.Indexes {
		if idx.Method == "" && len(idx.Paths) == 1 {
			if idx.Paths[0] == p.Source {
				indexes.source = idx.Name
			}
			if idx.Paths[0] == p.Target {
				indexes.target = idx.Name
			}
		}
	}
	return indexes, nil
}

func (g *sessionGraphs) LookupGraph(ctx context.Context, name string) (query.GraphReader, error) {
	p := g.names[name]
	var compiled *compiledPersistentGraph
	var epoch *catalogLayoutEpoch
	if p == nil && g.conn != nil {
		var err error
		p, compiled, epoch, err = g.conn.lookupPersistentPropertyGraphFast(ctx, name)
		if err != nil {
			return nil, err
		}
	}
	if p == nil {
		return nil, nil
	}
	if !g.scalar || (g.active != nil && p != g.active) {
		return nil, errors.New("vibedb: query one session graph per standalone scalar SELECT")
	}
	if g.active == nil {
		if err := g.pinFast(ctx, p, compiled, epoch, true); err != nil {
			return nil, err
		}
		g.active = p
	}
	return &g.work, nil
}

func (g *sessionGraphs) finish() {
	g.scalar = false
	g.active = nil
	w := &g.work
	if w.vsnap == &w.vertexSnapshot {
		_ = w.vertexSnapshot.Close()
	}
	if w.esnap == &w.edgeSnapshot {
		_ = w.edgeSnapshot.Close()
	}
	w.vsnap, w.esnap = nil, nil
	w.vtx, w.etx = nil, nil
	w.vertices, w.edges = nil, nil
	w.indexes = graphIndexes{}
	w.export, w.exporting = nil, false
	w.incoming = false
	if cap(w.row) > maxRetainedFlatInsertBuf {
		w.row = nil
	}
	w.schema = nil
	w.edgeKey = ""
	w.Frontier.Finish()
	w.graph = nil
	if cap(w.masks) > 1024 {
		w.masks = nil
	}
	w.ctx = nil
}

// Both tables must share one read cut. A transaction uses its pinned snapshots
// and pending rows. An autocommit read holds the catalog lock only while pinning.
func (g *sessionGraphs) pin(ctx context.Context, p *propertyGraph, read bool) error {
	return g.pinFast(ctx, p, nil, nil, read)
}

func (g *sessionGraphs) pinFast(ctx context.Context, p *propertyGraph, compiled *compiledPersistentGraph, epoch *catalogLayoutEpoch, read bool) error {
	c, w := g.conn, &g.work
	w.budget = c.exec.Options.IntermediateBytes
	if w.budget == 0 {
		w.budget = query.DefaultIntermediateBytes
	}
	if n := c.exec.Options.MemoryBytes; n > 0 && (w.budget < 0 || n < w.budget) {
		w.budget = n
	}
	if c.memory != nil {
		var v, e *tempTable
		var indexes graphIndexes
		if g.cachedGraph == p && g.cachedMemEpoch == c.temps.epoch && g.cachedV != nil && g.cachedE != nil {
			v, e, indexes = g.cachedV, g.cachedE, g.cachedIndexes
		} else {
			v, e = c.temps.tables[p.Vertices], c.temps.tables[p.Edges]
			if v == nil || e == nil {
				return ErrTableNotFound
			}
			var err error
			indexes, err = p.check(v.meta, e.meta)
			if err != nil {
				return err
			}
			g.cachedGraph, g.cachedMemEpoch, g.cachedV, g.cachedE, g.cachedIndexes = p, c.temps.epoch, v, e, indexes
		}
		if read {
			if uint64(v.rows.count) > math.MaxUint32 {
				return ErrGraphLimit
			}
			if err := w.filter.prepare(p.Predicate); err != nil {
				return err
			}
			w.edgeKey = e.meta.PrimaryKey
			w.schema = e.schema
			w.vertices, w.edges, w.indexes = v, e, indexes
			w.count = uint32(v.rows.count)
			w.graph = p
		}
		return nil
	}
	if c.db == nil || c.pointRead != nil {
		return errors.New("vibedb: session graph needs local tables")
	}
	if err := c.db.checkRolePrivilege(c.activeRole, p.Vertices, uint8(sqlast.PrivSelect)); err != nil {
		return err
	}
	if err := c.db.checkRolePrivilege(c.activeRole, p.Edges, uint8(sqlast.PrivSelect)); err != nil {
		return err
	}
	if tx := c.tx; tx != nil && tx.ddl == nil {
		deps := [1]physicalDependency{{name: p.Edges}}
		if err := tx.refreshStatementCut(ctx, p.Vertices, deps[:], nil); err != nil {
			return err
		}
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.RUnlock()
	var v, e *table
	var indexes graphIndexes
	tx := c.tx
	if tx != nil && tx.ddl != nil {
		eff := tx.effectiveTablesLocked()
		v, e = eff[p.Vertices], eff[p.Edges]
		if v == nil || e == nil {
			return ErrTableNotFound
		}
		if v.isColumnar() || e.isColumnar() {
			return errors.New("vibedb: session graph needs row-store tables")
		}
		var err error
		indexes, err = p.check(v.meta, e.meta)
		if err != nil {
			return err
		}
		if indexes.source == "" {
			return fmt.Errorf("vibedb: create an exact index on %s%s for outgoing edges", p.Edges, p.Source)
		}
	} else if compiled != nil && epoch != nil && c.db.layoutEpoch.Load() == epoch {
		v, e, indexes = compiled.vTable, compiled.eTable, compiled.indexes
	} else {
		v, e = c.db.tables[p.Vertices], c.db.tables[p.Edges]
		if v == nil || e == nil {
			return ErrTableNotFound
		}
		if v.isColumnar() || e.isColumnar() {
			return errors.New("vibedb: session graph needs row-store tables")
		}
		var err error
		indexes, err = p.check(v.meta, e.meta)
		if err != nil {
			return err
		}
		if indexes.source == "" {
			return fmt.Errorf("vibedb: create an exact index on %s%s for outgoing edges", p.Edges, p.Source)
		}
	}
	if !read {
		return nil
	}
	if err := w.filter.prepare(p.Predicate); err != nil {
		return err
	}
	w.edgeKey = e.meta.PrimaryKey
	w.schema = e.schema
	if tx != nil {
		if tx.ddl != nil {
			if tx.isolation == IsolationSerializable {
				tx.markSerializableRead(p.Vertices)
				tx.markSerializableRead(p.Edges)
			}
			vt, et := tx.tables[p.Vertices], tx.tables[p.Edges]
			if vt != nil && !vt.truncated {
				w.vtx, w.vsnap = vt, vt.snapshot
			} else if vt != nil {
				w.vtx = vt
			} else if v.collection != nil {
				if err := v.collection.SnapshotInto(&w.vertexSnapshot); err != nil {
					return err
				}
				w.vsnap = &w.vertexSnapshot
			}
			if et != nil && !et.truncated {
				w.etx, w.esnap = et, et.snapshot
			} else if et != nil {
				w.etx = et
			} else if e.collection != nil {
				if err := e.collection.SnapshotInto(&w.edgeSnapshot); err != nil {
					return err
				}
				w.esnap = &w.edgeSnapshot
			}
		} else {
			vt, et := tx.tables[p.Vertices], tx.tables[p.Edges]
			if vt == nil || et == nil || vt.incarnation != v || et.incarnation != e || tx.layoutEpoch != c.db.layoutEpoch.Load() {
				return ErrTransactionConflict
			}
			if tx.isolation == IsolationSerializable {
				tx.markSerializableRead(p.Vertices)
				tx.markSerializableRead(p.Edges)
			}
			w.vtx, w.etx = vt, et
			if !vt.truncated {
				w.vsnap = vt.snapshot
			}
			if !et.truncated {
				w.esnap = et.snapshot
			}
		}
	} else {
		if v.collection != nil {
			if err := v.collection.SnapshotInto(&w.vertexSnapshot); err != nil {
				return err
			}
			w.vsnap = &w.vertexSnapshot
		}
		if e.collection != nil {
			if err := e.collection.SnapshotInto(&w.edgeSnapshot); err != nil {
				return err
			}
			w.esnap = &w.edgeSnapshot
		}
	}
	var n int64
	if w.vsnap != nil {
		n = int64(w.vsnap.Len())
	}
	if w.vtx != nil {
		n += w.vtx.LenDelta()
	}
	if n < 0 || n > math.MaxUint32 {
		return ErrGraphLimit
	}
	w.graph, w.count, w.indexes = p, uint32(n), indexes
	return nil
}

var _ query.GraphCatalog = (*sessionGraphs)(nil)
var _ query.GraphReader = (*graphWalk)(nil)
