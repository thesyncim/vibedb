package driver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// A binding describes existing rows. It owns neither rows nor a second
// adjacency index. Keep one traversal workspace per interested connection.
type propertyGraph struct {
	SessionGraphDefinition
	from, to vibejson.CompiledPointer
	filter   graphPredicate
}

type sessionGraphs struct {
	conn   *conn
	names  map[string]*propertyGraph
	scalar bool
	active *propertyGraph
	work   graphWalk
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
		return g != nil && !tree.DropPropertyGraph.Cascade && (tree.DropPropertyGraph.IfExists || g.names[tree.DropPropertyGraph.Name] != nil)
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
		if len(g.names) == 0 {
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
	p, err := newPropertyGraph(d)
	if err != nil {
		return result{}, err
	}
	if g == nil {
		g = &sessionGraphs{conn: c, names: make(map[string]*propertyGraph)}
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

// DescribeSessionGraph validates the shared table graph grammar. A gateway
// resolves these paths to ordinals without compiling document accessors.
func DescribeSessionGraph(d *sqlast.CreatePropertyGraphStmt) (SessionGraphDefinition, error) {
	var def SessionGraphDefinition
	if d == nil || !d.Temporary || len(d.VertexTables) != 1 || len(d.EdgeTables) != 1 || len(d.WithParams) != 0 {
		return def, errors.New("vibedb: a session graph requires one vertex table and one edge table without options")
	}
	v, e := &d.VertexTables[0], &d.EdgeTables[0]
	if v.Where != nil || len(v.Labels)+len(e.Labels) != 0 || e.ValidFrom != "" ||
		len(v.Key) > 1 || len(e.Key) > 1 || len(e.Source.Key) != 1 || len(e.Destination.Key) != 1 {
		return def, errors.New("vibedb: a session graph requires unfiltered vertices with scalar keys and default labels")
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
		predicate = e.Alias + "\x00" + e.WhereSQL
	}
	return SessionGraphDefinition{Predicate: predicate,
		Name: owned[:vStart], Vertices: owned[vStart:eStart], Edges: owned[eStart:pathStart],
		VertexKey: owned[pathStart:ends[0]], EdgeKey: owned[ends[0]:ends[1]],
		Source: owned[ends[1]:ends[2]], Target: owned[ends[2]:ends[3]],
	}, nil
}

func newPropertyGraph(d *sqlast.CreatePropertyGraphStmt) (*propertyGraph, error) {
	def, err := DescribeSessionGraph(d)
	if err != nil {
		return nil, err
	}
	p := &propertyGraph{SessionGraphDefinition: def}
	if err = p.filter.prepare(def.Predicate); err != nil {
		return nil, err
	}
	if p.from, err = vibejson.CompilePointer(p.Source); err != nil {
		return nil, err
	}
	if p.to, err = vibejson.CompilePointer(p.Target); err != nil {
		return nil, err
	}
	return p, nil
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
	if p == nil {
		return nil, nil
	}
	if !g.scalar || (g.active != nil && p != g.active) {
		return nil, errors.New("vibedb: query one session graph per standalone scalar SELECT")
	}
	if g.active == nil {
		if err := g.pin(ctx, p, true); err != nil {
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
	c, w := g.conn, &g.work
	w.budget = c.exec.Options.IntermediateBytes
	if w.budget == 0 {
		w.budget = query.DefaultIntermediateBytes
	}
	if n := c.exec.Options.MemoryBytes; n > 0 && (w.budget < 0 || n < w.budget) {
		w.budget = n
	}
	if c.memory != nil {
		v, e := c.temps.tables[p.Vertices], c.temps.tables[p.Edges]
		if v == nil || e == nil {
			return ErrTableNotFound
		}
		indexes, err := p.check(v.meta, e.meta)
		if err != nil {
			return err
		}
		if read {
			if uint64(v.rows.count) > math.MaxUint32 {
				return ErrGraphLimit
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
	for _, name := range []string{p.Vertices, p.Edges} {
		if err := c.db.checkRolePrivilege(c.activeRole, name, uint8(sqlast.PrivSelect)); err != nil {
			return err
		}
	}
	if tx := c.tx; tx != nil {
		deps := [1]physicalDependency{{name: p.Edges}}
		if err := tx.refreshStatementCut(ctx, p.Vertices, deps[:], nil); err != nil {
			return err
		}
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.RUnlock()
	v, e := c.db.tables[p.Vertices], c.db.tables[p.Edges]
	if v == nil || e == nil {
		return ErrTableNotFound
	}
	if v.isColumnar() || e.isColumnar() {
		return errors.New("vibedb: session graph needs row-store tables")
	}
	indexes, err := p.check(v.meta, e.meta)
	if err != nil {
		return err
	}
	if indexes.source == "" {
		return fmt.Errorf("vibedb: create an exact index on %s%s for outgoing edges", p.Edges, p.Source)
	}
	if !read {
		return nil
	}
	w.edgeKey = e.meta.PrimaryKey
	w.schema = e.schema
	if tx := c.tx; tx != nil {
		vt, et := tx.tables[p.Vertices], tx.tables[p.Edges]
		if vt == nil || et == nil || vt.incarnation != v || et.incarnation != e || tx.ddl != nil || tx.layoutEpoch != c.db.layoutEpoch.Load() {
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
