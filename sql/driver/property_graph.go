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
)

// A binding describes existing rows. It owns neither rows nor a second
// adjacency index. Keep one traversal workspace per interested connection.
type propertyGraph struct {
	vertices, edges, vertexKey, edgeKey string
	source, target                      string
	from, to                            vibejson.CompiledPointer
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
	g.names[strings.Clone(d.Name)] = p
	if c.exec.Options.Graph == nil {
		c.exec.Options.Graph = new(query.GraphBinding)
	}
	c.exec.Options.Graph.Catalog = g
	return result{}, nil
}

func newPropertyGraph(d *sqlast.CreatePropertyGraphStmt) (*propertyGraph, error) {
	if len(d.VertexTables) != 1 || len(d.EdgeTables) != 1 || len(d.WithParams) != 0 {
		return nil, errors.New("vibedb: a session graph requires one vertex table and one edge table without options")
	}
	v, e := &d.VertexTables[0], &d.EdgeTables[0]
	if v.Where != nil || e.Where != nil || len(v.Labels)+len(e.Labels) != 0 || e.ValidFrom != "" ||
		len(v.Key) > 1 || len(e.Key) > 1 || len(e.Source.Key) != 1 || len(e.Destination.Key) != 1 {
		return nil, errors.New("vibedb: a session graph requires unfiltered tables with scalar keys and default labels")
	}
	path := func(cols []string) string {
		if len(cols) == 0 {
			return ""
		}
		return string(appendUpdateColumnPointer(nil, cols[0]))
	}
	p := &propertyGraph{vertices: strings.Clone(v.Table), edges: strings.Clone(e.Table), vertexKey: path(v.Key), edgeKey: path(e.Key), source: path(e.Source.Key), target: path(e.Destination.Key)}
	for _, ep := range []*sqlast.PropertyGraphEndpoint{&e.Source, &e.Destination} {
		if len(ep.Columns) != 0 {
			k := path(ep.Columns)
			if p.vertexKey != "" && p.vertexKey != k {
				return nil, ErrInvalidForeignKey
			}
			p.vertexKey = k
		}
	}
	var err error
	if p.from, err = vibejson.CompilePointer(p.source); err != nil {
		return nil, err
	}
	if p.to, err = vibejson.CompilePointer(p.target); err != nil {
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
		(p.vertexKey != "" && v.PrimaryKey != p.vertexKey) || (p.edgeKey != "" && e.PrimaryKey != p.edgeKey) ||
		!graphInteger(v, v.PrimaryKey) || !graphInteger(e, p.source) || !graphInteger(e, p.target) {
		return graphIndexes{}, errors.New("vibedb: expected primary keys and non-null integer graph endpoints")
	}
	out, in := -1, -1
	for i, fk := range e.ForeignKeys {
		if len(fk.Columns) == 1 && fk.RefTable == p.vertices && len(fk.RefColumns) == 1 && fk.RefColumns[0] == v.PrimaryKey {
			if fk.Columns[0] == p.source {
				out = i
			}
			if fk.Columns[0] == p.target {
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
			if idx.Paths[0] == p.source {
				indexes.source = idx.Name
			}
			if idx.Paths[0] == p.target {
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
	w.graph = nil
	w.ctx = nil
}

// Both tables must share one read cut. A transaction uses its pinned snapshots
// and pending rows. An autocommit read holds the catalog lock only while pinning.
func (g *sessionGraphs) pin(ctx context.Context, p *propertyGraph, read bool) error {
	c, w := g.conn, &g.work
	if c.memory != nil {
		v, e := c.temps.tables[p.vertices], c.temps.tables[p.edges]
		if v == nil || e == nil {
			return ErrTableNotFound
		}
		indexes, err := p.check(v.meta, e.meta)
		if err != nil {
			return err
		}
		if read {
			if uint64(len(v.docs)) > math.MaxUint32 {
				return ErrGraphLimit
			}
			w.vertices, w.edges, w.indexes = v, e, indexes
			w.count = uint32(len(v.docs))
			w.graph = p
		}
		return nil
	}
	if c.db == nil || c.pointRead != nil {
		return errors.New("vibedb: session graph needs local tables")
	}
	for _, name := range []string{p.vertices, p.edges} {
		if err := c.db.checkRolePrivilege(c.activeRole, name, uint8(sqlast.PrivSelect)); err != nil {
			return err
		}
	}
	if tx := c.tx; tx != nil {
		deps := [1]physicalDependency{{name: p.edges}}
		if err := tx.refreshStatementCut(ctx, p.vertices, deps[:], nil); err != nil {
			return err
		}
	}
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.RUnlock()
	v, e := c.db.tables[p.vertices], c.db.tables[p.edges]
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
		return fmt.Errorf("vibedb: create an exact index on %s%s for outgoing edges", p.edges, p.source)
	}
	if !read {
		return nil
	}
	if tx := c.tx; tx != nil {
		vt, et := tx.tables[p.vertices], tx.tables[p.edges]
		if vt == nil || et == nil || vt.incarnation != v || et.incarnation != e || tx.ddl != nil || tx.layoutEpoch != c.db.layoutEpoch.Load() {
			return ErrTransactionConflict
		}
		if tx.isolation == IsolationSerializable {
			tx.markSerializableRead(p.vertices)
			tx.markSerializableRead(p.edges)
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
