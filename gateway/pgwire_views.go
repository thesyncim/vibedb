package gateway

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// DistributedViewStore publishes a gateway's views as catalog objects.
type DistributedViewStore interface {
	Save(ctx context.Context, views []driver.ViewInfo) error
}

// errViewsNeedCatalog refuses to define a view that would not survive the
// gateway.
var errViewsNeedCatalog = sqlStateError{"0A000", "views need a cluster catalog, which this gateway does not have"}

func cloneViewInfo(v driver.ViewInfo) driver.ViewInfo {
	return driver.ViewInfo{
		Name:         v.Name,
		Query:        v.Query,
		Columns:      slices.Clone(v.Columns),
		Outputs:      slices.Clone(v.Outputs),
		Materialized: v.Materialized,
		Populated:    v.Populated,
		BackingTable: v.BackingTable,
	}
}

type distributedViewRegistry struct {
	mu         sync.RWMutex
	matviewMu  sync.Mutex
	views      map[string]driver.ViewInfo
	store      DistributedViewStore
	generation uint64
}

func newDistributedViewRegistry(store DistributedViewStore) *distributedViewRegistry {
	return &distributedViewRegistry{
		views: make(map[string]driver.ViewInfo),
		store: store,
	}
}

func (b *PostgreSQLBackend) viewRegistry() *distributedViewRegistry {
	b.viewsOnce.Do(func() {
		b.views = newDistributedViewRegistry(b.ViewStore)
	})
	return b.views
}

func (r *distributedViewRegistry) currentGeneration() uint64 {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	gen := r.generation
	r.mu.RUnlock()
	return gen
}

func (r *distributedViewRegistry) list() []driver.ViewInfo {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.views) == 0 {
		return nil
	}
	out := make([]driver.ViewInfo, 0, len(r.views))
	for _, info := range r.views {
		if info.Materialized {
			continue
		}
		out = append(out, cloneViewInfo(info))
	}
	slices.SortFunc(out, func(a, b driver.ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (r *distributedViewRegistry) listMatViews() []driver.ViewInfo {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.views) == 0 {
		return nil
	}
	var out []driver.ViewInfo
	for _, info := range r.views {
		if !info.Materialized {
			continue
		}
		out = append(out, cloneViewInfo(info))
	}
	slices.SortFunc(out, func(a, b driver.ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (r *distributedViewRegistry) lookupRelation(name string) (driver.ViewInfo, bool) {
	if r == nil || name == "" {
		return driver.ViewInfo{}, false
	}
	r.mu.RLock()
	info, ok := r.views[name]
	r.mu.RUnlock()
	if !ok {
		return driver.ViewInfo{}, false
	}
	return cloneViewInfo(info), true
}

func (r *distributedViewRegistry) hasRelation(name string) bool {
	if r == nil || name == "" {
		return false
	}
	r.mu.RLock()
	_, ok := r.views[name]
	r.mu.RUnlock()
	return ok
}

func (r *distributedViewRegistry) snapshotLocked() []driver.ViewInfo {
	out := make([]driver.ViewInfo, 0, len(r.views))
	for _, info := range r.views {
		out = append(out, cloneViewInfo(info))
	}
	slices.SortFunc(out, func(a, b driver.ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

// saveLocked publishes the registry's views and starts a new generation.
func (r *distributedViewRegistry) saveLocked(ctx context.Context) error {
	if r.store == nil {
		return errViewsNeedCatalog
	}
	if err := r.store.Save(ctx, r.snapshotLocked()); err != nil {
		return err
	}
	r.generation++
	return nil
}

func (r *distributedViewRegistry) createView(stmt *sqlast.CreateViewStmt, hasTable func(string) bool) error {
	if stmt == nil {
		return ErrMalformedRequest
	}
	if strings.HasPrefix(stmt.Name, clusterMatViewBackingPrefix) {
		return fmt.Errorf("gateway: view name %q uses reserved internal prefix", stmt.Name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if hasTable != nil && hasTable(stmt.Name) {
		if stmt.OrReplace {
			return fmt.Errorf("%w: %q is a table, not a view", driver.ErrWrongObjectType, stmt.Name)
		}
		return fmt.Errorf("%w: %q", driver.ErrTableExists, stmt.Name)
	}
	prev, exists := r.views[stmt.Name]
	if exists {
		if prev.Materialized {
			if stmt.OrReplace {
				return fmt.Errorf("%w: %q is a materialized view, not a view", driver.ErrWrongObjectType, stmt.Name)
			}
			return fmt.Errorf("%w: %q", driver.ErrViewExists, stmt.Name)
		}
		if stmt.IfNotExists {
			return nil
		}
		if !stmt.OrReplace {
			return fmt.Errorf("%w: %q", driver.ErrViewExists, stmt.Name)
		}
	}
	if stmt.QuerySQL == "" {
		return ErrMalformedRequest
	}
	info := driver.ViewInfo{
		Name:    stmt.Name,
		Query:   stmt.QuerySQL,
		Columns: slices.Clone(stmt.Columns),
	}
	r.views[stmt.Name] = info
	err := r.saveLocked(context.Background())
	if err != nil && exists {
		r.views[stmt.Name] = prev
	} else if err != nil {
		delete(r.views, stmt.Name)
	}
	return err
}

func (r *distributedViewRegistry) dropView(stmt *sqlast.DropViewStmt, hasTable func(string) bool) error {
	if stmt == nil {
		return ErrMalformedRequest
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	prev, exists := r.views[stmt.Name]
	if exists && prev.Materialized {
		return fmt.Errorf("%w: %q is a materialized view, not a view", driver.ErrWrongObjectType, stmt.Name)
	}
	if !exists {
		if hasTable != nil && hasTable(stmt.Name) {
			return fmt.Errorf("%w: %q is a table, not a view", driver.ErrWrongObjectType, stmt.Name)
		}
		if stmt.IfExists {
			return nil
		}
		return fmt.Errorf("%w: %q", driver.ErrViewNotFound, stmt.Name)
	}
	delete(r.views, stmt.Name)
	err := r.saveLocked(context.Background())
	if err != nil {
		r.views[stmt.Name] = prev
	}
	return err
}

// applyCatalog installs the views a newer catalog head lists: set replaces
// or adds, dropped removes.
func (r *distributedViewRegistry) applyCatalog(set map[string]driver.ViewInfo, dropped map[string][sha256.Size]byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for name, info := range set {
		r.views[name] = cloneViewInfo(info)
	}
	for name := range dropped {
		delete(r.views, name)
	}
	r.generation++
}

func (r *distributedViewRegistry) hasAny() bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	n := len(r.views)
	r.mu.RUnlock()
	return n > 0
}

// expandViews answers a query over stored tables for tree, which names views
// or materialized views, and reports whether it named any, also on an error. It uses tree up.
func (r *distributedViewRegistry) expandViews(tree *sqlast.SelectStmt) (string, bool, error) {
	if r == nil {
		return "", false, nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return viewReader{views: r.views}.expand(tree)
}

// expandViews follows the views of the session's own transaction, or else the
// published ones.
func (s *postgresSession) expandViews(tree *sqlast.SelectStmt) (string, bool, error) {
	if s.txDDL != nil {
		return viewReader{views: s.txDDL.shadowViews}.expand(tree)
	}
	if s.backend == nil {
		return "", false, nil
	}
	text, viewed, err := s.backend.viewRegistry().expandViews(tree)
	s.usedViews = s.usedViews || viewed
	return text, viewed, err
}

// viewReader resolves the names of one generation of views for reading.
type viewReader struct {
	views map[string]driver.ViewInfo
	// unpopulated admits a materialized view without rows, whose columns are
	// known, to check a definition over it.
	unpopulated bool
}

func (v viewReader) expand(tree *sqlast.SelectStmt) (string, bool, error) {
	if len(v.views) == 0 || !sqlast.AnyTable(tree, func(ref *sqlast.TableRef) bool {
		_, ok := v.views[ref.Name]
		return ok
	}) {
		return "", false, nil
	}
	if _, err := query.ExpandSQLViews("", tree, v, query.SQLViewExpansionOptions{Merge: true}); err != nil {
		return "", true, err
	}
	text, err := sqlast.AppendSelect(make([]byte, 0, 256), tree)
	return string(text), true, err
}

// checkViews reports the error that reading a view tree names would meet.
func (r *distributedViewRegistry) checkViews(tree *sqlast.SelectStmt) (err error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.views) == 0 {
		return nil
	}
	v := viewReader{views: r.views}
	sqlast.AnyTable(tree, func(ref *sqlast.TableRef) bool {
		read := &sqlast.SelectStmt{From: []sqlast.TableRef{*ref}}
		_, err = query.ExpandSQLViews("", read, v, query.SQLViewExpansionOptions{Merge: true})
		return err != nil
	})
	return err
}

func (v viewReader) ResolveSQLView(name string) (query.SQLViewDefinition, bool, error) {
	info, ok := v.views[name]
	if !ok {
		return query.SQLViewDefinition{}, false, nil
	}
	if !info.Materialized {
		return query.SQLViewDefinition{Name: name, Query: info.Query, Columns: info.Columns}, true, nil
	}
	if !v.unpopulated {
		if !info.Populated {
			return query.SQLViewDefinition{}, false, fmt.Errorf(
				"%w: materialized view %q has not been populated", driver.ErrMaterializedViewNotPopulated, name)
		}
		if info.BackingTable == "" {
			return query.SQLViewDefinition{}, false, fmt.Errorf(
				"%w: materialized view %q has no backing storage", driver.ErrMaterializedViewNotPopulated, name)
		}
	}
	return query.SQLViewDefinition{Name: name, Query: buildMatViewReadQuery(info)}, true, nil
}

func (s *postgresSession) Views(ctx context.Context) ([]driver.ViewInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.txDDL != nil {
		return s.txDDL.viewInfos(), nil
	}
	if s.backend == nil {
		return nil, nil
	}
	return s.backend.viewRegistry().list(), nil
}

// explainPrefix is the part of an EXPLAIN that stands before its query.
func explainPrefix(parsed *sqlast.Statement) string {
	switch {
	case parsed.Analyze:
		return "EXPLAIN ANALYZE "
	case parsed.Explain:
		return "EXPLAIN "
	}
	return ""
}

func isStarColumn(c *sqlast.ResultColumn) bool {
	return c.Agg == sqlast.AggNone && c.Window == nil && c.Scalar == nil && c.Alias == "" &&
		c.Path != nil && len(c.Path.Segments) == 0
}

// nameStars replaces every star of a query over one relation by its columns.
func nameStars(tree *sqlast.SelectStmt, names []string) {
	var columns []sqlast.ResultColumn
	for i := range tree.Columns {
		if !isStarColumn(&tree.Columns[i]) {
			columns = append(columns, tree.Columns[i])
			continue
		}
		for _, name := range names {
			c := sqlast.ResultColumn{Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: name}}}}
			// A bare name that needs escaping would head the column as a pointer.
			if strings.ContainsAny(name, "./~") {
				c.Alias = name
			}
			columns = append(columns, c)
		}
	}
	tree.Columns = columns
}
