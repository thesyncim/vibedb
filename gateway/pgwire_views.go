package gateway

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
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

// viewSet stores view definitions in a dense value slice indexed by a lazy
// pointer-free bytemap.Table[uint32]. Not safe for concurrent use.
type viewSet struct {
	index   *bytemap.Table[uint32]
	entries []driver.ViewInfo
}

func (s *viewSet) len() int {
	if s == nil {
		return 0
	}
	return len(s.entries)
}

func (s *viewSet) get(name string) (driver.ViewInfo, bool) {
	if s == nil || s.index == nil {
		return driver.ViewInfo{}, false
	}
	idx, ok := s.index.GetString(name)
	if !ok {
		return driver.ViewInfo{}, false
	}
	return s.entries[idx], true
}

func (s *viewSet) has(name string) bool {
	return s != nil && s.index != nil && s.index.HasString(name)
}

func (s *viewSet) set(info driver.ViewInfo) {
	if s.index == nil {
		s.index = bytemap.NewTable[uint32](4)
	}
	if idx, ok := s.index.GetString(info.Name); ok {
		s.entries[idx] = info
		return
	}
	idx := uint32(len(s.entries))
	s.entries = append(s.entries, info)
	s.index.PutString(info.Name, idx)
}

func (s *viewSet) delete(name string) (driver.ViewInfo, bool) {
	if s == nil || s.index == nil {
		return driver.ViewInfo{}, false
	}
	idx, ok := s.index.DeleteString(name)
	if !ok {
		return driver.ViewInfo{}, false
	}
	prev := s.entries[idx]
	last := uint32(len(s.entries) - 1)
	if idx != last {
		moved := s.entries[last]
		s.entries[idx] = moved
		s.index.PutString(moved.Name, idx)
	}
	s.entries[last] = driver.ViewInfo{}
	s.entries = s.entries[:last]
	return prev, true
}

func (s *viewSet) clone() viewSet {
	if s == nil || len(s.entries) == 0 {
		return viewSet{}
	}
	out := viewSet{
		index:   bytemap.NewTable[uint32](len(s.entries)),
		entries: make([]driver.ViewInfo, len(s.entries)),
	}
	for i := range s.entries {
		cp := cloneViewInfo(s.entries[i])
		out.entries[i] = cp
		out.index.PutString(cp.Name, uint32(i))
	}
	return out
}

func (s *viewSet) replaceAll(entries []driver.ViewInfo) {
	if len(entries) == 0 {
		s.index = nil
		s.entries = nil
		return
	}
	s.index = bytemap.NewTable[uint32](len(entries))
	s.entries = make([]driver.ViewInfo, 0, len(entries))
	for _, info := range entries {
		s.set(cloneViewInfo(info))
	}
}

func (s *viewSet) list(materialized bool) []driver.ViewInfo {
	if s == nil || len(s.entries) == 0 {
		return nil
	}
	var out []driver.ViewInfo
	for i := range s.entries {
		if s.entries[i].Materialized != materialized {
			continue
		}
		out = append(out, cloneViewInfo(s.entries[i]))
	}
	slices.SortFunc(out, func(a, b driver.ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (s *viewSet) snapshot() []driver.ViewInfo {
	if s == nil || len(s.entries) == 0 {
		return make([]driver.ViewInfo, 0)
	}
	out := make([]driver.ViewInfo, len(s.entries))
	for i := range s.entries {
		out[i] = cloneViewInfo(s.entries[i])
	}
	slices.SortFunc(out, func(a, b driver.ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

// firstDependent returns the lexicographically first view (ordinary or
// materialized) that directly references target.
func (s *viewSet) firstDependent(target string) (string, bool) {
	var best string
	var bestMat bool
	if s == nil {
		return "", false
	}
	for i := range s.entries {
		info := &s.entries[i]
		if info.Name == target {
			continue
		}
		read, err := sqlast.Parse(info.Query)
		if err != nil || !slices.Contains(coordinatorPhysicalTables(read), target) {
			continue
		}
		if best == "" || info.Name < best {
			best, bestMat = info.Name, info.Materialized
		}
	}
	return best, bestMat
}

// dependentOrdinary returns all ordinary views that transitively depend on
// target, plus the first dependent materialized view if any.
func (s *viewSet) dependentOrdinary(target string) ([]string, string) {
	if s == nil || len(s.entries) == 0 {
		return nil, ""
	}
	var out []string
	var seen []bool
	var matDep string
	for i := range s.entries {
		info := &s.entries[i]
		if info.Name == target {
			continue
		}
		read, err := sqlast.Parse(info.Query)
		if err != nil || !slices.Contains(coordinatorPhysicalTables(read), target) {
			continue
		}
		if info.Materialized {
			if matDep == "" || info.Name < matDep {
				matDep = info.Name
			}
			continue
		}
		if seen == nil {
			seen = make([]bool, len(s.entries))
		}
		seen[i] = true
		out = append(out, info.Name)
	}
	for head := 0; head < len(out); head++ {
		cur := out[head]
		for i := range s.entries {
			info := &s.entries[i]
			if info.Name == target || seen[i] {
				continue
			}
			read, err := sqlast.Parse(info.Query)
			if err != nil || !slices.Contains(coordinatorPhysicalTables(read), cur) {
				continue
			}
			if info.Materialized {
				if matDep == "" || info.Name < matDep {
					matDep = info.Name
				}
				continue
			}
			seen[i] = true
			out = append(out, info.Name)
		}
	}
	slices.Sort(out)
	return out, matDep
}

type distributedViewSnap struct {
	views      viewSet
	generation uint64
}

type distributedViewRegistry struct {
	mu         sync.RWMutex
	matviewMu  sync.Mutex
	snap       atomic.Pointer[distributedViewSnap]
	views      viewSet
	store      DistributedViewStore
	generation uint64
}

func newDistributedViewRegistry(store DistributedViewStore) *distributedViewRegistry {
	r := &distributedViewRegistry{
		store: store,
	}
	// Publish an initial empty snapshot when backed by a catalog store so
	// steady-state reads stay wait-free from query #1. Tests passing a nil
	// store mutate r.views directly and fall back to r.mu.RLock.
	if store != nil {
		r.publishSnapLocked()
	}
	return r
}

func (r *distributedViewRegistry) publishSnapLocked() {
	r.snap.Store(&distributedViewSnap{
		views:      r.views.clone(),
		generation: r.generation,
	})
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
	if snap := r.snap.Load(); snap != nil {
		return snap.generation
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
	if snap := r.snap.Load(); snap != nil {
		return snap.views.list(false)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.views.list(false)
}

func (r *distributedViewRegistry) listMatViews() []driver.ViewInfo {
	if r == nil {
		return nil
	}
	if snap := r.snap.Load(); snap != nil {
		return snap.views.list(true)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.views.list(true)
}

func (r *distributedViewRegistry) lookupRelation(name string) (driver.ViewInfo, bool) {
	if r == nil || name == "" {
		return driver.ViewInfo{}, false
	}
	if snap := r.snap.Load(); snap != nil {
		info, ok := snap.views.get(name)
		if !ok {
			return driver.ViewInfo{}, false
		}
		return cloneViewInfo(info), true
	}
	r.mu.RLock()
	info, ok := r.views.get(name)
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
	if snap := r.snap.Load(); snap != nil {
		return snap.views.has(name)
	}
	r.mu.RLock()
	ok := r.views.has(name)
	r.mu.RUnlock()
	return ok
}

func (r *distributedViewRegistry) snapshotLocked() []driver.ViewInfo {
	return r.views.snapshot()
}

// saveLocked publishes the registry's views and starts a new generation.
func (r *distributedViewRegistry) saveLocked(ctx context.Context) error {
	if r.store == nil {
		r.snap.Store(nil)
		return errViewsNeedCatalog
	}
	if err := r.store.Save(ctx, r.snapshotLocked()); err != nil {
		// Invalidate the RCU snapshot so any caller rolling back r.views or
		// bumping r.generation directly under r.mu is never shadowed by stale data.
		r.snap.Store(nil)
		return err
	}
	r.generation++
	r.publishSnapLocked()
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
	prev, exists := r.views.get(stmt.Name)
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
	newOutputs := selectOutputNames(stmt.QuerySQL, stmt.Columns)
	if exists && stmt.OrReplace && !prev.Materialized {
		if oldOutputs := viewOutputNames(prev); len(oldOutputs) != 0 && len(newOutputs) != 0 {
			if err := driver.CheckViewReplaceColumns(stmt.Name, oldOutputs, newOutputs); err != nil {
				return err
			}
		}
	}
	info := driver.ViewInfo{
		Name:    stmt.Name,
		Query:   stmt.QuerySQL,
		Columns: slices.Clone(stmt.Columns),
		Outputs: slices.Clone(newOutputs),
	}
	r.views.set(info)
	err := r.saveLocked(context.Background())
	if err != nil && exists {
		r.views.set(prev)
	} else if err != nil {
		r.views.delete(stmt.Name)
	}
	return err
}

func (r *distributedViewRegistry) dropView(stmt *sqlast.DropViewStmt, hasTable func(string) bool) error {
	if stmt == nil {
		return ErrMalformedRequest
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	prev, exists := r.views.get(stmt.Name)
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
	if dep, isMat := r.views.firstDependent(stmt.Name); dep != "" {
		kind := "view"
		if isMat {
			kind = "materialized view"
		}
		return fmt.Errorf("%w: view %q is required by %s %q; DROP dependent views first", driver.ErrDependentObjects, stmt.Name, kind, dep)
	}
	r.views.delete(stmt.Name)
	err := r.saveLocked(context.Background())
	if err != nil {
		r.views.set(prev)
	}
	return err
}

// viewOutputNames returns the output column names of info, parsing its query
// when older catalog entries did not persist Outputs.
func viewOutputNames(info driver.ViewInfo) []string {
	if len(info.Outputs) != 0 {
		return info.Outputs
	}
	return selectOutputNames(info.Query, info.Columns)
}

func selectOutputNames(querySQL string, columns []string) []string {
	if len(columns) != 0 {
		return columns
	}
	sel, err := sqlast.Parse(querySQL)
	if err != nil || sel == nil || sel.Set != nil {
		return nil
	}
	out := make([]string, len(sel.Columns))
	for i := range sel.Columns {
		col := &sel.Columns[i]
		if col.Alias != "" {
			out[i] = col.Alias
			continue
		}
		if col.Agg != sqlast.AggNone || col.Window != nil || col.Scalar != nil || col.Path == nil {
			return nil
		}
		segs := col.Path.Segments
		if len(segs) == 0 || segs[len(segs)-1].IsIndex {
			return nil
		}
		out[i] = segs[len(segs)-1].Key
	}
	return out
}

func (r *distributedViewRegistry) firstDependentView(target string) (string, bool) {
	if r == nil {
		return "", false
	}
	if snap := r.snap.Load(); snap != nil {
		return snap.views.firstDependent(target)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.views.firstDependent(target)
}

func (r *distributedViewRegistry) firstDependentMatView(target string) string {
	if r == nil {
		return ""
	}
	if snap := r.snap.Load(); snap != nil {
		_, mat := snap.views.dependentOrdinary(target)
		return mat
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, mat := r.views.dependentOrdinary(target)
	return mat
}

func (r *distributedViewRegistry) dropDependentOrdinaryViews(ctx context.Context, target string) (bool, error) {
	if r == nil {
		return false, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	deps, mat := r.views.dependentOrdinary(target)
	if mat != "" {
		return false, fmt.Errorf("%w: table %q is required by materialized view %q; DROP dependent views first", driver.ErrDependentObjects, target, mat)
	}
	if len(deps) == 0 {
		return false, nil
	}
	saved := make([]driver.ViewInfo, 0, len(deps))
	for _, name := range deps {
		if prev, ok := r.views.delete(name); ok {
			saved = append(saved, prev)
		}
	}
	if err := r.saveLocked(ctx); err != nil {
		for _, info := range saved {
			r.views.set(info)
		}
		return false, err
	}
	return true, nil
}

// applyCatalog installs the views a newer catalog head lists: set replaces
// or adds, dropped removes.
func (r *distributedViewRegistry) applyCatalog(set map[string]driver.ViewInfo, dropped map[string][sha256.Size]byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, info := range set {
		r.views.set(cloneViewInfo(info))
	}
	for name := range dropped {
		r.views.delete(name)
	}
	r.generation++
	r.publishSnapLocked()
}

func (r *distributedViewRegistry) hasAny() bool {
	if r == nil {
		return false
	}
	if snap := r.snap.Load(); snap != nil {
		return snap.views.len() > 0
	}
	r.mu.RLock()
	n := r.views.len()
	r.mu.RUnlock()
	return n > 0
}

// expandViews answers a query over stored tables for tree, which names views
// or materialized views, and reports whether it named any, also on an error. It uses tree up.
func (r *distributedViewRegistry) expandViews(tree *sqlast.SelectStmt) (string, bool, error) {
	if r == nil {
		return "", false, nil
	}
	if snap := r.snap.Load(); snap != nil {
		return viewReader{views: &snap.views}.expand(tree)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return viewReader{views: &r.views}.expand(tree)
}

// expandViews follows the views of the session's own transaction, or else the
// published ones.
func (s *postgresSession) expandViews(tree *sqlast.SelectStmt) (string, bool, error) {
	if s.txDDL != nil {
		return viewReader{ddl: s.txDDL}.expand(tree)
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
	views *viewSet
	ddl   *sessionDDLState
	// unpopulated admits a materialized view without rows, whose columns are
	// known, to check a definition over it.
	unpopulated bool
}

func (v viewReader) hasAny() bool {
	if v.ddl != nil {
		return v.ddl.hasAnyShadowView()
	}
	return v.views.len() > 0
}

func (v viewReader) get(name string) (driver.ViewInfo, bool) {
	if v.ddl != nil {
		return v.ddl.shadowView(name)
	}
	return v.views.get(name)
}

func (v viewReader) has(name string) bool {
	if v.ddl != nil {
		_, ok := v.ddl.shadowView(name)
		return ok
	}
	return v.views.has(name)
}

func (v viewReader) expand(tree *sqlast.SelectStmt) (string, bool, error) {
	if !v.hasAny() || !sqlast.AnyTable(tree, func(ref *sqlast.TableRef) bool {
		return v.has(ref.Name)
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
	if snap := r.snap.Load(); snap != nil {
		if snap.views.len() == 0 {
			return nil
		}
		v := viewReader{views: &snap.views}
		sqlast.AnyTable(tree, func(ref *sqlast.TableRef) bool {
			read := &sqlast.SelectStmt{From: []sqlast.TableRef{*ref}}
			_, err = query.ExpandSQLViews("", read, v, query.SQLViewExpansionOptions{Merge: true})
			return err != nil
		})
		return err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.views.len() == 0 {
		return nil
	}
	v := viewReader{views: &r.views}
	sqlast.AnyTable(tree, func(ref *sqlast.TableRef) bool {
		read := &sqlast.SelectStmt{From: []sqlast.TableRef{*ref}}
		_, err = query.ExpandSQLViews("", read, v, query.SQLViewExpansionOptions{Merge: true})
		return err != nil
	})
	return err
}

func (v viewReader) ResolveSQLView(name string) (query.SQLViewDefinition, bool, error) {
	info, ok := v.get(name)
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
