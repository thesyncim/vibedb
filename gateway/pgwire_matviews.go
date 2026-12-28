package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	clusterMatViewBackingPrefix = "__vibedb_mv_"
	clusterMatViewRowIDColumn   = "__vibedb_mv_row"
	clusterMatViewRowIDPointer  = "/__vibedb_mv_row"
	clusterMatViewMaxBatchBytes = 1 << 20
	clusterMatViewCleanupWait   = 30 * time.Second
)

func isMatViewBackingTable(name string) bool {
	return strings.HasPrefix(name, clusterMatViewBackingPrefix)
}

func buildMatViewReadQuery(info driver.ViewInfo) string {
	var b strings.Builder
	b.WriteString("SELECT ")
	for i, col := range info.Outputs {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteSQLIdentifier(col))
	}
	b.WriteString(" FROM ")
	b.WriteString(quoteSQLIdentifier(info.BackingTable))
	return b.String()
}

func clusterMatViewBackingTableName(name string, gen uint64) string {
	sum := sha256.Sum256([]byte(name))
	hashHex := hex.EncodeToString(sum[:4])
	var clean strings.Builder
	for i := 0; i < len(name) && clean.Len() < 24; i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z':
			clean.WriteByte(c)
		case c >= 'A' && c <= 'Z':
			clean.WriteByte(c + ('a' - 'A'))
		case c >= '0' && c <= '9', c == '_':
			clean.WriteByte(c)
		default:
			clean.WriteByte('_')
		}
	}
	prefix := strings.Trim(clean.String(), "_")
	if prefix == "" {
		prefix = "v"
	}
	return fmt.Sprintf("%s%s_%s_g%d", clusterMatViewBackingPrefix, prefix, hashHex, gen)
}

func parseBackingTableGeneration(backing string) uint64 {
	idx := strings.LastIndex(backing, "_g")
	if idx < 0 || idx+2 >= len(backing) {
		return 0
	}
	gen, err := strconv.ParseUint(backing[idx+2:], 10, 64)
	if err != nil {
		return 0
	}
	return gen
}

func allocateBackingTableName(name, prevBacking string, hasPhysicalTable func(string) bool) string {
	gen := parseBackingTableGeneration(prevBacking) + 1
	for {
		cand := clusterMatViewBackingTableName(name, gen)
		if hasPhysicalTable == nil || !hasPhysicalTable(cand) {
			return cand
		}
		gen++
	}
}

func buildMatViewCreateTableSQL(backingTable string, outputs []string) string {
	var b strings.Builder
	b.WriteString("CREATE TABLE ")
	b.WriteString(quoteSQLIdentifier(backingTable))
	b.WriteString(" (")
	b.WriteString(quoteSQLIdentifier(clusterMatViewRowIDColumn))
	b.WriteString(" BIGINT PRIMARY KEY")
	for _, col := range outputs {
		b.WriteString(", ")
		b.WriteString(quoteSQLIdentifier(col))
		b.WriteString(" ANY")
	}
	b.WriteByte(')')
	return b.String()
}

func escapeJSONPointerSegment(seg string) string {
	if !strings.ContainsAny(seg, "~/") {
		return seg
	}
	return strings.ReplaceAll(strings.ReplaceAll(seg, "~", "~0"), "/", "~1")
}

func (s *postgresSession) hasPhysicalClusterTable(name string) bool {
	if s == nil || s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return false
	}
	snap := s.backend.Executor.catalog.Current()
	if snap == nil {
		return false
	}
	for _, prof := range snap.ReplicatedTableProfiles() {
		if prof.Table == name {
			return true
		}
	}
	return false
}

func (s *postgresSession) hasUserClusterTable(name string) bool {
	if isMatViewBackingTable(name) {
		return false
	}
	return s.hasPhysicalClusterTable(name)
}

func (r *distributedViewRegistry) firstDependentOrdinaryViewLocked(target string) string {
	var dependents []string
	for i := range r.views.entries {
		info := &r.views.entries[i]
		if info.Materialized || info.Name == target {
			continue
		}
		if read, err := sqlast.Parse(info.Query); err == nil &&
			slices.Contains(coordinatorPhysicalTables(read), target) {
			dependents = append(dependents, info.Name)
		}
	}
	if len(dependents) == 0 {
		return ""
	}
	slices.Sort(dependents)
	return dependents[0]
}

// nameSingleRelationStar names the columns of `SELECT *` or `SELECT alias.*`
// over one materialized view, or one table with declared top-level columns,
// and reports whether it did.
func (reg *distributedViewRegistry) nameSingleRelationStar(snap *Snapshot, sel *sqlast.SelectStmt) bool {
	if sel == nil || sel.With != nil || sel.Set != nil ||
		len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable ||
		len(sel.Columns) != 1 || !isStarColumn(&sel.Columns[0]) {
		return false
	}
	relName := sel.From[0].Name
	var cols []string
	if info, ok := reg.lookupRelation(relName); ok && info.Materialized && len(info.Outputs) > 0 {
		cols = info.Outputs
	} else if snap != nil {
		if declared, ok := snap.declaredTableInfo(relName); ok && len(declared.Columns) > 0 {
			for _, c := range declared.Columns {
				if c.Path == clusterMatViewRowIDPointer {
					continue
				}
				trimmed := strings.TrimPrefix(c.Path, "/")
				if trimmed == "" || strings.Contains(trimmed, "/") {
					return false
				}
				cols = append(cols, strings.ReplaceAll(strings.ReplaceAll(trimmed, "~1", "/"), "~0", "~"))
			}
		}
	}
	if len(cols) == 0 {
		return false
	}
	nameStars(sel, cols)
	return true
}

func (s *postgresSession) resolveMatViewDefinition(
	ctx context.Context,
	stmt *sqlast.CreateViewStmt,
) (string, []string, error) {
	querySQL := stmt.QuerySQL
	if querySQL == "" {
		return "", nil, ErrMalformedRequest
	}
	var parser sqlast.Parser
	var parsed sqlast.Statement
	if err := parser.ParseStatement(&parsed, querySQL); err != nil {
		return "", nil, err
	}
	if parsed.Kind != sqlast.KindSelect || parsed.Explain || parsed.Select == nil {
		return "", nil, ErrMalformedRequest
	}
	if parsed.Select.Params != 0 {
		return "", nil, sqlast.NewFeatureNotSupportedError(
			querySQL, 0,
			"materialized view definitions cannot contain parameters",
		)
	}

	reg := s.backend.viewRegistry()
	var snap *Snapshot
	if s.backend.Executor != nil && s.backend.Executor.catalog != nil {
		snap = s.backend.Executor.catalog.Current()
	}
	if reg.nameSingleRelationStar(snap, parsed.Select) {
		named, err := sqlast.AppendSelect(nil, parsed.Select)
		if err != nil {
			return "", nil, err
		}
		querySQL = string(named)
		if err := parser.ParseStatement(&parsed, querySQL); err != nil {
			return "", nil, err
		}
	}

	// A parent without rows has columns, which is enough to check this one.
	reg.mu.RLock()
	expanded, viewed, err := viewReader{views: &reg.views, unpopulated: true}.expand(parsed.Select)
	reg.mu.RUnlock()
	if err != nil {
		return "", nil, err
	}
	targetSQL := querySQL
	if viewed {
		targetSQL = expanded
		if err := parser.ParseStatement(&parsed, targetSQL); err != nil {
			return "", nil, err
		}
	}
	targetTree := parsed.Select

	compiled, err := query.PrepareParsedStatement(targetSQL, targetTree)
	if err != nil {
		return "", nil, err
	}
	rawOutputs := slices.Clone(compiled.Columns())
	compiled.Release()

	if len(rawOutputs) == 0 {
		return "", nil, fmt.Errorf("gateway: materialized view %q must expose at least one output column", stmt.Name)
	}
	if len(stmt.Columns) > len(rawOutputs) {
		return "", nil, fmt.Errorf(
			"gateway: CREATE MATERIALIZED VIEW %q specifies %d column names, but query produces %d columns",
			stmt.Name, len(stmt.Columns), len(rawOutputs),
		)
	}
	outputs := make([]string, len(rawOutputs))
	for i := range rawOutputs {
		if i < len(stmt.Columns) {
			outputs[i] = stmt.Columns[i]
		} else {
			outputs[i] = rawOutputs[i]
		}
	}
	var seen bytemap.Table[uint32]
	if len(outputs) > 0 {
		seen.Reserve(len(outputs))
	}
	for _, out := range outputs {
		if out == "" || out == "*" {
			return "", nil, sqlast.NewFeatureNotSupportedError(
				querySQL, 0,
				"a materialized view requires an explicit stable name for every output column",
			)
		}
		if out == clusterMatViewRowIDColumn {
			return "", nil, sqlast.NewFeatureNotSupportedError(
				querySQL, 0,
				`column name "__vibedb_mv_row" is reserved for materialized view storage`,
			)
		}
		if _, dup := seen.PutString(out, 1); dup {
			return "", nil, fmt.Errorf(
				"%w: materialized view %q output %q appears more than once; use an explicit column list",
				driver.ErrDuplicateViewColumn, stmt.Name, out,
			)
		}
	}

	// Verify referenced physical tables exist in the cluster catalog.
	if coordinatorHasPhysicalReferences(targetTree) && s.backend.Executor != nil {
		if _, _, prepErr := s.backend.Executor.prepareCatalogWithRefresh(ctx, targetSQL); prepErr != nil {
			if _, isVirtual := virtualPGCatalogDeps(targetTree); !isVirtual {
				return "", nil, prepErr
			}
		}
	}

	return querySQL, outputs, nil
}

func (s *postgresSession) recreateMatViewIndexes(
	ctx context.Context,
	oldBacking string,
	newBacking string,
) error {
	if s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil || s.backend.DDL == nil {
		return nil
	}
	snap := s.backend.Executor.catalog.Current()
	if snap == nil {
		return nil
	}
	indexes := snap.Indexes(oldBacking)
	for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
		idx, ok := indexes.At(ordinal)
		if !ok || !idx.Ready() {
			continue
		}
		var b strings.Builder
		if idx.Flags&IndexUnique != 0 {
			b.WriteString("CREATE UNIQUE INDEX ")
		} else {
			b.WriteString("CREATE INDEX ")
		}
		b.WriteString(quoteSQLIdentifier(idx.Name))
		b.WriteString(" ON ")
		b.WriteString(quoteSQLIdentifier(newBacking))
		b.WriteString(" (")
		for pi := 0; pi < int(idx.PathCount); pi++ {
			if pi > 0 {
				b.WriteString(", ")
			}
			colPath, err := pointerToSQLPath(idx.Paths[pi])
			if err != nil {
				return err
			}
			b.WriteString(colPath)
		}
		b.WriteByte(')')
		if idx.Flags&IndexTin != 0 {
			b.WriteString(" USING tin")
		}
		if err := s.backend.DDL(ctx, s.authority, b.String()); err != nil {
			return err
		}
	}
	return nil
}

func (s *postgresSession) dropMatViewBackingBestEffort(ctx context.Context, backing string) {
	if backing == "" || s.backend == nil || s.backend.DDL == nil {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), clusterMatViewCleanupWait)
	defer cancel()
	_ = s.backend.DDL(cleanupCtx, s.authority, "DROP TABLE IF EXISTS "+quoteSQLIdentifier(backing))
}

func (p *postgresDDLStatement) execCreateMaterializedView(
	ctx context.Context,
	stmt *sqlast.CreateViewStmt,
) (driver.Result, error) {
	s := p.session
	if stmt == nil || !stmt.Materialized {
		return driver.Result{}, ErrMalformedRequest
	}
	if s.backend == nil || s.backend.DDL == nil {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(
			p.text, 0, "distributed CREATE MATERIALIZED VIEW requires coordinated DDL",
		)
	}
	name := stmt.Name
	if name == "" || !utf8.ValidString(name) {
		return driver.Result{}, ErrMalformedRequest
	}
	if isMatViewBackingTable(name) {
		return driver.Result{}, fmt.Errorf("gateway: materialized view name %q uses reserved internal prefix", name)
	}

	reg := s.backend.viewRegistry()
	reg.matviewMu.Lock()
	defer reg.matviewMu.Unlock()

	if reg.store == nil {
		return driver.Result{}, errViewsNeedCatalog
	}
	reg.mu.RLock()
	existing, exists := reg.views.get(name)
	reg.mu.RUnlock()
	if exists {
		if existing.Materialized {
			if stmt.IfNotExists {
				return driver.Result{}, nil
			}
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrMaterializedViewExists, name)
		}
		return driver.Result{}, fmt.Errorf("%w: relation %q is a view", driver.ErrMaterializedViewExists, name)
	}
	if s.hasUserClusterTable(name) {
		return driver.Result{}, fmt.Errorf("%w: relation %q is a table", driver.ErrMaterializedViewExists, name)
	}
	if s.ddl(s.txDDL).sequenceExists(name) {
		return driver.Result{}, fmt.Errorf("%w: relation %q is a sequence", driver.ErrMaterializedViewExists, name)
	}

	resolvedQuerySQL, outputs, err := s.resolveMatViewDefinition(ctx, stmt)
	if err != nil {
		return driver.Result{}, err
	}

	if !stmt.WithNoData && s.backend.Write == nil && s.backend.DistributedTxn == nil {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(
			p.text, 0, "distributed CREATE MATERIALIZED VIEW WITH DATA requires a write backend",
		)
	}

	backing := allocateBackingTableName(name, "", s.hasPhysicalClusterTable)
	createSQL := buildMatViewCreateTableSQL(backing, outputs)
	if err := s.backend.DDL(ctx, s.authority, createSQL); err != nil {
		return driver.Result{}, err
	}

	if !stmt.WithNoData {
		if _, err := s.populateMatView(ctx, backing, resolvedQuerySQL, outputs); err != nil {
			s.dropMatViewBackingBestEffort(ctx, backing)
			return driver.Result{}, err
		}
	}

	info := driver.ViewInfo{
		Name:         name,
		Query:        resolvedQuerySQL,
		Columns:      slices.Clone(stmt.Columns),
		Outputs:      slices.Clone(outputs),
		Materialized: true,
		Populated:    !stmt.WithNoData,
		BackingTable: backing,
	}

	reg.mu.Lock()
	if prev, dup := reg.views.get(name); dup {
		reg.mu.Unlock()
		s.dropMatViewBackingBestEffort(ctx, backing)
		if prev.Materialized && stmt.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrMaterializedViewExists, name)
	}
	reg.views.set(info)
	if err := reg.saveLocked(ctx); err != nil {
		reg.views.delete(name)
		reg.mu.Unlock()
		s.dropMatViewBackingBestEffort(ctx, backing)
		return driver.Result{}, err
	}
	reg.mu.Unlock()
	return driver.Result{}, nil
}

func (p *postgresDDLStatement) execRefreshMaterializedView(
	ctx context.Context,
	stmt *sqlast.RefreshMaterializedViewStmt,
) (driver.Result, error) {
	s := p.session
	if stmt == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	if s.backend == nil || s.backend.DDL == nil {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(
			p.text, 0, "distributed REFRESH MATERIALIZED VIEW requires coordinated DDL",
		)
	}
	name := stmt.Name
	reg := s.backend.viewRegistry()
	reg.matviewMu.Lock()
	defer reg.matviewMu.Unlock()

	reg.mu.RLock()
	prev, exists := reg.views.get(name)
	reg.mu.RUnlock()
	if !exists {
		if s.hasUserClusterTable(name) {
			return driver.Result{}, fmt.Errorf("%w: %q is a table, not a materialized view", driver.ErrWrongObjectType, name)
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrMaterializedViewNotFound, name)
	}
	if !prev.Materialized {
		return driver.Result{}, fmt.Errorf("%w: %q is a view, not a materialized view", driver.ErrWrongObjectType, name)
	}

	if stmt.WithNoData {
		if err := dbjob.Seal(ctx); err != nil {
			return driver.Result{}, err
		}
		updated := cloneViewInfo(prev)
		updated.Populated = false

		reg.mu.Lock()
		reg.views.set(updated)
		if err := reg.saveLocked(ctx); err != nil {
			reg.views.set(prev)
			reg.mu.Unlock()
			return driver.Result{}, err
		}
		reg.mu.Unlock()

		if err := s.backend.DDL(ctx, s.authority, "TRUNCATE TABLE "+quoteSQLIdentifier(prev.BackingTable)); err != nil {
			reg.mu.Lock()
			reg.views.set(prev)
			if reg.saveLocked(context.WithoutCancel(ctx)) != nil {
				reg.generation++
			}
			reg.mu.Unlock()
			return driver.Result{}, err
		}
		return driver.Result{}, nil
	}

	if s.backend.Write == nil && s.backend.DistributedTxn == nil {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(
			p.text, 0, "distributed REFRESH MATERIALIZED VIEW requires a write backend",
		)
	}

	// 1. Provision a fresh generation backing table, recreate any indexes, and
	// populate it. The query opens after the DDL, which waits for open reads.
	newBacking := allocateBackingTableName(name, prev.BackingTable, s.hasPhysicalClusterTable)
	// The private generation can be dropped until the view pointer changes.
	child := dbjob.Child(ctx)
	if err := dbjob.Report(ctx, 0); err != nil {
		return driver.Result{}, err
	}
	if err := s.backend.DDL(child, s.authority, buildMatViewCreateTableSQL(newBacking, prev.Outputs)); err != nil {
		return driver.Result{}, err
	}
	abort := func(cause error) (driver.Result, error) {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), clusterMatViewCleanupWait)
		defer cancel()
		err := s.backend.DDL(dbjob.Child(cleanup), s.authority, "DROP TABLE IF EXISTS "+quoteSQLIdentifier(newBacking))
		if err == nil {
			err = dbjob.Cleared(cleanup)
		}
		return driver.Result{}, errors.Join(cause, err)
	}
	if err := dbjob.TrackCheckpoint(ctx, "view:"+newBacking); err != nil {
		return abort(err)
	}
	if err := s.recreateMatViewIndexes(child, prev.BackingTable, newBacking); err != nil {
		return abort(err)
	}
	rows, err := s.populateMatView(ctx, newBacking, prev.Query, prev.Outputs)
	if err != nil {
		return abort(err)
	}
	if err := dbjob.Publish(ctx, uint64(rows)); err != nil {
		return abort(err)
	}

	// 2. Atomically switch the live backing table pointer and persist durably.
	updated := cloneViewInfo(prev)
	updated.BackingTable = newBacking
	updated.Populated = true

	reg.mu.Lock()
	reg.views.set(updated)
	if err := reg.saveLocked(ctx); err != nil {
		reg.views.set(prev)
		reg.mu.Unlock()
		s.dropMatViewBackingBestEffort(child, newBacking)
		return driver.Result{}, err
	}
	reg.mu.Unlock()

	// 3. Retire the old backing table after the new snapshot is live and durable.
	if prev.BackingTable != "" && prev.BackingTable != newBacking {
		s.dropMatViewBackingBestEffort(child, prev.BackingTable)
	}
	return driver.Result{}, nil
}

func (p *postgresDDLStatement) execDropMaterializedView(
	ctx context.Context,
	stmt *sqlast.DropViewStmt,
) (driver.Result, error) {
	s := p.session
	if stmt == nil || !stmt.Materialized {
		return driver.Result{}, ErrMalformedRequest
	}
	if s.backend == nil || s.backend.DDL == nil {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(
			p.text, 0, "distributed DROP MATERIALIZED VIEW requires coordinated DDL",
		)
	}
	name := stmt.Name
	reg := s.backend.viewRegistry()
	reg.matviewMu.Lock()
	defer reg.matviewMu.Unlock()

	reg.mu.Lock()
	prev, exists := reg.views.get(name)
	if exists && !prev.Materialized {
		reg.mu.Unlock()
		return driver.Result{}, fmt.Errorf("%w: %q is a view, not a materialized view", driver.ErrWrongObjectType, name)
	}
	if !exists {
		reg.mu.Unlock()
		if s.hasUserClusterTable(name) {
			return driver.Result{}, fmt.Errorf("%w: %q is a table, not a materialized view", driver.ErrWrongObjectType, name)
		}
		if stmt.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrMaterializedViewNotFound, name)
	}
	if dep := reg.firstDependentOrdinaryViewLocked(name); dep != "" {
		reg.mu.Unlock()
		return driver.Result{}, fmt.Errorf(
			"%w: materialized view %q is required by view %q; DROP dependent views first",
			driver.ErrDependentObjects, name, dep,
		)
	}
	reg.views.delete(name)
	if err := reg.saveLocked(ctx); err != nil {
		reg.views.set(prev)
		reg.mu.Unlock()
		return driver.Result{}, err
	}
	reg.mu.Unlock()

	if prev.BackingTable != "" {
		if err := s.backend.DDL(ctx, s.authority, "DROP TABLE IF EXISTS "+quoteSQLIdentifier(prev.BackingTable)); err != nil {
			reg.mu.Lock()
			reg.views.set(prev)
			if reg.saveLocked(context.WithoutCancel(ctx)) != nil {
				reg.generation++
			}
			reg.mu.Unlock()
			return driver.Result{}, err
		}
	}
	return driver.Result{}, nil
}

func rewriteMatViewIndexDDL(text string, parsed *sqlast.Statement, backingTable string) (string, error) {
	if parsed == nil || backingTable == "" {
		return text, nil
	}
	var pos int
	switch parsed.Kind {
	case sqlast.KindCreateIndex:
		if parsed.CreateIndex == nil {
			return text, nil
		}
		pos = parsed.CreateIndex.Pos
	case sqlast.KindDropIndex:
		if parsed.DropIndex == nil || !parsed.DropIndex.HasTable {
			return text, nil
		}
		pos = parsed.DropIndex.TablePos
	default:
		return text, nil
	}
	if pos < 0 || pos >= len(text) {
		return "", ErrMalformedRequest
	}
	end := pos + 1
	if text[pos] == '"' {
		for end < len(text) && (text[end] != '"' || end+1 < len(text) && text[end+1] == '"') {
			if text[end] == '"' {
				end++
			}
			end++
		}
		end++
	} else {
		for end < len(text) && (isIdentByte(text[end]) || text[end] >= 0x80) {
			end++
		}
	}
	if end > len(text) {
		return "", ErrMalformedRequest
	}
	return text[:pos] + quoteSQLIdentifier(backingTable) + text[end:], nil
}

// attachMatViewTableInfos filters internal materialized-view backing tables out
// of the user-visible table list and adds TableInfo entries with
// MaterializedView metadata for every registered cluster materialized view.
func (s *postgresSession) attachMatViewTableInfos(
	snapshot *Snapshot,
	tables []driver.TableInfo,
) []driver.TableInfo {
	var matviews []driver.ViewInfo
	if s.backend != nil {
		matviews = s.backend.viewRegistry().listMatViews()
	}
	var backingIdx bytemap.Table[uint32]
	filtered := make([]driver.TableInfo, 0, len(tables)+len(matviews))
	for i := range tables {
		if isMatViewBackingTable(tables[i].Name) {
			backingIdx.PutString(tables[i].Name, uint32(i))
			continue
		}
		filtered = append(filtered, tables[i])
	}
	var colIdx bytemap.Table[uint32]
	for _, mv := range matviews {
		ti := driver.TableInfo{
			Name: mv.Name,
			MaterializedView: &driver.MaterializedViewInfo{
				Query:     mv.Query,
				Columns:   slices.Clone(mv.Columns),
				Outputs:   slices.Clone(mv.Outputs),
				Populated: mv.Populated,
			},
		}
		var backingCols []driver.ColumnInfo
		colIdx.Reset()
		if bi, ok := backingIdx.GetString(mv.BackingTable); ok {
			bt := &tables[bi]
			ti.Indexes = slices.Clone(bt.Indexes)
			backingCols = bt.Columns
			for ci := range backingCols {
				path := backingCols[ci].Path
				if path == clusterMatViewRowIDPointer {
					continue
				}
				colIdx.PutString(path, uint32(ci))
			}
		} else if snapshot != nil && mv.BackingTable != "" {
			indexes := snapshot.Indexes(mv.BackingTable)
			for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
				index, ok := indexes.At(ordinal)
				if !ok || !index.Ready() {
					continue
				}
				paths := make([]string, int(index.PathCount))
				copy(paths, index.Paths[:index.PathCount])
				ti.Indexes = append(ti.Indexes, driver.IndexInfo{
					Name: index.Name, Unique: index.Flags&IndexUnique != 0, Paths: paths,
				})
			}
		}
		if len(mv.Outputs) > 0 {
			ti.Columns = make([]driver.ColumnInfo, 0, len(mv.Outputs))
			for _, out := range mv.Outputs {
				ptr := "/" + escapeJSONPointerSegment(out)
				if ci, ok := colIdx.GetString(ptr); ok {
					ti.Columns = append(ti.Columns, backingCols[ci])
				} else {
					ti.Columns = append(ti.Columns, driver.ColumnInfo{
						Path:  ptr,
						Types: sqlast.TypeAny,
					})
				}
			}
		}
		filtered = append(filtered, ti)
	}
	slices.SortFunc(filtered, func(a, b driver.TableInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return filtered
}

var pgMatviewsColumns = []string{
	"schemaname",
	"matviewname",
	"matviewowner",
	"tablespace",
	"hasindexes",
	"ispopulated",
	"definition",
}

// expandVirtualPGMatviewsStar expands `SELECT * FROM [pg_catalog.]pg_matviews`
// (and `alias.*`) to the 7 standard PostgreSQL pg_matviews columns so clients
// receive typed SQL columns instead of a raw JSON document column.
func expandVirtualPGMatviewsStar(text string, tree *sqlast.SelectStmt) (string, bool) {
	if tree == nil || tree.With != nil || tree.Set != nil ||
		len(tree.From) != 1 || tree.From[0].Kind != sqlast.RelationTable {
		return text, false
	}
	relLower := strings.ToLower(tree.From[0].Name)
	if relLower != "pg_matviews" && relLower != "pg_catalog.pg_matviews" {
		return text, false
	}
	if !slices.ContainsFunc(tree.Columns, func(c sqlast.ResultColumn) bool { return isStarColumn(&c) }) {
		return text, false
	}
	nameStars(tree, pgMatviewsColumns)
	named, err := sqlast.AppendSelect(nil, tree)
	return string(named), err == nil
}

// IsRefreshBacking checks that a recovery record names a generated backing
// table for this specific view.
func IsRefreshBacking(view, table string) bool {
	gen := parseBackingTableGeneration(table)
	return gen != 0 && clusterMatViewBackingTableName(view, gen) == table
}
