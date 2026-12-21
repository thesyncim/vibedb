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

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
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

func (s *postgresSession) hasClusterSequence(name string) bool {
	if s == nil || s.backend == nil {
		return false
	}
	seqs, err := s.backend.sequenceManager().ListSequences()
	if err != nil {
		return false
	}
	for _, seq := range seqs {
		if seq.Name == name {
			return true
		}
	}
	return false
}

func (r *distributedViewRegistry) firstDependentOrdinaryViewLocked(target string) string {
	var dependents []string
	for _, info := range r.views {
		if info.Materialized || info.Name == target {
			continue
		}
		var p sqlast.Parser
		var parsed sqlast.Statement
		if err := p.ParseStatement(&parsed, info.Query); err == nil && parsed.Kind == sqlast.KindSelect && parsed.Select != nil {
			if slices.Contains(coordinatorPhysicalTables(parsed.Select), target) {
				dependents = append(dependents, info.Name)
			}
			continue
		}
		if sqlContainsIdentifier(info.Query, target) {
			dependents = append(dependents, info.Name)
		}
	}
	if len(dependents) == 0 {
		return ""
	}
	slices.Sort(dependents)
	return dependents[0]
}

// tryExpandSingleTableMatViewWildcard expands `SELECT * FROM <rel>` or
// `SELECT alias.* FROM <rel> [AS alias]` when <rel> is a registered
// materialized view or a declared cluster table with known top-level columns.
func tryExpandSingleTableMatViewWildcard(
	reg *distributedViewRegistry,
	snap *Snapshot,
	querySQL string,
	sel *sqlast.SelectStmt,
) (string, bool) {
	if sel == nil || sel.With != nil || sel.Set != nil ||
		len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable ||
		len(sel.Columns) != 1 || !isViewWildcardColumn(&sel.Columns[0]) ||
		sel.Columns[0].Alias != "" {
		return querySQL, false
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
					return querySQL, false
				}
				cols = append(cols, strings.ReplaceAll(strings.ReplaceAll(trimmed, "~1", "/"), "~0", "~"))
			}
		}
	}
	if len(cols) == 0 {
		return querySQL, false
	}
	wStart, wEnd, ok := findWildcardSpan(querySQL, sel.Columns[0].Pos)
	if !ok {
		return querySQL, false
	}
	qualifier := ""
	if dot := strings.LastIndexByte(querySQL[wStart:wEnd], '.'); dot >= 0 {
		qualifier = strings.TrimSpace(querySQL[wStart:wStart+dot]) + "."
	}
	var proj strings.Builder
	for i, c := range cols {
		if i > 0 {
			proj.WriteString(", ")
		}
		proj.WriteString(qualifier)
		writeViewProjectionColumn(&proj, c, c)
	}
	expanded, ok := applySQLTextEdits(querySQL, []sqlTextEdit{{
		start:       wStart,
		end:         wEnd,
		replacement: proj.String(),
	}})
	if !ok {
		return querySQL, false
	}
	return expanded, true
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
	if expandedStar, ok := tryExpandSingleTableMatViewWildcard(reg, snap, querySQL, parsed.Select); ok {
		var p2 sqlast.Parser
		var parsed2 sqlast.Statement
		if err := p2.ParseStatement(&parsed2, expandedStar); err == nil && parsed2.Kind == sqlast.KindSelect && parsed2.Select != nil {
			querySQL = expandedStar
			parsed = parsed2
		}
	}

	// Expand ordinary views and materialized views (allowing unpopulated parents
	// during schema resolution so WITH NO DATA can validate columns cleanly).
	expandedSQL, changed, err := reg.expandViewAndMatViewSQLWithOptions(querySQL, parsed.Select, true)
	if err != nil {
		return "", nil, err
	}
	targetSQL := querySQL
	targetTree := parsed.Select
	if changed {
		var ep sqlast.Parser
		var epStmt sqlast.Statement
		if err := ep.ParseStatement(&epStmt, expandedSQL); err != nil {
			return "", nil, err
		}
		if epStmt.Kind != sqlast.KindSelect || epStmt.Select == nil {
			return "", nil, ErrMalformedRequest
		}
		targetSQL = expandedSQL
		targetTree = epStmt.Select
	}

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
	seen := make(map[string]struct{}, len(outputs))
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
		if _, dup := seen[out]; dup {
			return "", nil, fmt.Errorf(
				"%w: materialized view %q output %q appears more than once; use an explicit column list",
				driver.ErrDuplicateViewColumn, stmt.Name, out,
			)
		}
		seen[out] = struct{}{}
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

func (s *postgresSession) evaluateMatViewQuery(
	ctx context.Context,
	querySQL string,
	expectedCols int,
) ([][]shardservice.Cell, error) {
	if s.backend == nil || s.backend.Executor == nil {
		return nil, ErrNoCatalog
	}
	reg := s.backend.viewRegistry()
	var parser sqlast.Parser
	var parsed sqlast.Statement
	if err := parser.ParseStatement(&parsed, querySQL); err != nil {
		return nil, err
	}
	if parsed.Kind != sqlast.KindSelect || parsed.Select == nil {
		return nil, ErrMalformedRequest
	}
	expandedSQL, changed, err := reg.expandViewAndMatViewSQL(querySQL, parsed.Select)
	if err != nil {
		return nil, err
	}
	if changed {
		var ep sqlast.Parser
		var epStmt sqlast.Statement
		if err := ep.ParseStatement(&epStmt, expandedSQL); err != nil {
			return nil, err
		}
		if epStmt.Kind != sqlast.KindSelect || epStmt.Select == nil {
			return nil, ErrMalformedRequest
		}
		querySQL = expandedSQL
		parsed = epStmt
	}

	// Local scalar query (e.g. SELECT 1 AS a, 'ok' AS b) with no physical table references.
	if !coordinatorHasPhysicalReferences(parsed.Select) {
		compiled, err := query.PrepareParsedStatement(querySQL, parsed.Select)
		if err != nil {
			return nil, err
		}
		defer compiled.Release()
		if len(compiled.Columns()) != expectedCols {
			return nil, fmt.Errorf(
				"gateway: materialized view query returned %d columns, expected %d",
				len(compiled.Columns()), expectedCols,
			)
		}
		exec := &query.Exec{Options: query.ExecOptions{
			Clock:             s.clock.current,
			Cancel:            s.flag,
			Memory:            s.statementMemory(),
			ResultRows:        s.rows,
			ResultBytes:       s.bytes,
			IntermediateBytes: s.intermediate,
			SpillBytes:        s.tempFileLimit,
			Sequences:         s.sequenceSession(),
			Extensions:        s.queryExtensions(),
		}}
		defer exec.Release()
		cursor, err := compiled.RunInto(exec, query.Source{}, nil)
		if err != nil {
			return nil, err
		}
		return collectCursorCells(ctx, s.flag, &cursor, expectedCols)
	}

	// Distributed transaction read path when Write is nil and DistributedTxn is active.
	if s.backend.DistributedTxn != nil && s.backend.Write == nil {
		compiled, err := query.PrepareParsedStatement(querySQL, parsed.Select)
		if err != nil {
			return nil, err
		}
		defer compiled.Release()
		if len(compiled.Columns()) != expectedCols {
			return nil, fmt.Errorf(
				"gateway: materialized view query returned %d columns, expected %d",
				len(compiled.Columns()), expectedCols,
			)
		}
		dtx, err := s.beginStandaloneTx(ctx, driver.TxOptions{ReadOnly: true})
		if err != nil {
			return nil, err
		}
		cursor, release, queryErr := dtx.QueryPrepared(ctx, compiled, parsed.Select, nil, query.ExecOptions{
			Clock:             s.clock.current,
			Cancel:            s.flag,
			Memory:            s.statementMemory(),
			ResultRows:        s.rows,
			ResultBytes:       s.bytes,
			IntermediateBytes: s.intermediate,
			SpillBytes:        s.tempFileLimit,
			Extensions:        s.queryExtensions(),
		})
		_ = dtx.Rollback(ctx)
		if queryErr != nil {
			return nil, queryErr
		}
		if release != nil {
			defer func() { _ = release() }()
		}
		return collectCursorCells(ctx, s.flag, &cursor, expectedCols)
	}

	sourceRes, err := s.backend.Executor.queryForMutation(ctx, Query{
		SQL:   querySQL,
		Class: ClassBatch,
	})
	if err != nil {
		return nil, err
	}
	if len(sourceRes.Columns) != expectedCols {
		return nil, fmt.Errorf(
			"gateway: materialized view query returned %d columns, expected %d",
			len(sourceRes.Columns), expectedCols,
		)
	}
	return sourceRes.Rows, nil
}

func collectCursorCells(
	ctx context.Context,
	cancel *query.CancelFlag,
	cursor *query.Cursor,
	expectedCols int,
) ([][]shardservice.Cell, error) {
	var out [][]shardservice.Cell
	for {
		next, err := cursor.NextWithCancel(cancel)
		if err != nil {
			return nil, err
		}
		if !next {
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row := make([]shardservice.Cell, expectedCols)
		for ci := 0; ci < expectedCols; ci++ {
			cell := cursor.Cell(ci)
			if cell.IsNull() {
				row[ci] = shardservice.Cell{Null: true}
			} else {
				raw := cell.AppendJSON(nil)
				row[ci] = shardservice.Cell{Bytes: raw}
			}
		}
		out = append(out, row)
	}
	return out, nil
}

func (s *postgresSession) insertMatViewRows(
	ctx context.Context,
	backingTable string,
	outputs []string,
	rows [][]shardservice.Cell,
) error {
	if len(rows) == 0 {
		return nil
	}
	if s.backend.Write == nil && s.backend.DistributedTxn == nil {
		return sqlast.NewFeatureNotSupportedError(
			"CREATE MATERIALIZED VIEW", 0,
			"distributed materialized view population requires a write backend",
		)
	}
	colKeys := make([][]byte, len(outputs))
	for ci, colName := range outputs {
		keyBytes, err := vibejson.Marshal(&colName)
		if err != nil {
			return err
		}
		colKeys[ci] = keyBytes
	}
	rowIDKeyBytes := []byte(`"` + clusterMatViewRowIDColumn + `"`)

	maxRowsPerBatch := replicatedstate.MaxDistinctMutations
	if maxRowsPerBatch < 1 {
		maxRowsPerBatch = 64
	}

	var docBuf []byte
	for start := 0; start < len(rows); {
		if err := ctx.Err(); err != nil {
			return err
		}
		var insSQL strings.Builder
		insSQL.WriteString("INSERT INTO ")
		insSQL.WriteString(quoteSQLIdentifier(backingTable))
		insSQL.WriteString(" VALUES ")

		var docArena []byte
		docParams := make([]shardservice.Param, 0, min(maxRowsPerBatch, len(rows)-start))
		var docArgs []any
		if s.backend.Write == nil {
			docArgs = make([]any, 0, min(maxRowsPerBatch, len(rows)-start))
		}
		batchBytes := 0
		end := start
		for end < len(rows) && end-start < maxRowsPerBatch {
			row := rows[end]
			docBuf = append(docBuf[:0], '{')
			docBuf = append(docBuf, rowIDKeyBytes...)
			docBuf = append(docBuf, ':')
			docBuf = strconv.AppendInt(docBuf, int64(end), 10)
			for ci := range outputs {
				docBuf = append(docBuf, ',')
				docBuf = append(docBuf, colKeys[ci]...)
				docBuf = append(docBuf, ':')
				if ci >= len(row) || row[ci].Null {
					docBuf = append(docBuf, "null"...)
				} else {
					docBuf = append(docBuf, row[ci].Bytes...)
				}
			}
			docBuf = append(docBuf, '}')

			if end > start && batchBytes+len(docBuf) > clusterMatViewMaxBatchBytes {
				break
			}
			if end > start {
				insSQL.WriteString(", ")
			}
			insSQL.WriteString("(?)")
			arenaStart := len(docArena)
			docArena = append(docArena, docBuf...)
			arenaEnd := len(docArena)
			if s.backend.Write != nil {
				docParams = append(docParams, shardservice.DocumentBytesParam(docArena[arenaStart:arenaEnd:arenaEnd]))
			} else {
				docArgs = append(docArgs, string(docArena[arenaStart:arenaEnd]))
			}
			batchBytes += len(docBuf)
			end++
		}

		if s.backend.Write != nil {
			if _, err := s.backend.Write(ctx, s.authority, Query{
				SQL:    insSQL.String(),
				Params: docParams,
				Class:  ClassBatch,
			}); err != nil {
				return err
			}
		} else {
			dtx, err := s.beginStandaloneTx(ctx, driver.TxOptions{})
			if err != nil {
				return err
			}
			if _, _, err := s.execTriggerAwareWrite(ctx, dtx, insSQL.String(), docArgs, nil); err != nil {
				_ = dtx.Rollback(ctx)
				return err
			}
			if _, err := dtx.Commit(ctx); err != nil {
				_ = dtx.Rollback(context.WithoutCancel(ctx))
				return err
			}
		}
		start = end
		if dbjob.Tracking(ctx) && start < len(rows) {
			if err := dbjob.Report(ctx, uint64(start)); err != nil {
				return err
			}
		}
	}

	if s.backend.DistributedTxn != nil && s.backend.DistributedTxn.ActiveTxnCount() == 0 {
		if inv, ok := s.backend.DistributedTxn.Participants().(interface{ InvalidateTable(string) }); ok {
			inv.InvalidateTable(backingTable)
		}
	}
	return nil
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

	reg.mu.RLock()
	loadErr := reg.loadErr
	existing, exists := reg.views[name]
	reg.mu.RUnlock()
	if loadErr != nil {
		return driver.Result{}, loadErr
	}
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
	if s.hasClusterSequence(name) {
		return driver.Result{}, fmt.Errorf("%w: relation %q is a sequence", driver.ErrMaterializedViewExists, name)
	}

	resolvedQuerySQL, outputs, err := s.resolveMatViewDefinition(ctx, stmt)
	if err != nil {
		return driver.Result{}, err
	}

	var rows [][]shardservice.Cell
	if !stmt.WithNoData {
		if s.backend.Write == nil && s.backend.DistributedTxn == nil {
			return driver.Result{}, sqlast.NewFeatureNotSupportedError(
				p.text, 0, "distributed CREATE MATERIALIZED VIEW WITH DATA requires a write backend",
			)
		}
		rows, err = s.evaluateMatViewQuery(ctx, resolvedQuerySQL, len(outputs))
		if err != nil {
			return driver.Result{}, err
		}
	}

	backing := allocateBackingTableName(name, "", s.hasPhysicalClusterTable)
	createSQL := buildMatViewCreateTableSQL(backing, outputs)
	if err := s.backend.DDL(ctx, s.authority, createSQL); err != nil {
		return driver.Result{}, err
	}

	if !stmt.WithNoData && len(rows) > 0 {
		if err := s.insertMatViewRows(ctx, backing, outputs, rows); err != nil {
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
	if reg.loadErr != nil {
		err := reg.loadErr
		reg.mu.Unlock()
		s.dropMatViewBackingBestEffort(ctx, backing)
		return driver.Result{}, err
	}
	if prev, dup := reg.views[name]; dup {
		reg.mu.Unlock()
		s.dropMatViewBackingBestEffort(ctx, backing)
		if prev.Materialized && stmt.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrMaterializedViewExists, name)
	}
	reg.views[name] = info
	if reg.store != nil {
		if err := reg.store.Save(ctx, reg.snapshotLocked()); err != nil {
			delete(reg.views, name)
			reg.mu.Unlock()
			s.dropMatViewBackingBestEffort(ctx, backing)
			return driver.Result{}, err
		}
	}
	reg.generation++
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
	loadErr := reg.loadErr
	prev, exists := reg.views[name]
	reg.mu.RUnlock()
	if loadErr != nil {
		return driver.Result{}, loadErr
	}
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
		reg.views[name] = updated
		if reg.store != nil {
			if err := reg.store.Save(ctx, reg.snapshotLocked()); err != nil {
				reg.views[name] = prev
				reg.mu.Unlock()
				return driver.Result{}, err
			}
		}
		reg.generation++
		reg.mu.Unlock()

		if err := s.backend.DDL(ctx, s.authority, "TRUNCATE TABLE "+quoteSQLIdentifier(prev.BackingTable)); err != nil {
			reg.mu.Lock()
			reg.views[name] = prev
			if reg.store != nil {
				_ = reg.store.Save(context.WithoutCancel(ctx), reg.snapshotLocked())
			}
			reg.generation++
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

	// 1. Evaluate the defining query before mutating any backing storage.
	rows, err := s.evaluateMatViewQuery(ctx, prev.Query, len(prev.Outputs))
	if err != nil {
		return driver.Result{}, err
	}

	// 2. Provision a fresh generation backing table, recreate any indexes, and populate it.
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
	if err := s.insertMatViewRows(ctx, newBacking, prev.Outputs, rows); err != nil {
		return abort(err)
	}
	if err := dbjob.Publish(ctx, uint64(len(rows))); err != nil {
		return abort(err)
	}

	// 3. Atomically switch the live backing table pointer and persist durably.
	updated := cloneViewInfo(prev)
	updated.BackingTable = newBacking
	updated.Populated = true

	reg.mu.Lock()
	reg.views[name] = updated
	if reg.store != nil {
		if err := reg.store.Save(ctx, reg.snapshotLocked()); err != nil {
			reg.views[name] = prev
			reg.mu.Unlock()
			s.dropMatViewBackingBestEffort(child, newBacking)
			return driver.Result{}, err
		}
	}
	reg.generation++
	reg.mu.Unlock()

	// 4. Retire the old backing table after the new snapshot is live and durable.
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
	if reg.loadErr != nil {
		err := reg.loadErr
		reg.mu.Unlock()
		return driver.Result{}, err
	}
	prev, exists := reg.views[name]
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
	delete(reg.views, name)
	if reg.store != nil {
		if err := reg.store.Save(ctx, reg.snapshotLocked()); err != nil {
			reg.views[name] = prev
			reg.mu.Unlock()
			return driver.Result{}, err
		}
	}
	reg.generation++
	reg.mu.Unlock()

	if prev.BackingTable != "" {
		if err := s.backend.DDL(ctx, s.authority, "DROP TABLE IF EXISTS "+quoteSQLIdentifier(prev.BackingTable)); err != nil {
			reg.mu.Lock()
			reg.views[name] = prev
			if reg.store != nil {
				_ = reg.store.Save(context.WithoutCancel(ctx), reg.snapshotLocked())
			}
			reg.generation++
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
	sc := sqlViewScanner{src: text, pos: pos}
	tok := sc.next()
	if tok.kind != sqlTokWord && tok.kind != sqlTokQuotedIdent {
		return "", ErrMalformedRequest
	}
	rewritten, ok := applySQLTextEdits(text, []sqlTextEdit{{
		start:       tok.start,
		end:         tok.end,
		replacement: quoteSQLIdentifier(backingTable),
	}})
	if !ok {
		return "", ErrMalformedRequest
	}
	return rewritten, nil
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
	backingByName := make(map[string]driver.TableInfo, len(matviews))
	filtered := make([]driver.TableInfo, 0, len(tables)+len(matviews))
	for _, t := range tables {
		if isMatViewBackingTable(t.Name) {
			backingByName[t.Name] = t
			continue
		}
		filtered = append(filtered, t)
	}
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
		colByPath := make(map[string]driver.ColumnInfo, len(mv.Outputs))
		if bt, ok := backingByName[mv.BackingTable]; ok {
			ti.Indexes = slices.Clone(bt.Indexes)
			for _, col := range bt.Columns {
				if col.Path == clusterMatViewRowIDPointer {
					continue
				}
				colByPath[col.Path] = col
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
				if col, ok := colByPath[ptr]; ok {
					ti.Columns = append(ti.Columns, col)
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
	var edits []sqlTextEdit
	for i := range tree.Columns {
		col := &tree.Columns[i]
		if !isOuterWildcardColumn(col) || col.Alias != "" {
			continue
		}
		wStart, wEnd, ok := findWildcardSpan(text, col.Pos)
		if !ok {
			return text, false
		}
		qualifier := ""
		if dot := strings.LastIndexByte(text[wStart:wEnd], '.'); dot >= 0 {
			qualifier = strings.TrimSpace(text[wStart:wStart+dot]) + "."
		}
		var proj strings.Builder
		for ci, name := range pgMatviewsColumns {
			if ci > 0 {
				proj.WriteString(", ")
			}
			proj.WriteString(qualifier)
			proj.WriteString(name)
		}
		edits = append(edits, sqlTextEdit{
			start:       wStart,
			end:         wEnd,
			replacement: proj.String(),
		})
	}
	if len(edits) == 0 {
		return text, false
	}
	expanded, ok := applySQLTextEdits(text, edits)
	if !ok {
		return text, false
	}
	return expanded, true
}

// IsRefreshBacking checks that a recovery record names a generated backing
// table for this specific view.
func IsRefreshBacking(view, table string) bool {
	gen := parseBackingTableGeneration(table)
	return gen != 0 && clusterMatViewBackingTableName(view, gen) == table
}
