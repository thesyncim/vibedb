package pgdump

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/textscan"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

type tableIntrospector interface {
	Tables(ctx context.Context) ([]sqldriver.TableInfo, error)
}

type copyBatchLimiter interface {
	CopyBatchLimits() (maxRows int, maxBytes int)
}

type primaryKeyRewriteCounter interface {
	PrimaryKeyRewrites() uint64
}

type bulkLoader interface {
	BeginBulkLoad(ctx context.Context) error
	EndBulkLoad(ctx context.Context) error
}

// ErrContinueOnErrorUnsupported reports WithContinueOnError(true) against a
// target whose import path stops at the first failure.
var ErrContinueOnErrorUnsupported = errors.New("pgdump: continue-on-error is not supported by this target")

// ErrBulkUnsupported reports WithBulk(true) against a target that cannot defer
// durability for a bulk load.
var ErrBulkUnsupported = errors.New("pgdump: bulk import is not supported by this target")

func withBulkLoader(conn *sql.Conn, fn func(bulkLoader) error) error {
	found := false
	err := conn.Raw(func(driverConn any) error {
		loader, ok := driverConn.(bulkLoader)
		if !ok {
			return nil
		}
		found = true
		return fn(loader)
	})
	if err == nil && !found {
		return ErrBulkUnsupported
	}
	return err
}

func probePrimaryKeyRewrites(conn *sql.Conn) (n uint64, ok bool) {
	_ = conn.Raw(func(driverConn any) error {
		if c, has := driverConn.(primaryKeyRewriteCounter); has {
			n, ok = c.PrimaryKeyRewrites(), true
		}
		return nil
	})
	return n, ok
}

func probeDriverCopyLimits(conn *sql.Conn) (maxRows, maxBytes int) {
	_ = conn.Raw(func(driverConn any) error {
		if lim, ok := driverConn.(copyBatchLimiter); ok {
			maxRows, maxBytes = lim.CopyBatchLimits()
		}
		return nil
	})
	return maxRows, maxBytes
}

// Import streams a PostgreSQL 16/17 pg_dump script (both `--schema-only`,
// `COPY ... FROM stdin; ... \.`, and `--inserts`) directly into db in O(1)
// streaming memory.
func Import(ctx context.Context, db *sql.DB, r io.Reader, opts ...Option) (stats Stats, err error) {
	if db == nil {
		return Stats{}, errors.New("pgdump: nil *sql.DB")
	}
	if r == nil {
		return Stats{}, errors.New("pgdump: nil io.Reader")
	}
	cfg := resolveOptions(opts)
	start := time.Now()
	lastProgress := start

	conn, err := db.Conn(ctx)
	if err != nil {
		return Stats{}, fmt.Errorf("pgdump: acquire sql.Conn: %w", err)
	}
	defer conn.Close()

	// Respect the underlying driver's per-table durable write-batch bounds
	// (e.g. VibeDB's store.MaxChunkDocuments = 64 rows per atomic table
	// update) so multi-million-row dumps never overflow MaxBatchDocuments.
	if drvMaxRows, drvMaxBytes := probeDriverCopyLimits(conn); drvMaxRows > 0 {
		if cfg.BatchSize > drvMaxRows {
			cfg.BatchSize = drvMaxRows
		}
		if cfg.InsertBatchRows > cfg.BatchSize {
			cfg.InsertBatchRows = cfg.BatchSize
		}
		if drvMaxBytes > 0 && cfg.MaxBatchBytes > drvMaxBytes/2 {
			cfg.MaxBatchBytes = drvMaxBytes / 2
		}
	}

	if cfg.Bulk {
		if err := withBulkLoader(conn, func(l bulkLoader) error { return l.BeginBulkLoad(ctx) }); err != nil {
			return Stats{}, fmt.Errorf("pgdump: begin bulk import: %w", err)
		}
	}

	rewritesBefore, countsRewrites := probePrimaryKeyRewrites(conn)

	sr := NewStreamReader(r)
	defer func() {
		stats.BytesRead = sr.BytesRead()
		stats.Duration = time.Since(start)
	}()
	// deferred holds bulk mode's post-data statements, in stream order, until
	// replayDeferred runs them.
	var deferred []string
	var deferredBytes int
	var rowScratch CopyRowScratch
	var batchArena []byte
	var argsBuf []any
	var inUserTx bool
	var insertTx *sql.Tx
	var insertTxCount int
	var insertTxBytes int

	flushInsertTx := func() error {
		if insertTx == nil {
			return nil
		}
		cErr := insertTx.Commit()
		insertTx = nil
		insertTxCount = 0
		insertTxBytes = 0
		return cErr
	}
	defer func() {
		if insertTx != nil {
			_ = insertTx.Rollback()
			insertTx = nil
		}
	}()

	reportProgress := func(table string, force bool) {
		if cfg.OnProgress == nil {
			return
		}
		now := time.Now()
		if !force && cfg.ProgressInterval > 0 && now.Sub(lastProgress) < cfg.ProgressInterval {
			return
		}
		lastProgress = now
		cfg.OnProgress(Progress{
			Table:        table,
			Statements:   stats.Statements,
			CopyTables:   stats.CopyTables,
			RowsImported: stats.RowsImported,
			BytesRead:    sr.BytesRead(),
			Elapsed:      now.Sub(start),
		})
	}

	// passOver records a failure that WithContinueOnError allows the import
	// to continue past. It reports false when the import must stop instead.
	passOver := func(f Failure, cause error) bool {
		if !cfg.ContinueOnError || ctx.Err() != nil || errors.Is(cause, context.Canceled) ||
			errors.Is(cause, context.DeadlineExceeded) {
			return false
		}
		f.Error = cause.Error()
		stats.FailureCount++
		if len(stats.Failures) < MaxRecordedFailures {
			stats.Failures = append(stats.Failures, f)
		}
		if cfg.OnFailure != nil {
			cfg.OnFailure(f)
		}
		return true
	}

	// replayDeferred runs the deferred post-data statements in their
	// original order and empties the queue. cause is the statement that forced
	// an early replay, empty at the end of the stream.
	replayDeferred := func(cause string) error {
		if len(deferred) == 0 {
			return nil
		}
		if err := flushInsertTx(); err != nil {
			return fmt.Errorf("pgdump: commit INSERT batch: %w", err)
		}
		if cause != "" {
			stats.EarlyReplays++
			if stats.EarlyReplayCause == "" {
				stats.EarlyReplayCause = truncateSnippet(cause, 120)
			}
		}
		total := len(deferred)
		for i, sqlText := range deferred {
			if err := ctx.Err(); err != nil {
				return err
			}
			p := Progress{
				Statements:   stats.Statements,
				CopyTables:   stats.CopyTables,
				RowsImported: stats.RowsImported,
				BytesRead:    sr.BytesRead(),
				Phase:        PhasePostData,
				Replay:       i + 1,
				ReplayTotal:  total,
				Statement:    truncateSnippet(sqlText, 96),
			}
			if cfg.OnProgress != nil {
				now := time.Now()
				if i == 0 || cfg.ProgressInterval <= 0 || now.Sub(lastProgress) >= cfg.ProgressInterval {
					lastProgress = now
					p.Elapsed = now.Sub(start)
					cfg.OnProgress(p)
				}
			}
			var execErr error
			run := withProgressHeartbeat(cfg, start, p, &lastProgress, func() {
				_, execErr = execDumpSQL(ctx, conn, sqlText)
			})
			run()
			stats.DeferredStatements++
			if execErr != nil {
				if !inUserTx && cfg.SkipUnsupported && isSkippableDumpError(sqlText, execErr) {
					stats.SkippedStatements++
					if cfg.OnSkipped != nil {
						cfg.OnSkipped(sqlText, execErr)
					}
					continue
				}
				if passOver(Failure{Statement: truncateSnippet(sqlText, 120), Phase: PhasePostData}, execErr) {
					continue
				}
				return fmt.Errorf("pgdump: deferred post-data statement %d of %d (%s): %w", i+1, total, truncateSnippet(sqlText, 120), execErr)
			}
			stats.Statements++
		}
		deferred = nil
		deferredBytes = 0
		return nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		kind, sqlBytes, copyHdr, err := sr.NextStatement()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return stats, err
		}

		switch kind {
		case ChunkSQL:
			sqlText := string(sqlBytes)
			if cfg.Bulk && !inUserTx {
				switch classifyDumpStatement(sqlBytes) {
				case stmtDeferred:
					if deferredBytes+len(sqlText) > cfg.MaxDeferredBytes {
						return stats, fmt.Errorf(
							"pgdump: bulk import: deferred post-data statements exceed %d bytes at statement %q; "+
								"import the dump in pg_dump's own order (pre-data, data, post-data) instead",
							cfg.MaxDeferredBytes, truncateSnippet(sqlText, 120))
					}
					deferred = append(deferred, sqlText)
					deferredBytes += len(sqlText)
					continue
				case stmtBarrier:
					if err := replayDeferred(sqlText); err != nil {
						return stats, err
					}
				}
			}
			isInsert := hasLeadingKeywordFold(sqlBytes, "INSERT") && !containsFoldASCII(sqlText, "RETURNING")
			// Under WithContinueOnError each INSERT commits on its own, so a
			// failing row cannot take the rest of a shared batch with it.
			if isInsert && !inUserTx && !cfg.ContinueOnError {
				if insertTx != nil && (insertTxCount >= cfg.BatchSize || insertTxBytes+len(sqlBytes) > cfg.MaxBatchBytes) {
					if err := flushInsertTx(); err != nil {
						return stats, fmt.Errorf("pgdump: commit INSERT batch: %w", err)
					}
				}
				if insertTx == nil {
					insertTx, err = conn.BeginTx(ctx, nil)
					if err != nil {
						return stats, fmt.Errorf("pgdump: begin INSERT batch tx: %w", err)
					}
				}
				res, execErr := insertTx.ExecContext(ctx, sqlText)
				if execErr != nil {
					return stats, fmt.Errorf("pgdump: statement #%d (%s): %w", stats.Statements+1, truncateSnippet(sqlText, 120), execErr)
				}
				if n, rErr := res.RowsAffected(); rErr == nil && n > 0 {
					stats.RowsImported += n
				} else {
					stats.RowsImported++
				}
				stats.Statements++
				insertTxCount++
				insertTxBytes += len(sqlBytes)
				reportProgress("", false)
				continue
			}

			if err := flushInsertTx(); err != nil {
				return stats, fmt.Errorf("pgdump: commit INSERT batch: %w", err)
			}
			if hasLeadingKeywordFold(sqlBytes, "BEGIN") || hasLeadingKeywordFold(sqlBytes, "START") {
				inUserTx = true
			} else if hasLeadingKeywordFold(sqlBytes, "COMMIT") || hasLeadingKeywordFold(sqlBytes, "END") ||
				hasLeadingKeywordFold(sqlBytes, "ROLLBACK") || hasLeadingKeywordFold(sqlBytes, "ABORT") {
				inUserTx = false
			}

			affected, execErr := execDumpSQL(ctx, conn, sqlText)
			if execErr != nil {
				if !inUserTx && cfg.SkipUnsupported && isSkippableDumpError(sqlText, execErr) {
					stats.SkippedStatements++
					if cfg.OnSkipped != nil {
						cfg.OnSkipped(sqlText, execErr)
					}
					continue
				}
				if !inUserTx && passOver(Failure{Statement: truncateSnippet(sqlText, 120)}, execErr) {
					continue
				}
				return stats, fmt.Errorf("pgdump: statement #%d (%s): %w", stats.Statements+1, truncateSnippet(sqlText, 120), execErr)
			}
			if hasLeadingKeywordFold(sqlBytes, "INSERT") && affected > 0 {
				stats.RowsImported += affected
			}
			stats.Statements++
			reportProgress("", false)

		case ChunkCopy:
			if err := flushInsertTx(); err != nil {
				return stats, fmt.Errorf("pgdump: commit INSERT batch: %w", err)
			}
			var blockRows int64
			rows, err := importCopyBlock(
				ctx, conn, sr, copyHdr, cfg,
				&rowScratch, &batchArena, &argsBuf,
				func(delta int64) {
					blockRows += delta
					stats.RowsImported += delta
					reportProgress(copyHdr.Table, false)
				},
			)
			if err != nil {
				var stream *copyStreamError
				if !errors.As(err, &stream) &&
					passOver(Failure{Statement: "COPY " + copyHdr.Table, Table: copyHdr.Table, RowsKept: rows}, err) {
					// rows counts what was committed; rows inserted in the
					// batch that failed were rolled back with it.
					stats.RowsImported -= blockRows - rows
					var tail *copyTailError
					if !errors.As(err, &tail) {
						if skipErr := skipCopyBlock(sr); skipErr != nil {
							return stats, fmt.Errorf("pgdump: COPY %s: skip the rest of the failed block: %w", copyHdr.Table, skipErr)
						}
					}
					reportProgress(copyHdr.Table, false)
					continue
				}
				return stats, fmt.Errorf("pgdump: COPY %s: %w", copyHdr.Table, err)
			}
			stats.CopyTables++
			stats.Statements++
			reportProgress(copyHdr.Table, false)
		}
	}

	if err := flushInsertTx(); err != nil {
		return stats, fmt.Errorf("pgdump: final INSERT batch commit: %w", err)
	}
	if err := replayDeferred(""); err != nil {
		return stats, err
	}
	if countsRewrites {
		if after, ok := probePrimaryKeyRewrites(conn); ok && after >= rewritesBefore {
			stats.PrimaryKeyRewrites = int64(after - rewritesBefore)
		}
	}
	if cfg.Bulk {
		// The final durable fence: success is reported only after every table
		// is fenced and the in-progress marker is gone.
		if err := withBulkLoader(conn, func(l bulkLoader) error { return l.EndBulkLoad(ctx) }); err != nil {
			return stats, fmt.Errorf("pgdump: finish bulk import: %w", err)
		}
	}

	reportProgress("", true)
	return stats, nil
}

// withProgressHeartbeat returns a function that runs fn and, while it runs,
// reports p once per progress interval from a timer goroutine, so a long
// replayed statement (an index build) stays visible. The returned function
// waits for the goroutine before it returns, so progress calls never overlap
// with the caller's, and records the last report in *lastProgress.
func withProgressHeartbeat(cfg Options, start time.Time, p Progress, lastProgress *time.Time, fn func()) func() {
	if cfg.OnProgress == nil || cfg.ProgressInterval <= 0 {
		return fn
	}
	return func() {
		stop := make(chan struct{})
		done := make(chan time.Time, 1)
		go func() {
			var last time.Time
			ticker := time.NewTicker(cfg.ProgressInterval)
			defer func() {
				ticker.Stop()
				done <- last
			}()
			for {
				select {
				case <-stop:
					return
				case now := <-ticker.C:
					p.Elapsed = now.Sub(start)
					cfg.OnProgress(p)
					last = now
				}
			}
		}()
		fn()
		close(stop)
		if last := <-done; !last.IsZero() {
			*lastProgress = last
		}
	}
}

func execDumpSQL(ctx context.Context, conn *sql.Conn, sqlText string) (int64, error) {
	if isQueryStatement(sqlText) {
		rows, err := conn.QueryContext(ctx, sqlText)
		if err != nil {
			return 0, err
		}
		for rows.Next() {
		}
		rErr := rows.Err()
		cErr := rows.Close()
		if rErr != nil {
			return 0, rErr
		}
		return 0, cErr
	}
	res, err := conn.ExecContext(ctx, sqlText)
	if err != nil {
		return 0, err
	}
	if res == nil {
		return 0, nil
	}
	n, _ := res.RowsAffected()
	return n, nil
}

func isQueryStatement(sqlText string) bool {
	trimmed := strings.TrimSpace(sqlText)
	b := byteview.Bytes(trimmed)
	return hasLeadingKeywordFold(b, "SELECT") ||
		hasLeadingKeywordFold(b, "VALUES") ||
		hasLeadingKeywordFold(b, "WITH") ||
		hasLeadingKeywordFold(b, "TABLE") ||
		hasLeadingKeywordFold(b, "SHOW")
}

func isSkippableDumpError(sqlText string, err error) bool {
	if err == nil {
		return false
	}
	var unsupported *sqlast.FeatureNotSupportedError
	if errors.As(err, &unsupported) {
		return true
	}
	var pgErr *PGError
	if errors.As(err, &pgErr) && pgErr.Code == "0A000" {
		return true
	}
	trimmed := strings.TrimSpace(sqlText)
	if hasPrefixFoldASCII(trimmed, "CREATE POLICY") ||
		hasPrefixFoldASCII(trimmed, "ALTER POLICY") ||
		hasPrefixFoldASCII(trimmed, "DROP POLICY") ||
		hasPrefixFoldASCII(trimmed, "CREATE RULE") ||
		hasPrefixFoldASCII(trimmed, "GRANT ") ||
		hasPrefixFoldASCII(trimmed, "REVOKE ") ||
		hasPrefixFoldASCII(trimmed, "ALTER DEFAULT PRIVILEGES") ||
		hasPrefixFoldASCII(trimmed, "SECURITY LABEL") {
		return true
	}
	return false
}

func truncateSnippet(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}

func appendLowerKey(dst []byte, s string) []byte {
	dst = dst[:0]
	for i := range len(s) {
		c := s[i]
		if c >= utf8.RuneSelf {
			return append(dst[:0], strings.ToLower(s)...)
		}
		dst = append(dst, textscan.Lower(c))
	}
	return dst
}

func appendLowerASCII(dst []byte, s string) []byte {
	dst = dst[:0]
	for i := range len(s) {
		dst = append(dst, textscan.Lower(s[i]))
	}
	return dst
}

func hasPrefixFoldASCII(s, prefix string) bool {
	if len(s) < len(prefix) {
		return false
	}
	for i := range len(prefix) {
		if textscan.Lower(s[i]) != textscan.Lower(prefix[i]) {
			return false
		}
	}
	return true
}

func containsFoldASCII(s, needle string) bool {
	if len(needle) == 0 {
		return true
	}
	first := textscan.Lower(needle[0])
	for i := 0; i <= len(s)-len(needle); i++ {
		if textscan.Lower(s[i]) == first && hasPrefixFoldASCII(s[i:], needle) {
			return true
		}
	}
	return false
}

type columnInfoIndex struct {
	idx      bytemap.Table[uint32]
	infos    []sqldriver.ColumnInfo
	lowerBuf []byte
}

func (c *columnInfoIndex) put(name string, info sqldriver.ColumnInfo) {
	key := appendLowerKey(c.lowerBuf, name)
	c.lowerBuf = key
	if pos, ok := c.idx.Get(key); ok {
		c.infos[pos] = info
		return
	}
	c.idx.Put(key, uint32(len(c.infos)))
	c.infos = append(c.infos, info)
}

func (c *columnInfoIndex) get(name string) (sqldriver.ColumnInfo, bool) {
	key := appendLowerKey(c.lowerBuf, name)
	c.lowerBuf = key
	pos, ok := c.idx.Get(key)
	if !ok {
		return sqldriver.ColumnInfo{}, false
	}
	return c.infos[pos], true
}

func lookupColumnInfos(cols []string, byName *columnInfoIndex) []sqldriver.ColumnInfo {
	infos := make([]sqldriver.ColumnInfo, len(cols))
	for i, name := range cols {
		if ci, ok := byName.get(name); ok {
			infos[i] = ci
		} else {
			infos[i] = sqldriver.ColumnInfo{Path: "/" + name, Types: sqlast.TypeAny}
		}
	}
	return infos
}

func resolveCopyTableColumns(
	ctx context.Context,
	conn *sql.Conn,
	hdr CopyHeader,
) ([]string, []sqldriver.ColumnInfo, error) {
	var tableInfo *sqldriver.TableInfo
	var introspectHit bool
	_ = conn.Raw(func(driverConn any) error {
		intro, ok := driverConn.(tableIntrospector)
		if !ok {
			return nil
		}
		tables, err := intro.Tables(ctx)
		if err != nil {
			return err
		}
		introspectHit = true
		for i := range tables {
			if strings.EqualFold(tables[i].Name, hdr.Table) {
				cp := tables[i]
				tableInfo = &cp
				return nil
			}
		}
		return nil
	})

	if introspectHit {
		if tableInfo == nil {
			return nil, nil, fmt.Errorf("relation %q does not exist", hdr.Table)
		}
		var byName columnInfoIndex
		if len(tableInfo.Columns) > 0 {
			byName.idx.Reserve(len(tableInfo.Columns))
			byName.infos = make([]sqldriver.ColumnInfo, 0, len(tableInfo.Columns))
		}
		for _, c := range tableInfo.Columns {
			byName.put(strings.TrimPrefix(c.Path, "/"), c)
		}
		cols := hdr.Columns
		if len(cols) == 0 {
			cols = make([]string, 0, len(tableInfo.Columns))
			for _, c := range tableInfo.Columns {
				if c.GeneratedExpr != "" {
					continue
				}
				cols = append(cols, strings.TrimPrefix(c.Path, "/"))
			}
		}
		return cols, lookupColumnInfos(cols, &byName), nil
	}

	// Fallback for generic database/sql drivers via information_schema.columns.
	rows, err := conn.QueryContext(ctx,
		`SELECT column_name, data_type FROM information_schema.columns WHERE table_name = ? ORDER BY ordinal_position`,
		hdr.Table,
	)
	if err != nil {
		if len(hdr.Columns) == 0 {
			return nil, nil, err
		}
		infos := make([]sqldriver.ColumnInfo, len(hdr.Columns))
		for i, name := range hdr.Columns {
			infos[i] = sqldriver.ColumnInfo{Path: "/" + name, Types: sqlast.TypeAny}
		}
		return hdr.Columns, infos, nil
	}
	defer rows.Close()
	var byName columnInfoIndex
	var declared []string
	for rows.Next() {
		var colName, dataType string
		if err := rows.Scan(&colName, &dataType); err != nil {
			return nil, nil, err
		}
		declared = append(declared, colName)
		byName.put(colName, sqldriver.ColumnInfo{
			Path:    "/" + colName,
			Types:   inferJSONTypeFromInfoSchema(dataType),
			SQLType: upperASCIIIfNeeded(dataType),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	cols := hdr.Columns
	if len(cols) == 0 {
		cols = declared
	}
	return cols, lookupColumnInfos(cols, &byName), nil
}

func lowerASCIIIfNeeded(s string) string {
	for i := range len(s) {
		c := s[i]
		if c >= utf8.RuneSelf {
			return strings.ToLower(s)
		}
		if c >= 'A' && c <= 'Z' {
			var buf [64]byte
			out := buf[:0]
			if len(s) > len(buf) {
				out = make([]byte, 0, len(s))
			}
			out = append(out, s[:i]...)
			for j := i; j < len(s); j++ {
				ch := s[j]
				if ch >= utf8.RuneSelf {
					return strings.ToLower(s)
				}
				out = append(out, textscan.Lower(ch))
			}
			return string(out)
		}
	}
	return s
}

func upperASCIIIfNeeded(s string) string {
	for i := range len(s) {
		c := s[i]
		if c >= utf8.RuneSelf {
			return strings.ToUpper(s)
		}
		if c >= 'a' && c <= 'z' {
			var buf [64]byte
			out := buf[:0]
			if len(s) > len(buf) {
				out = make([]byte, 0, len(s))
			}
			out = append(out, s[:i]...)
			for j := i; j < len(s); j++ {
				ch := s[j]
				if ch >= utf8.RuneSelf {
					return strings.ToUpper(s)
				}
				if ch >= 'a' && ch <= 'z' {
					ch -= 'a' - 'A'
				}
				out = append(out, ch)
			}
			return string(out)
		}
	}
	return s
}

func inferJSONTypeFromInfoSchema(dataType string) sqlast.JSONType {
	var buf [32]byte
	switch string(appendLowerKey(buf[:0], strings.TrimSpace(dataType))) {
	case "integer", "bigint", "smallint", "int2", "int4", "int8":
		return sqlast.TypeInteger | sqlast.TypeNull
	case "numeric", "decimal", "real", "double precision", "float4", "float8":
		return sqlast.TypeNumber | sqlast.TypeNull
	case "boolean", "bool":
		return sqlast.TypeBool | sqlast.TypeNull
	case "array":
		return sqlast.TypeArray | sqlast.TypeNull
	case "json", "jsonb":
		return sqlast.TypeAny
	default:
		return sqlast.TypeString | sqlast.TypeNull
	}
}
