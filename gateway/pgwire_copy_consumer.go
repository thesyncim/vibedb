package gateway

import (
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/thesyncim/vibedb/internal/textscan"
	"github.com/thesyncim/vibedb/pgwire"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

const clusterCopyBatchSavepoint = "__vibedb_copy_batch"

var _ pgwire.BackendCopyColumnarConsumer = (*postgresSession)(nil)

// BeginCopyColumnar implements pgwire.BackendCopyColumnarConsumer so
// distributed COPY FROM STDIN (TEXT, CSV, BINARY) streams through
// CopyColumnarStage SWAR decoding while preserving atomic savepoint rollback
// and exact `COPY <table>, line N` diagnostics.
func (s *postgresSession) BeginCopyColumnar(
	ctx context.Context,
	schema, table string,
	cols []string,
	colInfos []driver.ColumnInfo,
	stmt1 pgwire.BackendStatement,
) (pgwire.BackendCopyColumnarWriter, bool, error) {
	if s == nil || s.distTx == nil || s.txDDL != nil || s.txReadOnly || stmt1 == nil ||
		len(cols) == 0 || len(cols) != len(colInfos) {
		return nil, false, nil
	}
	if s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil, false, nil
	}
	if s.tempTableExists(table) {
		return nil, false, nil
	}
	for i := range colInfos {
		info := colInfos[i]
		sqlType := strings.TrimSpace(info.SQLType)
		if sqlType != "" {
			if idx := strings.IndexByte(sqlType, '('); idx >= 0 {
				sqlType = strings.TrimSpace(sqlType[:idx])
			}
			var lower [len("character varying")]byte
			if len(sqlType) > len(lower) {
				return nil, false, nil
			}
			for j := range len(sqlType) {
				lower[j] = textscan.Lower(sqlType[j])
			}
			switch string(lower[:len(sqlType)]) {
			case "smallint", "int2", "integer", "int", "int4", "bigint", "int8",
				"real", "float4", "double precision", "float8",
				"boolean", "bool",
				"text", "varchar", "character varying", "char", "character", "bpchar", "name":
			default:
				return nil, false, nil
			}
		} else {
			base := info.Types &^ sqlast.TypeNull
			switch base {
			case 0, sqlast.TypeInteger, sqlast.TypeNumber, sqlast.TypeInteger | sqlast.TypeNumber,
				sqlast.TypeBool, sqlast.TypeString:
			default:
				return nil, false, nil
			}
		}
	}
	return &clusterCopyColumnarWriter{
		session: s,
		schema:  schema,
		table:   table,
		cols:    cols,
		stmt1:   stmt1,
	}, true, nil
}

func (s *postgresSession) tempTableExists(name string) bool {
	if s.tempSession == nil {
		return false
	}
	tables, err := s.tempSession.Tables(context.Background())
	if err != nil {
		return false
	}
	for i := range tables {
		if strings.EqualFold(tables[i].Name, name) {
			return true
		}
	}
	return false
}

type clusterCopyValueSlot struct {
	i64     int64
	f64     float64
	boolean bool
	str     string
}

type clusterCopyColumnarWriter struct {
	session *postgresSession
	schema  string
	table   string
	cols    []string
	stmt1   pgwire.BackendStatement
}

func (w *clusterCopyColumnarWriter) WriteBatch(ctx context.Context, cols []pgwire.CopyColumnSlab, rows int, firstLine int64) error {
	if w == nil || rows <= 0 {
		return nil
	}
	s := w.session
	numCols := len(w.cols)
	if len(cols) != numCols {
		return fmt.Errorf("gateway: COPY columnar batch column mismatch: got %d, want %d", len(cols), numCols)
	}
	if numCols > 0 && rows > math.MaxInt/numCols {
		return fmt.Errorf("gateway: COPY columnar batch too large: %d rows x %d columns", rows, numCols)
	}
	totalArgs := rows * numCols
	if cap(s.copyBatchArgs) < totalArgs {
		s.copyBatchArgs = make([]any, totalArgs)
	}
	if cap(s.copyBatchSlots) < totalArgs {
		s.copyBatchSlots = make([]clusterCopyValueSlot, totalArgs)
	}
	args := s.copyBatchArgs[:totalArgs]
	slots := s.copyBatchSlots[:totalArgs]
	defer func() {
		clear(args)
		clear(slots)
	}()
	for i := range numCols {
		slab := &cols[i]
		hasNulls := slab.NullCount > 0
		switch slab.Kind {
		case pgwire.CopyStageInt64:
			ints := slab.Ints
			if len(ints) < rows {
				return fmt.Errorf("gateway: COPY columnar int64 slab column %d short: got %d, want %d", i, len(ints), rows)
			}
			for r := range rows {
				idx := r*numCols + i
				if hasNulls && slab.IsNull(r) {
					args[idx] = nil
				} else {
					slots[idx].i64 = ints[r]
					args[idx] = &slots[idx].i64
				}
			}
		case pgwire.CopyStageFloat64:
			floats := slab.Floats
			if len(floats) < rows {
				return fmt.Errorf("gateway: COPY columnar float64 slab column %d short: got %d, want %d", i, len(floats), rows)
			}
			for r := range rows {
				idx := r*numCols + i
				if hasNulls && slab.IsNull(r) {
					args[idx] = nil
				} else {
					slots[idx].f64 = floats[r]
					args[idx] = &slots[idx].f64
				}
			}
		case pgwire.CopyStageBool:
			bools := slab.Bools
			if len(bools) < rows {
				return fmt.Errorf("gateway: COPY columnar bool slab column %d short: got %d, want %d", i, len(bools), rows)
			}
			for r := range rows {
				idx := r*numCols + i
				if hasNulls && slab.IsNull(r) {
					args[idx] = nil
				} else {
					slots[idx].boolean = bools[r]
					args[idx] = &slots[idx].boolean
				}
			}
		case pgwire.CopyStageBytes:
			for r := range rows {
				idx := r*numCols + i
				if hasNulls && slab.IsNull(r) {
					args[idx] = nil
				} else {
					slots[idx].str = byteview.String(slab.BytesAt(r))
					args[idx] = &slots[idx].str
				}
			}
		default:
			return fmt.Errorf("gateway: unsupported COPY columnar slab kind %d", slab.Kind)
		}
	}

	if rows == 1 {
		if _, err := w.stmt1.Exec(ctx, args[:numCols]); err != nil {
			return &ClusterCopyDiagnosticError{Table: w.table, Line: firstLine, Err: err}
		}
		return nil
	}

	execStmt, err := s.acquireClusterCopyBatchStmt(ctx, w.schema, w.table, w.cols, rows)
	if err != nil {
		return err
	}

	saved := false
	if s.State() == driver.SessionInTransaction {
		if spErr := s.Savepoint(ctx, clusterCopyBatchSavepoint); spErr == nil {
			saved = true
		} else {
			if s.State() != driver.SessionInTransaction {
				return spErr
			}
			for r := range rows {
				if _, rowErr := w.stmt1.Exec(ctx, args[r*numCols:(r+1)*numCols]); rowErr != nil {
					return &ClusterCopyDiagnosticError{Table: w.table, Line: firstLine + int64(r), Err: rowErr}
				}
			}
			return nil
		}
	}

	_, execErr := execStmt.Exec(ctx, args)
	if execErr == nil {
		if saved {
			if relErr := s.ReleaseSavepoint(ctx, clusterCopyBatchSavepoint); relErr != nil {
				return relErr
			}
		}
		return nil
	}
	if !saved || ctx.Err() != nil {
		return execErr
	}
	if rbErr := s.RollbackTo(ctx, clusterCopyBatchSavepoint); rbErr != nil {
		return execErr
	}
	var diagErr error
	for r := range rows {
		if _, rowErr := w.stmt1.Exec(ctx, args[r*numCols:(r+1)*numCols]); rowErr != nil {
			diagErr = &ClusterCopyDiagnosticError{Table: w.table, Line: firstLine + int64(r), Err: rowErr}
			break
		}
	}
	_ = s.RollbackTo(ctx, clusterCopyBatchSavepoint)
	_ = s.ReleaseSavepoint(ctx, clusterCopyBatchSavepoint)
	if diagErr != nil {
		return diagErr
	}
	return execErr
}

func (w *clusterCopyColumnarWriter) Close() {}

func (s *postgresSession) acquireClusterCopyBatchStmt(
	ctx context.Context,
	schema, table string,
	cols []string,
	rows int,
) (pgwire.BackendStatement, error) {
	sqlText := buildClusterCopyInsertSQL(schema, table, cols, rows)
	epoch := s.CatalogEpoch()
	if s.copyBatchStmt != nil && s.copyBatchSQL == sqlText && s.copyBatchEpoch == epoch {
		return s.copyBatchStmt, nil
	}
	stmt, err := s.Prepare(ctx, sqlText)
	if err != nil {
		return nil, err
	}
	if s.copyBatchStmt != nil {
		_ = s.copyBatchStmt.Close()
	}
	s.copyBatchStmt = stmt
	s.copyBatchSQL = sqlText
	s.copyBatchEpoch = epoch
	return stmt, nil
}

func buildClusterCopyInsertSQL(schema, table string, cols []string, rows int) string {
	var sb strings.Builder
	sb.Grow(len(table) + len(cols)*16 + rows*(len(cols)*3+4) + 32)
	sb.WriteString("INSERT INTO ")
	if schema != "" {
		writeQuotedClusterIdent(&sb, schema)
		sb.WriteByte('.')
	}
	writeQuotedClusterIdent(&sb, table)
	sb.WriteString(" (")
	for i, c := range cols {
		if i > 0 {
			sb.WriteString(", ")
		}
		writeQuotedClusterIdent(&sb, c)
	}
	sb.WriteString(") VALUES ")
	for r := range rows {
		if r > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('(')
		for i := range cols {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte('?')
		}
		sb.WriteByte(')')
	}
	return sb.String()
}

func writeQuotedClusterIdent(sb *strings.Builder, ident string) {
	sb.WriteByte('"')
	if strings.IndexByte(ident, '"') < 0 {
		sb.WriteString(ident)
	} else {
		for i := range len(ident) {
			if ident[i] == '"' {
				sb.WriteByte('"')
			}
			sb.WriteByte(ident[i])
		}
	}
	sb.WriteByte('"')
}
