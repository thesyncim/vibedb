package gateway

import (
	"context"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// extractInsertSelectSource returns the exact SELECT query substring from an
// INSERT INTO tbl SELECT ... [ON CONFLICT ...] [RETURNING ...] statement.
func extractInsertSelectSource(text string, insert *sqlast.InsertStmt) (string, error) {
	if insert == nil || insert.Source == nil || insert.SourcePos <= 0 || insert.SourcePos >= len(text) {
		return "", ErrReplicatedSQLTransactionUnsupported
	}
	end := len(text)
	if insert.OnConflictPos > insert.SourcePos && insert.OnConflictPos < end {
		end = insert.OnConflictPos
	}
	if insert.Returning != nil {
		if retIdx := findTopLevelKeyword(strings.ToUpper(text[insert.SourcePos:end]), "RETURNING"); retIdx >= 0 {
			end = insert.SourcePos + retIdx
		}
	}
	source := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text[insert.SourcePos:end]), ";"))
	if source == "" {
		return "", ErrReplicatedSQLTransactionUnsupported
	}
	return source, nil
}

// execInsertSelect evaluates the source SELECT via the distributed Executor and
// writes the resulting whole documents as an atomic VALUES batch.
func (p *postgresWriteStatement) execInsertSelect(
	ctx context.Context,
	params []shardservice.Param,
) (*Result, error) {
	s := p.session
	sourceRes, err := s.backend.Executor.queryForMutation(ctx, Query{
		SQL: p.insertSelectSQL, Params: params, ParamTypes: p.paramTypes, Class: ClassBatch,
	})
	if err != nil {
		return nil, err
	}
	if sourceRes.Rows.Len() == 0 {
		return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 0}, nil
	}
	var b strings.Builder
	b.WriteString("INSERT INTO ")
	b.WriteString(quoteSQLIdentifier(p.table))
	b.WriteString(" VALUES ")
	var colKeys [][]byte
	var docArena []byte
	if len(p.insertColumns) > 0 {
		colKeys = make([][]byte, len(p.insertColumns))
		for ci, colName := range p.insertColumns {
			keyBytes, err := vibejson.Marshal(&colName)
			if err != nil {
				return nil, err
			}
			colKeys[ci] = keyBytes
		}
	}
	docParams := make([]shardservice.Param, 0, sourceRes.Rows.Len())
	for i, row := range sourceRes.JSONRows() {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString("(?)")
		if len(p.insertColumns) > 0 {
			if len(row) != len(p.insertColumns) {
				return nil, ErrMalformedRequest
			}
			start := len(docArena)
			docArena = append(docArena, '{')
			for ci := range p.insertColumns {
				if ci > 0 {
					docArena = append(docArena, ',')
				}
				docArena = append(docArena, colKeys[ci]...)
				docArena = append(docArena, ':')
				if row[ci].Null {
					docArena = append(docArena, "null"...)
				} else {
					docArena = append(docArena, row[ci].Bytes...)
				}
			}
			docArena = append(docArena, '}')
			end := len(docArena)
			docParams = append(docParams, shardservice.DocumentBytesParam(docArena[start:end:end]))
			continue
		}
		if len(row) != 1 || row[0].Null {
			return nil, ErrMalformedRequest
		}
		docParams = append(docParams, shardservice.DocumentBytesParam(row[0].Bytes))
	}
	if p.insertOnConflictDoNothing {
		b.WriteString(" ON CONFLICT DO NOTHING")
	}
	if p.returning != nil {
		b.WriteString(` RETURNING "$doc"`)
	}
	return s.backend.Write(ctx, s.authority, Query{
		SQL: b.String(), Params: docParams, Class: ClassBatch,
	})
}

// execGeneralDeleteOrUpdate resolves matching documents for a non-primary-key
// DELETE or UPDATE (including unfiltered DELETE, range/secondary predicates,
// ORDER BY, and LIMIT) via the distributed Executor, then dispatches exact
// primary-key mutations through s.backend.Write.
func (p *postgresWriteStatement) execGeneralDeleteOrUpdate(
	ctx context.Context,
	params []shardservice.Param,
) (*Result, error) {
	s := p.session
	if s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil, ErrReplicatedSQLTransactionUnsupported
	}
	snap := s.backend.Executor.catalog.Current()
	if snap == nil {
		return nil, ErrNoCatalog
	}
	entry, ok := snap.replicatedTableAtBytes(byteview.Bytes(p.table))
	if !ok {
		return nil, ErrReplicatedSQLTransactionUnsupported
	}
	tableProfile, ok := snap.replicatedTableProfileAt(entry)
	if !ok || len(tableProfile.PrimaryKeys) == 0 {
		return nil, ErrReplicatedSQLTransactionUnsupported
	}
	pkPaths := make([]string, len(tableProfile.PrimaryKeys))
	for i, pkPtr := range tableProfile.PrimaryKeys {
		pkSQL, err := pointerToSQLPath(pkPtr)
		if err != nil {
			return nil, ErrReplicatedSQLTransactionUnsupported
		}
		pkPaths[i] = pkSQL
	}
	var pkWhereClause strings.Builder
	for i, pkSQL := range pkPaths {
		if i > 0 {
			pkWhereClause.WriteString(" AND ")
		}
		pkWhereClause.WriteString(pkSQL)
		pkWhereClause.WriteString(" = ?")
	}
	pkWhere := pkWhereClause.String()

	switch p.kind {
	case sqlast.KindDelete:
		selectSQL := buildSelectFromDelete(p.text, p.table)
		if selectSQL == "" {
			return nil, ErrReplicatedSQLTransactionUnsupported
		}
		matched, err := s.backend.Executor.queryForMutation(ctx, Query{
			SQL: selectSQL, Params: params, ParamTypes: p.paramTypes, Class: ClassBatch,
		})
		if err != nil {
			return nil, err
		}
		if matched.Rows.Len() == 0 {
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 0}, nil
		}
		if len(pkPaths) == 1 {
			pkParams := make([]shardservice.Param, 0, matched.Rows.Len())
			var b strings.Builder
			b.WriteString("DELETE FROM ")
			b.WriteString(quoteSQLIdentifier(p.table))
			b.WriteString(" WHERE ")
			b.WriteString(pkPaths[0])
			b.WriteString(" IN (")
			for i, row := range matched.JSONRows() {
				if len(row) != 1 || row[0].Null {
					return nil, ErrMalformedRequest
				}
				pkParam, err := extractPrimaryKeyParam(row[0].Bytes, tableProfile.PrimaryKeys[0])
				if err != nil {
					return nil, err
				}
				if i > 0 {
					b.WriteString(", ")
				}
				b.WriteByte('?')
				pkParams = append(pkParams, pkParam)
			}
			b.WriteByte(')')
			if p.returning != nil {
				b.WriteString(` RETURNING "$doc"`)
			}
			return s.backend.Write(ctx, s.authority, Query{
				SQL: b.String(), Params: pkParams, Class: ClassBatch,
			})
		}
		if p.returning == nil && s.backend.WriteBatch != nil && matched.Rows.Len() > 1 {
			delSQL := "DELETE FROM " + quoteSQLIdentifier(p.table) + " WHERE " + pkWhere
			batch := make([]Query, 0, matched.Rows.Len())
			for _, row := range matched.JSONRows() {
				if len(row) != 1 || row[0].Null {
					return nil, ErrMalformedRequest
				}
				rowParams := make([]shardservice.Param, 0, len(tableProfile.PrimaryKeys))
				for _, pkPtr := range tableProfile.PrimaryKeys {
					pkParam, err := extractPrimaryKeyParam(row[0].Bytes, pkPtr)
					if err != nil {
						return nil, err
					}
					rowParams = append(rowParams, pkParam)
				}
				batch = append(batch, Query{
					SQL:    delSQL,
					Params: rowParams,
					Class:  ClassBatch,
				})
			}
			return s.backend.WriteBatch(ctx, s.authority, batch)
		}
		pkParams := make([]shardservice.Param, 0, matched.Rows.Len()*len(tableProfile.PrimaryKeys))
		var b strings.Builder
		b.WriteString("DELETE FROM ")
		b.WriteString(quoteSQLIdentifier(p.table))
		b.WriteString(" WHERE ")
		for i, row := range matched.JSONRows() {
			if len(row) != 1 || row[0].Null {
				return nil, ErrMalformedRequest
			}
			if i > 0 {
				b.WriteString(" OR ")
			}
			if matched.Rows.Len() > 1 {
				b.WriteByte('(')
			}
			b.WriteString(pkWhere)
			if matched.Rows.Len() > 1 {
				b.WriteByte(')')
			}
			for _, pkPtr := range tableProfile.PrimaryKeys {
				pkParam, err := extractPrimaryKeyParam(row[0].Bytes, pkPtr)
				if err != nil {
					return nil, err
				}
				pkParams = append(pkParams, pkParam)
			}
		}
		if p.returning != nil {
			b.WriteString(` RETURNING "$doc"`)
		}
		return s.backend.Write(ctx, s.authority, Query{
			SQL: b.String(), Params: pkParams, Class: ClassBatch,
		})

	case sqlast.KindUpdate:
		setPrefix, whereTail, setParamCount, ok := splitUpdateForGeneralRewrite(p.text, p.table)
		if !ok || setParamCount > len(params) {
			return nil, ErrReplicatedSQLTransactionUnsupported
		}
		targetRef := extractTargetAliasOrTable(strings.TrimSpace(p.text[len("UPDATE"):findTopLevelKeyword(strings.ToUpper(p.text), "SET")]), p.table)
		selectSQL := `SELECT ` + targetRef + `."$doc" FROM ` + whereTail
		filterParams := params[setParamCount:]
		var filterParamTypes []driver.ParamType
		if setParamCount < len(p.paramTypes) {
			filterParamTypes = p.paramTypes[setParamCount:]
		}
		matched, err := s.backend.Executor.queryForMutation(ctx, Query{
			SQL: selectSQL, Params: filterParams, ParamTypes: filterParamTypes, Class: ClassBatch,
		})
		if err != nil {
			return nil, err
		}
		if matched.Rows.Len() == 0 {
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 0}, nil
		}
		updateSQL := setPrefix + " WHERE " + pkWhere
		if p.returning != nil {
			updateSQL += ` RETURNING "$doc"`
		}
		setParams := params[:setParamCount]
		var setParamTypes []driver.ParamType
		if len(p.paramTypes) > 0 {
			limit := min(setParamCount, len(p.paramTypes))
			setParamTypes = p.paramTypes[:limit]
		}
		// When updating multiple matched rows without RETURNING, execute as one
		// atomic batch via WriteBatch so a mid-update failure never leaves a
		// partial commit.
		if p.returning == nil && s.backend.WriteBatch != nil && matched.Rows.Len() > 1 {
			batch := make([]Query, 0, matched.Rows.Len())
			for _, row := range matched.JSONRows() {
				if len(row) != 1 || row[0].Null {
					return nil, ErrMalformedRequest
				}
				callParams := make([]shardservice.Param, 0, len(setParams)+len(tableProfile.PrimaryKeys))
				callParams = append(callParams, setParams...)
				for _, pkPtr := range tableProfile.PrimaryKeys {
					pkParam, err := extractPrimaryKeyParam(row[0].Bytes, pkPtr)
					if err != nil {
						return nil, err
					}
					callParams = append(callParams, pkParam)
				}
				var callTypes []driver.ParamType
				if len(setParamTypes) > 0 {
					callTypes = make([]driver.ParamType, len(setParamTypes)+len(tableProfile.PrimaryKeys))
					copy(callTypes, setParamTypes)
				}
				batch = append(batch, Query{
					SQL:        updateSQL,
					Params:     callParams,
					ParamTypes: callTypes,
					Class:      ClassBatch,
				})
			}
			return s.backend.WriteBatch(ctx, s.authority, batch)
		}
		total := &Result{Kind: shardservice.ResponseCompletion}
		for _, row := range matched.JSONRows() {
			if len(row) != 1 || row[0].Null {
				return nil, ErrMalformedRequest
			}
			callParams := make([]shardservice.Param, 0, len(setParams)+len(tableProfile.PrimaryKeys))
			callParams = append(callParams, setParams...)
			for _, pkPtr := range tableProfile.PrimaryKeys {
				pkParam, err := extractPrimaryKeyParam(row[0].Bytes, pkPtr)
				if err != nil {
					return nil, err
				}
				callParams = append(callParams, pkParam)
			}
			var callTypes []driver.ParamType
			if len(setParamTypes) > 0 {
				callTypes = make([]driver.ParamType, len(setParamTypes)+len(tableProfile.PrimaryKeys))
				copy(callTypes, setParamTypes)
			}
			res, err := s.backend.Write(ctx, s.authority, Query{
				SQL: updateSQL, Params: callParams, ParamTypes: callTypes, Class: ClassBatch,
			})
			if err != nil {
				return nil, err
			}
			if res != nil {
				total.RowsAffected += res.RowsAffected
				total.ReturningDocs = append(total.ReturningDocs, res.ReturningDocs...)
			}
		}
		return total, nil
	}
	return nil, ErrReplicatedSQLTransactionUnsupported
}

func pointerToSQLPath(pointer string) (string, error) {
	if !strings.HasPrefix(pointer, "/") || len(pointer) <= 1 {
		return "", fmt.Errorf("invalid pointer %q", pointer)
	}
	parts := strings.Split(pointer[1:], "/")
	var b strings.Builder
	for i, part := range parts {
		if i > 0 {
			b.WriteByte('.')
		}
		part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
		b.WriteString(quoteSQLIdentifier(part))
	}
	return b.String(), nil
}

func extractPrimaryKeyParam(doc []byte, pointer string) (shardservice.Param, error) {
	if !strings.HasPrefix(pointer, "/") || len(pointer) <= 1 {
		return shardservice.Param{}, ErrMalformedRequest
	}
	raw, ok, err := vibejson.GetRaw(doc, pointer)
	if err != nil {
		return shardservice.Param{}, err
	}
	if !ok {
		return shardservice.Param{}, ErrMalformedRequest
	}
	if text, isText, err := raw.Text(); err != nil {
		return shardservice.Param{}, err
	} else if isText {
		return shardservice.StringParam(text), nil
	}
	if b, isBool := raw.Bool(); isBool {
		return shardservice.BoolParam(b), nil
	}
	if num, isNum := raw.NumberText(); isNum {
		return shardservice.NumberParam(num), nil
	}
	return shardservice.Param{}, ErrMalformedRequest
}

func buildSelectFromDelete(text, table string) string {
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text), ";"))
	upper := strings.ToUpper(trimmed)
	fromIdx := findTopLevelKeyword(upper, "FROM")
	if fromIdx < 0 {
		return ""
	}
	tail := trimmed[fromIdx:]
	if retIdx := findTopLevelKeyword(strings.ToUpper(tail), "RETURNING"); retIdx >= 0 {
		tail = strings.TrimSpace(tail[:retIdx])
	}
	if tail == "" {
		return `SELECT "$doc" FROM ` + quoteSQLIdentifier(table)
	}
	// Rewrite PostgreSQL DELETE FROM t [alias] USING u ... into
	// SELECT <target>."$doc" FROM t [alias] CROSS JOIN u ...
	if usingIdx := findTopLevelKeyword(strings.ToUpper(tail), "USING"); usingIdx >= 0 {
		beforeUsing := strings.TrimSpace(tail[:usingIdx])
		afterUsing := strings.TrimSpace(tail[usingIdx+len("USING"):])
		targetRef := extractTargetAliasOrTable(strings.TrimSpace(beforeUsing[len("FROM"):]), table)
		return `SELECT ` + targetRef + `."$doc" ` + beforeUsing + ` CROSS JOIN ` + afterUsing
	}
	return `SELECT "$doc" ` + tail
}

func extractTargetAliasOrTable(spec, fallback string) string {
	fields := strings.Fields(spec)
	if len(fields) == 0 {
		return quoteSQLIdentifier(fallback)
	}
	if len(fields) >= 3 && strings.EqualFold(fields[1], "AS") {
		return fields[2]
	}
	if len(fields) >= 2 {
		return fields[1]
	}
	return fields[0]
}

func splitUpdateForGeneralRewrite(text, table string) (setPrefix, whereTail string, setParams int, ok bool) {
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text), ";"))
	if retIdx := findTopLevelKeyword(strings.ToUpper(trimmed), "RETURNING"); retIdx >= 0 {
		trimmed = strings.TrimSpace(trimmed[:retIdx])
	}
	upper := strings.ToUpper(trimmed)
	updateIdx := findTopLevelKeyword(upper, "UPDATE")
	setIdx := findTopLevelKeyword(upper, "SET")
	if updateIdx < 0 || setIdx < updateIdx+len("UPDATE") {
		return "", "", 0, false
	}
	// Extract target table + optional alias between UPDATE and SET.
	afterUpdate := strings.TrimSpace(trimmed[updateIdx+len("UPDATE") : setIdx])
	if afterUpdate == "" {
		afterUpdate = quoteSQLIdentifier(table)
	}
	afterSet := trimmed[setIdx:]
	upperAfterSet := strings.ToUpper(afterSet)
	tailIdx := -1
	for _, kw := range []string{"FROM", "WHERE", "ORDER", "LIMIT"} {
		if idx := findTopLevelKeyword(upperAfterSet, kw); idx >= 0 && (tailIdx < 0 || idx < tailIdx) {
			tailIdx = idx
		}
	}
	if tailIdx < 0 {
		setPrefix = trimmed
		whereTail = afterUpdate
	} else {
		setPrefix = strings.TrimSpace(trimmed[:setIdx+tailIdx])
		tail := strings.TrimSpace(afterSet[tailIdx:])
		if strings.HasPrefix(strings.ToUpper(tail), "FROM") && len(tail) > 4 && (tail[4] == ' ' || tail[4] == '\t' || tail[4] == '\n') {
			whereTail = afterUpdate + " CROSS JOIN " + strings.TrimSpace(tail[4:])
		} else {
			whereTail = afterUpdate + " " + tail
		}
	}
	setParams = countQuestionPlaceholders(setPrefix)
	return setPrefix, whereTail, setParams, true
}

func findTopLevelKeyword(upper, kw string) int {
	depth := 0
	inSingle := false
	inDouble := false
	for i := 0; i < len(upper); i++ {
		c := upper[i]
		if inSingle {
			if c == '\'' {
				if i+1 < len(upper) && upper[i+1] == '\'' {
					i++
				} else {
					inSingle = false
				}
			}
			continue
		}
		if inDouble {
			if c == '"' {
				if i+1 < len(upper) && upper[i+1] == '"' {
					i++
				} else {
					inDouble = false
				}
			}
			continue
		}
		switch c {
		case '-':
			if i+1 < len(upper) && upper[i+1] == '-' {
				i += 2
				for i < len(upper) && upper[i] != '\n' {
					i++
				}
				continue
			}
		case '/':
			if i+1 < len(upper) && upper[i+1] == '*' {
				i += 2
				for i+1 < len(upper) && !(upper[i] == '*' && upper[i+1] == '/') {
					i++
				}
				if i+1 < len(upper) {
					i++
				}
				continue
			}
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		default:
			if depth == 0 && i+len(kw) <= len(upper) && upper[i:i+len(kw)] == kw {
				beforeOK := i == 0 || !isIdentByte(upper[i-1])
				afterOK := i+len(kw) == len(upper) || !isIdentByte(upper[i+len(kw)])
				if beforeOK && afterOK {
					return i
				}
			}
		}
	}
	return -1
}

func countQuestionPlaceholders(s string) int {
	count := 0
	inSingle := false
	inDouble := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inSingle {
			if c == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
				} else {
					inSingle = false
				}
			}
			continue
		}
		if inDouble {
			if c == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i++
				} else {
					inDouble = false
				}
			}
			continue
		}
		switch c {
		case '-':
			if i+1 < len(s) && s[i+1] == '-' {
				i += 2
				for i < len(s) && s[i] != '\n' {
					i++
				}
				continue
			}
		case '/':
			if i+1 < len(s) && s[i+1] == '*' {
				i += 2
				for i+1 < len(s) && !(s[i] == '*' && s[i+1] == '/') {
					i++
				}
				if i+1 < len(s) {
					i++
				}
				continue
			}
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case '?':
			count++
		}
	}
	return count
}

func isIdentByte(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '_'
}
