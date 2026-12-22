package gateway

import (
	"context"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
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
	if docs := s.kept.rows(s.backend.Executor.catalog.Current(), p.table); docs != nil {
		return p.writeInsertDocuments(ctx, docs)
	}
	sourceRes, err := s.backend.Executor.queryForMutation(ctx, Query{
		SQL: p.insertSelectSQL, Params: params, ParamTypes: p.paramTypes, Class: ClassBatch,
	})
	if err != nil {
		return nil, err
	}
	if sourceRes.Rows.Len() == 0 {
		return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 0}, nil
	}
	var docs [][]byte
	if len(p.insertColumns) == 0 {
		docs, err = resultDocuments(&sourceRes.Rows)
	} else if sourceRes.Rows.Columns() != len(p.insertColumns) {
		err = ErrMalformedRequest
	} else {
		var keys [][]byte
		if keys, err = jsonKeys(p.insertColumns); err == nil {
			docs = rowObjects(keys, &sourceRes.Rows)
		}
	}
	if err != nil {
		return nil, err
	}
	s.kept.selected = true
	return p.writeInsertDocuments(ctx, docs)
}

func (p *postgresWriteStatement) writeInsertDocuments(ctx context.Context, docs [][]byte) (*Result, error) {
	s := p.session
	var b strings.Builder
	b.WriteString("INSERT INTO ")
	b.WriteString(quoteSQLIdentifier(p.table))
	b.WriteString(" VALUES ")
	docParams := make([]shardservice.Param, len(docs))
	for i, doc := range docs {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString("(?)")
		docParams[i] = shardservice.DocumentBytesParam(doc)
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

func isIdentByte(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '_'
}
