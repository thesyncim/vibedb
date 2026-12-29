package schemaddl

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

// HasInternalReplicatedDDLDirective reports whether user-supplied SQL embeds
// an internal vibedb directive comment.
func HasInternalReplicatedDDLDirective(text string) bool {
	return strings.Contains(text, "/* vibedb:")
}

// FormatReplicatedGlobalIndexDDLSQL prefixes sql with a canonical internal
// global-index directive comment.
func FormatReplicatedGlobalIndexDDLSQL(text string, dir GlobalIndexDDLDirective) string {
	return fmt.Sprintf("%sid=%d relation=%s bucket_bits=%d */ %s",
		GlobalIndexDirectivePrefix, dir.IndexID, dir.Relation, dir.BucketBits, text)
}

// ParseReplicatedGlobalIndexDDLDirective parses a leading internal global-index
// directive comment if present.
func ParseReplicatedGlobalIndexDDLDirective(
	text string,
	validateRelationName func(string) error,
	catalogImageErr error,
) (GlobalIndexDDLDirective, bool, error) {
	trimmed := strings.TrimSpace(text)
	if !strings.HasPrefix(trimmed, GlobalIndexDirectivePrefix) {
		return GlobalIndexDDLDirective{}, false, nil
	}
	end := strings.Index(trimmed, "*/")
	if end < len(GlobalIndexDirectivePrefix) {
		return GlobalIndexDDLDirective{}, true, catalogImageErr
	}
	body := strings.TrimSpace(trimmed[len(GlobalIndexDirectivePrefix):end])
	var dir GlobalIndexDDLDirective
	for _, field := range strings.Fields(body) {
		key, val, ok := strings.Cut(field, "=")
		if !ok || val == "" {
			return GlobalIndexDDLDirective{}, true, catalogImageErr
		}
		switch key {
		case "id":
			parsed, err := strconv.ParseUint(val, 10, 64)
			if err != nil || parsed == 0 {
				return GlobalIndexDDLDirective{}, true, catalogImageErr
			}
			dir.IndexID = parsed
		case "relation":
			if err := validateRelationName(val); err != nil {
				return GlobalIndexDDLDirective{}, true, catalogImageErr
			}
			dir.Relation = val
		case "bucket_bits":
			parsed, err := strconv.ParseUint(val, 10, 8)
			if err != nil || !distribution.ValidVirtualBucketBits(uint8(parsed)) {
				return GlobalIndexDDLDirective{}, true, catalogImageErr
			}
			dir.BucketBits = uint8(parsed)
		default:
			return GlobalIndexDDLDirective{}, true, catalogImageErr
		}
	}
	if dir.IndexID == 0 || dir.Relation == "" || !distribution.ValidVirtualBucketBits(dir.BucketBits) {
		return GlobalIndexDDLDirective{}, true, catalogImageErr
	}
	return dir, true, nil
}

// UniqueGlobalIndexRelationName derives a deterministic, valid, <=63-byte
// hidden relation name for a colocated global unique index on table.
func UniqueGlobalIndexRelationName(table, indexName string, validateRelationName func(string) error) string {
	candidate := table + "__" + indexName
	if len(candidate) <= 63 && validateRelationName(candidate) == nil {
		return candidate
	}
	sum := sha256.Sum256([]byte(table + "\x00" + indexName))
	suffix := "__" + hex.EncodeToString(sum[:4])
	maxPrefix := 63 - len(suffix)
	prefix := table
	if len(prefix) > maxPrefix {
		prefix = prefix[:maxPrefix]
	}
	if prefix == "" {
		prefix = "idx"
	}
	return prefix + suffix
}

type seedDocument struct {
	key      string
	document []byte
}

// CopySchemaRelation streams owned documents from cut into target in bounded
// durability batches, applying optional partition expiry, document rewriting,
// and CHECK validation callbacks.
func CopySchemaRelation(
	ctx context.Context,
	cut *replicatedstate.DataReadCut,
	id replication.RelationID,
	target *durable.Table,
	maxDocumentBytes int,
	catalogImageErr error,
	shouldExpire func([]byte) (bool, error),
	copyDocument func([]byte, int) ([]byte, error),
	validateChecks func([]byte) error,
) error {
	snapshot, ok := cut.Relation(id)
	if !ok {
		return catalogImageErr
	}
	batch := make([]seedDocument, 0, target.MaxBatchDocuments())
	batchBytes := 0
	flush := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		if err := target.Update(func(write *durable.WriteBatch) error {
			for _, row := range batch {
				if err := write.Put([]byte(row.key), row.document); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		clear(batch)
		batch, batchBytes = batch[:0], 0
		return nil
	}
	err := snapshot.RangeDocuments(func(key, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !cut.OwnsKey(id, key) {
			return nil
		}
		if shouldExpire != nil {
			expired, expErr := shouldExpire(value)
			if expErr != nil {
				return expErr
			}
			if expired {
				return nil
			}
		}
		doc := value
		if copyDocument != nil {
			var rewriteErr error
			doc, rewriteErr = copyDocument(value, maxDocumentBytes)
			if rewriteErr != nil {
				return rewriteErr
			}
		}
		if validateChecks != nil {
			if err := validateChecks(doc); err != nil {
				return err
			}
		}
		size := len(key) + len(doc)
		if size > target.MaxBatchBytes() {
			return durable.ErrBatchTooLarge
		}
		if len(batch) == cap(batch) || batchBytes > target.MaxBatchBytes()-size {
			if err := flush(); err != nil {
				return err
			}
		}
		batch = append(batch, seedDocument{key: string(key), document: doc})
		batchBytes += size
		return nil
	})
	if err == nil {
		err = flush()
	}
	return err
}

// ColumnReferencedByGeneratedSQL reports the first generated column name in
// columns whose expression references colPath (e.g. "/price"), or "" if none.
func ColumnReferencedByGeneratedSQL(columns []sqlast.ColumnDef, colPath string) string {
	targetCol := strings.TrimPrefix(colPath, "/")
	if targetCol == "" {
		return ""
	}
	for i := range columns {
		c := columns[i]
		if !c.HasGenerated || strings.TrimSpace(c.GeneratedSQL) == "" || c.Path == nil {
			continue
		}
		cPtr := string(c.Path.AppendPointer(nil))
		if cPtr == colPath {
			continue
		}
		var p sqlast.Parser
		var stmt sqlast.Statement
		if err := p.ParseStatement(&stmt, "SELECT ("+c.GeneratedSQL+") FROM _gen"); err != nil {
			continue
		}
		if stmt.Select != nil && len(stmt.Select.Columns) > 0 {
			col := stmt.Select.Columns[0]
			if scalarReferencesColumn(col.Scalar, targetCol) || pathReferencesColumn(col.Path, targetCol) {
				return strings.TrimPrefix(cPtr, "/")
			}
		}
	}
	return ""
}

// RewriteCheckColumnName rewrites standalone column references matching oldCol
// to newCol in a CHECK constraint SQL expression, leaving string literals,
// comments, function names, and dotted field paths untouched.
func RewriteCheckColumnName(checkSQL, oldCol, newCol string) string {
	if checkSQL == "" || oldCol == "" || newCol == "" || oldCol == newCol {
		return checkSQL
	}
	var out strings.Builder
	out.Grow(len(checkSQL))
	scanCheckSQLTokens(checkSQL, &out, func(raw, ident string, quoted bool) bool {
		if quoted {
			if ident == oldCol {
				out.WriteByte('"')
				out.WriteString(strings.ReplaceAll(newCol, "\"", "\"\""))
				out.WriteByte('"')
			} else {
				out.WriteString(raw)
			}
			return true
		}
		if strings.EqualFold(ident, oldCol) {
			if isPlainSQLIdent(newCol) {
				out.WriteString(newCol)
			} else {
				out.WriteByte('"')
				out.WriteString(strings.ReplaceAll(newCol, "\"", "\"\""))
				out.WriteByte('"')
			}
		} else {
			out.WriteString(raw)
		}
		return true
	})
	return out.String()
}

func pathReferencesColumn(path *sqlast.PathExpr, targetCol string) bool {
	return path != nil && len(path.Segments) > 0 && path.Segments[0].Key == targetCol
}

func scalarReferencesColumn(expr *sqlast.ScalarExpr, targetCol string) bool {
	if expr == nil {
		return false
	}
	if expr.Kind == sqlast.ScalarPath && pathReferencesColumn(expr.Path, targetCol) {
		return true
	}
	if scalarReferencesColumn(expr.Left, targetCol) ||
		scalarReferencesColumn(expr.Right, targetCol) ||
		scalarReferencesColumn(expr.Else, targetCol) {
		return true
	}
	for i := range expr.Whens {
		w := &expr.Whens[i]
		if predReferencesColumn(w.Predicate, targetCol) ||
			scalarReferencesColumn(w.Match, targetCol) ||
			scalarReferencesColumn(w.Result, targetCol) {
			return true
		}
	}
	return false
}

func predReferencesColumn(expr *sqlast.Expr, targetCol string) bool {
	if expr == nil {
		return false
	}
	if pathReferencesColumn(expr.Path, targetCol) || pathReferencesColumn(expr.RightPath, targetCol) {
		return true
	}
	if scalarReferencesColumn(expr.ScalarLeft, targetCol) || scalarReferencesColumn(expr.ScalarRight, targetCol) {
		return true
	}
	for i := range expr.Kids {
		if predReferencesColumn(expr.Kids[i], targetCol) {
			return true
		}
	}
	return false
}

func isSQLIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isSQLIdentPart(c byte) bool {
	return isSQLIdentStart(c) || (c >= '0' && c <= '9')
}

func isPlainSQLIdent(s string) bool {
	if len(s) == 0 || !isSQLIdentStart(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !isSQLIdentPart(s[i]) {
			return false
		}
	}
	return true
}

func scanCheckSQLTokens(checkSQL string, out *strings.Builder, onIdent func(raw, ident string, quoted bool) bool) bool {
	n := len(checkSQL)
	var prevNonSpace byte
	for i := 0; i < n; {
		c := checkSQL[i]
		if c == '\'' {
			start := i
			i++
			for i < n {
				if checkSQL[i] == '\'' {
					i++
					if i < n && checkSQL[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			if out != nil {
				out.WriteString(checkSQL[start:i])
			}
			prevNonSpace = '\''
			continue
		}
		if c == '-' && i+1 < n && checkSQL[i+1] == '-' {
			start := i
			i += 2
			for i < n && checkSQL[i] != '\n' {
				i++
			}
			if out != nil {
				out.WriteString(checkSQL[start:i])
			}
			continue
		}
		if c == '/' && i+1 < n && checkSQL[i+1] == '*' {
			start := i
			i += 2
			for i+1 < n && !(checkSQL[i] == '*' && checkSQL[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			} else {
				i = n
			}
			if out != nil {
				out.WriteString(checkSQL[start:i])
			}
			continue
		}
		if c == '"' {
			start := i
			i++
			var unquoted strings.Builder
			for i < n {
				if checkSQL[i] == '"' {
					i++
					if i < n && checkSQL[i] == '"' {
						unquoted.WriteByte('"')
						i++
						continue
					}
					break
				}
				unquoted.WriteByte(checkSQL[i])
				i++
			}
			raw := checkSQL[start:i]
			if prevNonSpace != '.' {
				if !onIdent(raw, unquoted.String(), true) {
					return true
				}
			} else if out != nil {
				out.WriteString(raw)
			}
			prevNonSpace = '"'
			continue
		}
		if isSQLIdentStart(c) {
			start := i
			i++
			for i < n && isSQLIdentPart(checkSQL[i]) {
				i++
			}
			ident := checkSQL[start:i]
			nextIdx := i
			for nextIdx < n && (checkSQL[nextIdx] == ' ' || checkSQL[nextIdx] == '\t' || checkSQL[nextIdx] == '\n' || checkSQL[nextIdx] == '\r') {
				nextIdx++
			}
			isFuncCall := nextIdx < n && checkSQL[nextIdx] == '('
			if prevNonSpace != '.' && !isFuncCall {
				if !onIdent(ident, ident, false) {
					return true
				}
			} else if out != nil {
				out.WriteString(ident)
			}
			prevNonSpace = 'a'
			continue
		}
		if out != nil {
			out.WriteByte(c)
		}
		if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
			prevNonSpace = c
		}
		i++
	}
	return false
}
