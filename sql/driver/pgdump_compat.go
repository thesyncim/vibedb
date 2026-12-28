package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// syntheticRowIDPath is the reserved internal primary-key pointer used when a
// CREATE TABLE omits a PRIMARY KEY (standard PostgreSQL pg_dump pre-data DDL).
// It is never added to meta.Schema.Fields, is hidden from pg_catalog /
// information_schema / TableInfo introspection, and can be promoted to a real
// PRIMARY KEY by a subsequent ALTER TABLE ... ADD CONSTRAINT ... PRIMARY KEY.
const syntheticRowIDPath = "/__vibedb_rowid"

const syntheticRowIDKeyBytes = 9

var syntheticRowIDCounter atomic.Uint64

func init() {
	seed := uint64(time.Now().UnixNano()) << 16
	if seed == 0 {
		seed = 1
	}
	syntheticRowIDCounter.Store(seed)
}

func isSyntheticRowID(primaryKey string) bool {
	return primaryKey == syntheticRowIDPath
}

func appendSyntheticRowIDKey(dst []byte) ([]byte, string) {
	start := len(dst)
	id := syntheticRowIDCounter.Add(1)
	dst = append(dst,
		0x01,
		byte(id>>56), byte(id>>48), byte(id>>40), byte(id>>32),
		byte(id>>24), byte(id>>16), byte(id>>8), byte(id),
	)
	return dst, byteview.String(dst[start:])
}

// normalizeSequenceName canonicalizes PostgreSQL regclass / sequence names
// emitted by pg_dump (e.g. "public.diplomas_id_seq", `"public"."seq"`, `"seq"`)
// into the bare sequence name stored in VibeDB's catalog. Unqualified names
// return verbatim with zero allocations.
func normalizeSequenceName(name string) string {
	if name == "" {
		return ""
	}
	needsWork := name[0] == ' ' || name[0] == '\t' || name[0] == '"' ||
		name[len(name)-1] == ' ' || name[len(name)-1] == '\t' || name[len(name)-1] == '"'
	if !needsWork {
		for i := 0; i < len(name); i++ {
			if name[i] == '.' || name[i] == '"' {
				needsWork = true
				break
			}
		}
	}
	if !needsWork {
		return name
	}
	s := strings.TrimSpace(name)
	if len(s) > 9 && strings.HasPrefix(s, `"public".`) {
		s = strings.TrimSpace(s[9:])
	} else if len(s) > 7 && strings.EqualFold(s[:7], "public.") {
		s = strings.TrimSpace(s[7:])
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		inner := s[1 : len(s)-1]
		if strings.Contains(inner, `""`) {
			return strings.ReplaceAll(inner, `""`, `"`)
		}
		return inner
	}
	return s
}

// extractNextvalSequenceName recognizes PostgreSQL pg_dump sequence defaults:
//
//	nextval('public.diplomas_id_seq'::regclass)
//	nextval('diplomas_id_seq')
//	pg_catalog.nextval('public.diplomas_id_seq'::pg_catalog.regclass)
//
// and returns the normalized sequence name for zero-alloc sequence default
// execution.
func extractNextvalSequenceName(defaultSQL string) (string, bool) {
	s := strings.TrimSpace(defaultSQL)
	if len(s) > 11 && strings.EqualFold(s[:11], "pg_catalog.") {
		s = strings.TrimSpace(s[11:])
	}
	if len(s) < 11 || !strings.EqualFold(s[:7], "nextval") {
		return "", false
	}
	s = strings.TrimSpace(s[7:])
	if len(s) < 4 || s[0] != '(' || s[len(s)-1] != ')' {
		return "", false
	}
	inner := strings.TrimSpace(s[1 : len(s)-1])
	if len(inner) < 2 || inner[0] != '\'' {
		return "", false
	}
	// Parse single-quoted literal with '' unescaping.
	var seq strings.Builder
	i := 1
	closed := false
	for i < len(inner) {
		if inner[i] == '\'' {
			if i+1 < len(inner) && inner[i+1] == '\'' {
				seq.WriteByte('\'')
				i += 2
				continue
			}
			i++
			closed = true
			break
		}
		seq.WriteByte(inner[i])
		i++
	}
	if !closed {
		return "", false
	}
	rest := strings.TrimSpace(inner[i:])
	if rest != "" {
		if !strings.HasPrefix(rest, "::") {
			return "", false
		}
		castTarget := strings.TrimSpace(rest[2:])
		if len(castTarget) > 11 && strings.EqualFold(castTarget[:11], "pg_catalog.") {
			castTarget = strings.TrimSpace(castTarget[11:])
		}
		if !strings.EqualFold(castTarget, "regclass") && !strings.EqualFold(castTarget, "text") {
			return "", false
		}
	}
	name := normalizeSequenceName(seq.String())
	if name == "" {
		return "", false
	}
	return name, true
}

func (c *conn) checkOwnerChangeAllowed(owner, action string) error {
	role := c.activeRole
	if role == "" {
		return nil
	}
	if owner != "" && role == owner {
		return nil
	}
	snap := c.db.rbac.Load()
	if snap != nil {
		if entry, ok := snap.lookupRole(role); ok && entry.superuser {
			return nil
		}
	}
	return superuserDeniedError(role, action)
}

func (c *conn) execComment(ctx context.Context, stmt *sqlast.CommentStmt) (sqldriver.Result, error) {
	if stmt == nil {
		return nil, errors.New("vibedb: missing COMMENT statement descriptor")
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	return result{}, nil
}

func (c *conn) execAlterOwner(ctx context.Context, stmt *sqlast.AlterOwnerStmt) (sqldriver.Result, error) {
	if stmt == nil {
		return nil, errors.New("vibedb: missing ALTER OWNER statement descriptor")
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if err := c.checkOwnerChangeAllowed(stmt.Owner, "ALTER "+stmt.ObjectKind+" OWNER TO"); err != nil {
		return nil, err
	}
	return result{}, nil
}

// Tables exposes catalog table metadata directly on the underlying driver
// connection so streaming importers (internal/pgdump) can unwrap it via
// (*sql.Conn).Raw without issuing metadata SQL queries.
func (c *conn) Tables(ctx context.Context) ([]TableInfo, error) {
	return (&Session{conn: c}).Tables(ctx)
}

// CopyBatchLimits reports the per-table durable write-batch limits (max rows
// and max bytes per atomic commit) so streaming bulk importers size commit
// chunks without ever overflowing table MaxBatchDocuments / MaxBatchBytes.
func (c *conn) CopyBatchLimits() (maxRows int, maxBytes int) {
	return store.MaxChunkDocuments, 16 << 20
}

// PrimaryKeyRewrites reports how many ALTER TABLE ADD PRIMARY KEY statements
// have rebuilt a populated table's storage under the new key since the
// database was opened. Adding a primary key to a table that holds no rows yet
// only updates the catalog and is not counted. Streaming importers read it
// through (*sql.Conn).Raw to report load orders that rewrite tables.
func (c *conn) PrimaryKeyRewrites() uint64 {
	return c.db.primaryKeyRewrites.Load()
}

// addUniqueConstraintLockedContext handles ALTER TABLE ... ADD [CONSTRAINT name] UNIQUE (cols...).
// uniqueConstraintIndex returns the unique index that ALTER TABLE ... ADD
// [CONSTRAINT name] UNIQUE (cols) adds to a table with meta. An unnamed
// constraint is named <table>_<columns>_key, with a numeric suffix if an
// index already has that name, as in PostgreSQL.
func uniqueConstraintIndex(tableName, constraintName string, cols []*sqlast.PathExpr, meta *tableMeta) (indexMeta, error) {
	if len(cols) == 0 {
		return indexMeta{}, fmt.Errorf("%w: UNIQUE constraint requires at least one column", ErrInvalidTableDefinition)
	}
	paths := make([]string, len(cols))
	colNames := make([]string, len(cols))
	for i, p := range cols {
		if p == nil {
			return indexMeta{}, fmt.Errorf("%w: invalid UNIQUE column", ErrInvalidTableDefinition)
		}
		paths[i] = string(p.AppendPointer(nil))
		// A nested key such as profile.email needs only its top-level
		// column; the schema does not describe what is inside it.
		column := paths[i]
		if j := strings.IndexByte(column[1:], '/'); j >= 0 {
			column = column[:j+1]
		}
		if !meta.columnExists(column) {
			return indexMeta{}, fmt.Errorf("%w: column %q named in key does not exist", query.ErrUndefinedColumn, strings.TrimPrefix(column, "/"))
		}
		colNames[i] = columnNameFromPointer(paths[i])
	}
	taken := func(name string) bool {
		return slices.ContainsFunc(meta.Indexes, func(idx indexMeta) bool { return idx.Name == name })
	}
	name := constraintName
	if name == "" {
		base := fmt.Sprintf("%s_%s_key", tableName, strings.Join(colNames, "_"))
		name = base
		for suffix := 1; taken(name); suffix++ {
			name = fmt.Sprintf("%s%d", base, suffix)
		}
	} else if taken(name) {
		return indexMeta{}, fmt.Errorf("%w: %q", ErrIndexExists, name)
	}
	return indexMeta{Name: name, Paths: paths, Unique: true}, nil
}

func (d *database) addUniqueConstraintLockedContext(
	ctx context.Context,
	tableName string,
	constraintName string,
	cols []*sqlast.PathExpr,
) error {
	t, exists := d.tables.find(tableName)
	if !exists {
		return fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	idx, err := uniqueConstraintIndex(tableName, constraintName, cols, t.meta)
	if err != nil {
		return err
	}
	idxName, paths := idx.Name, idx.Paths
	if err := d.cluster.validateUniqueIndexLocality(tableName, idxName, paths); err != nil {
		return err
	}
	def := query.IndexDefinition{
		Table:  tableName,
		Unique: true,
		Definition: store.IndexDefinition{
			Name:   idxName,
			Paths:  paths,
			Unique: true,
		},
	}
	if err := validateIndexDefinition(def); err != nil {
		return err
	}
	if t.collection != nil && !t.isColumnar() {
		_, err := d.createUniqueIndexMaterializedLockedContext(ctx, def, t, 0)
		return err
	}
	proposed := append([]indexMeta(nil), t.meta.Indexes...)
	proposed = append(proposed, indexMeta{
		Name:   idxName,
		Paths:  paths,
		Unique: true,
	})
	candidateMeta := t.meta.clone()
	candidateMeta.Indexes = proposed
	if err := durable.ValidateOptions((&table{
		meta: candidateMeta, schema: t.schema,
	}).durableOptions()); err != nil {
		return fmt.Errorf("vibedb: ADD CONSTRAINT %q cannot be represented durably: %w", idxName, err)
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	previous := t.meta.Indexes
	t.meta.Indexes = proposed
	if published, err := d.persistCatalogLocked(); err != nil {
		if !published {
			t.meta.Indexes = previous
		} else {
			d.advanceLayoutEpochLocked()
		}
		return err
	}
	t.schemaRev = d.nextTableSchemaRevLocked()
	d.advanceLayoutEpochLocked()
	return nil
}

// hasArrayColumns reports whether meta declares any strict array column
// (TEXT[], INTEGER[], VECTOR(N), ARRAY) — excluding ANY/JSON/JSONB.
func (meta *tableMeta) hasArrayColumns() bool {
	if meta == nil || meta.Schema == nil {
		return false
	}
	for i := range meta.Schema.Fields {
		f := meta.Schema.Fields[i]
		if f.SQLType == "JSON" || f.SQLType == "JSONB" || isVectorSQLType(f.SQLType) {
			continue
		}
		if store.SchemaType(f.Types)&^store.SchemaNull == store.SchemaArray {
			return true
		}
	}
	return false
}

// coerceArrayColumns converts PostgreSQL array literals ('{a,"b c"}', '{}') and
// JSON/pgvector array string literals ('[0.1,0.2]') written as SQL strings into
// declared ARRAY / TEXT[] / VECTOR(N) columns into native JSON arrays.
// When all array columns already hold native JSON arrays (or NULL), this does
// zero allocations.
func coerceArrayColumns(document []byte, meta *tableMeta, maxDocumentBytes int) ([]byte, error) {
	if !meta.hasArrayColumns() {
		return document, nil
	}
	var arrayKeysBuf [8]string
	arrayKeys := arrayKeysBuf[:0]
	for i := range meta.Schema.Fields {
		f := meta.Schema.Fields[i]
		if f.SQLType == "JSON" || f.SQLType == "JSONB" || isVectorSQLType(f.SQLType) {
			continue
		}
		if store.SchemaType(f.Types)&^store.SchemaNull != store.SchemaArray {
			continue
		}
		key := strings.TrimPrefix(f.Path, "/")
		if key == "" || strings.Contains(key, "/") {
			continue
		}
		arrayKeys = append(arrayKeys, key)
	}
	if len(arrayKeys) == 0 {
		return document, nil
	}
	idx, poolBuf, err := buildPooledJSONIndex(document)
	if err != nil {
		return document, nil
	}
	defer releasePooledJSONIndex(poolBuf)
	root := idx.Root()
	iter, isObj := root.ObjectIter()
	if !isObj {
		return document, nil
	}
	var (
		keyScratch [64]byte
		keyText    = keyScratch[:0]
		patches    []jsonObjectPatch
	)
	for {
		key, val, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		if len(val.Src) < 2 || val.Src[0] != '"' {
			continue
		}
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, textErr
			}
			keyBytes = keyText
		}
		matched := false
		for _, ak := range arrayKeys {
			if string(keyBytes) == ak {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		decoded, ok, decErr := val.AppendText(nil)
		if decErr != nil || !ok {
			continue
		}
		trimmed := (vibejson.RawValue{Src: decoded}).TrimSpace().Src
		if len(trimmed) < 2 {
			continue
		}
		if trimmed[0] == '[' && trimmed[len(trimmed)-1] == ']' {
			if !vibejson.Valid(trimmed) {
				continue
			}
			canonical, canErr := vibejson.AppendCanonicalize(nil, trimmed)
			if canErr != nil {
				continue
			}
			patches = append(patches, jsonObjectPatch{
				column: string(keyBytes),
				value:  canonical,
			})
			continue
		}
		if trimmed[0] == '{' && trimmed[len(trimmed)-1] == '}' {
			converted, ok := appendPGArrayLiteralToJSON(nil, trimmed)
			if !ok {
				continue
			}
			patches = append(patches, jsonObjectPatch{
				column: string(keyBytes),
				value:  converted,
			})
		}
	}
	if len(patches) == 0 {
		return document, nil
	}
	return patchJSONObject(document, patches, maxDocumentBytes)
}

// appendPGArrayLiteralToJSON converts a PostgreSQL array text literal
// (`{}`, `{a,b}`, `{"direito civil","art. 1.º, \"caput\""}`, `{NULL,a}`)
// into a JSON array appended to dst.
func appendPGArrayLiteralToJSON(dst, src []byte) ([]byte, bool) {
	if len(src) < 2 || src[0] != '{' || src[len(src)-1] != '}' {
		return dst, false
	}
	start := len(dst)
	dst = append(dst, '[')
	inner := src[1 : len(src)-1]
	// Check empty array (all ASCII whitespace).
	allSpace := true
	for _, b := range inner {
		if b != ' ' && b != '\t' && b != '\r' && b != '\n' {
			allSpace = false
			break
		}
	}
	if allSpace {
		return append(dst, ']'), true
	}
	first := true
	for i := 0; i < len(inner); {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
			i++
		}
		if i >= len(inner) {
			return dst[:start], false
		}
		if inner[i] == '{' {
			// Nested array element.
			depth := 0
			inQuote := false
			subStart := i
			for i < len(inner) {
				c := inner[i]
				if inQuote {
					if c == '\\' && i+1 < len(inner) {
						i += 2
						continue
					}
					if c == '"' {
						inQuote = false
					}
					i++
					continue
				}
				if c == '"' {
					inQuote = true
				} else if c == '{' {
					depth++
				} else if c == '}' {
					depth--
					if depth == 0 {
						i++
						break
					}
				}
				i++
			}
			if depth != 0 {
				return dst[:start], false
			}
			var ok bool
			dst, ok = appendPGArrayLiteralToJSON(dst, inner[subStart:i])
			if !ok {
				return dst[:start], false
			}
			for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
				i++
			}
			if i < len(inner) {
				if inner[i] != ',' {
					return dst[:start], false
				}
				i++
				if i == len(inner) {
					return dst[:start], false
				}
			}
			continue
		}
		if inner[i] == '"' {
			i++
			dst = append(dst, '"')
			closed := false
			for i < len(inner) {
				c := inner[i]
				if c == '\\' && i+1 < len(inner) {
					i++
					dst = appendPGArrayJSONEscapedByte(dst, inner[i])
					i++
					continue
				}
				if c == '"' {
					if i+1 < len(inner) && inner[i+1] == '"' {
						dst = appendPGArrayJSONEscapedByte(dst, '"')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				dst = appendPGArrayJSONEscapedByte(dst, c)
				i++
			}
			if !closed {
				return dst[:start], false
			}
			dst = append(dst, '"')
			for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
				i++
			}
			if i < len(inner) {
				if inner[i] != ',' {
					return dst[:start], false
				}
				i++
				if i == len(inner) {
					return dst[:start], false
				}
			}
			continue
		}
		elemStart := i
		for i < len(inner) && inner[i] != ',' {
			if inner[i] == '\\' && i+1 < len(inner) {
				i += 2
				continue
			}
			i++
		}
		rawElem := inner[elemStart:i]
		// Trim surrounding ASCII whitespace on unquoted element.
		for len(rawElem) > 0 && (rawElem[0] == ' ' || rawElem[0] == '\t' || rawElem[0] == '\r' || rawElem[0] == '\n') {
			rawElem = rawElem[1:]
		}
		for len(rawElem) > 0 && (rawElem[len(rawElem)-1] == ' ' || rawElem[len(rawElem)-1] == '\t' || rawElem[len(rawElem)-1] == '\r' || rawElem[len(rawElem)-1] == '\n') {
			rawElem = rawElem[:len(rawElem)-1]
		}
		if i < len(inner) && inner[i] == ',' {
			i++
			if i == len(inner) {
				return dst[:start], false
			}
		}
		if len(rawElem) == 0 {
			return dst[:start], false
		}
		if len(rawElem) == 4 &&
			(rawElem[0]|0x20) == 'n' && (rawElem[1]|0x20) == 'u' &&
			(rawElem[2]|0x20) == 'l' && (rawElem[3]|0x20) == 'l' {
			dst = append(dst, "null"...)
			continue
		}
		dst = append(dst, '"')
		for j := 0; j < len(rawElem); j++ {
			if rawElem[j] == '\\' && j+1 < len(rawElem) {
				j++
			}
			dst = appendPGArrayJSONEscapedByte(dst, rawElem[j])
		}
		dst = append(dst, '"')
	}
	return append(dst, ']'), true
}

func appendPGArrayJSONEscapedByte(dst []byte, c byte) []byte {
	switch c {
	case '"':
		return append(dst, '\\', '"')
	case '\\':
		return append(dst, '\\', '\\')
	case '\b':
		return append(dst, '\\', 'b')
	case '\f':
		return append(dst, '\\', 'f')
	case '\n':
		return append(dst, '\\', 'n')
	case '\r':
		return append(dst, '\\', 'r')
	case '\t':
		return append(dst, '\\', 't')
	default:
		if c < 0x20 {
			const hexDigits = "0123456789abcdef"
			return append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0x0f])
		}
		return append(dst, c)
	}
}
