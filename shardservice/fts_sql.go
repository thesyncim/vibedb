package shardservice

import (
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// matchSQL resolves the cached entry matching req.SQL's FROM table and FTS
// match path (or projected text column when no `==>` operator is present).
// Returns nil if no matching cached entry exists.
func (c *ftsIndexCache) matchSQL(sqlText, textColName string) *ftsCacheEntry {
	if c == nil {
		return nil
	}
	snap := c.snap.Load()
	if snap == nil || len(snap.entries) == 0 {
		return nil
	}
	table, alias := ftsExtractFromTableAndAlias(sqlText)
	if table == "" {
		return nil
	}
	// The match operand takes precedence over a projected column. Without
	// either, only a table with a single cached path is unambiguous.
	path := ftsExtractMatchPath(sqlText)
	if path == "" && textColName != "__fts_text" {
		path = textColName
	}
	var matched *ftsCacheEntry
	for _, sl := range snap.entries {
		if string(snap.keyArena[sl.tableOff:sl.tableOff+sl.tableLen]) != table {
			continue
		}
		if path != "" {
			ptr := string(snap.keyArena[sl.pathOff : sl.pathOff+sl.pathLen])
			if ftsPathMatchesJSONPointer(path, table, alias, ptr) {
				sl.entry.touch()
				return sl.entry
			}
			continue
		}
		if matched != nil {
			return nil
		}
		matched = sl.entry
	}
	matched.touch()
	return matched
}

// ftsSkipSQLIgnored advances past a single-quoted string literal, double-quoted
// identifier, line comment (`-- ...`), or block comment (`/* ... */`) starting
// at sqlText[i]. Returns (newIndex, true) if something was skipped.
func ftsSkipSQLIgnored(sqlText string, i int) (int, bool) {
	n := len(sqlText)
	switch quote := sqlText[i]; quote {
	case '\'', '"':
		i++
		for i < n {
			if sqlText[i] == quote {
				i++
				if i == n || sqlText[i] != quote {
					break
				}
			}
			i++
		}
		return i, true
	case '-', '/':
		end, _ := skipSQLComment(sqlText, i)
		return end, end != i
	}
	return i, false
}

// skipSQLComment leaves pos unchanged for a non-comment. A block comment
// without a terminator consumes the rest of the text and reports false.
func skipSQLComment(src string, pos int) (end int, closed bool) {
	if strings.HasPrefix(src[pos:], "--") {
		if i := strings.IndexByte(src[pos+2:], '\n'); i >= 0 {
			return pos + 2 + i, true
		}
		return len(src), true
	}
	if strings.HasPrefix(src[pos:], "/*") {
		if i := strings.Index(src[pos+2:], "*/"); i >= 0 {
			return pos + 2 + i + 2, true
		}
		return len(src), false
	}
	return pos, true
}

// ftsReadSQLIdent reads one SQL identifier (unquoted or double-quoted without
// escaped inner quotes) starting at sqlText[j] after skipping leading spaces.
// Returns (ident, nextIndex, ok).
func ftsReadSQLIdent(sqlText string, j int) (string, int, bool) {
	n := len(sqlText)
	for j < n && ftsIsSpace(sqlText[j]) {
		j++
	}
	if j >= n {
		return "", j, false
	}
	if sqlText[j] == '"' {
		j++
		start := j
		for j < n {
			if sqlText[j] == '"' {
				if j+1 < n && sqlText[j+1] == '"' {
					return "", j, false
				}
				return sqlText[start:j], j + 1, j > start
			}
			j++
		}
		return "", j, false
	}
	start := j
	for j < n && ftsIsASCIIWordByte(sqlText[j]) {
		j++
	}
	return sqlText[start:j], j, j > start
}

func ftsIsClauseKeyword(tok string) bool {
	return strings.EqualFold(tok, "WHERE") ||
		strings.EqualFold(tok, "ORDER") ||
		strings.EqualFold(tok, "GROUP") ||
		strings.EqualFold(tok, "HAVING") ||
		strings.EqualFold(tok, "LIMIT") ||
		strings.EqualFold(tok, "OFFSET") ||
		strings.EqualFold(tok, "FETCH") ||
		strings.EqualFold(tok, "JOIN") ||
		strings.EqualFold(tok, "INNER") ||
		strings.EqualFold(tok, "LEFT") ||
		strings.EqualFold(tok, "RIGHT") ||
		strings.EqualFold(tok, "FULL") ||
		strings.EqualFold(tok, "CROSS") ||
		strings.EqualFold(tok, "ON") ||
		strings.EqualFold(tok, "USING") ||
		strings.EqualFold(tok, "UNION") ||
		strings.EqualFold(tok, "INTERSECT") ||
		strings.EqualFold(tok, "EXCEPT") ||
		strings.EqualFold(tok, "SET") ||
		strings.EqualFold(tok, "VALUES") ||
		strings.EqualFold(tok, "RETURNING")
}

// ftsExtractFromTableAndAlias extracts the first top-level FROM table
// identifier and optional table alias from sqlText without allocating.
func ftsExtractFromTableAndAlias(sqlText string) (table, alias string) {
	n := len(sqlText)
	depth := 0
	var prevNonSpace byte
	for i := 0; i < n; {
		if next, skipped := ftsSkipSQLIgnored(sqlText, i); skipped {
			prevNonSpace = sqlText[i]
			i = next
			continue
		}
		c := sqlText[i]
		switch c {
		case '(':
			depth++
			prevNonSpace = c
			i++
			continue
		case ')':
			if depth > 0 {
				depth--
			}
			prevNonSpace = c
			i++
			continue
		}
		if depth == 0 && prevNonSpace != '.' && (c == 'F' || c == 'f') && i+4 <= n &&
			(i == 0 || !ftsIsASCIIWordByte(sqlText[i-1])) &&
			strings.EqualFold(sqlText[i:i+4], "FROM") &&
			(i+4 == n || !ftsIsASCIIWordByte(sqlText[i+4])) {
			tbl, next, ok := ftsReadSQLIdent(sqlText, i+4)
			if !ok {
				return "", ""
			}
			tok, afterTok, hasTok := ftsReadSQLIdent(sqlText, next)
			if !hasTok {
				return tbl, ""
			}
			if strings.EqualFold(tok, "AS") {
				al, _, okAl := ftsReadSQLIdent(sqlText, afterTok)
				if okAl {
					return tbl, al
				}
				return tbl, ""
			}
			if !ftsIsClauseKeyword(tok) {
				return tbl, tok
			}
			return tbl, ""
		}
		if !ftsIsSpace(c) {
			prevNonSpace = c
		}
		i++
	}
	return "", ""
}

// ftsExtractMatchPath extracts the full dotted SQL path immediately preceding
// the first unquoted `==>` operator in sqlText without allocating.
func ftsExtractMatchPath(sqlText string) string {
	n := len(sqlText)
	idx := -1
	for i := 0; i < n; {
		if next, skipped := ftsSkipSQLIgnored(sqlText, i); skipped {
			i = next
			continue
		}
		if sqlText[i] == '=' && i+2 < n && sqlText[i+1] == '=' && sqlText[i+2] == '>' {
			idx = i
			break
		}
		i++
	}
	if idx <= 0 {
		return ""
	}
	end := idx
	for end > 0 && ftsIsSpace(sqlText[end-1]) {
		end--
	}
	if end == 0 {
		return ""
	}
	pos := end
	for {
		if pos == 0 {
			return ""
		}
		if sqlText[pos-1] == '"' {
			pos--
			segEnd := pos
			for pos > 0 && sqlText[pos-1] != '"' {
				pos--
			}
			if pos == 0 || pos == segEnd {
				return ""
			}
			pos-- // include opening '"'
		} else {
			segEnd := pos
			for pos > 0 && ftsIsASCIIWordByte(sqlText[pos-1]) {
				pos--
			}
			if pos == segEnd {
				return ""
			}
		}
		// Check for a preceding `.` separating dotted path segments.
		j := pos
		for j > 0 && ftsIsSpace(sqlText[j-1]) {
			j--
		}
		if j > 0 && sqlText[j-1] == '.' {
			j--
			for j > 0 && ftsIsSpace(sqlText[j-1]) {
				j--
			}
			pos = j
			continue
		}
		break
	}
	return sqlText[pos:end]
}

// ftsPathMatchesJSONPointer reports whether sqlPath (e.g. `body`, `d.body`,
// `meta.body`, `d.meta.body`, `"meta"."body"`) refers to jsonPtr (e.g. `/body`,
// `/meta/body`) on table/alias, with zero allocations.
func ftsPathMatchesJSONPointer(sqlPath, table, alias, jsonPtr string) bool {
	if len(jsonPtr) < 2 || jsonPtr[0] != '/' {
		return false
	}
	if ftsDottedEqualsPointer(sqlPath, jsonPtr[1:]) {
		return true
	}
	first, rest, hasMore := ftsSplitFirstSQLPathSeg(sqlPath)
	if !hasMore {
		return false
	}
	if (alias != "" && first == alias) || (table != "" && first == table) {
		return ftsDottedEqualsPointer(rest, jsonPtr[1:])
	}
	return false
}

func ftsSplitFirstSQLPathSeg(sqlPath string) (seg, rest string, hasMore bool) {
	seg, next, ok := ftsReadSQLIdent(sqlPath, 0)
	if !ok {
		return "", "", false
	}
	for next < len(sqlPath) && ftsIsSpace(sqlPath[next]) {
		next++
	}
	if next < len(sqlPath) && sqlPath[next] == '.' {
		return seg, sqlPath[next+1:], true
	}
	return seg, "", false
}

func ftsDottedEqualsPointer(sqlPath, ptrNoLeadingSlash string) bool {
	pos := 0
	ptr := ptrNoLeadingSlash
	for {
		seg, next, ok := ftsReadSQLIdent(sqlPath, pos)
		if !ok {
			return false
		}
		slash := strings.IndexByte(ptr, '/')
		var want string
		if slash < 0 {
			want = ptr
		} else {
			want = ptr[:slash]
		}
		if seg != want {
			return false
		}
		for next < len(sqlPath) && ftsIsSpace(sqlPath[next]) {
			next++
		}
		if slash < 0 {
			return next == len(sqlPath)
		}
		if next >= len(sqlPath) || sqlPath[next] != '.' {
			return false
		}
		pos = next + 1
		ptr = ptr[slash+1:]
	}
}

func ftsIsSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}

// ftsInvalidationSet records distinct mutated tables across a distributed
// target batch, falling back to full shard-wide invalidation when any statement
// targets multiple tables, performs DDL, or has an unrecognized target.
type ftsInvalidationSet struct {
	invalidateAll bool
	tables        [8]string
	count         int
	overflow      []string
}

func (set *ftsInvalidationSet) markAll() {
	set.invalidateAll = true
}

func (set *ftsInvalidationSet) addTable(table string) {
	if set.invalidateAll {
		return
	}
	if table == "" {
		set.invalidateAll = true
		return
	}
	for i := 0; i < set.count; i++ {
		if set.tables[i] == table {
			return
		}
	}
	for _, existing := range set.overflow {
		if existing == table {
			return
		}
	}
	// Clone before storing so long-lived cache generation map keys never pin
	// borrowed request frames or durable transaction journal records.
	owned := strings.Clone(table)
	if set.count < len(set.tables) {
		set.tables[set.count] = owned
		set.count++
		return
	}
	set.overflow = append(set.overflow, owned)
}

func (set *ftsInvalidationSet) apply(s *Server) {
	if s == nil {
		return
	}
	if set.invalidateAll {
		s.invalidateFTSCache()
		return
	}
	for i := 0; i < set.count; i++ {
		s.invalidateFTSCacheTable(set.tables[i])
	}
	for _, table := range set.overflow {
		s.invalidateFTSCacheTable(table)
	}
}

// invalidateFTSForSQL invalidates cached FTS indexes after a SQL mutation.
// Single-table DML (INSERT, UPDATE, DELETE, MERGE) invalidates only its target
// table so unrelated tables stay warm; DDL, multi-table operations, and
// unknown targets fall back to full shard-wide invalidation.
func (c *shardConn) invalidateFTSForSQL(kind sqlast.Kind, sqlText string) {
	if table, ok := ftsMutationTargetTable(kind, sqlText); ok {
		c.server.invalidateFTSCacheTable(strings.Clone(table))
		return
	}
	c.server.invalidateFTSCache()
}

// ftsMutationTargetTable extracts the target table name of a single-table
// DML statement (INSERT, UPDATE, DELETE, MERGE) matching VibeDB's SQL lexer.
// Returns ("", false) for DDL, multi-table statements, or unrecognized syntax
// so callers safely fall back to full FTS cache invalidation.
func ftsMutationTargetTable(kind sqlast.Kind, sqlText string) (string, bool) {
	var verb, keyword string
	switch kind {
	case sqlast.KindInsert:
		verb, keyword = "INSERT", "INTO"
	case sqlast.KindUpdate:
		verb = "UPDATE"
	case sqlast.KindDelete:
		verb, keyword = "DELETE", "FROM"
	case sqlast.KindMerge:
		verb, keyword = "MERGE", "INTO"
	default:
		return "", false
	}
	token, pos, quoted, ok := readSQLIdentToken(sqlText, 0)
	if !ok || quoted || !strings.EqualFold(token, verb) {
		return "", false
	}
	if keyword != "" {
		token, pos, quoted, ok = readSQLIdentToken(sqlText, pos)
		if !ok || quoted || !strings.EqualFold(token, keyword) {
			return "", false
		}
	}
	table, next, _, ok := readSQLIdentToken(sqlText, pos)
	if !ok || table == "" {
		return "", false
	}
	// Reject qualified names (schema.table) conservatively so callers fall back
	// to global invalidation.
	if after, ok := skipSQLSpaceAndComments(sqlText, next); !ok || (after < len(sqlText) && sqlText[after] == '.') {
		return "", false
	}
	return table, true
}

func skipSQLSpaceAndComments(src string, pos int) (int, bool) {
	n := len(src)
	for pos < n {
		switch src[pos] {
		case ' ', '\t', '\n', '\r', '\v', '\f':
			pos++
			continue
		case '-', '/':
			end, closed := skipSQLComment(src, pos)
			if !closed || end == pos {
				return end, closed
			}
			pos = end
			continue
		}
		return pos, true
	}
	return pos, true
}

func readSQLIdentToken(src string, pos int) (ident string, next int, quoted bool, ok bool) {
	pos, ok = skipSQLSpaceAndComments(src, pos)
	if !ok || pos >= len(src) {
		return "", pos, false, false
	}
	n := len(src)
	if src[pos] == '"' {
		pos++
		start := pos
		hasEscaped := false
		for pos < n {
			if src[pos] == '"' {
				if pos+1 < n && src[pos+1] == '"' {
					hasEscaped = true
					pos += 2
					continue
				}
				raw := src[start:pos]
				if len(raw) == 0 {
					return "", pos + 1, true, false
				}
				if !hasEscaped {
					return raw, pos + 1, true, true
				}
				return strings.ReplaceAll(raw, `""`, `"`), pos + 1, true, true
			}
			pos++
		}
		return "", n, true, false
	}
	if !sqlIdentStartByte(src[pos]) {
		return "", pos, false, false
	}
	start := pos
	pos++
	for pos < n && sqlIdentPartByte(src[pos]) {
		pos++
	}
	return src[start:pos], pos, false, true
}

func sqlIdentStartByte(b byte) bool {
	return b == '_' || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b >= 0x80
}

func sqlIdentPartByte(b byte) bool {
	return sqlIdentStartByte(b) || (b >= '0' && b <= '9')
}
