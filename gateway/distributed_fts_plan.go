package gateway

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// preparedFTSPlan holds the compile-once metadata for a multi-shard full-text
// search query with exact cluster-wide BM25 SCORE() evaluation.
type preparedFTSPlan struct {
	table            string
	matchPath        string // JSON pointer, e.g. "/body"
	queryOperand     sqlast.Operand
	shardSQL         string
	shardParamCount  int
	outputCols       []shardservice.Column
	scoreCols        []int32
	mergeScoreCol    int32
	textCol          int32
	stripTextCol     bool
	stripScoreCol    bool
	orderByScore     bool
	orderByScoreOnly bool
	scoreAsc         bool
}

// boundFTSPlan holds the per-execution bound TINQL query for a distributed FTS
// plan.
type boundFTSPlan struct {
	table            string
	matchPath        string
	query            string
	shardSQL         string
	shardParamCount  int
	outputCols       []shardservice.Column
	scoreCols        []int32
	mergeScoreCol    int32
	textCol          int32
	stripTextCol     bool
	stripScoreCol    bool
	orderByScore     bool
	orderByScoreOnly bool
	scoreAsc         bool
}

// planDistributedFTS recognizes single-table SELECT statements with a single
// top-level ==> full-text predicate and SCORE() in SELECT and/or ORDER BY that
// can execute via two-phase exact global-BM25 scatter-gather.
func planDistributedFTS(stmt *sqlast.SelectStmt, sqlText string) (*preparedFTSPlan, []OrderKey, bool) {
	if stmt == nil || len(stmt.From) != 1 || stmt.From[0].Kind != sqlast.RelationTable {
		return nil, nil, false
	}
	if stmt.Distinct || len(stmt.DistinctOnExprs()) != 0 ||
		len(stmt.GroupBy) != 0 || len(stmt.GroupByScalarExprs()) != 0 || stmt.Having != nil ||
		len(stmt.Windows) != 0 || stmt.Set != nil || stmt.With != nil ||
		selectHasPhysicalPredicateSubquery(stmt) {
		return nil, nil, false
	}
	if exprHasScore(stmt.Where) || exprHasScore(stmt.Having) {
		return nil, nil, false
	}
	if !selectHasScore(stmt) {
		return nil, nil, false
	}

	match, ok := findSingleTopLevelMatch(stmt.Where)
	if !ok || match.Path == nil || match.Path.Source != 0 || len(match.Path.Segments) == 0 {
		return nil, nil, false
	}
	if match.Value.Kind != sqlast.OperandString && match.Value.Kind != sqlast.OperandParam {
		return nil, nil, false
	}

	var scoreCols []int32
	existingTextCol := -1
	for i := range stmt.Columns {
		col := &stmt.Columns[i]
		if col.Agg != sqlast.AggNone || col.Window != nil || scalarHasAggregate(col.Scalar) {
			return nil, nil, false
		}
		if col.Scalar != nil {
			if col.Scalar.Kind == sqlast.ScalarScore {
				scoreCols = append(scoreCols, int32(i))
				continue
			}
			if scalarHasScore(col.Scalar) {
				// Compound expressions like SCORE()*2+1 stay on the fallback path.
				return nil, nil, false
			}
			continue
		}
		if existingTextCol < 0 && samePlanPath(col.Path, match.Path) {
			existingTextCol = i
		}
	}

	var (
		order              []OrderKey
		orderByScore       bool
		scoreAsc           bool
		needHiddenScoreCol bool
	)
	if len(stmt.OrderBy) > 0 {
		order = make([]OrderKey, len(stmt.OrderBy))
		for i, term := range stmt.OrderBy {
			isScoreTerm := false
			if term.Output == 0 && term.Scalar != nil {
				if term.Scalar.Kind == sqlast.ScalarScore {
					isScoreTerm = true
				} else {
					return nil, nil, false
				}
			} else if term.Output > 0 && slices.Contains(scoreCols, int32(term.Output-1)) {
				isScoreTerm = true
			}

			if isScoreTerm {
				if i == 0 {
					orderByScore = true
					scoreAsc = !term.Desc
				}
				var colIdx int
				if len(scoreCols) > 0 {
					colIdx = int(scoreCols[0])
				} else {
					colIdx = len(stmt.Columns)
					needHiddenScoreCol = true
				}
				order[i] = OrderKey{Column: colIdx, Desc: term.Desc, Nulls: term.Nulls}
				continue
			}

			output := term.Output - 1
			if term.Output == 0 {
				output = projectedPathIndex(stmt.Columns, term.Path)
			}
			if output < 0 || output >= len(stmt.Columns) {
				return nil, nil, false
			}
			order[i] = OrderKey{Column: output, Desc: term.Desc, Nulls: term.Nulls}
		}
	}

	orderByScoreOnly := len(stmt.OrderBy) == 1 && orderByScore

	nextCol := len(stmt.Columns)
	var mergeScoreCol int32
	stripScoreCol := false
	if needHiddenScoreCol {
		mergeScoreCol = int32(nextCol)
		scoreCols = append(scoreCols, mergeScoreCol)
		stripScoreCol = true
		nextCol++
	} else if len(scoreCols) > 0 {
		mergeScoreCol = scoreCols[0]
	}

	var textCol int32
	stripTextCol := false
	if existingTextCol >= 0 {
		textCol = int32(existingTextCol)
	} else {
		textCol = int32(nextCol)
		stripTextCol = true
		nextCol++
	}

	shardSQL, shardParamCount, ok := buildFTSShardSQL(
		stmt, sqlText, needHiddenScoreCol, stripTextCol, match.Path, nextCol,
	)
	if !ok {
		return nil, nil, false
	}

	const oidJSON int32 = 114
	outputCols := make([]shardservice.Column, len(stmt.Columns))
	for i := range stmt.Columns {
		col := &stmt.Columns[i]
		name := col.Alias
		if name == "" {
			if col.Scalar != nil && col.Scalar.Kind == sqlast.ScalarScore {
				name = "score"
			} else {
				name = distributedResultHeader(col)
			}
		}
		outputCols[i] = shardservice.Column{Name: name, TypeOID: oidJSON}
	}

	return &preparedFTSPlan{
		table:            stmt.From[0].Name,
		matchPath:        string(match.Path.AppendPointer(nil)),
		queryOperand:     match.Value,
		shardSQL:         shardSQL,
		shardParamCount:  shardParamCount,
		outputCols:       outputCols,
		scoreCols:        scoreCols,
		mergeScoreCol:    mergeScoreCol,
		textCol:          textCol,
		stripTextCol:     stripTextCol,
		stripScoreCol:    stripScoreCol,
		orderByScore:     orderByScore,
		orderByScoreOnly: orderByScoreOnly,
		scoreAsc:         scoreAsc,
	}, order, true
}

func (p *preparedFTSPlan) bind(args []any) (*boundFTSPlan, error) {
	if p == nil {
		return nil, nil
	}
	var tinql string
	switch p.queryOperand.Kind {
	case sqlast.OperandString:
		tinql = p.queryOperand.Text
	case sqlast.OperandParam:
		idx := p.queryOperand.Ordinal
		if idx < 0 || idx >= len(args) {
			return nil, fmt.Errorf("%w: FTS query parameter $%d out of range", ErrPlanParameters, idx+1)
		}
		switch v := args[idx].(type) {
		case string:
			tinql = v
		case *string:
			if v == nil {
				return nil, fmt.Errorf("%w: FTS ==> query parameter must be a string", ErrPlanParameters)
			}
			tinql = *v
		case []byte:
			tinql = string(v)
		case *[]byte:
			if v == nil {
				return nil, fmt.Errorf("%w: FTS ==> query parameter must be a string", ErrPlanParameters)
			}
			tinql = string(*v)
		default:
			return nil, fmt.Errorf("%w: FTS ==> query parameter must be a string", ErrPlanParameters)
		}
	default:
		return nil, fmt.Errorf("%w: unsupported FTS ==> query operand", ErrPlanParameters)
	}
	return &boundFTSPlan{
		table:            p.table,
		matchPath:        p.matchPath,
		query:            tinql,
		shardSQL:         p.shardSQL,
		shardParamCount:  p.shardParamCount,
		outputCols:       p.outputCols,
		scoreCols:        p.scoreCols,
		mergeScoreCol:    p.mergeScoreCol,
		textCol:          p.textCol,
		stripTextCol:     p.stripTextCol,
		stripScoreCol:    p.stripScoreCol,
		orderByScore:     p.orderByScore,
		orderByScoreOnly: p.orderByScoreOnly,
		scoreAsc:         p.scoreAsc,
	}, nil
}

// findSingleTopLevelMatch returns the unique non-negated ExprMatch in expr, or
// ok=false if there are 0, >1, or any negated ==> predicate.
func findSingleTopLevelMatch(expr *sqlast.Expr) (*sqlast.Expr, bool) {
	var found *sqlast.Expr
	count := 0
	bad := false
	var walk func(e *sqlast.Expr, negated bool)
	walk = func(e *sqlast.Expr, negated bool) {
		if e == nil || bad {
			return
		}
		switch e.Kind {
		case sqlast.ExprMatch:
			if negated || e.Negated {
				bad = true
				return
			}
			count++
			if count == 1 {
				found = e
			}
		case sqlast.ExprNot:
			for _, kid := range e.Kids {
				walk(kid, !negated)
			}
		default:
			for _, kid := range e.Kids {
				walk(kid, negated)
			}
		}
	}
	walk(expr, false)
	if bad || count != 1 || found == nil {
		return nil, false
	}
	return found, true
}

// buildFTSShardSQL rewrites a single-table FTS SELECT into the shard-local SQL:
//   - replaces each direct SCORE() projection with `0 AS "<alias>"` so the shard
//     skips redundant shard-local BM25 work while preserving column names/arity;
//   - appends `0 AS "__fts_score"` if SCORE() is only in ORDER BY;
//   - appends `<matchPath> AS "__fts_text"` if the match path is not projected;
//   - strips ORDER BY, LIMIT, and OFFSET so the shard returns exact globally-
//     scored Top-K runs.
//
// The rewritten SQL is self-verified with sqlast.Parser before admission.
func buildFTSShardSQL(
	stmt *sqlast.SelectStmt,
	sqlText string,
	needHiddenScoreCol bool,
	stripTextCol bool,
	matchPath *sqlast.PathExpr,
	wantCols int,
) (string, int, bool) {
	selectEnd, fromStart, tailStart, ok := findSelectClauseBounds(sqlText)
	if !ok || selectEnd >= fromStart || fromStart >= tailStart {
		return "", 0, false
	}

	colList := sqlText[selectEnd:fromStart]
	parts := splitTopLevelCSV(colList)
	if len(parts) != len(stmt.Columns) {
		return "", 0, false
	}

	var b strings.Builder
	b.Grow(len(sqlText) + 64)
	b.WriteString("SELECT ")
	for i := range stmt.Columns {
		if i > 0 {
			b.WriteString(", ")
		}
		col := &stmt.Columns[i]
		if col.Scalar != nil && col.Scalar.Kind == sqlast.ScalarScore {
			alias := col.Alias
			if alias == "" {
				alias = "score"
			}
			b.WriteString("0 AS ")
			b.WriteString(quoteSQLIdentifier(alias))
		} else {
			b.WriteString(strings.TrimSpace(parts[i]))
		}
	}
	if needHiddenScoreCol {
		b.WriteString(`, 0 AS "__fts_score"`)
	}
	if stripTextCol {
		b.WriteString(", ")
		if stmt.From[0].Alias != "" {
			b.WriteString(quoteSQLIdentifier(stmt.From[0].Alias))
			b.WriteByte('.')
		}
		writeSQLPath(&b, matchPath)
		b.WriteString(` AS "__fts_text"`)
	}
	b.WriteByte(' ')
	b.WriteString(strings.TrimSpace(sqlText[fromStart:tailStart]))

	rewritten := b.String()

	// Self-verify the rewritten SQL parses cleanly with exact expected arity
	// and no leaked ORDER BY / LIMIT / OFFSET clauses.
	var p sqlast.Parser
	var check sqlast.Statement
	if err := p.ParseStatement(&check, rewritten); err != nil {
		return "", 0, false
	}
	if check.Kind != sqlast.KindSelect || check.Select == nil ||
		len(check.Select.Columns) != wantCols ||
		len(check.Select.OrderBy) != 0 ||
		check.Select.Limit != nil || check.Select.Offset != nil {
		return "", 0, false
	}
	shardParams := check.Params()
	if shardParams > stmt.Params {
		return "", 0, false
	}
	return rewritten, shardParams, true
}

func writeSQLPath(b *strings.Builder, p *sqlast.PathExpr) {
	if p == nil {
		return
	}
	var numBuf [20]byte
	for i, seg := range p.Segments {
		if seg.IsIndex {
			b.WriteByte('[')
			b.Write(strconv.AppendInt(numBuf[:0], int64(seg.Index), 10))
			b.WriteByte(']')
			continue
		}
		if i > 0 {
			b.WriteByte('.')
		}
		b.WriteString(quoteSQLIdentifier(seg.Key))
	}
}

// findSelectClauseBounds locates the byte offsets of:
//   - selectEnd: immediately after the leading SELECT keyword
//   - fromStart: start of top-level FROM keyword
//   - tailStart: start of the first top-level ORDER, LIMIT, OFFSET, or FETCH
//     keyword (or end of statement / semicolon)
//
// It skips single-quoted strings, double-quoted identifiers, line/block
// comments, parenthesized sub-expressions, and dot-prefixed path segments.
func findSelectClauseBounds(s string) (selectEnd, fromStart, tailStart int, ok bool) {
	n := len(s)
	depth := 0
	selectEnd = -1
	fromStart = -1
	tailStart = n
	var prevNonSpace byte
	for i := 0; i < n; {
		c := s[i]
		if c == '\'' {
			i++
			for i < n {
				if s[i] == '\'' {
					i++
					if i < n && s[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			prevNonSpace = '\''
			continue
		}
		if c == '"' {
			i++
			for i < n {
				if s[i] == '"' {
					i++
					if i < n && s[i] == '"' {
						i++
						continue
					}
					break
				}
				i++
			}
			prevNonSpace = '"'
			continue
		}
		if c == '-' && i+1 < n && s[i+1] == '-' {
			i += 2
			for i < n && s[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && s[i+1] == '*' {
			i += 2
			for i+1 < n && !(s[i] == '*' && s[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			}
			continue
		}
		if c == '(' {
			depth++
			prevNonSpace = c
			i++
			continue
		}
		if c == ')' {
			if depth > 0 {
				depth--
			}
			prevNonSpace = c
			i++
			continue
		}
		if depth == 0 && c == ';' {
			if tailStart == n {
				tailStart = i
			}
			break
		}
		if depth == 0 && isSQLIdentStart(c) {
			start := i
			i++
			for i < n && isSQLIdentPart(s[i]) {
				i++
			}
			afterDot := prevNonSpace == '.'
			prevNonSpace = s[i-1]
			if afterDot {
				continue
			}
			word := s[start:i]
			if selectEnd < 0 {
				if strings.EqualFold(word, "SELECT") {
					selectEnd = i
				}
				continue
			}
			if fromStart < 0 {
				if strings.EqualFold(word, "FROM") {
					fromStart = start
				}
				continue
			}
			if strings.EqualFold(word, "ORDER") || strings.EqualFold(word, "LIMIT") ||
				strings.EqualFold(word, "OFFSET") || strings.EqualFold(word, "FETCH") {
				tailStart = start
				break
			}
			continue
		}
		if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
			prevNonSpace = c
		}
		i++
	}
	return selectEnd, fromStart, tailStart, selectEnd >= 0 && fromStart > selectEnd
}

func splitTopLevelCSV(s string) []string {
	var parts []string
	n := len(s)
	depth := 0
	start := 0
	for i := 0; i < n; {
		c := s[i]
		if c == '\'' {
			i++
			for i < n {
				if s[i] == '\'' {
					i++
					if i < n && s[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			continue
		}
		if c == '"' {
			i++
			for i < n {
				if s[i] == '"' {
					i++
					if i < n && s[i] == '"' {
						i++
						continue
					}
					break
				}
				i++
			}
			continue
		}
		if c == '(' {
			depth++
			i++
			continue
		}
		if c == ')' {
			if depth > 0 {
				depth--
			}
			i++
			continue
		}
		if depth == 0 && c == ',' {
			parts = append(parts, s[start:i])
			start = i + 1
		}
		i++
	}
	if start <= n {
		parts = append(parts, s[start:])
	}
	return parts
}

func isSQLIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isSQLIdentPart(c byte) bool {
	return isSQLIdentStart(c) || (c >= '0' && c <= '9')
}
