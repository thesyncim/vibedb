package gateway

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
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

type ftsMergeScratch struct {
	shardStats   []tin.ShardStats
	gs           tin.GlobalStats
	gsBuf        []byte
	merger       tin.DistributedTopKMerger
	shardResults []tin.ShardResult
	scoredBuf    []tin.Scored
	hits         []tin.ShardHit
}

var ftsMergeScratchPool = sync.Pool{
	New: func() any {
		return &ftsMergeScratch{
			gsBuf: make([]byte, 0, 256),
		}
	},
}

func getFTSMergeScratch(shards int) *ftsMergeScratch {
	sc := ftsMergeScratchPool.Get().(*ftsMergeScratch)
	if cap(sc.shardStats) < shards {
		sc.shardStats = make([]tin.ShardStats, shards)
	} else {
		sc.shardStats = sc.shardStats[:shards]
	}
	for i := range sc.shardStats {
		sc.shardStats[i].Reset(uint32(i))
	}
	sc.gs.Reset()
	sc.gsBuf = sc.gsBuf[:0]
	sc.shardResults = sc.shardResults[:0]
	sc.scoredBuf = sc.scoredBuf[:0]
	sc.hits = sc.hits[:0]
	return sc
}

func putFTSMergeScratch(sc *ftsMergeScratch) {
	for i := range sc.shardResults {
		sc.shardResults[i].Hits = nil
	}
	sc.shardResults = sc.shardResults[:0]
	sc.scoredBuf = sc.scoredBuf[:0]
	sc.hits = sc.hits[:0]
	sc.gsBuf = sc.gsBuf[:0]
	ftsMergeScratchPool.Put(sc)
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

// fanoutFTS executes a two-phase exact global-BM25 distributed full-text query
// across all target shards:
//
//  1. Phase 1 (Stats Gather): scatter FTSStatsRequest in parallel across all
//     target shards, decode each shard's tin.ShardStats, and merge them into
//     exact cluster-wide tin.GlobalStats via tin.MergeGlobalStats.
//  2. Phase 2 (Global-BM25 Scored Search): scatter the rewritten shard SQL plus
//     encoded tin.GlobalStats in parallel across all target shards. Each shard
//     evaluates the WHERE ==> predicate via its tin index, scores matching rows
//     with exact global BM25 IDF & AvgDocLen, and prunes to Top-(Limit+Offset)
//     when ordered by SCORE() DESC.
//  3. Phase 3 (Deterministic Top-K Merge): k-way merge the N shard runs via
//     tin.DistributedTopKMerger (zero alloc when warm) or multi-key sort when
//     secondary ORDER BY keys are present.
//
// Partial-result policy is strictly fail-closed: any shard error cancels all
// sibling shards immediately and fails the whole operation.
func (e *Executor) fanoutFTS(ctx context.Context, pl *plan, p Profile) (*Result, error) {
	opctx, cancel := tightenTimeoutSignal(ctx, p.GlobalDeadline)
	defer cancel()

	nShards := len(pl.calls)
	workers := min(max(1, p.MaxConcurrency), nShards)

	scratch := getFTSMergeScratch(nShards)
	defer putFTSMergeScratch(scratch)

	// --- Phase 1: Parallel ShardStats gather ---
	if err := e.fanoutFTSStats(opctx, cancel, pl, p, workers, scratch); err != nil {
		return nil, err
	}
	tin.MergeGlobalStats(scratch.shardStats[:nShards], &scratch.gs)
	if scratch.gs.DocCount == 0 {
		// All target shards have zero indexed documents for the match path.
		e.metrics.observeResult(0, 0)
		return &Result{Kind: shardservice.ResponseRows, Columns: pl.fts.outputCols}, nil
	}
	globalStatsBytes := scratch.gs.AppendEncode(scratch.gsBuf[:0])
	scratch.gsBuf = globalStatsBytes

	// --- Phase 2: Parallel Global-BM25 scored search (non-empty shards only) ---
	var shardTopK uint32
	if pl.fts.orderByScoreOnly && pl.hasLimit && pl.limit > 0 {
		need64 := uint64(pl.offset) + uint64(pl.limit)
		if need64 > uint64(math.MaxUint32) {
			need64 = uint64(math.MaxUint32)
		}
		shardTopK = uint32(need64)
	}

	results := make([]*shardservice.ShardResponse, nShards)
	var (
		mu         sync.Mutex
		firstErr   error
		totalRows  uint64
		totalBytes uint64
	)
	fail := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		mu.Unlock()
		cancel()
	}

	jobs := make(chan int)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range jobs {
				select {
				case <-opctx.Done():
					return
				default:
				}

				base := pl.calls[i].req
				var params []shardservice.Param
				if pl.fts.shardParamCount > 0 && pl.fts.shardParamCount <= len(base.Params) {
					params = base.Params[:pl.fts.shardParamCount]
				}
				var paramTypes []sqldriver.ParamType
				if len(base.ParamTypes) > 0 && pl.fts.shardParamCount <= len(base.ParamTypes) {
					paramTypes = base.ParamTypes[:pl.fts.shardParamCount]
				}

				req := shardRequestPool.Get().(*shardservice.ShardRequest)
				*req = shardservice.ShardRequest{
					Authority:            base.Authority,
					SQL:                  pl.fts.shardSQL,
					Params:               params,
					ParamTypes:           paramTypes,
					Distribution:         base.Distribution,
					Shard:                base.Shard,
					AllocationGeneration: base.AllocationGeneration,
					RoutingVersion:       base.RoutingVersion,
					OwnershipEpoch:       base.OwnershipEpoch,
					ReadPolicy:           base.ReadPolicy,
					ReadCut:              base.ReadCut,
					ExecutionMode:        shardservice.ExecutionReadOnly,
					Deadline:             p.PerShardDeadline,
					MaxRows:              p.PerShardRows,
					MaxResultBytes:       p.PerShardBytes,
					BucketBits:           base.BucketBits,
					AccessScopes:         base.AccessScopes,
					ReadFenceID:          base.ReadFenceID,
					FTSGlobalScore: shardservice.FTSGlobalScoreRequest{
						Query:        pl.fts.query,
						GlobalStats:  globalStatsBytes,
						ScoreCols:    pl.fts.scoreCols,
						TextCol:      pl.fts.textCol,
						StripTextCol: pl.fts.stripTextCol,
						OrderByScore: pl.fts.orderByScore,
						ScoreAsc:     pl.fts.scoreAsc,
						TopK:         shardTopK,
					},
				}

				sctx, sc := tightenTimeout(opctx, p.PerShardDeadline)
				resp, err := e.client.Do(sctx, pl.calls[i].address, req)
				sc()
				*req = shardservice.ShardRequest{}
				shardRequestPool.Put(req)

				if err != nil {
					fail(err)
					return
				}
				results[i] = resp

				rows := uint64(resp.Rows.Len())
				b := responseBytes(resp)
				mu.Lock()
				totalRows += rows
				totalBytes += b
				over := checkAggregate(p, totalRows, totalBytes)
				mu.Unlock()
				if over != nil {
					fail(over)
					return
				}
			}
		})
	}
	go func() {
		defer close(jobs)
		for i := range pl.calls {
			if scratch.shardStats[i].DocCount == 0 {
				continue
			}
			select {
			case jobs <- i:
			case <-opctx.Done():
				return
			}
		}
	}()
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	if err := opctx.Err(); err != nil {
		return nil, err
	}

	// Compact non-nil responses (empty shards were skipped in Phase 2).
	active := results[:0]
	for _, r := range results {
		if r != nil {
			active = append(active, r)
		}
	}
	results = active

	// --- Phase 3: Deterministic Coordinator Merge ---
	columns, err := validateRowResults(results)
	if err != nil {
		return nil, err
	}

	if pl.hasLimit && pl.limit == 0 {
		if pl.fts.stripScoreCol {
			columns = stripGatewayColumnAt(columns, int(pl.fts.mergeScoreCol))
		}
		e.metrics.observeResult(totalRows, totalBytes)
		return &Result{Kind: shardservice.ResponseRows, Columns: columns}, nil
	}

	var rows colwire.Rows
	if pl.fts.orderByScoreOnly && !pl.fts.scoreAsc {
		rows, err = mergeFTSTopK(
			scratch, results, int(pl.fts.mergeScoreCol), pl.offset, pl.limit, pl.hasLimit,
		)
	} else {
		total := 0
		for _, resp := range results {
			total += resp.Rows.Len()
		}
		rows, err = finalizeGroupedRowsWindow(
			concatRows(results, 0, total), pl.order, pl.offset, pl.limit, pl.hasLimit, p.MaxAggregateBytes,
		)
	}
	if err != nil {
		return nil, err
	}
	if pl.fts.stripScoreCol {
		columns = stripGatewayColumnAt(columns, int(pl.fts.mergeScoreCol))
		if score := int(pl.fts.mergeScoreCol); score >= 0 && score < rows.Columns() {
			rows = rows.DropColumn(score)
		}
	}
	e.metrics.observeResult(totalRows, totalBytes)
	return &Result{Kind: shardservice.ResponseRows, Columns: columns, Rows: rows}, nil
}

func (e *Executor) fanoutFTSStats(
	opctx context.Context,
	cancel context.CancelFunc,
	pl *plan,
	p Profile,
	workers int,
	scratch *ftsMergeScratch,
) error {
	var (
		mu       sync.Mutex
		firstErr error
	)
	fail := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		mu.Unlock()
		cancel()
	}

	jobs := make(chan int)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range jobs {
				select {
				case <-opctx.Done():
					return
				default:
				}

				base := pl.calls[i].req
				req := shardRequestPool.Get().(*shardservice.ShardRequest)
				*req = shardservice.ShardRequest{
					Authority:            base.Authority,
					Distribution:         base.Distribution,
					Shard:                base.Shard,
					AllocationGeneration: base.AllocationGeneration,
					RoutingVersion:       base.RoutingVersion,
					OwnershipEpoch:       base.OwnershipEpoch,
					ReadPolicy:           base.ReadPolicy,
					ReadCut:              base.ReadCut,
					ExecutionMode:        shardservice.ExecutionReadOnly,
					Deadline:             p.PerShardDeadline,
					MaxRows:              p.PerShardRows,
					MaxResultBytes:       p.PerShardBytes,
					BucketBits:           base.BucketBits,
					AccessScopes:         base.AccessScopes,
					ReadFenceID:          base.ReadFenceID,
					FTSStats: shardservice.FTSStatsRequest{
						Table:   pl.fts.table,
						Path:    pl.fts.matchPath,
						Query:   pl.fts.query,
						ShardID: uint32(i),
					},
				}

				sctx, sc := tightenTimeout(opctx, p.PerShardDeadline)
				resp, err := e.client.Do(sctx, pl.calls[i].address, req)
				sc()
				*req = shardservice.ShardRequest{}
				shardRequestPool.Put(req)

				if err != nil {
					fail(err)
					return
				}
				if resp == nil || resp.Kind != shardservice.ResponseRecords ||
					len(resp.Records) != 1 || len(resp.Records[0]) != 1 || resp.Records[0][0].Null {
					fail(ErrUnmergeableResult)
					return
				}
				if decErr := scratch.shardStats[i].Decode(resp.Records[0][0].Bytes); decErr != nil {
					fail(decErr)
					return
				}
			}
		})
	}
	go func() {
		defer close(jobs)
		for i := range pl.calls {
			select {
			case jobs <- i:
			case <-opctx.Done():
				return
			}
		}
	}()
	wg.Wait()

	if firstErr != nil {
		return firstErr
	}
	return opctx.Err()
}

// mergeFTSTopK k-way merges already-sorted per-shard global-BM25 runs using
// tin.DistributedTopKMerger with deterministic tie-breaking
// (Score DESC, ShardID ASC, RowIndex ASC) and zero heap allocations in the
// merger hot path when scratch is warm.
func mergeFTSTopK(
	scratch *ftsMergeScratch,
	results []*shardservice.ShardResponse,
	scoreCol int,
	offset int,
	limit int,
	hasLimit bool,
) (colwire.Rows, error) {
	total := 0
	for _, resp := range results {
		total += resp.Rows.Len()
	}
	if total == 0 {
		return colwire.Rows{}, nil
	}

	if cap(scratch.scoredBuf) < total {
		scratch.scoredBuf = make([]tin.Scored, 0, total)
	} else {
		scratch.scoredBuf = scratch.scoredBuf[:0]
	}
	if cap(scratch.shardResults) < len(results) {
		scratch.shardResults = make([]tin.ShardResult, len(results))
	} else {
		scratch.shardResults = scratch.shardResults[:len(results)]
	}

	for s, resp := range results {
		start := len(scratch.scoredBuf)
		var scores []query.Cell
		if scoreCol >= 0 && scoreCol < resp.Rows.Columns() {
			scores = resp.Rows.Column(scoreCol)
		}
		for r := range resp.Rows.Len() {
			var sc float64
			if scores != nil && !scores[r].IsNull() {
				v, ok := scores[r].Float64()
				if !ok {
					return colwire.Rows{}, fmt.Errorf("%w: invalid FTS score cell", ErrUnmergeableResult)
				}
				sc = v
			}
			scratch.scoredBuf = append(scratch.scoredBuf, tin.Scored{
				Doc:   tin.DocID(r),
				Score: sc,
			})
		}
		scratch.shardResults[s] = tin.ShardResult{
			ShardID: uint32(s),
			Hits:    scratch.scoredBuf[start:len(scratch.scoredBuf)],
		}
	}

	need := total
	if hasLimit {
		if offset >= total {
			return colwire.Rows{}, nil
		}
		if limit < total-offset {
			need = offset + limit
		}
	}

	hits := scratch.merger.Merge(scratch.shardResults, need, scratch.hits[:0])
	scratch.hits = hits
	if offset >= len(hits) {
		return colwire.Rows{}, nil
	}
	hits = hits[offset:]
	if hasLimit && len(hits) > limit {
		hits = hits[:limit]
	}

	out := colwire.NewRows(results[0].Rows.Columns(), len(hits))
	for _, h := range hits {
		out.AppendRange(&results[h.ShardID].Rows, int(h.Doc), int(h.Doc)+1)
	}
	return out, nil
}

func stripGatewayColumnAt(cols []shardservice.Column, idx int) []shardservice.Column {
	if idx < 0 || idx >= len(cols) {
		return cols
	}
	out := make([]shardservice.Column, 0, len(cols)-1)
	out = append(out, cols[:idx]...)
	out = append(out, cols[idx+1:]...)
	return out
}

// bp128MergeScratch pools all per-query coordinator buffers for exact
// two-phase global-BM25 top-K search over per-shard pgfts.BP128Index instances.
type bp128MergeScratch struct {
	shardStats   []pgfts.BP128ShardStats
	pgftsScratch pgfts.BP128Scratch
	bmwScratch   pgfts.BP128BMWScratch
	terms        [][]byte
	termDFs      []uint64
	shardHits    []pgfts.BM25Hit
	scoredBuf    []tin.Scored
	shardResults []tin.ShardResult
	merger       tin.DistributedTopKMerger
	mergedHits   []tin.ShardHit
}

var bp128MergeScratchPool = sync.Pool{
	New: func() any { return new(bp128MergeScratch) },
}

func acquireBP128MergeScratch(shards int) *bp128MergeScratch {
	sc := bp128MergeScratchPool.Get().(*bp128MergeScratch)
	if cap(sc.shardStats) < shards {
		sc.shardStats = make([]pgfts.BP128ShardStats, shards)
	} else {
		sc.shardStats = sc.shardStats[:shards]
	}
	sc.terms = sc.terms[:0]
	sc.termDFs = sc.termDFs[:0]
	sc.shardHits = sc.shardHits[:0]
	sc.scoredBuf = sc.scoredBuf[:0]
	sc.shardResults = sc.shardResults[:0]
	sc.mergedHits = sc.mergedHits[:0]
	return sc
}

func releaseBP128MergeScratch(sc *bp128MergeScratch) {
	for i := range sc.shardResults {
		sc.shardResults[i].Hits = nil
	}
	sc.shardResults = sc.shardResults[:0]
	sc.scoredBuf = sc.scoredBuf[:0]
	sc.shardHits = sc.shardHits[:0]
	sc.mergedHits = sc.mergedHits[:0]
	bp128MergeScratchPool.Put(sc)
}

// SearchDistributedBP128TopKInto executes exact two-phase cluster-wide Okapi
// BM25 top-K search across per-shard pgfts.BP128Index instances:
//  1. Phase 1 gathers each shard's DocCount, TotalDocLen, and per-term DFs and
//     merges exact cluster-wide TotalDocs, AvgDocLen, and sorted global TermDFs.
//  2. Phase 2 executes SearchBM25GlobalInto against every non-empty shard using
//     the exact global IDF & AvgDocLen with Block-Max WAND pruning.
//  3. Phase 3 k-way merges shard runs via tin.DistributedTopKMerger with
//     deterministic tie-breaking (Score DESC, ShardID ASC, DocID ASC).
//
// Returns handled=false (fail-closed) when any shard index is nil or q is not
// eligible for exact BP128 evaluation (phrases, prefixes, or weights), letting
// the caller fall back to fanoutFTS / tin cleanly. Warm calls reusing dst and
// scratch execute with 0 B/op, 0 allocs/op.
func SearchDistributedBP128TopKInto(
	shards []*pgfts.BP128Index,
	q *pgfts.TSQuery,
	offset, limit int,
	dst []tin.ShardHit,
	sc *bp128MergeScratch,
) ([]tin.ShardHit, bool, error) {
	if len(shards) == 0 || !pgfts.SupportsExactBP128Query(q) {
		return dst[:0], false, nil
	}
	for _, ix := range shards {
		if ix == nil {
			return dst[:0], false, nil
		}
	}
	if limit <= 0 || offset < 0 {
		return dst[:0], true, nil
	}
	ownScratch := false
	if sc == nil {
		sc = acquireBP128MergeScratch(len(shards))
		ownScratch = true
		defer func() {
			if ownScratch {
				releaseBP128MergeScratch(sc)
			}
		}()
	}
	if cap(sc.shardStats) < len(shards) {
		sc.shardStats = make([]pgfts.BP128ShardStats, len(shards))
	} else {
		sc.shardStats = sc.shardStats[:len(shards)]
	}

	// Phase 1: gather and merge exact cluster-wide document count, length, and DFs.
	var totalDocs, totalDocLen uint64
	for i, ix := range shards {
		if !ix.ShardStatsInto(q, &sc.shardStats[i]) {
			return dst[:0], false, nil
		}
		totalDocs += sc.shardStats[i].DocCount
		totalDocLen += sc.shardStats[i].TotalDocLen
	}
	if totalDocs == 0 {
		return dst[:0], true, nil
	}
	sc.terms = append(sc.terms[:0], sc.shardStats[0].Terms...)
	nTerms := len(sc.terms)
	if cap(sc.termDFs) < nTerms {
		sc.termDFs = make([]uint64, nTerms)
	} else {
		sc.termDFs = sc.termDFs[:nTerms]
	}
	clear(sc.termDFs)
	for i := range shards {
		dfs := sc.shardStats[i].TermDFs
		for t := range nTerms {
			sc.termDFs[t] += dfs[t]
		}
	}
	global := pgfts.BP128GlobalParams{
		TotalDocs: totalDocs,
		AvgDocLen: float64(totalDocLen) / float64(totalDocs),
		Terms:     sc.terms,
		TermDFs:   sc.termDFs,
	}

	// Phase 2: per-shard exact global-BM25 top-(offset+limit) scoring.
	need := offset + limit
	if cap(sc.scoredBuf) < len(shards)*need {
		sc.scoredBuf = make([]tin.Scored, 0, len(shards)*need)
	} else {
		sc.scoredBuf = sc.scoredBuf[:0]
	}
	if cap(sc.shardResults) < len(shards) {
		sc.shardResults = make([]tin.ShardResult, 0, len(shards))
	} else {
		sc.shardResults = sc.shardResults[:0]
	}
	for s, ix := range shards {
		if sc.shardStats[s].DocCount == 0 {
			continue
		}
		hits, handled, err := ix.SearchBM25GlobalInto(q, need, &global, sc.shardHits[:0], &sc.pgftsScratch)
		sc.shardHits = hits
		if err != nil {
			return dst[:0], false, err
		}
		if !handled {
			return dst[:0], false, nil
		}
		if len(hits) == 0 {
			continue
		}
		start := len(sc.scoredBuf)
		for _, h := range hits {
			sc.scoredBuf = append(sc.scoredBuf, tin.Scored{
				Doc:   tin.DocID(h.DocID),
				Score: float64(h.Score),
			})
		}
		sc.shardResults = append(sc.shardResults, tin.ShardResult{
			ShardID: uint32(s),
			Hits:    sc.scoredBuf[start:len(sc.scoredBuf)],
		})
	}
	if len(sc.shardResults) == 0 {
		return dst[:0], true, nil
	}

	// Phase 3: deterministic k-way top-K merge via tin.DistributedTopKMerger.
	sc.mergedHits = sc.merger.Merge(sc.shardResults, need, sc.mergedHits[:0])
	if offset >= len(sc.mergedHits) {
		return dst[:0], true, nil
	}
	win := sc.mergedHits[offset:]
	if len(win) > limit {
		win = win[:limit]
	}
	if cap(dst) < len(win) {
		dst = make([]tin.ShardHit, len(win))
	} else {
		dst = dst[:len(win)]
	}
	copy(dst, win)
	return dst, true, nil
}

// SearchDistributedBP128BMWTopKInto executes exact two-phase top-K BM25 search
// over per-shard pgfts.BP128BMWIndex instances:
//   - When exactly one shard is non-empty, local and global BM25 statistics are
//     identical, so it executes SearchTSQueryBMWInto directly with Block-Max
//     WAND block skipping and skips the k-way merger.
//   - When multiple shards are non-empty, it computes exact cluster-wide IDF
//     and AvgDocLen and delegates to SearchBM25GlobalInto so scores and DocID
//     tie-breaks match exhaustive BP128 bit-for-bit.
//   - Any nil shard/index or ineligible query (phrase, prefix, weight) returns
//     handled=false so callers fall back cleanly.
//
// Warm calls reusing dst and scratch execute with 0 B/op, 0 allocs/op.
func SearchDistributedBP128BMWTopKInto(
	shards []*pgfts.BP128BMWIndex,
	q *pgfts.TSQuery,
	offset, limit int,
	dst []tin.ShardHit,
	sc *bp128MergeScratch,
) ([]tin.ShardHit, bool, error) {
	if len(shards) == 0 || !pgfts.SupportsExactBP128Query(q) {
		return dst[:0], false, nil
	}
	for _, m := range shards {
		if m == nil || m.Index() == nil {
			return dst[:0], false, nil
		}
	}
	if limit <= 0 || offset < 0 {
		return dst[:0], true, nil
	}
	ownScratch := false
	if sc == nil {
		sc = acquireBP128MergeScratch(len(shards))
		ownScratch = true
		defer func() {
			if ownScratch {
				releaseBP128MergeScratch(sc)
			}
		}()
	}
	if cap(sc.shardStats) < len(shards) {
		sc.shardStats = make([]pgfts.BP128ShardStats, len(shards))
	} else {
		sc.shardStats = sc.shardStats[:len(shards)]
	}

	var totalDocs, totalDocLen uint64
	nonEmpty := 0
	lastNonEmpty := -1
	for i, m := range shards {
		if !m.Index().ShardStatsInto(q, &sc.shardStats[i]) {
			return dst[:0], false, nil
		}
		if sc.shardStats[i].DocCount > 0 {
			totalDocs += sc.shardStats[i].DocCount
			totalDocLen += sc.shardStats[i].TotalDocLen
			nonEmpty++
			lastNonEmpty = i
		}
	}
	if totalDocs == 0 {
		return dst[:0], true, nil
	}
	need := offset + limit

	// Single non-empty shard: local == global exactly; run Block-Max WAND directly.
	if nonEmpty == 1 {
		m := shards[lastNonEmpty]
		hits, bmwOK, err := m.SearchTSQueryBMWInto(q, need, sc.shardHits[:0], &sc.bmwScratch)
		sc.shardHits = hits
		if err != nil {
			return dst[:0], false, err
		}
		if bmwOK {
			if offset >= len(hits) {
				return dst[:0], true, nil
			}
			win := hits[offset:]
			if len(win) > limit {
				win = win[:limit]
			}
			if cap(dst) < len(win) {
				dst = make([]tin.ShardHit, len(win))
			} else {
				dst = dst[:len(win)]
			}
			sid := uint32(lastNonEmpty)
			for i, h := range win {
				dst[i] = tin.ShardHit{
					ShardID: sid,
					Doc:     tin.DocID(h.DocID),
					Score:   float64(h.Score),
				}
			}
			return dst, true, nil
		}
	}

	// Multi-shard (or complex boolean shape): exact global-BM25 scoring + k-way merge.
	sc.terms = append(sc.terms[:0], sc.shardStats[0].Terms...)
	nTerms := len(sc.terms)
	if cap(sc.termDFs) < nTerms {
		sc.termDFs = make([]uint64, nTerms)
	} else {
		sc.termDFs = sc.termDFs[:nTerms]
	}
	clear(sc.termDFs)
	for i := range shards {
		dfs := sc.shardStats[i].TermDFs
		for t := range nTerms {
			sc.termDFs[t] += dfs[t]
		}
	}
	global := pgfts.BP128GlobalParams{
		TotalDocs: totalDocs,
		AvgDocLen: float64(totalDocLen) / float64(totalDocs),
		Terms:     sc.terms,
		TermDFs:   sc.termDFs,
	}
	if cap(sc.scoredBuf) < len(shards)*need {
		sc.scoredBuf = make([]tin.Scored, 0, len(shards)*need)
	} else {
		sc.scoredBuf = sc.scoredBuf[:0]
	}
	if cap(sc.shardResults) < len(shards) {
		sc.shardResults = make([]tin.ShardResult, 0, len(shards))
	} else {
		sc.shardResults = sc.shardResults[:0]
	}
	for s, m := range shards {
		if sc.shardStats[s].DocCount == 0 {
			continue
		}
		hits, handled, err := m.Index().SearchBM25GlobalInto(q, need, &global, sc.shardHits[:0], &sc.pgftsScratch)
		sc.shardHits = hits
		if err != nil {
			return dst[:0], false, err
		}
		if !handled {
			return dst[:0], false, nil
		}
		if len(hits) == 0 {
			continue
		}
		start := len(sc.scoredBuf)
		for _, h := range hits {
			sc.scoredBuf = append(sc.scoredBuf, tin.Scored{
				Doc:   tin.DocID(h.DocID),
				Score: float64(h.Score),
			})
		}
		sc.shardResults = append(sc.shardResults, tin.ShardResult{
			ShardID: uint32(s),
			Hits:    sc.scoredBuf[start:len(sc.scoredBuf)],
		})
	}
	if len(sc.shardResults) == 0 {
		return dst[:0], true, nil
	}
	sc.mergedHits = sc.merger.Merge(sc.shardResults, need, sc.mergedHits[:0])
	if offset >= len(sc.mergedHits) {
		return dst[:0], true, nil
	}
	win := sc.mergedHits[offset:]
	if len(win) > limit {
		win = win[:limit]
	}
	if cap(dst) < len(win) {
		dst = make([]tin.ShardHit, len(win))
	} else {
		dst = dst[:len(win)]
	}
	copy(dst, win)
	return dst, true, nil
}
