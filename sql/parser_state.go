package sql

type parserContext struct {
	funcResolver        func(name string) bool
	binding             columnBinding
	trailingWithDataPos int
	lockPos             int
	nesting             int
	outerCTEs           *cteScope
	activeCTEs          cteScope
	// hiddenMutationTable and hiddenMutationAlias are lexical name-resolution
	// context inherited only by predicate subqueries of an aliased mutation.
	// They keep the physical target name hidden even when a child has zero or
	// several local sources; a real child relation of that name still shadows
	// the hidden outer name through ordinary local range resolution.
	hiddenMutationTable   string
	hiddenMutationAlias   string
	allowTrailingWithData bool
	// inSelectList is set while the SELECT list is parsed, before FROM is
	// known: a subquery there must defer its path resolution.
	inSelectList     bool
	distinctOnActive bool
	// existsProjection allows SELECT 1 (and equivalent literals) only while
	// parsing an EXISTS body. EXISTS never observes its output value, so
	// lowering the literal to a whole-document projection avoids inventing a
	// constant-expression executor for a value that is discarded.
	existsProjection bool
	deferResolve     bool
}

type parserScratch struct {
	// Parse-time scratch that no parsed statement retains.
	//
	// parseOr and parseAnd recurse through each other,
	// so an inner conjunction would overwrite the outer disjunction's operands
	// if they shared one flat buffer. Operands are pushed above a base marker
	// and cut back to it once the node is built.
	kidStack  []*Expr
	opScratch []Operand
	pending   []pendingPath
	tmp       []byte
	// funcArgScopes marks the pending paths read inside a FROM table
	// function's arguments; they may see only the FROM items before it.
	funcArgScopes      []funcArgScope
	cteScratch         []CommonTableExpr
	cteNameScratch     []string
	cteAliasPosScratch []int
	joinKeyScratch     []JoinKeyCond
	joinNameScratch    []string
}

type parserArenas struct {
	start *parseStorage
	// Arenas whose storage a parsed statement retains.
	text  chunkArena[byte]     // interned identifiers, keys, and literals
	exprs chunkArena[Expr]     // predicate nodes
	kids  chunkArena[*Expr]    // predicate child lists
	ops   chunkArena[Operand]  // IN alternatives and BETWEEN bounds
	paths chunkArena[PathExpr] // path nodes
	segs  chunkArena[Segment]  // path segment runs
	conds chunkArena[JoinCond] // join conditions
	keys  chunkArena[JoinKeyCond]
	ctes  chunkArena[CommonTableExpr]
	names chunkArena[string] // CTE output-name runs
	ints  chunkArena[int]    // CTE output-name position runs
}

type parserClauses struct {
	// Reused whole-clause slices. Unlike the arenas these hold no interior
	// pointers into themselves, so a plain reslice-to-zero is enough.
	columns             []ResultColumn
	from                []TableRef
	groupBy             []*PathExpr
	orderBy             []OrderTerm
	rows                []InsertRow
	updateAssignments   []UpdateAssignment
	conflictAssignments []UpdateAssignment
	idxPaths            []*PathExpr

	// DML filters and RETURNING projections reuse the clause buffers below.
	// These retained copies keep a filter's slice headers valid while a
	// mutation's RETURNING projection is parsed.
	filterColumns   []ResultColumn
	filterFrom      []TableRef
	filterGroupBy   []*PathExpr
	filterOrderBy   []OrderTerm
	mutationOrderBy []OrderTerm
	mutationLimit   *Operand
}

type parserBodies struct {
	// The statement bodies [Parser.ParseStatement] hands back by pointer. They
	// are fields rather than arena allocations because there is exactly one of
	// each per parse, so an arena would buy nothing and would make the lifetime
	// rule harder to state than "valid until the next parse" — which is the
	// rule every other thing a Parser returns already carries. sel doubles as
	// the synthetic SELECT an UPDATE or a DELETE selects its rows with; see
	// parse_dml.go.
	sel       SelectStmt
	selectExt SelectExtensions
	with      WithClause
	returning SelectStmt
	ins       InsertStmt
	conflict  InsertConflictUpdate
	upd       UpdateStmt
	del       DeleteStmt
}

type parserOptional struct {
	*commandParserState
	merge *MergeStmt
	// distinctOnAt caches the resume cursor for DISTINCT ON keys so warm parses
	// allocate nothing; zeroed and deactivated after each parse so no source
	// string is pinned.
	distinctOnAt *distinctOnResume
	// selectSRF is the set-returning unnest(...) SELECT item awaiting its
	// FROM item, or nil. It is cold: only such a statement allocates it.
	selectSRF *selectSRF
	// groupingSets is non-nil only for GROUPING SETS / ROLLUP / CUBE / () or
	// queries calling GROUPING(...).
	groupingSets *groupingSetsState
	// nested is allocated only when the statement contains a subquery, keeping
	// ordinary Parser values at one pointer of added state rather than a slice.
	nested *nestedParsers
	// window is allocated only after OVER is encountered. Keeping every window
	// arena and scratch slice behind one pointer preserves the ordinary parser's
	// state size and allocation profile.
	window *windowParserState
	// correlation is allocated only after an accepted LATERAL token or while a
	// predicate subquery is being parsed. It owns both cold arenas and the
	// transient lexical links installed on a child parser. An ordinary query and
	// an uncorrelated predicate AST retain no metadata from this state.
	correlation *correlationParserState
	// set is allocated only after a top-level set operator or parenthesized
	// query expression is encountered. Ordinary SELECT parsing therefore keeps
	// no set-node arenas or scratch slices alive.
	set *setParserState
	// scalar is allocated only when arithmetic, concatenation, CASE, or CAST is
	// encountered. Ordinary path-only statements retain their existing parser
	// arena footprint and allocation profile.
	scalar *scalarParserState
}

// parseStorage packs the first runs of the common AST and its scratch into
// one typed allocation. Arena heads never move. Whole-clause slices can
// grow independently without moving any pointers into these runs.
type parseStorage struct {
	paths    [8]PathExpr
	segs     [16]Segment
	columns  [2]ResultColumn
	from     [1]TableRef
	pending  [6]pendingPath
	kidStack [4]*Expr
	text     [96]byte
}

// commandParserState holds bodies used only by schema, session and
// administrative commands. A SELECT, DML or nested query never needs this
// space. Dispatch allocates it once and Release drops it with the arenas.
type commandParserState struct {
	cols     []ColumnDef
	keyPaths []*PathExpr

	tbl               CreateTableStmt
	idx               CreateIndexStmt
	alter             AlterTableStmt
	drop              DropTableStmt
	truncate          TruncateStmt
	truncateTables    []string
	truncatePositions []int
	dropIndex         DropIndexStmt
	view              CreateViewStmt
	dropView          DropViewStmt
	refreshMatView    RefreshMaterializedViewStmt
	analyze           AnalyzeStmt
	savepoint         SavepointStmt
	releaseSavepoint  SavepointStmt
	rollbackTo        SavepointStmt
	createSeq         CreateSequenceStmt
	alterSeq          AlterSequenceStmt
	dropSeq           DropSequenceStmt
	createRole        CreateRoleStmt
	alterRole         AlterRoleStmt
	dropRole          DropRoleStmt
	grant             GrantStmt
	revoke            RevokeStmt
	setRole           SetRoleStmt
	resetRole         ResetRoleStmt
	createExt         CreateExtensionStmt
	dropExt           DropExtensionStmt
	createFunc        CreateFunctionStmt
	dropFunc          DropFunctionStmt
	doStmt            DoStmt
	createTrigger     CreateTriggerStmt
	dropTrigger       DropTriggerStmt
	setConfig         SetConfigStmt
	alterSetting      AlterSettingStmt
	comment           CommentStmt
	alterOwner        AlterOwnerStmt
	createGraph       CreatePropertyGraphStmt
	dropGraph         DropPropertyGraphStmt
	ddlPaths          chunkArena[*PathExpr]
	ddlFKPtrs         chunkArena[ForeignKeyDef]
	ddlOptions        []TableOption
	ddlParams         []IndexStorageParam
	ddlAlterOps       []AlterTableOp
	ddlUnique         [][]*PathExpr
	ddlChecks         []*Expr
	ddlCheckSQL       []string
	ddlCheckNames     []string
	ddlFKs            []ForeignKeyDef
	ddlExcludes       []ExcludeConstraintDef
}
