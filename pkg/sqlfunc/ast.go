package sqlfunc

// ---------------------------------------------------------------------------
// Compile-time AST (discarded after bytecode emission)
// ---------------------------------------------------------------------------

type exprNode interface {
	exprTag()
}

type litExpr struct {
	kind ValueKind
	b    bool
	i    int64
	f    float64
	s    string
}

func (*litExpr) exprTag() {}

type identExpr struct {
	name string
}

func (*identExpr) exprTag() {}

type paramExpr struct {
	index int // 1-based
}

func (*paramExpr) exprTag() {}

type unaryExpr struct {
	op   tokKind // tokMinus, tokPlus, or 0 for NOT
	not  bool
	expr exprNode
}

func (*unaryExpr) exprTag() {}

type binaryExpr struct {
	op    tokKind
	kwOp  string // "AND", "OR", "LIKE", "ILIKE", "IS_DISTINCT", "IS_NOT_DISTINCT"
	not   bool   // for NOT LIKE / NOT ILIKE
	esc   byte   // optional LIKE escape byte
	left  exprNode
	right exprNode
}

func (*binaryExpr) exprTag() {}

type isExpr struct {
	expr   exprNode
	target string // "NULL", "TRUE", "FALSE"
	not    bool
}

func (*isExpr) exprTag() {}

type betweenExpr struct {
	expr exprNode
	low  exprNode
	high exprNode
	not  bool
}

func (*betweenExpr) exprTag() {}

type inExpr struct {
	expr  exprNode
	items []exprNode
	not   bool
}

func (*inExpr) exprTag() {}

type castExpr struct {
	expr   exprNode
	target castTarget
}

func (*castExpr) exprTag() {}

type callExpr struct {
	schema string // lowercase
	name   string // lowercase
	args   []exprNode
}

func (*callExpr) exprTag() {}

type coalesceExpr struct {
	args []exprNode
}

func (*coalesceExpr) exprTag() {}

type caseWhen struct {
	cond exprNode
	then exprNode
}

type caseExpr struct {
	switchExpr exprNode // nil for searched CASE WHEN
	whens      []caseWhen
	elseExpr   exprNode
}

func (*caseExpr) exprTag() {}

// PL/pgSQL Statement AST
type stmtNode interface {
	stmtTag()
}

type declVar struct {
	cursorArgs  []cursorParam
	noScroll    bool
	cursorQuery stmtNode
	name        string // lowercase
	typeName    string
	isConst     bool
	notNull     bool
	initExpr    exprNode
}

type blockStmt struct {
	handlers []exceptionClause
	decls    []declVar
	stmts    []stmtNode
}

func (*blockStmt) stmtTag() {}

type assignStmt struct {
	varName   string // lowercase
	fieldName string // lowercase, non-empty for rec.field := expr
	expr      exprNode
}

func (*assignStmt) stmtTag() {}

type returnStmt struct {
	expr exprNode // nil => RETURN NULL
}

func (*returnStmt) stmtTag() {}

type nullStmt struct{}

func (*nullStmt) stmtTag() {}

type performStmt struct {
	expr exprNode
}

func (*performStmt) stmtTag() {}

type ifBranch struct {
	cond  exprNode
	stmts []stmtNode
}

type ifStmt struct {
	branches  []ifBranch
	elseStmts []stmtNode
}

func (*ifStmt) stmtTag() {}

type whileStmt struct {
	cond  exprNode
	stmts []stmtNode
}

func (*whileStmt) stmtTag() {}

type loopStmt struct {
	stmts []stmtNode
}

func (*loopStmt) stmtTag() {}

type forRangeStmt struct {
	varName   string // lowercase
	reverse   bool
	startExpr exprNode
	endExpr   exprNode
	stepExpr  exprNode // optional BY step
	stmts     []stmtNode
}

func (*forRangeStmt) stmtTag() {}

type caseStmtBranch struct {
	conds []exprNode
	stmts []stmtNode
}

type caseStmt struct {
	switchExpr exprNode
	branches   []caseStmtBranch
	elseStmts  []stmtNode
	hasElse    bool
}

func (*caseStmt) stmtTag() {}

type exitContinueStmt struct {
	isContinue bool
	whenExpr   exprNode
}

func (*exitContinueStmt) stmtTag() {}
