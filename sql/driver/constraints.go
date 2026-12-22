package driver

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

// ErrCheckViolation reports that an INSERT or UPDATE produced a document that
// violated one of the table's declared CHECK constraints (PostgreSQL 23514).
var ErrCheckViolation = errors.New("vibedb: CHECK constraint violated")

// compiledStmtRunner pairs one prepared query.Statement with its warm
// query.Exec so steady-state DEFAULT and CHECK evaluations reuse both the
// compiled program and its execution buffers with zero allocations per row.
type compiledStmtRunner struct {
	stmt    *query.Statement
	exec    query.Exec
	rawSrc  query.ValidatedRawSource
	trigger *triggerScratch
}

// compiledStmtPool caches compiledStmtRunner instances for one SQL expression.
// A 1-slot atomic hot cache guarantees deterministic zero-allocation reuse on
// single-goroutine hot paths (including across GC cycles and under -race),
// while sync.Pool scales concurrent writers without lock contention.
type compiledStmtPool struct {
	sql string
	// columns types the row the expression reads, or nil.
	columns    sqlast.ColumnTypeResolver
	compileErr error
	hot        atomic.Pointer[compiledStmtRunner]
	pool       sync.Pool
}

// checkQuery selects the row when predicate is false. It projects the row, not
// a constant: a statement with a computed column has no cached plan.
func checkQuery(predicate string) string {
	return "SELECT * FROM _check WHERE NOT (" + predicate + ")"
}

func initCompiledStmtPool(p *compiledStmtPool, sql string, columns sqlast.ColumnTypeResolver) {
	p.sql, p.columns = sql, columns
	stmt, err := prepareRule(sql, columns)
	if err != nil {
		p.compileErr = err
		return
	}
	p.hot.Store(&compiledStmtRunner{stmt: stmt})
}

func (p *compiledStmtPool) acquire() (*compiledStmtRunner, error) {
	if p.compileErr != nil {
		return nil, p.compileErr
	}
	if r := p.hot.Swap(nil); r != nil {
		return r, nil
	}
	if v := p.pool.Get(); v != nil {
		return v.(*compiledStmtRunner), nil
	}
	stmt, err := prepareRule(p.sql, p.columns)
	if err != nil {
		return nil, err
	}
	return &compiledStmtRunner{stmt: stmt}, nil
}

func (p *compiledStmtPool) release(r *compiledStmtRunner) {
	if r == nil {
		return
	}
	ExprEnv{}.bind(&r.exec.Options)
	r.rawSrc.Bind(nil)
	if p.hot.CompareAndSwap(nil, r) {
		return
	}
	p.pool.Put(r)
}

type compiledDefaultField struct {
	key                  string
	encodedKeyLen        int
	defaultSQL           string
	identity             string
	identitySeq          string
	isIdentitySeqDefault bool
	json                 *jsonColumnKey // set for a JSON or JSONB column
	static               bool
	staticJSON           []byte // nil is SQL NULL in a JSON column
	staticErr            error
	runner               compiledStmtPool
}

type compiledCheckConstraint struct {
	action *triggerProgram
	sql    string
	runner compiledStmtPool
}

type compiledGenEvalCache struct {
	sql       string
	funcCount int
	keys      []string
	runner    compiledStmtPool
}

type compiledTableConstraints struct {
	fkPaths  [][]vibejson.CompiledPointer
	fkErr    error
	defaults []compiledDefaultField
	checks   []compiledCheckConstraint
	typed    []typedColumn
	json     []jsonColumnKey
	genCache atomic.Pointer[compiledGenEvalCache]
	// readsClock says a CHECK or predicate trigger reads the clock.
	readsClock bool
	// completes says an INSERT may change the row it was given: a default,
	// a type input rule or a generated column applies.
	completes bool
	// triggers says row or statement trigger programs run.
	triggers bool
}

func (m *tableMeta) compiledConstraintsFor() *compiledTableConstraints {
	if m == nil {
		return nil
	}
	if cc := m.compiledConstraints.Load(); cc != nil {
		return cc
	}
	cc := compileTableConstraints(m)
	if m.compiledConstraints.CompareAndSwap(nil, cc) {
		return cc
	}
	return m.compiledConstraints.Load()
}

func compileTableConstraints(meta *tableMeta) *compiledTableConstraints {
	cc := &compiledTableConstraints{typed: compileTypedColumns(meta), json: compileJSONColumns(meta)}
	if len(meta.ForeignKeys) != 0 {
		cc.fkPaths = make([][]vibejson.CompiledPointer, len(meta.ForeignKeys))
		for i := range meta.ForeignKeys {
			cc.fkPaths[i], cc.fkErr = compileFKPointers(meta.ForeignKeys[i].Columns)
			if cc.fkErr != nil {
				break
			}
		}
	}
	if meta.Schema != nil && len(meta.Schema.Fields) > 0 {
		for i := range meta.Schema.Fields {
			f := meta.Schema.Fields[i]
			if f.DefaultSQL == "" && f.Identity == "" {
				continue
			}
			key, ok := unescapeTopLevelPointerKey(f.Path)
			if !ok {
				continue
			}
			dup := false
			for j := range cc.defaults {
				if cc.defaults[j].key == key {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			seqName := f.IdentitySequence
			isSeqDefault := seqName != "" && f.DefaultSQL == "nextval('"+escapeSQLSingleQuote(seqName)+"')"
			if !isSeqDefault && f.Identity == "" && f.DefaultSQL != "" {
				if extracted, ok := extractNextvalSequenceName(f.DefaultSQL); ok {
					seqName = extracted
					isSeqDefault = true
				}
			}
			var column *jsonColumnKey
			for j := range cc.json {
				if cc.json[j].key == key {
					column = &cc.json[j]
				}
			}
			cc.defaults = append(cc.defaults, compiledDefaultField{
				json:                 column,
				key:                  key,
				encodedKeyLen:        jsonStringEncodedLen(byteview.Bytes(key)),
				defaultSQL:           f.DefaultSQL,
				identity:             f.Identity,
				identitySeq:          seqName,
				isIdentitySeqDefault: isSeqDefault,
			})
		}
		for i := range cc.defaults {
			df := &cc.defaults[i]
			if df.defaultSQL == "" || (df.identity != "" && df.identitySeq != "") || df.isIdentitySeqDefault {
				continue
			}
			if staticVal, ok := parseStaticDefaultLiteralJSON(df.defaultSQL); ok {
				df.staticJSON, df.staticErr = columnDefaultLiteral(df.json, staticVal)
				df.static = true
				continue
			}
			initCompiledStmtPool(&df.runner, "SELECT "+df.defaultSQL, nil)
		}
	}
	if count := len(meta.Checks) + len(meta.Triggers); count > 0 {
		cc.checks = make([]compiledCheckConstraint, len(meta.Triggers), count)
		// PostgreSQL fires BEFORE triggers in name order before CHECK.
		// Preserve NULL semantics: only a true IF condition raises.
		for i, tr := range meta.Triggers {
			compileRowTrigger(&cc.checks[i], tr, meta)
		}
		for _, checkSQL := range meta.Checks {
			if strings.TrimSpace(checkSQL) == "" {
				continue
			}
			cc.checks = append(cc.checks, compiledCheckConstraint{sql: checkSQL})
		}
		for i := len(meta.Triggers); i < len(cc.checks); i++ {
			initCompiledStmtPool(&cc.checks[i].runner, checkQuery(cc.checks[i].sql), meta)
		}
		for i := range cc.checks {
			if cc.checks[i].action == nil {
				if d, _, err := selectDependence(cc.checks[i].runner.sql, 0); err == nil && d&dependsClock != 0 {
					cc.readsClock = true
				}
			}
		}
	}
	cc.completes = len(cc.defaults) != 0 || len(cc.typed) != 0 ||
		hasGeneratedColumns(meta) || hasJSONColumns(meta) || hasArrayColumns(meta)
	cc.triggers = hasTriggerActions(meta)
	return cc
}

// parseStaticDefaultLiteralJSON recognizes pure SQL literal DEFAULT values
// (NULL, TRUE, FALSE, single-quoted strings without backslash escapes, and
// simple integer/decimal literals) and pre-encodes their JSON representation.
// Any expression, cast, or function call returns ok=false and is compiled into
// a reusable query.Statement instead.
func parseStaticDefaultLiteralJSON(defaultSQL string) ([]byte, bool) {
	s := strings.TrimSpace(defaultSQL)
	if s == "" {
		return nil, false
	}
	if strings.EqualFold(s, "null") {
		return jsonNullBytes, true
	}
	if strings.EqualFold(s, "true") {
		return []byte("true"), true
	}
	if strings.EqualFold(s, "false") {
		return []byte("false"), true
	}
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		inner := s[1 : len(s)-1]
		hasDoubleQuote := false
		for i := 0; i < len(inner); i++ {
			if inner[i] == '\\' {
				return nil, false
			}
			if inner[i] == '\'' {
				if i+1 >= len(inner) || inner[i+1] != '\'' {
					return nil, false
				}
				hasDoubleQuote = true
				i++
			}
		}
		if !hasDoubleQuote {
			return appendJSONString(nil, inner), true
		}
		unescaped := strings.ReplaceAll(inner, "''", "'")
		return appendJSONString(nil, unescaped), true
	}
	// Plain JSON-compatible integer/decimal literal up to 18 characters.
	if len(s) <= 18 {
		i := 0
		if s[0] == '-' {
			i = 1
			if i >= len(s) {
				return nil, false
			}
		}
		if s[i] == '0' {
			i++
			if i < len(s) && s[i] >= '0' && s[i] <= '9' {
				return nil, false
			}
		} else if s[i] >= '1' && s[i] <= '9' {
			for i < len(s) && s[i] >= '0' && s[i] <= '9' {
				i++
			}
		} else {
			return nil, false
		}
		if i < len(s) && s[i] == '.' {
			i++
			fracStart := i
			for i < len(s) && s[i] >= '0' && s[i] <= '9' {
				i++
			}
			if i == fracStart || s[i-1] == '0' {
				return nil, false
			}
		}
		if i == len(s) && s != "-0" {
			return []byte(s), true
		}
	}
	return nil, false
}

func (df *compiledDefaultField) evalInto(
	dst []byte,
	maxDocumentBytes int,
	env ExprEnv,
) ([]byte, []byte, error) {
	if df.isIdentitySeqDefault || df.identity != "" && df.identitySeq != "" {
		if env.Sequences != nil {
			v, seqErr := env.Sequences.NextVal(df.identitySeq)
			if seqErr != nil {
				return dst, nil, seqErr
			}
			start := len(dst)
			dst = strconv.AppendInt(dst, v, 10)
			return dst, dst[start:], nil
		}
		val, err := evalDefaultExpressionJSON(df.defaultSQL, maxDocumentBytes, ExprEnv{Clock: env.Clock, Replay: env.Replay})
		if err != nil {
			return dst, nil, err
		}
		start := len(dst)
		dst = append(dst, val...)
		return dst, dst[start:], nil
	}
	if df.static {
		return dst, df.staticJSON, df.staticErr
	}
	r, err := df.runner.acquire()
	if err != nil {
		return dst, nil, err
	}
	env.bind(&r.exec.Options)
	cur, runErr := r.stmt.RunInto(&r.exec, query.Source{}, nil)
	if runErr != nil {
		df.runner.release(r)
		return dst, nil, runErr
	}
	if !cur.Next() || cur.Cell(0).IsNull() {
		df.runner.release(r)
		return dst, sqlNullJSON(df.json != nil), nil
	}
	cell := cur.Cell(0)
	raw := cell.JSON()
	if cell.Kind() == query.TypeNumber {
		if integer, ok := canonicalComputedInteger(raw, maxDocumentBytes); ok {
			raw = integer
		}
	}
	start := len(dst)
	dst = append(dst, raw...)
	val := dst[start:]
	df.runner.release(r)
	return dst, val, nil
}

var defaultValScratchPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 256)
		return &buf
	},
}

type defaultFieldSlot struct {
	key         string
	defaultSQL  string
	identity    string
	identitySeq string
	value       []byte
	present     bool
	replace     bool
}

// applyColumnDefaults injects declared DEFAULT column values into a JSON object
// document for any top-level column missing from document. When the table has
// no declared defaults or all defaulted columns are already present, this is a
// zero-allocation pass.
func applyColumnDefaults(
	document []byte,
	meta *tableMeta,
	maxDocumentBytes int,
) ([]byte, error) {
	return applyColumnDefaultsAndIdentity(
		document, meta, maxDocumentBytes, InsertedColumns{}, ExprEnv{},
	)
}

// InsertedColumns says which columns an INSERT gives values to. A JSON or
// JSONB column given SQL NULL has no member in the row's document, so its
// DEFAULT must not fill it.
type InsertedColumns struct {
	Overriding sqlast.InsertOverriding
	Columns    []*sqlast.PathExpr
	// Row is the VALUES row, whose DEFAULT items leave a column unnamed; nil
	// when the rows come from a query.
	Row *sqlast.InsertRow
	// Merge is the INSERT action's clause of a MERGE, in place of Columns.
	Merge *sqlast.MergeWhenClause
	// Stored marks rows the table already holds, of which ALTER TABLE added
	// only the column Added.
	Stored bool
	Added  string
}

func (c InsertedColumns) names(column string) bool {
	if c.Stored {
		return column != c.Added
	}
	if c.Merge != nil {
		for i, name := range c.Merge.Columns {
			if name == column {
				return i >= len(c.Merge.ValueIsDefault) || !c.Merge.ValueIsDefault[i]
			}
		}
		return false
	}
	for i, path := range c.Columns {
		if path.Segments[0].Key == column {
			return c.Row == nil || c.Row.Values[i].Kind != sqlast.OperandDefault
		}
	}
	return false
}

func applyColumnDefaultsAndIdentity(
	document []byte,
	meta *tableMeta,
	maxDocumentBytes int,
	inserted InsertedColumns,
	env ExprEnv,
) ([]byte, error) {
	doc, err := applyColumnDefaultsAndIdentityOnly(
		document, meta, maxDocumentBytes, inserted, env,
	)
	if err != nil {
		return nil, err
	}
	extMgr, customFuncs := env.runtime()
	return applyGeneratedColumnsWithRuntime(doc, meta, maxDocumentBytes, true, extMgr, customFuncs)
}

func applyColumnDefaultsAndIdentityOnly(
	document []byte,
	meta *tableMeta,
	maxDocumentBytes int,
	inserted InsertedColumns,
	env ExprEnv,
) ([]byte, error) {
	if meta == nil || meta.Schema == nil || len(meta.Schema.Fields) == 0 {
		return document, nil
	}
	cc := meta.compiledConstraintsFor()
	if cc == nil || len(cc.defaults) == 0 {
		return document, nil
	}
	defs := cc.defaults
	var slotsBuf [16]defaultFieldSlot
	var slots []defaultFieldSlot
	if len(defs) <= len(slotsBuf) {
		slots = slotsBuf[:len(defs)]
	} else {
		slots = make([]defaultFieldSlot, len(defs))
	}
	for i := range defs {
		slots[i] = defaultFieldSlot{
			key:         defs[i].key,
			defaultSQL:  defs[i].defaultSQL,
			identity:    defs[i].identity,
			identitySeq: defs[i].identitySeq,
		}
	}
	idx, poolBuf, err := buildPooledJSONIndex(document)
	if err != nil {
		return document, nil
	}
	defer releasePooledJSONIndex(poolBuf)
	root := idx.Root()
	iter, isObj := root.ObjectIter()
	if !isObj && root.Kind() != jsondoc.Null {
		return document, nil
	}
	existingMembers := 0
	if isObj {
		var keyScratch [64]byte
		keyText := keyScratch[:0]
		for {
			key, _, hasNext := iter.NextRaw()
			if !hasNext {
				break
			}
			existingMembers++
			var keyBytes []byte
			if raw, clean := key.StringBytes(); clean {
				keyBytes = raw
			} else {
				var textErr error
				keyText, _, textErr = key.AppendText(keyText[:0])
				if textErr != nil {
					return document, nil
				}
				keyBytes = keyText
			}
			for j := range slots {
				if !slots[j].present && byteview.String(keyBytes) == slots[j].key {
					slots[j].present = true
					break
				}
			}
		}
	}
	missing := 0
	replacements := 0
	for i := range slots {
		if slots[i].present {
			switch slots[i].identity {
			case "always":
				switch inserted.Overriding {
				case sqlast.InsertOverridingNone:
					return nil, fmt.Errorf(
						"%w: column %q is an identity column defined as GENERATED ALWAYS; use OVERRIDING SYSTEM VALUE to override",
						ErrIdentityAlwaysViolation, slots[i].key,
					)
				case sqlast.InsertOverridingUserValue:
					slots[i].replace = true
					replacements++
				case sqlast.InsertOverridingSystemValue:
					// User-supplied value is explicitly allowed.
				}
			case "by_default":
				if inserted.Overriding == sqlast.InsertOverridingUserValue {
					slots[i].replace = true
					replacements++
				}
			}
		} else if defs[i].json != nil && inserted.names(slots[i].key) {
			// The statement gave this JSON column SQL NULL, which the
			// document spells by leaving the member out.
			slots[i].present = true
		} else {
			missing++
		}
	}
	if missing == 0 && replacements == 0 {
		return document, nil
	}
	var valScratchPtr *[]byte
	var valScratch []byte
	defer func() {
		if valScratchPtr != nil && cap(valScratch) <= 64*1024 {
			*valScratchPtr = valScratch[:0]
			defaultValScratchPool.Put(valScratchPtr)
		}
	}()
	ensureValScratch := func() {
		if valScratchPtr == nil {
			valScratchPtr = defaultValScratchPool.Get().(*[]byte)
			valScratch = (*valScratchPtr)[:0]
		}
	}
	for i := range slots {
		if slots[i].present && !slots[i].replace {
			continue
		}
		df := &defs[i]
		if df.identity != "" && df.identitySeq != "" {
			if env.Sequences == nil {
				return nil, fmt.Errorf("vibedb: evaluate IDENTITY for %q: sequence provider unavailable", df.key)
			}
			v, seqErr := env.Sequences.NextVal(df.identitySeq)
			if seqErr != nil {
				return nil, fmt.Errorf("vibedb: evaluate IDENTITY for %q: %w", df.key, seqErr)
			}
			ensureValScratch()
			start := len(valScratch)
			valScratch = strconv.AppendInt(valScratch, v, 10)
			slots[i].value = valScratch[start:]
			continue
		}
		if df.isIdentitySeqDefault && env.Sequences != nil {
			v, seqErr := env.Sequences.NextVal(df.identitySeq)
			if seqErr != nil {
				return nil, fmt.Errorf("vibedb: evaluate DEFAULT for %q: %w", df.key, seqErr)
			}
			ensureValScratch()
			start := len(valScratch)
			valScratch = strconv.AppendInt(valScratch, v, 10)
			slots[i].value = valScratch[start:]
			continue
		}
		ensureValScratch()
		var val []byte
		var evalErr error
		valScratch, val, evalErr = df.evalInto(valScratch, maxDocumentBytes, env)
		if evalErr != nil {
			return nil, fmt.Errorf("vibedb: evaluate DEFAULT for %q: %w", df.key, evalErr)
		}
		if val == nil {
			// SQL NULL in a JSON column is an absent member.
			slots[i].present = true
			missing--
			continue
		}
		slots[i].value = val
	}
	if missing == 0 && replacements == 0 {
		return document, nil
	}

	if replacements > 0 && isObj {
		return rewriteJSONObjectWithSlots(root, slots, maxDocumentBytes)
	}

	var prefix []byte
	totalBytes := 0
	if existingMembers == 0 {
		totalBytes = 2 // '{' and '}'
		if missing > 1 {
			totalBytes += missing - 1
		}
	} else {
		trimmed := (vibejson.RawValue{Src: document}).TrimSpace().Src
		prefix = trimmed[:len(trimmed)-1]
		totalBytes = len(prefix) + 1 + missing // prefix + '}' + one comma per injected field
	}
	for i := range slots {
		if slots[i].present {
			continue
		}
		add := defs[i].encodedKeyLen + 1 + len(slots[i].value)
		if maxDocumentBytes > 0 && (totalBytes > maxDocumentBytes || add > maxDocumentBytes-totalBytes) {
			return nil, durable.ErrDocumentTooLarge
		}
		totalBytes += add
	}
	if maxDocumentBytes > 0 && totalBytes > maxDocumentBytes {
		return nil, durable.ErrDocumentTooLarge
	}

	out := make([]byte, 0, totalBytes)
	wrote := existingMembers
	if existingMembers == 0 {
		out = append(out, '{')
	} else {
		out = append(out, prefix...)
	}
	for i := range slots {
		if slots[i].present {
			continue
		}
		if wrote > 0 {
			out = append(out, ',')
		}
		out = appendJSONString(out, slots[i].key)
		out = append(out, ':')
		out = append(out, slots[i].value...)
		wrote++
	}
	out = append(out, '}')
	return out, nil
}

func rewriteJSONObjectWithSlots(
	root vibejson.Node,
	slots []defaultFieldSlot,
	maxDocumentBytes int,
) ([]byte, error) {
	iter, _ := root.ObjectIter()
	out := make([]byte, 0, 128)
	out = append(out, '{')
	wrote := 0
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	for {
		key, val, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		var keyStr string
		if raw, clean := key.StringBytes(); clean {
			keyStr = string(raw)
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, textErr
			}
			keyStr = string(keyText)
		}
		if wrote > 0 {
			out = append(out, ',')
		}
		out = appendJSONString(out, keyStr)
		out = append(out, ':')
		replaced := false
		for i := range slots {
			if slots[i].replace && slots[i].key == keyStr {
				out = append(out, slots[i].value...)
				replaced = true
				break
			}
		}
		if !replaced {
			out = append(out, val.Bytes()...)
		}
		wrote++
	}
	for i := range slots {
		if slots[i].present {
			continue
		}
		if wrote > 0 {
			out = append(out, ',')
		}
		out = appendJSONString(out, slots[i].key)
		out = append(out, ':')
		out = append(out, slots[i].value...)
		wrote++
	}
	out = append(out, '}')
	if maxDocumentBytes > 0 && len(out) > maxDocumentBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

func evalDefaultExpressionJSON(defaultSQL string, maxDocumentBytes int, env ExprEnv) ([]byte, error) {
	value, _, err := evalDefaultExpression(defaultSQL, maxDocumentBytes, env)
	return value, err
}

// evalDefaultExpression also reports SQL NULL, whose value is JSON null.
func evalDefaultExpression(defaultSQL string, maxDocumentBytes int, env ExprEnv) (value []byte, null bool, err error) {
	stmt, err := query.PrepareStatement("SELECT " + defaultSQL)
	if err != nil {
		return nil, false, err
	}
	defer stmt.Release()
	var exec query.Exec
	env.bind(&exec.Options)
	defer exec.Release()
	cur, err := stmt.RunInto(&exec, query.Source{}, nil)
	if err != nil {
		return nil, false, err
	}
	if !cur.Next() {
		return jsonNullBytes, true, nil
	}
	cell := cur.Cell(0)
	if cell.IsNull() {
		return jsonNullBytes, true, nil
	}
	raw := cell.JSON()
	if cell.Kind() == query.TypeNumber {
		if integer, ok := canonicalComputedInteger(raw, maxDocumentBytes); ok {
			raw = integer
		}
	}
	return bytes.Clone(raw), false, nil
}

// evalDefaultExpressionJSONForMeta evaluates one column's DEFAULT. A nil value
// without an error is SQL NULL for a JSON column.
func evalDefaultExpressionJSONForMeta(meta *tableMeta, key, defaultSQL string, maxDocumentBytes int, env ExprEnv) ([]byte, error) {
	if meta != nil {
		if cc := meta.compiledConstraintsFor(); cc != nil {
			for i := range cc.defaults {
				df := &cc.defaults[i]
				if df.key == key && df.defaultSQL == defaultSQL {
					var buf []byte
					_, val, err := df.evalInto(buf, maxDocumentBytes, env)
					return val, err
				}
			}
		}
	}
	return evalDefaultExpressionJSON(defaultSQL, maxDocumentBytes, env)
}

// validateCheckConstraints evaluates every declared CHECK constraint against
// document using the native compiled predicate engine. Per SQL 3-valued logic,
// TRUE and NULL pass; only FALSE violates the CHECK constraint.
func validateCheckConstraints(meta *tableMeta, document []byte, clock query.Clock) error {
	// Generic mutation paths have no transaction context for row programs.
	// Never silently skip a rewrite or an audit write.
	if hasTriggerActions(meta) {
		return errTriggerShape
	}
	return validateRowChecks(meta, document, true, ExprEnv{Clock: clock})
}

// A statement with row actions has already run every BEFORE trigger in name
// order. Rechecking an earlier predicate against a later rewrite is incorrect.
func validateAfterBeforeRow(meta *tableMeta, document []byte, clock query.Clock) error {
	return validateRowChecks(meta, document, !hasTriggerActions(meta), ExprEnv{Clock: clock})
}

// checkCompileError explains why rule i of the table refuses every write.
func (m *tableMeta) checkCompileError(i int, check *compiledCheckConstraint) error {
	err := check.runner.compileErr
	if errors.Is(err, errRelativeLiteral) {
		if i < len(m.Triggers) {
			return fmt.Errorf("vibedb: the table refuses writes until DROP TRIGGER %q: %w", m.Triggers[i].Name, err)
		}
		if i -= len(m.Triggers); i < len(m.CheckNames) && m.CheckNames[i] != "" {
			return fmt.Errorf("vibedb: the table refuses writes until ALTER TABLE ... DROP CONSTRAINT %q, CHECK (%s): %w",
				m.CheckNames[i], check.sql, err)
		}
	}
	return fmt.Errorf("vibedb: compile CHECK (%s): %w", check.sql, err)
}

// A schema shadow contains old rows and writes committed before publication.
// BEFORE triggers apply only to mutations under the published schema.
// clock is the statement's SQL clock, so now() in a CHECK reads the
// transaction start like every other expression of the statement.
func validateRowChecks(meta *tableMeta, document []byte, fireTriggers bool, env ExprEnv) error {
	if meta == nil || len(meta.Checks)+len(meta.Triggers) == 0 {
		return nil
	}
	cc := meta.compiledConstraintsFor()
	if cc == nil || len(cc.checks) == 0 {
		return nil
	}
	first := 0
	if !fireTriggers {
		first = len(meta.Triggers)
	}
	for i := first; i < len(cc.checks); i++ {
		if i < len(meta.Triggers) && meta.Triggers[i].special() {
			continue
		}
		check := &cc.checks[i]
		if check.runner.compileErr != nil {
			return meta.checkCompileError(i, check)
		}
		r, err := check.runner.acquire()
		if err != nil {
			return fmt.Errorf("vibedb: compile CHECK (%s): %w", check.sql, err)
		}
		r.rawSrc.Bind(document)
		src := query.FromValidatedRaw(&r.rawSrc)
		env.bind(&r.exec.Options)
		cur, runErr := r.stmt.RunInto(&r.exec, src, nil)
		violated := runErr == nil && cur.Next()
		check.runner.release(r)
		if runErr != nil {
			return fmt.Errorf("vibedb: evaluate CHECK (%s): %w", check.sql, runErr)
		}
		if violated {
			if i < len(meta.Triggers) {
				return &wasmFuncError{"P0001", meta.Triggers[i].Message}
			}
			return fmt.Errorf("%w: (%s)", ErrCheckViolation, check.sql)
		}
	}
	return nil
}
