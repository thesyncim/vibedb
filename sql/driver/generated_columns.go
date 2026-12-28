package driver

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

// ErrGeneratedColumnWrite reports an attempt to explicitly insert or update a
// non-DEFAULT value into a GENERATED ALWAYS AS (...) STORED column (PG 428C9).
var ErrGeneratedColumnWrite = errors.New("vibedb: cannot insert or update a generated column")

type genColSlot struct {
	key     string
	exprSQL string
	value   []byte
	present bool
}

func (meta *tableMeta) hasGeneratedColumns() bool {
	if meta == nil || meta.Schema == nil {
		return false
	}
	for i := range meta.Schema.Fields {
		if meta.Schema.Fields[i].GeneratedExpr != "" {
			return true
		}
	}
	return false
}

func (meta *tableMeta) isGeneratedColumn(colName string) bool {
	if meta == nil || meta.Schema == nil || colName == "" {
		return false
	}
	var scratch [128]byte
	ptr := appendUpdateColumnPointer(scratch[:0], colName)
	for i := range meta.Schema.Fields {
		if meta.Schema.Fields[i].Path == string(ptr) && meta.Schema.Fields[i].GeneratedExpr != "" {
			return true
		}
	}
	return false
}

// validateGeneratedColumnDefs validates all GENERATED ALWAYS AS (...) STORED
// columns in a CREATE TABLE statement at DDL time.
func validateGeneratedColumnDefs(columns []sqlast.ColumnDef) error {
	return validateGeneratedColumnDefsWithResolver(columns, nil)
}

func validateGeneratedColumnDefsWithResolver(columns []sqlast.ColumnDef, funcResolver func(string) bool) error {
	hasGen := false
	for i := range columns {
		if columns[i].HasGenerated && columns[i].Path != nil {
			hasGen = true
			break
		}
	}
	if !hasGen {
		return nil
	}
	var genSet bytemap.Set
	var knownCols bytemap.Set
	for i := range columns {
		if columns[i].Path == nil {
			continue
		}
		colName := strings.TrimPrefix(string(columns[i].Path.AppendPointer(nil)), "/")
		if knownCols.Len() == 0 {
			knownCols.Reserve(len(columns))
		}
		knownCols.AddString(colName)
		if !columns[i].HasGenerated {
			continue
		}
		genSet.AddString(colName)
	}
	for i := range columns {
		if !columns[i].HasGenerated || columns[i].Path == nil {
			continue
		}
		colName := strings.TrimPrefix(string(columns[i].Path.AppendPointer(nil)), "/")
		if err := validateSingleGeneratedExpr(colName, columns[i].GeneratedSQL, columns[i].GeneratedExpr, &genSet, &knownCols, funcResolver); err != nil {
			return err
		}
	}
	return nil
}

// validateAddedGeneratedColumn validates a GENERATED ALWAYS AS (...) STORED
// column being added via ALTER TABLE ADD COLUMN.
func (existing *schemaMeta) validateAddedGeneratedColumn(col sqlast.ColumnDef) error {
	if !col.HasGenerated || col.Path == nil {
		return nil
	}
	colName := strings.TrimPrefix(string(col.Path.AppendPointer(nil)), "/")
	var genSet bytemap.Set
	var knownCols bytemap.Set
	if existing != nil {
		knownCols.Reserve(len(existing.Fields) + 1)
	}
	genSet.AddString(colName)
	knownCols.AddString(colName)
	if existing != nil {
		for i := range existing.Fields {
			name := strings.TrimPrefix(existing.Fields[i].Path, "/")
			if name == "" || strings.Contains(name, "/") {
				continue
			}
			knownCols.AddString(name)
			if existing.Fields[i].GeneratedExpr != "" {
				genSet.AddString(name)
			}
		}
	}
	return validateSingleGeneratedExpr(colName, col.GeneratedSQL, col.GeneratedExpr, &genSet, &knownCols, nil)
}

func validateSingleGeneratedExpr(
	colName string,
	exprSQL string,
	exprAST *sqlast.ScalarExpr,
	genSet *bytemap.Set,
	knownCols *bytemap.Set,
	funcResolver func(string) bool,
) error {
	if strings.TrimSpace(exprSQL) == "" {
		return fmt.Errorf("vibedb: generated column %q has an empty generation expression", colName)
	}
	if exprAST != nil {
		if err := validateGeneratedScalarAST(colName, exprAST, genSet, knownCols); err != nil {
			return err
		}
	}
	stmt, err := prepareGeneratedEvalStmt("SELECT ("+exprSQL+") FROM _gen", funcResolver, nil)
	if err != nil {
		return fmt.Errorf("vibedb: invalid generation expression for column %q: %w", colName, err)
	}
	stmt.Release()
	return nil
}

func prepareGeneratedEvalStmt(sqlText string, funcResolver func(string) bool, table *tableMeta) (*query.Statement, error) {
	tree, err := ParseTypedSelect(sqlText, table, nil, time.Now(), funcResolver)
	if err != nil {
		return nil, err
	}
	return query.PrepareParsedStatement(sqlText, tree)
}

func validateGeneratedScalarAST(colName string, expr *sqlast.ScalarExpr, genSet, knownCols *bytemap.Set) error {
	if expr == nil {
		return nil
	}
	switch expr.Kind {
	case sqlast.ScalarAggregate:
		return fmt.Errorf("vibedb: generation expression for column %q cannot contain aggregate functions", colName)
	case sqlast.ScalarScore:
		return fmt.Errorf("vibedb: generation expression for column %q cannot use SCORE()", colName)
	case sqlast.ScalarFunc:
		if functionDependence(expr.Value.Text) != 0 {
			return fmt.Errorf("%w: column %q calls %s()", ErrNotImmutable, colName, expr.Value.Text)
		}
	case sqlast.ScalarPath:
		if err := checkGeneratedPathRef(colName, expr.Path, genSet, knownCols); err != nil {
			return err
		}
	}
	if err := validateGeneratedScalarAST(colName, expr.Left, genSet, knownCols); err != nil {
		return err
	}
	if err := validateGeneratedScalarAST(colName, expr.Right, genSet, knownCols); err != nil {
		return err
	}
	if err := validateGeneratedScalarAST(colName, expr.Else, genSet, knownCols); err != nil {
		return err
	}
	for i := range expr.Whens {
		w := &expr.Whens[i]
		if err := validateGeneratedPredAST(colName, w.Predicate, genSet, knownCols); err != nil {
			return err
		}
		if err := validateGeneratedScalarAST(colName, w.Match, genSet, knownCols); err != nil {
			return err
		}
		if err := validateGeneratedScalarAST(colName, w.Result, genSet, knownCols); err != nil {
			return err
		}
	}
	return nil
}

func validateGeneratedPredAST(colName string, expr *sqlast.Expr, genSet, knownCols *bytemap.Set) error {
	if expr == nil {
		return nil
	}
	if expr.Subquery != nil {
		return fmt.Errorf("vibedb: generation expression for column %q cannot contain subqueries", colName)
	}
	if expr.Path != nil {
		if err := checkGeneratedPathRef(colName, expr.Path, genSet, knownCols); err != nil {
			return err
		}
	}
	if expr.RightPath != nil {
		if err := checkGeneratedPathRef(colName, expr.RightPath, genSet, knownCols); err != nil {
			return err
		}
	}
	if err := validateGeneratedScalarAST(colName, expr.ScalarLeft, genSet, knownCols); err != nil {
		return err
	}
	if err := validateGeneratedScalarAST(colName, expr.ScalarRight, genSet, knownCols); err != nil {
		return err
	}
	for i := range expr.Kids {
		if err := validateGeneratedPredAST(colName, expr.Kids[i], genSet, knownCols); err != nil {
			return err
		}
	}
	return nil
}

func checkGeneratedPathRef(colName string, path *sqlast.PathExpr, genSet, knownCols *bytemap.Set) error {
	if path == nil || len(path.Segments) == 0 {
		return nil
	}
	ref := path.Segments[0].Key
	if ref == "" {
		return nil
	}
	if ref == colName {
		return fmt.Errorf("vibedb: cannot use generated column %q in its own generation expression", colName)
	}
	if genSet != nil && genSet.HasString(ref) {
		return fmt.Errorf("vibedb: cannot use generated column %q in generation expression for column %q", ref, colName)
	}
	if knownCols != nil && knownCols.Len() > 0 && !knownCols.HasString(ref) {
		return fmt.Errorf("vibedb: generation expression for column %q references unknown column %q", colName, ref)
	}
	return nil
}

// columnReferencedByGenerated returns the name of the first generated column on
// meta whose expression references colPath (e.g. "/price"), or "" if none does.
func (meta *tableMeta) columnReferencedByGenerated(colPath string) string {
	if meta == nil || meta.Schema == nil {
		return ""
	}
	targetCol := strings.TrimPrefix(colPath, "/")
	if targetCol == "" {
		return ""
	}
	for i := range meta.Schema.Fields {
		f := meta.Schema.Fields[i]
		if f.GeneratedExpr == "" || f.Path == colPath {
			continue
		}
		var p sqlast.Parser
		var stmt sqlast.Statement
		if err := p.ParseStatement(&stmt, "SELECT ("+f.GeneratedExpr+") FROM _gen"); err != nil {
			continue
		}
		if stmt.Select != nil && len(stmt.Select.Columns) > 0 {
			col := stmt.Select.Columns[0]
			if scalarReferencesColumn(col.Scalar, targetCol) || pathReferencesColumn(col.Path, targetCol) {
				return strings.TrimPrefix(f.Path, "/")
			}
		}
	}
	return ""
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

// applyGeneratedColumns evaluates all GENERATED ALWAYS AS (...) STORED columns
// declared in meta against document and materializes their computed values into
// the JSON object. When rejectExplicit is true (INSERT paths), any generated
// column already present in document is rejected with ErrGeneratedColumnWrite.
// When rejectExplicit is false (UPDATE paths), existing generated column values
// are overwritten with freshly recomputed values.
func applyGeneratedColumns(
	document []byte,
	meta *tableMeta,
	maxDocumentBytes int,
	rejectExplicit bool,
) ([]byte, error) {
	return applyGeneratedColumnsWithRuntime(document, meta, maxDocumentBytes, rejectExplicit, nil, nil)
}

// coerceDeclaredColumns puts JSON, array and typed columns in their stored
// spelling, refusing input their type rejects.
func coerceDeclaredColumns(document []byte, meta *tableMeta, maxDocumentBytes int) ([]byte, error) {
	var err error
	if meta.hasJSONColumns() {
		if document, err = coerceJSONColumns(document, meta, maxDocumentBytes); err != nil {
			return nil, err
		}
	}
	if meta.hasArrayColumns() {
		if document, err = coerceArrayColumns(document, meta, maxDocumentBytes); err != nil {
			return nil, err
		}
	}
	if meta.hasTypedColumns() {
		if document, err = coerceTypedColumns(document, meta, maxDocumentBytes); err != nil {
			return nil, err
		}
	}
	return document, nil
}

func generatedSlots(slots []genColSlot, meta *tableMeta) []genColSlot {
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if f.GeneratedExpr == "" {
			continue
		}
		if key, ok := unescapeTopLevelPointerKey(f.Path); ok {
			slots = append(slots, genColSlot{key: key, exprSQL: f.GeneratedExpr})
		}
	}
	return slots
}

// markGeneratedSlots marks the slots root already has a member for, or
// refuses the first one. It reports whether root is an object.
func markGeneratedSlots(root vibejson.Node, slots []genColSlot, reject bool) (bool, error) {
	iter, isObj := root.ObjectIter()
	if !isObj {
		return false, nil
	}
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	for {
		key, _, hasNext := iter.NextRaw()
		if !hasNext {
			return true, nil
		}
		keyBytes, clean := key.StringBytes()
		if !clean {
			var err error
			if keyText, _, err = key.AppendText(keyText[:0]); err != nil {
				return true, err
			}
			keyBytes = keyText
		}
		for j := range slots {
			if string(keyBytes) == slots[j].key {
				if reject {
					return true, fmt.Errorf(
						"%w: cannot insert a non-DEFAULT value into column %q",
						ErrGeneratedColumnWrite, slots[j].key,
					)
				}
				slots[j].present = true
				break
			}
		}
	}
}

// rejectGeneratedColumnValues refuses a row that supplies a value for a
// GENERATED ALWAYS AS (...) STORED column.
func rejectGeneratedColumnValues(document []byte, meta *tableMeta) error {
	if !meta.hasGeneratedColumns() {
		return nil
	}
	var slotsBuf [16]genColSlot
	idx, poolBuf, err := buildPooledJSONIndex(document)
	if err != nil {
		return err
	}
	defer releasePooledJSONIndex(poolBuf)
	_, err = markGeneratedSlots(idx.Root(), generatedSlots(slotsBuf[:0], meta), true)
	return err
}

func applyGeneratedColumnsWithRuntime(
	document []byte,
	meta *tableMeta,
	maxDocumentBytes int,
	rejectExplicit bool,
	extMgr *ext.Manager,
	customFuncs *wasmFuncRegistry,
) ([]byte, error) {
	document, err := coerceDeclaredColumns(document, meta, maxDocumentBytes)
	if err != nil {
		return nil, err
	}
	if !meta.hasGeneratedColumns() {
		return document, nil
	}
	var slotsBuf [16]genColSlot
	slots := generatedSlots(slotsBuf[:0], meta)
	if len(slots) == 0 {
		return document, nil
	}

	idx, poolBuf, err := buildPooledJSONIndex(document)
	if err != nil {
		return document, nil
	}
	defer releasePooledJSONIndex(poolBuf)
	root := idx.Root()
	isObj, err := markGeneratedSlots(root, slots, rejectExplicit)
	if err != nil {
		return nil, err
	}
	if !isObj {
		return document, nil
	}

	// Evaluate all generated expressions in a single SELECT against document,
	// reusing the compiled query.Statement and warm query.Exec cached on
	// meta.compiledConstraintsFor() across rows.
	funcCount := 0
	var funcResolver func(string) bool
	if customFuncs != nil && customFuncs.Count() > 0 {
		funcCount = customFuncs.Count()
		funcResolver = customFuncs.HasFunc
	}
	runner, genCache, err := meta.acquireGeneratedEvalRunner(slots, funcCount, funcResolver)
	if err != nil {
		return nil, fmt.Errorf("vibedb: compile generated column expressions: %w", err)
	}
	defer genCache.releaseRunner(runner)

	runner.rawSrc.Bind(document)
	src := query.FromValidatedRaw(&runner.rawSrc)
	runner.exec.Options.Extensions = extMgr
	if customFuncs != nil {
		runner.exec.Options.CustomFuncs = customFuncs
	} else {
		runner.exec.Options.CustomFuncs = nil
	}

	cur, err := runner.stmt.RunInto(&runner.exec, src, nil)
	if err != nil {
		return nil, fmt.Errorf("vibedb: evaluate generated columns: %w", err)
	}
	if !cur.Next() {
		for i := range slots {
			slots[i].value = jsonNullBytes
		}
	} else {
		var valBuf [256]byte
		valArena := valBuf[:0]
		type valSpan struct {
			off  uint32
			size uint32
			null bool
		}
		var spansBuf [8]valSpan
		spans := spansBuf[:0]
		if len(slots) > len(spansBuf) {
			spans = make([]valSpan, 0, len(slots))
		}
		for i := range slots {
			cell := cur.Cell(i)
			if cell.IsNull() {
				spans = append(spans, valSpan{null: true})
				continue
			}
			raw := cell.JSON()
			if cell.Kind() == query.TypeNumber {
				if integer, ok := canonicalComputedInteger(raw, maxDocumentBytes); ok {
					raw = integer
				}
			}
			off := uint32(len(valArena))
			valArena = append(valArena, raw...)
			spans = append(spans, valSpan{off: off, size: uint32(len(raw))})
		}
		for i := range slots {
			sp := spans[i]
			if sp.null {
				slots[i].value = jsonNullBytes
			} else {
				end := sp.off + sp.size
				slots[i].value = valArena[sp.off:end:end]
			}
		}
	}
	runner.exec.Options.Extensions = nil
	runner.exec.Options.CustomFuncs = nil

	rewritten, err := rewriteJSONObjectWithGeneratedSlots(root, slots, maxDocumentBytes)
	if err != nil {
		return nil, err
	}
	if meta.hasGeneratedJSONColumns() {
		rewritten, err = coerceJSONColumns(rewritten, meta, maxDocumentBytes)
		if err != nil {
			return nil, err
		}
	}
	if meta.hasTypedColumns() {
		rewritten, err = coerceTypedColumns(rewritten, meta, maxDocumentBytes)
		if err != nil {
			return nil, err
		}
	}
	return rewritten, nil
}

func (meta *tableMeta) acquireGeneratedEvalRunner(
	slots []genColSlot,
	funcCount int,
	funcResolver func(string) bool,
) (*compiledStmtRunner, *compiledGenEvalCache, error) {
	cc := meta.compiledConstraintsFor()
	if cc != nil {
		if cached := cc.genCache.Load(); cached != nil && cached.funcCount == funcCount && len(cached.keys) == len(slots) {
			r, err := cached.runner.acquireGenRunner(funcResolver, meta)
			if err == nil {
				return r, cached, nil
			}
		}
	}
	var sb strings.Builder
	sb.WriteString("SELECT ")
	keys := make([]string, len(slots))
	for i := range slots {
		keys[i] = slots[i].key
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('(')
		sb.WriteString(slots[i].exprSQL)
		sb.WriteByte(')')
	}
	sb.WriteString(" FROM _gen")
	sqlText := sb.String()
	stmt, err := prepareGeneratedEvalStmt(sqlText, funcResolver, meta)
	if err != nil {
		return nil, nil, err
	}
	runner := &compiledStmtRunner{stmt: stmt}
	if cc != nil {
		cache := &compiledGenEvalCache{
			sql:       sqlText,
			funcCount: funcCount,
			keys:      keys,
		}
		cache.runner.sql = sqlText
		cc.genCache.Store(cache)
		return runner, cache, nil
	}
	return runner, nil, nil
}

func (p *compiledStmtPool) acquireGenRunner(funcResolver func(string) bool, meta *tableMeta) (*compiledStmtRunner, error) {
	if r := p.hot.Swap(nil); r != nil {
		return r, nil
	}
	r := p.pool.Get()
	if r.stmt == nil {
		stmt, err := prepareGeneratedEvalStmt(p.sql, funcResolver, meta)
		if err != nil {
			return nil, err
		}
		r.stmt = stmt
	}
	return r, nil
}

func (cache *compiledGenEvalCache) releaseRunner(r *compiledStmtRunner) {
	if r == nil {
		return
	}
	if cache == nil {
		r.exec.Release()
		if r.stmt != nil {
			r.stmt.Release()
		}
		return
	}
	cache.runner.release(r)
}

func rewriteJSONObjectWithGeneratedSlots(
	root vibejson.Node,
	slots []genColSlot,
	maxDocumentBytes int,
) ([]byte, error) {
	iter, isObj := root.ObjectIter()
	if !isObj && root.Kind() != jsondoc.Null {
		return nil, errors.New("vibedb: generated column target is not a JSON object")
	}
	out := make([]byte, 0, 128)
	out = append(out, '{')
	wrote := 0
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	if isObj {
		for {
			key, val, hasNext := iter.NextRaw()
			if !hasNext {
				break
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
			if wrote > 0 {
				out = append(out, ',')
			}
			out = appendJSONStringBytes(out, keyBytes)
			out = append(out, ':')
			replaced := false
			for i := range slots {
				if slots[i].key == string(keyBytes) {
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

// applyUpdateAssignmentDefaults evaluates declared DEFAULT expressions (or
// identity/serial sequences) for any UPDATE / ON CONFLICT DO UPDATE assignment
// of the form `col = DEFAULT` on non-generated columns, patching them into
// document. Generated columns set to DEFAULT are left for applyGeneratedColumns.
func applyUpdateAssignmentDefaults(
	document []byte,
	assignments []sqlast.UpdateAssignment,
	meta *tableMeta,
	maxDocumentBytes int,
	env ExprEnv,
) ([]byte, error) {
	if meta == nil || meta.Schema == nil || len(assignments) == 0 {
		return document, nil
	}
	var patchesBuf [8]jsonObjectPatch
	patches := patchesBuf[:0]
	var ptrBuf [64]byte
	for i := range assignments {
		if assignments[i].Value.Kind != sqlast.OperandDefault {
			continue
		}
		ptr := byteview.String(appendUpdateColumnPointer(ptrBuf[:0], assignments[i].Column))
		for j := range meta.Schema.Fields {
			f := meta.Schema.Fields[j]
			if f.Path != ptr {
				continue
			}
			if f.GeneratedExpr != "" {
				break
			}
			if f.Identity != "" && f.IdentitySequence != "" {
				if env.Sequences == nil {
					return nil, fmt.Errorf("vibedb: evaluate IDENTITY for %q: sequence provider unavailable", assignments[i].Column)
				}
				v, err := env.Sequences.NextVal(f.IdentitySequence)
				if err != nil {
					return nil, fmt.Errorf("vibedb: evaluate IDENTITY for %q: %w", assignments[i].Column, err)
				}
				patches = append(patches, jsonObjectPatch{
					column: assignments[i].Column,
					value:  strconv.AppendInt(nil, v, 10),
				})
				break
			}
			if f.DefaultSQL != "" {
				val, err := meta.evalDefaultExpressionJSON(assignments[i].Column, f.DefaultSQL, maxDocumentBytes, env)
				if err != nil {
					return nil, fmt.Errorf("vibedb: evaluate DEFAULT for %q: %w", assignments[i].Column, err)
				}
				patches = append(patches, jsonObjectPatch{
					column: assignments[i].Column,
					value:  val,
				})
			}
			break
		}
	}
	if len(patches) == 0 {
		return document, nil
	}
	return patchJSONObject(document, patches, maxDocumentBytes)
}
