package gateway

import (
	"bytes"
	"encoding/binary"
	"math"
	"strconv"
	"strings"

	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

// coordinatorSourceFilter emits necessary key predicates for source rows. Only
// top-level pointer fields are translated: nested array/object pointer spelling
// needs a separate semantic proof. Shard routing still uses every ordinal.
func coordinatorSourceFilter(columns []string, domains distribution.BoundConstraints) (string, []shardservice.Param) {
	var b strings.Builder
	var params []shardservice.Param
	for i, pointer := range columns {
		if i >= len(domains) || domains[i].Kind != distribution.DomainFinite || len(domains[i].Values) == 0 || !strings.HasPrefix(pointer, "/") || strings.Contains(pointer[1:], "/") {
			continue
		}
		field := strings.ReplaceAll(strings.ReplaceAll(pointer[1:], "~1", "/"), "~0", "~")
		if b.Len() == 0 {
			b.WriteString(" WHERE ")
		} else {
			b.WriteString(" AND ")
		}
		b.WriteString(quoteSQLIdentifier(field))
		b.WriteString(" IN (")
		for j, value := range domains[i].Values {
			if j != 0 {
				b.WriteByte(',')
			}
			b.WriteByte('?')
			if text, ok := value.StringValue(); ok {
				params = append(params, shardservice.StringParam(text))
			} else if number, ok := value.NumberSpelling(); ok {
				params = append(params, shardservice.NumberParam(number))
			}
		}
		b.WriteByte(')')
	}
	return b.String(), params
}

type coordinatorLocalFilter struct {
	sql    string
	params []shardservice.Param
}

// requiresSemanticComparison reports SQL types whose PostgreSQL equality,
// ordering, grouping, or join-key hashing differs from raw byte/JSON/int
// representations (INTERVAL, TIMETZ, JSONB). Pushdown shortcuts must decline
// these types so PG-10 semantic parity is preserved on RF3.
func requiresSemanticComparison(t sqlast.SQLType) bool {
	return t == sqlast.SQLTypeInterval || t == sqlast.SQLTypeTimeTZ || t == sqlast.SQLTypeJSONB
}

func scalarRequiresSemanticComparison(sc *sqlast.ScalarExpr) bool {
	if sc == nil {
		return false
	}
	if sc.Path != nil && requiresSemanticComparison(sc.Path.Type) {
		return true
	}
	return sc.Kind == sqlast.ScalarCast &&
		(sc.CastHint == sqlast.ScalarCastHintInterval || sc.CastHint == sqlast.ScalarCastHintJSONB)
}

// coordinatorEquivContradictory uses planner.EquivClasses to detect
// unsatisfiable conjunctive equality chains across INNER-joined sources
// (e.g. a.k = 1 AND b.k = 2 AND a.k = b.k).
func coordinatorEquivContradictory(stmt *sqlast.SelectStmt, args []any) bool {
	if stmt == nil || stmt.Set != nil || stmt.With != nil || stmt.Correlation != nil || len(stmt.From) == 0 {
		return false
	}
	// Only safe when all joins are INNER / CROSS and there is no outer join
	// or HAVING COUNT(*)=0 style empty-group survival.
	if stmt.Having != nil || len(stmt.GroupBy) == 0 && coordinatorSelectHasAggregate(stmt) {
		return false
	}
	for i := 1; i < len(stmt.From); i++ {
		if stmt.From[i].Join != sqlast.JoinInner && stmt.From[i].Join != sqlast.JoinCross {
			return false
		}
	}
	eq := queryplanner.NewEquivClasses()
	var colIDs bytemap.Table[queryplanner.ColumnID]
	var stackKey [128]byte
	keyBuf := stackKey[:0]
	nextID := queryplanner.ColumnID(1)
	internCol := func(path *sqlast.PathExpr) (queryplanner.ColumnID, bool) {
		if path == nil || path.MergedUsing != 0 || len(path.Segments) == 0 {
			return 0, false
		}
		keyBuf = strconv.AppendInt(keyBuf[:0], int64(path.Source), 10)
		keyBuf = append(keyBuf, ':')
		keyBuf = path.AppendPointer(keyBuf)
		if id, ok := colIDs.Get(keyBuf); ok {
			return id, true
		}
		id := nextID
		nextID++
		colIDs.Put(keyBuf, id)
		return id, true
	}
	for i := 1; i < len(stmt.From); i++ {
		if stmt.From[i].On == nil {
			continue
		}
		for _, k := range stmt.From[i].On.Keys {
			if (k.Left != nil && requiresSemanticComparison(k.Left.Type)) ||
				(k.Right != nil && requiresSemanticComparison(k.Right.Type)) {
				continue
			}
			l, okL := internCol(k.Left)
			r, okR := internCol(k.Right)
			if okL && okR {
				eq.AddEquality(l, r)
			}
		}
	}
	var walk func(*sqlast.Expr)
	walk = func(e *sqlast.Expr) {
		if e == nil {
			return
		}
		if e.Kind == sqlast.ExprAnd {
			for _, kid := range e.Kids {
				walk(kid)
			}
			return
		}
		if key, val, ok := sqlast.NullSafeEqualityPathOperand(e); ok {
			if val.Kind == sqlast.OperandNull || requiresSemanticComparison(key.Type) {
				return
			}
			id, ok := internCol(key)
			if !ok {
				return
			}
			if valJSON, ok := operandCanonicalJSON(val, args); ok {
				eq.AddConstant(id, valJSON)
			}
			return
		}
		if e.Kind != sqlast.ExprCompare || e.Op != sqlast.OpEq || e.Negated || e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil {
			return
		}
		if (e.Path != nil && requiresSemanticComparison(e.Path.Type)) ||
			(e.RightPath != nil && requiresSemanticComparison(e.RightPath.Type)) {
			return
		}
		if e.RightPath != nil {
			l, okL := internCol(e.Path)
			r, okR := internCol(e.RightPath)
			if okL && okR {
				eq.AddEquality(l, r)
			}
			return
		}
		id, ok := internCol(e.Path)
		if !ok {
			return
		}
		if valJSON, ok := operandCanonicalJSON(e.Value, args); ok {
			eq.AddConstant(id, valJSON)
		}
	}
	walk(stmt.Where)
	return eq.Contradictory()
}

func coordinatorSelectHasAggregate(stmt *sqlast.SelectStmt) bool {
	if stmt == nil {
		return false
	}
	for _, c := range stmt.Columns {
		if c.Agg != sqlast.AggNone {
			return true
		}
	}
	return false
}

// Use the same numeric spelling for contradiction checks and shard predicates.
// SQL and JSON numbers already carry their own text and are handled separately.
func coordinatorNumberText(arg any) (string, bool) {
	switch v := arg.(type) {
	case int:
		return strconv.Itoa(v), true
	case int8:
		return strconv.FormatInt(int64(v), 10), true
	case int16:
		return strconv.FormatInt(int64(v), 10), true
	case int32:
		return strconv.FormatInt(int64(v), 10), true
	case int64:
		return strconv.FormatInt(v, 10), true
	case *int64:
		if v == nil {
			return "", false
		}
		return strconv.FormatInt(*v, 10), true
	case uint:
		return strconv.FormatUint(uint64(v), 10), true
	case uint8:
		return strconv.FormatUint(uint64(v), 10), true
	case uint16:
		return strconv.FormatUint(uint64(v), 10), true
	case uint32:
		return strconv.FormatUint(uint64(v), 10), true
	case uint64:
		return strconv.FormatUint(v, 10), true
	case float32:
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", false
		}
		return strconv.FormatFloat(f, 'g', -1, 32), true
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return "", false
		}
		return strconv.FormatFloat(v, 'g', -1, 64), true
	case *float64:
		if v == nil || math.IsNaN(*v) || math.IsInf(*v, 0) {
			return "", false
		}
		return strconv.FormatFloat(*v, 'g', -1, 64), true
	}
	return "", false
}

func operandCanonicalJSON(op sqlast.Operand, args []any) (string, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		s, err := queryplanner.CanonicalStatisticString(op.Text)
		return s, err == nil
	case sqlast.OperandNumber:
		s, err := queryplanner.CanonicalScalarJSON(op.Text)
		return s, err == nil && s != "null"
	case sqlast.OperandBool:
		return strconv.FormatBool(op.Bool), true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return "", false
		}
		switch v := args[op.Ordinal].(type) {
		case string:
			s, err := queryplanner.CanonicalStatisticString(v)
			return s, err == nil
		case *string:
			if v == nil {
				return "", false
			}
			s, err := queryplanner.CanonicalStatisticString(*v)
			return s, err == nil
		case []byte:
			encoded, err := queryplanner.AppendCanonicalStatisticStringBytes(nil, v)
			return string(encoded), err == nil
		case bool:
			return strconv.FormatBool(v), true
		case *bool:
			if v == nil {
				return "", false
			}
			return strconv.FormatBool(*v), true
		case query.Number:
			s, err := queryplanner.CanonicalScalarJSON(string(v))
			return s, err == nil && s != "null"
		case *query.Number:
			if v == nil {
				return "", false
			}
			s, err := queryplanner.CanonicalScalarJSON(string(*v))
			return s, err == nil && s != "null"
		case vibejson.RawValue:
			encoded, err := queryplanner.AppendCanonicalScalarJSON(nil, v.Src)
			if err != nil || bytes.Equal(encoded, []byte("null")) {
				return "", false
			}
			return string(encoded), true
		default:
			spelling, ok := coordinatorNumberText(v)
			if !ok {
				return "", false
			}
			s, err := queryplanner.CanonicalScalarJSON(spelling)
			return s, err == nil
		}
	}
	return "", false
}

type coordinatorTableFilter struct {
	table  string
	filter coordinatorLocalFilter
}

func lookupCoordinatorLocalFilter(filters []coordinatorTableFilter, table string) (coordinatorLocalFilter, bool) {
	for i := range filters {
		if filters[i].table == table {
			return filters[i].filter, true
		}
	}
	return coordinatorLocalFilter{}, false
}

type coordinatorTableCount struct {
	table string
	count uint32
}

type coordinatorTableCounter struct {
	fast     [8]coordinatorTableCount
	n        int
	overflow bytemap.Table[uint32]
}

func (c *coordinatorTableCounter) add(name string) {
	if c.overflow.Len() > 0 {
		if p, ok := c.overflow.GetPtrString(name); ok {
			*p++
		} else {
			c.overflow.PutString(name, 1)
		}
		return
	}
	for i := range c.n {
		if c.fast[i].table == name {
			c.fast[i].count++
			return
		}
	}
	if c.n < len(c.fast) {
		c.fast[c.n] = coordinatorTableCount{table: name, count: 1}
		c.n++
		return
	}
	c.overflow.Reserve(len(c.fast) * 2)
	for i := range c.n {
		c.overflow.PutString(c.fast[i].table, c.fast[i].count)
	}
	c.overflow.PutString(name, 1)
}

func (c *coordinatorTableCounter) get(name string) uint32 {
	if c.overflow.Len() > 0 {
		v, _ := c.overflow.GetString(name)
		return v
	}
	for i := range c.n {
		if c.fast[i].table == name {
			return c.fast[i].count
		}
	}
	return 0
}

func coordinatorCountTableRefsInto(root *sqlast.SelectStmt, counts *coordinatorTableCounter) {
	_ = sqlast.WalkSelectStatements(root, func(s *sqlast.SelectStmt) error {
		for i := range s.From {
			if s.From[i].Kind == sqlast.RelationTable {
				counts.add(s.From[i].Name)
			}
		}
		return nil
	})
}

// coordinatorLocalSourceFilters extracts provably safe single-table conjunctive
// local predicates (including range, inequality, IN, IS NULL / IS NOT NULL, and
// equivalence-class / directional LEFT JOIN constant equalities) for direct
// shard pushdown. Tables that appear more than once anywhere in the statement
// (including self-joins and nested subqueries), sit on the nullable side of an
// outer join, or participate in CTEs/set ops/correlations are conservatively
// skipped.
func coordinatorLocalSourceFilters(stmt *sqlast.SelectStmt, args []any) ([]coordinatorTableFilter, bytemap.Set) {
	if stmt == nil || stmt.Set != nil || stmt.With != nil || stmt.Correlation != nil || stmt.Where == nil || len(stmt.From) == 0 {
		return nil, bytemap.Set{}
	}
	// Count occurrences of every physical table across the entire statement
	// (including nested subqueries) and identify outer-nullable sources.
	var tableCount coordinatorTableCounter
	coordinatorCountTableRefsInto(stmt, &tableCount)
	var nullableFast [8]bool
	var nullable []bool
	if len(stmt.From) <= len(nullableFast) {
		nullable = nullableFast[:len(stmt.From)]
	} else {
		nullable = make([]bool, len(stmt.From))
	}
	hasRightOrFull := false
	for i, ref := range stmt.From {
		if ref.Kind != sqlast.RelationTable || ref.Query != nil {
			return nil, bytemap.Set{}
		}
		if i > 0 {
			switch ref.Join {
			case sqlast.JoinLeft:
				nullable[i] = true
			case sqlast.JoinRight:
				hasRightOrFull = true
				for prev := 0; prev < i; prev++ {
					nullable[prev] = true
				}
			case sqlast.JoinFull:
				hasRightOrFull = true
				for prev := 0; prev <= i; prev++ {
					nullable[prev] = true
				}
			}
		}
	}

	type builder struct {
		table   string
		clauses []string
		params  []shardservice.Param
	}
	type constEntry struct {
		src   int
		col   string
		param shardservice.Param
	}
	var bFast [4]builder
	builders := bFast[:0]
	var byTableIdx bytemap.Table[uint32]
	var seenEqBuf [8][64]byte
	var seenEqLens [8]int
	var seenEqN int
	var seenEq bytemap.Set
	var eqKeyBuf [128]byte
	var srcColBuf [128]byte
	var cFast [8]constEntry
	consts := cFast[:0]
	var constIdx bytemap.Table[uint32]
	var pushedFast [8]bool
	var unpushedFast [8]bool
	var hasPushedDirect, unpushedLocal []bool
	if len(stmt.From) <= len(pushedFast) {
		hasPushedDirect = pushedFast[:len(stmt.From)]
		unpushedLocal = unpushedFast[:len(stmt.From)]
	} else {
		hasPushedDirect = make([]bool, len(stmt.From))
		unpushedLocal = make([]bool, len(stmt.From))
	}

	tableIsUnique := func(table string) bool {
		return tableCount.get(table) == 1
	}
	markEqSeen := func(kb []byte) bool {
		if seenEq.Len() > 0 {
			return seenEq.Add(kb)
		}
		for i := range seenEqN {
			if seenEqLens[i] == len(kb) && string(seenEqBuf[i][:seenEqLens[i]]) == string(kb) {
				return false
			}
		}
		if seenEqN < len(seenEqBuf) && len(kb) <= len(seenEqBuf[0]) {
			copy(seenEqBuf[seenEqN][:], kb)
			seenEqLens[seenEqN] = len(kb)
			seenEqN++
			return true
		}
		seenEq.Reserve(seenEqN*2 + 4)
		for i := range seenEqN {
			seenEq.Add(seenEqBuf[i][:seenEqLens[i]])
		}
		return seenEq.Add(kb)
	}
	putConst := func(src int, col string, param shardservice.Param) {
		if constIdx.Len() > 0 {
			kb := binary.LittleEndian.AppendUint32(srcColBuf[:0], uint32(src))
			kb = append(kb, col...)
			if idx, ok := constIdx.Get(kb); ok {
				consts[idx].param = param
				return
			}
			idx := uint32(len(consts))
			consts = append(consts, constEntry{src: src, col: col, param: param})
			constIdx.Put(kb, idx)
			return
		}
		for i := range consts {
			if consts[i].src == src && consts[i].col == col {
				consts[i].param = param
				return
			}
		}
		consts = append(consts, constEntry{src: src, col: col, param: param})
		if len(consts) >= 16 {
			constIdx.Reserve(len(consts) * 2)
			for i := range consts {
				kb := binary.LittleEndian.AppendUint32(srcColBuf[:0], uint32(consts[i].src))
				kb = append(kb, consts[i].col...)
				constIdx.Put(kb, uint32(i))
			}
		}
	}
	getConst := func(src int, col string) (shardservice.Param, bool) {
		if len(consts) == 0 {
			return shardservice.Param{}, false
		}
		if constIdx.Len() > 0 {
			kb := binary.LittleEndian.AppendUint32(srcColBuf[:0], uint32(src))
			kb = append(kb, col...)
			if idx, ok := constIdx.Get(kb); ok {
				return consts[idx].param, true
			}
			return shardservice.Param{}, false
		}
		for i := range consts {
			if consts[i].src == src && consts[i].col == col {
				return consts[i].param, true
			}
		}
		return shardservice.Param{}, false
	}
	addClause := func(table, clause string, params []shardservice.Param) {
		var b *builder
		if byTableIdx.Len() > 0 {
			if idx, ok := byTableIdx.GetString(table); ok {
				b = &builders[idx]
			} else {
				idx = uint32(len(builders))
				builders = append(builders, builder{table: table})
				byTableIdx.PutString(table, idx)
				b = &builders[idx]
			}
		} else {
			for i := range builders {
				if builders[i].table == table {
					b = &builders[i]
					break
				}
			}
			if b == nil {
				builders = append(builders, builder{table: table})
				if len(builders) >= 16 {
					byTableIdx.Reserve(len(builders) * 2)
					for i := range builders {
						byTableIdx.PutString(builders[i].table, uint32(i))
					}
				}
				b = &builders[len(builders)-1]
			}
		}
		b.clauses = append(b.clauses, clause)
		b.params = append(b.params, params...)
	}
	addEqConst := func(src int, colKey string, param shardservice.Param, recordDirect bool) {
		if src < 0 || src >= len(stmt.From) || !isSafeProjectedColumnName(colKey) {
			return
		}
		table := stmt.From[src].Name
		if !tableIsUnique(table) {
			return
		}
		kb := append(eqKeyBuf[:0], table...)
		kb = append(kb, 0)
		kb = append(kb, colKey...)
		kb = append(kb, 0, byte(param.Kind))
		if param.Bool {
			kb = append(kb, 1)
		} else {
			kb = append(kb, 0)
		}
		kb = append(kb, param.Bytes...)
		if !markEqSeen(kb) {
			return
		}
		addClause(table, quoteSQLIdentifier(colKey)+" = ?", []shardservice.Param{param})
		if recordDirect {
			hasPushedDirect[src] = true
		}
	}

	markUnpushed := func(e *sqlast.Expr) {
		if s, ok := coordinatorExprSingleSource(e, len(stmt.From)); ok {
			unpushedLocal[s] = true
		}
	}

	var visit func(*sqlast.Expr)
	visit = func(e *sqlast.Expr) {
		if e == nil {
			return
		}
		if e.Kind == sqlast.ExprAnd {
			for _, kid := range e.Kids {
				visit(kid)
			}
			return
		}
		if e.Path == nil || e.Path.MergedUsing != 0 || len(e.Path.Segments) != 1 || e.Path.Segments[0].IsIndex ||
			e.RightPath != nil || e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil {
			markUnpushed(e)
			return
		}
		src := e.Path.Source
		if src < 0 || src >= len(stmt.From) || nullable[src] {
			markUnpushed(e)
			return
		}
		colKey := e.Path.Segments[0].Key
		if !isSafeProjectedColumnName(colKey) {
			markUnpushed(e)
			return
		}
		table := stmt.From[src].Name
		if !tableIsUnique(table) {
			markUnpushed(e)
			return
		}
		col := quoteSQLIdentifier(colKey)
		var clause string
		var params []shardservice.Param

		switch e.Kind {
		case sqlast.ExprCompare:
			if e.Negated || requiresSemanticComparison(e.Path.Type) {
				markUnpushed(e)
				return
			}
			opSQL, ok := sqlCmpOpText(e.Op)
			if !ok {
				markUnpushed(e)
				return
			}
			param, ok := operandToShardParam(e.Value, args)
			if !ok {
				markUnpushed(e)
				return
			}
			if e.Op == sqlast.OpEq {
				putConst(src, colKey, param)
				addEqConst(src, colKey, param, true)
				return
			}
			clause = col + " " + opSQL + " ?"
			params = []shardservice.Param{param}
		case sqlast.ExprIsNull:
			if e.Negated {
				clause = col + " IS NOT NULL"
			} else {
				clause = col + " IS NULL"
			}
		case sqlast.ExprIn:
			if e.Negated || len(e.List) == 0 || requiresSemanticComparison(e.Path.Type) {
				markUnpushed(e)
				return
			}
			var sb strings.Builder
			sb.WriteString(col)
			sb.WriteString(" IN (")
			for i, item := range e.List {
				param, ok := operandToShardParam(item, args)
				if !ok {
					markUnpushed(e)
					return
				}
				if i > 0 {
					sb.WriteByte(',')
				}
				sb.WriteByte('?')
				params = append(params, param)
			}
			sb.WriteByte(')')
			clause = sb.String()
		default:
			markUnpushed(e)
			return
		}
		addClause(table, clause, params)
		hasPushedDirect[src] = true
	}
	visit(stmt.Where)

	// Propagate conjunctive constant equalities across INNER equijoins (via
	// EquivClasses) and directionally across LEFT JOIN ON keys (from preserved
	// non-nullable left inputs to right inputs when no RIGHT/FULL join follows).
	if len(stmt.From) > 1 {
		implied := coordinatorImpliedConstantPredicates(stmt, []coordinatorPredicate{{expr: stmt.Where, base: 0}}, args)
		for _, ic := range implied {
			e := ic.expr
			if e == nil || e.Path == nil || e.Path.MergedUsing != 0 ||
				len(e.Path.Segments) != 1 || e.Path.Segments[0].IsIndex {
				continue
			}
			src := e.Path.Source
			if src < 0 || src >= len(stmt.From) || nullable[src] {
				continue
			}
			param, ok := operandToShardParam(e.Value, args)
			if !ok {
				continue
			}
			colKey := e.Path.Segments[0].Key
			putConst(src, colKey, param)
			addEqConst(src, colKey, param, false)
		}
		if !hasRightOrFull && len(consts) > 0 {
			for i := 1; i < len(stmt.From); i++ {
				ref := stmt.From[i]
				if (ref.Join != sqlast.JoinInner && ref.Join != sqlast.JoinLeft) || ref.On == nil {
					continue
				}
				for _, k := range ref.On.Keys {
					if k.Left == nil || k.Right == nil ||
						k.Left.MergedUsing != 0 || k.Right.MergedUsing != 0 ||
						len(k.Left.Segments) != 1 || len(k.Right.Segments) != 1 ||
						k.Left.Segments[0].IsIndex || k.Right.Segments[0].IsIndex ||
						requiresSemanticComparison(k.Left.Type) || requiresSemanticComparison(k.Right.Type) {
						continue
					}
					if param, ok := getConst(k.Left.Source, k.Left.Segments[0].Key); ok {
						rCol := k.Right.Segments[0].Key
						putConst(k.Right.Source, rCol, param)
						addEqConst(k.Right.Source, rCol, param, false)
					}
				}
			}
		}
	}

	if len(builders) == 0 {
		return nil, bytemap.Set{}
	}
	out := make([]coordinatorTableFilter, len(builders))
	for i := range builders {
		b := &builders[i]
		out[i] = coordinatorTableFilter{
			table: b.table,
			filter: coordinatorLocalFilter{
				sql:    strings.Join(b.clauses, " AND "),
				params: b.params,
			},
		}
	}
	var fullyFiltered bytemap.Set
	for i, ref := range stmt.From {
		if !nullable[i] && tableIsUnique(ref.Name) && hasPushedDirect[i] && !unpushedLocal[i] {
			fullyFiltered.AddString(ref.Name)
		}
	}
	return out, fullyFiltered
}

// coordinatorExprSingleSource reports whether e references paths from exactly
// one FROM source (and contains no subqueries).
func coordinatorExprSingleSource(e *sqlast.Expr, numSources int) (int, bool) {
	if e == nil || numSources <= 0 {
		return -1, false
	}
	found := -1
	valid := true
	var walkExpr func(*sqlast.Expr)
	var walkScalar func(*sqlast.ScalarExpr)
	notePath := func(p *sqlast.PathExpr) {
		if p == nil || !valid {
			return
		}
		if p.MergedUsing != 0 || p.Source < 0 || p.Source >= numSources {
			valid = false
			return
		}
		if found == -1 {
			found = p.Source
		} else if found != p.Source {
			valid = false
		}
	}
	walkScalar = func(s *sqlast.ScalarExpr) {
		if s == nil || !valid {
			return
		}
		notePath(s.Path)
		walkScalar(s.Left)
		walkScalar(s.Right)
		walkScalar(s.Else)
		for _, arm := range s.Whens {
			walkExpr(arm.Predicate)
			walkScalar(arm.Match)
			walkScalar(arm.Result)
		}
	}
	walkExpr = func(x *sqlast.Expr) {
		if x == nil || !valid {
			return
		}
		if x.Subquery != nil {
			valid = false
			return
		}
		notePath(x.Path)
		notePath(x.RightPath)
		walkScalar(x.ScalarLeft)
		walkScalar(x.ScalarRight)
		for _, kid := range x.Kids {
			walkExpr(kid)
		}
	}
	walkExpr(e)
	if !valid || found < 0 {
		return -1, false
	}
	return found, true
}

func sqlCmpOpText(op sqlast.CmpOp) (string, bool) {
	switch op {
	case sqlast.OpEq:
		return "=", true
	case sqlast.OpNe:
		return "!=", true
	case sqlast.OpLt:
		return "<", true
	case sqlast.OpLe:
		return "<=", true
	case sqlast.OpGt:
		return ">", true
	case sqlast.OpGe:
		return ">=", true
	default:
		return "", false
	}
}

func operandToShardParam(op sqlast.Operand, args []any) (shardservice.Param, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		return shardservice.StringParam(op.Text), true
	case sqlast.OperandNumber:
		return shardservice.NumberParam(op.Text), true
	case sqlast.OperandBool:
		return shardservice.BoolParam(op.Bool), true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return shardservice.Param{}, false
		}
		switch v := args[op.Ordinal].(type) {
		case string:
			return shardservice.StringParam(v), true
		case *string:
			if v == nil {
				return shardservice.Param{}, false
			}
			return shardservice.StringParam(*v), true
		case []byte:
			return shardservice.StringParam(string(v)), true
		case bool:
			return shardservice.BoolParam(v), true
		case *bool:
			if v == nil {
				return shardservice.Param{}, false
			}
			return shardservice.BoolParam(*v), true
		case query.Number:
			raw := vibejson.RawValue{Src: byteview.Bytes(string(v))}
			spelling, ok := raw.NumberBytes()
			if !ok {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(string(spelling)), true
		case *query.Number:
			if v == nil {
				return shardservice.Param{}, false
			}
			raw := vibejson.RawValue{Src: byteview.Bytes(string(*v))}
			spelling, ok := raw.NumberBytes()
			if !ok {
				return shardservice.Param{}, false
			}
			return shardservice.NumberParam(string(spelling)), true
		case vibejson.RawValue:
			if spelling, ok := v.NumberBytes(); ok {
				return shardservice.NumberParam(string(spelling)), true
			}
			canonical, err := queryplanner.AppendCanonicalScalarJSON(nil, v.Src)
			if err != nil {
				return shardservice.Param{}, false
			}
			switch {
			case bytes.Equal(canonical, []byte("true")):
				return shardservice.BoolParam(true), true
			case bytes.Equal(canonical, []byte("false")):
				return shardservice.BoolParam(false), true
			case len(canonical) >= 2 && canonical[0] == '"':
				var text string
				if err := vibejson.Unmarshal(canonical, &text); err == nil {
					return shardservice.StringParam(text), true
				}
			}
		default:
			spelling, ok := coordinatorNumberText(v)
			if ok {
				return shardservice.NumberParam(spelling), true
			}
		}
	}
	return shardservice.Param{}, false
}
