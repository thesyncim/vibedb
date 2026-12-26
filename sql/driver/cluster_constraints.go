package driver

import (
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	vibesql "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ClusterForeignKey describes a 1-to-4-column FOREIGN KEY declared on a
// replicated cluster table.
type ClusterForeignKey struct {
	Name       string
	Columns    []string
	Pointers   []string
	RefTable   string
	RefColumns []string
	OnDelete   vibesql.ReferentialAction
	OnUpdate   vibesql.ReferentialAction
}

// ClusterTableConstraints holds compiled DEFAULT, SERIAL/IDENTITY, GENERATED
// ALWAYS AS (...) STORED, CHECK, and FOREIGN KEY metadata for a replicated
// cluster table's CREATE TABLE declaration.
type ClusterTableConstraints struct {
	meta          *tableMeta
	schema        *store.Schema
	hasDefault    bool
	hasIdentity   bool
	hasGenerated  bool
	hasCheck      bool
	hasJSONCols   bool
	hasTypedCols  bool
	hasSeqDefault bool        // explicit DEFAULT calling nextval(...)
	identitySeqs  bytemap.Set // SERIAL/IDENTITY implicit sequence names
	fks           []ClusterForeignKey
	writeRefusal  error               // see WriteRefusal
	autoPaths     map[string]struct{} // JSON pointers with DEFAULT or SERIAL/IDENTITY
}

// CompileClusterTableConstraints compiles all column DEFAULT, SERIAL/IDENTITY,
// GENERATED ALWAYS AS (...) STORED, column/table CHECK, and FOREIGN KEY
// constraints declared in createTableSQL. Tables without these clauses return
// (nil, nil) so callers incur zero overhead on the fast path.
func CompileClusterTableConstraints(createTableSQL string) (*ClusterTableConstraints, error) {
	if strings.TrimSpace(createTableSQL) == "" {
		return nil, nil
	}
	stmt, err := vibesql.ParseStatement(createTableSQL)
	if err != nil {
		return nil, err
	}
	if stmt == nil || stmt.Kind != vibesql.KindCreateTable || stmt.CreateTable == nil {
		return nil, nil
	}
	ct := stmt.CreateTable
	if len(ct.PrimaryKey) > maxClusterPrimaryKeyColumns {
		return nil, fmt.Errorf("%w: PRIMARY KEY on the cluster endpoint supports at most %d columns",
			ErrInvalidTableDefinition, maxClusterPrimaryKeyColumns)
	}
	var fields []schemaFieldMeta
	var checks, checkNames []string
	var fks []ClusterForeignKey
	var seenFKs bytemap.Set
	var fkSigBuf []byte
	addFK := func(fk ClusterForeignKey) {
		fkSigBuf = fkSigBuf[:0]
		fkSigBuf = append(fkSigBuf, fk.Name...)
		fkSigBuf = append(fkSigBuf, 0)
		for i, p := range fk.Pointers {
			if i > 0 {
				fkSigBuf = append(fkSigBuf, 1)
			}
			fkSigBuf = append(fkSigBuf, p...)
		}
		fkSigBuf = append(fkSigBuf, 0)
		fkSigBuf = append(fkSigBuf, fk.RefTable...)
		fkSigBuf = append(fkSigBuf, 0)
		for i, rc := range fk.RefColumns {
			if i > 0 {
				fkSigBuf = append(fkSigBuf, 1)
			}
			fkSigBuf = append(fkSigBuf, rc...)
		}
		fkSigBuf = append(fkSigBuf, 0)
		fkSigBuf = append(fkSigBuf, fk.OnDelete.String()...)
		fkSigBuf = append(fkSigBuf, 0)
		fkSigBuf = append(fkSigBuf, fk.OnUpdate.String()...)
		if !seenFKs.Add(fkSigBuf) {
			return
		}
		fks = append(fks, fk)
	}
	var autoPaths map[string]struct{}
	var identitySeqs bytemap.Set
	hasGenerated := false
	hasIdentity := false
	hasSeqDefault := false
	hasJSONCols := false
	hasTypedCols := false
	markAuto := func(ptr string) {
		if autoPaths == nil {
			autoPaths = make(map[string]struct{}, 2)
		}
		autoPaths[ptr] = struct{}{}
	}
	markIdentitySeq := func(seqName string) {
		identitySeqs.Add(byteview.Bytes(seqName))
	}
	for _, col := range ct.Columns {
		if col.Path != nil {
			ptr := string(col.Path.AppendPointer(nil))
			colName := strings.TrimPrefix(ptr, "/")
			var f schemaFieldMeta
			f.Path = ptr
			include := false
			if col.HasDefault && strings.TrimSpace(col.DefaultSQL) != "" {
				f.DefaultSQL = col.DefaultSQL
				if containsSQLFuncCallFold(col.DefaultSQL, "nextval") {
					hasSeqDefault = true
				}
				markAuto(ptr)
				include = true
			}
			if col.Serial != vibesql.SerialNone {
				seqName := ct.Table + "_" + colName + "_seq"
				f.IdentitySequence = seqName
				f.DefaultSQL = "nextval('" + escapeSQLSingleQuote(seqName) + "')"
				markIdentitySeq(seqName)
				hasIdentity = true
				markAuto(ptr)
				include = true
			} else if col.Identity != vibesql.IdentityNone {
				seqName := ct.Table + "_" + colName + "_seq"
				f.IdentitySequence = seqName
				markIdentitySeq(seqName)
				if col.Identity == vibesql.IdentityAlways {
					f.Identity = "always"
				} else {
					f.Identity = "by_default"
				}
				hasIdentity = true
				markAuto(ptr)
				include = true
			}
			if col.HasGenerated && strings.TrimSpace(col.GeneratedSQL) != "" {
				f.GeneratedExpr = col.GeneratedSQL
				hasGenerated = true
				include = true
			}
			trimmedSQLType := strings.TrimSpace(col.SQLType)
			if sota5EqFoldASCII(trimmedSQLType, "JSON") {
				f.SQLType = "JSON"
				hasJSONCols = true
				include = true
			} else if sota5EqFoldASCII(trimmedSQLType, "JSONB") {
				f.SQLType = "JSONB"
				hasJSONCols = true
				include = true
			}
			if kind, _ := classifyTypedSQLType(trimmedSQLType); kind != typedNone {
				f.SQLType = sota5ToUpperASCIIFast(strings.TrimSpace(vibesql.ClusterColumnSQLType(&col)))
				hasTypedCols = true
				include = true
			} else if trimmedSQLType == "" {
				// TEXT and BOOLEAN are declared by their JSON type alone.
				switch col.Type &^ vibesql.TypeNull {
				case vibesql.TypeString:
					f.Types = uint16(store.SchemaString | store.SchemaNull)
					hasTypedCols, include = true, true
				case vibesql.TypeBool:
					f.Types = uint16(store.SchemaBool | store.SchemaNull)
					hasTypedCols, include = true, true
				}
			}
			if include {
				fields = append(fields, f)
			}
			if col.ForeignKey != nil {
				addFK(clusterFKFromDef(ct.Table, []string{colName}, []string{ptr}, col.ForeignKey))
			} else if col.References != "" {
				addFK(ClusterForeignKey{
					Name:     ct.Table + "_" + colName + "_fkey",
					Columns:  []string{colName},
					Pointers: []string{ptr},
					RefTable: col.References,
				})
			}
		}
		if strings.TrimSpace(col.CheckSQL) != "" {
			checks, checkNames = append(checks, col.CheckSQL), append(checkNames, col.CheckName)
		}
	}
	for _, fkDef := range ct.ForeignKeys {
		if len(fkDef.Columns) >= 1 && len(fkDef.Columns) <= 4 {
			cols := make([]string, 0, len(fkDef.Columns))
			ptrs := make([]string, 0, len(fkDef.Columns))
			valid := true
			for _, colPath := range fkDef.Columns {
				if colPath == nil {
					valid = false
					break
				}
				ptr := string(colPath.AppendPointer(nil))
				ptrs = append(ptrs, ptr)
				cols = append(cols, strings.TrimPrefix(ptr, "/"))
			}
			if valid {
				addFK(clusterFKFromDef(ct.Table, cols, ptrs, &fkDef))
			}
		}
	}
	triggers, err := ReplicatedDeclaredTriggers(ct)
	if err != nil {
		return nil, err
	}
	for i, chkSQL := range ct.CheckSQLs {
		if i < len(ct.CheckNames) && strings.HasPrefix(ct.CheckNames[i], ReplicatedTriggerPrefix) {
			continue
		}
		if strings.TrimSpace(chkSQL) != "" {
			name := ""
			if i < len(ct.CheckNames) {
				name = ct.CheckNames[i]
			}
			checks, checkNames = append(checks, chkSQL), append(checkNames, name)
		}
	}
	var compiledSchema *store.Schema
	if ct.AsQuery == nil && len(ct.Columns) > 0 && len(ct.PrimaryKey) > 0 {
		if prepared, prepErr := query.PrepareParsedDML(createTableSQL, stmt); prepErr == nil {
			if def, lowErr := prepared.LowerTable(); lowErr == nil {
				compiledSchema = def.Schema
			}
			prepared.Release()
		}
	}
	if len(triggers) > 0 {
		if err := validateReplicatedTriggers(&tableMeta{Schema: schemaMetaFrom(compiledSchema), Triggers: triggers, Columnar: sota5EqFoldASCII(ct.AccessMethod, "columnar")}); err != nil {
			return nil, err
		}
	}
	if len(fields) == 0 && len(checks) == 0 && len(fks) == 0 && compiledSchema == nil {
		return nil, nil
	}
	meta := &tableMeta{Checks: checks, CheckNames: checkNames, Triggers: triggers, Columnar: sota5EqFoldASCII(ct.AccessMethod, "columnar")}
	// The catalog describes user keys. Physical shard descriptors instead
	// use an encoded storage key, which cannot validate a transition join.
	if len(triggers) > 0 && len(ct.PrimaryKey) == 1 && ct.PrimaryKey[0] != nil {
		meta.PrimaryKey = string(ct.PrimaryKey[0].AppendPointer(nil))
	}
	if len(fields) != 0 {
		meta.Schema = &schemaMeta{Fields: fields}
	}
	// Pre-compile once at catalog snapshot load so steady-state writes are warm.
	cc := meta.compiledConstraintsFor()
	var writeRefusal error
	for i := range cc.defaults {
		if cc.defaults[i].runner.compileErr != nil {
			return nil, fmt.Errorf("vibedb: compile DEFAULT (%s): %w", cc.defaults[i].defaultSQL, cc.defaults[i].runner.compileErr)
		}
	}
	for i := range cc.checks {
		// A stored rule with a relative literal must not stop the catalog
		// from loading. It refuses writes instead; see errRelativeLiteral.
		if cc.checks[i].runner.compileErr == nil {
			continue
		}
		err := meta.checkCompileError(i, &cc.checks[i])
		if !errors.Is(err, errRelativeLiteral) {
			return nil, err
		}
		if writeRefusal == nil {
			writeRefusal = err
		}
	}
	return &ClusterTableConstraints{
		meta:          meta,
		schema:        compiledSchema,
		hasDefault:    len(cc.defaults) != 0,
		hasIdentity:   hasIdentity,
		hasGenerated:  hasGenerated,
		hasCheck:      len(cc.checks) != 0,
		hasJSONCols:   hasJSONCols,
		hasTypedCols:  hasTypedCols,
		hasSeqDefault: hasSeqDefault,
		identitySeqs:  identitySeqs,
		fks:           fks,
		writeRefusal:  writeRefusal,
		autoPaths:     autoPaths,
	}, nil
}

func clusterFKFromDef(table string, cols, ptrs []string, def *vibesql.ForeignKeyDef) ClusterForeignKey {
	name := def.Name
	if name == "" {
		name = table + "_" + strings.Join(cols, "_") + "_fkey"
	}
	var refCols []string
	if len(def.RefColumns) > 0 {
		refCols = make([]string, 0, len(def.RefColumns))
		for _, p := range def.RefColumns {
			if p != nil {
				refCols = append(refCols, strings.TrimPrefix(string(p.AppendPointer(nil)), "/"))
			}
		}
	}
	return ClusterForeignKey{
		Name:       name,
		Columns:    cols,
		Pointers:   ptrs,
		RefTable:   def.RefTable,
		RefColumns: refCols,
		OnDelete:   def.OnDelete,
		OnUpdate:   def.OnUpdate,
	}
}

// WriteRefusal is the error every INSERT and UPDATE of the table gets while a
// stored rule cannot be evaluated, or nil.
func (c *ClusterTableConstraints) WriteRefusal() error {
	if c == nil {
		return nil
	}
	return c.writeRefusal
}

// HasDefaults reports whether the table declares at least one column DEFAULT,
// SERIAL/IDENTITY, GENERATED ALWAYS AS (...) STORED, JSON/JSONB, or
// TIMESTAMP/TIMESTAMPTZ column that must be materialized or coerced on INSERT.
func (c *ClusterTableConstraints) HasDefaults() bool {
	return c != nil && (c.hasDefault || c.hasIdentity || c.hasGenerated || c.hasJSONCols || c.hasTypedCols)
}

// HasIdentity reports whether the table declares a SERIAL or IDENTITY column.
func (c *ClusterTableConstraints) HasIdentity() bool {
	return c != nil && c.hasIdentity
}

// HasAutoValueFor reports whether the given RFC 6901 pointer (e.g. "/id") has
// a DEFAULT, SERIAL, or IDENTITY value that can populate an omitted column.
func (c *ClusterTableConstraints) HasAutoValueFor(pointer string) bool {
	if c == nil || len(c.autoPaths) == 0 {
		return false
	}
	_, ok := c.autoPaths[pointer]
	return ok
}

// ForeignKeys returns all declared FOREIGN KEY constraints.
func (c *ClusterTableConstraints) ForeignKeys() []ClusterForeignKey {
	if c == nil {
		return nil
	}
	return c.fks
}

// HasGenerated reports whether the table declares at least one GENERATED ALWAYS
// AS (...) STORED column.
func (c *ClusterTableConstraints) HasGenerated() bool {
	return c != nil && c.hasGenerated
}

// HasJSONColumns reports whether the table declares at least one JSON or JSONB column.
func (c *ClusterTableConstraints) HasJSONColumns() bool {
	return c != nil && c.hasJSONCols
}

// IsJSONColumn reports whether colName is declared as JSON or JSONB on the table.
func (c *ClusterTableConstraints) IsJSONColumn(colName string) bool {
	if c == nil || !c.hasJSONCols {
		return false
	}
	return isJSONColumn(c.meta, colName)
}

// CoerceJSONColumns unwraps single-quoted JSON object/array string literals
// written into declared JSON or JSONB columns into native JSON objects/arrays.
func (c *ClusterTableConstraints) CoerceJSONColumns(document []byte, maxDocumentBytes int) ([]byte, error) {
	if c == nil || !c.hasJSONCols {
		return document, nil
	}
	return coerceJSONColumns(document, c.meta, maxDocumentBytes)
}

// HasTypedColumns reports whether the table declares at least one column
// that an assigned value may have to be converted for.
func (c *ClusterTableConstraints) HasTypedColumns() bool {
	return c != nil && c.hasTypedCols
}

// CoerceTypedColumns validates typed columns and stores each value's
// PostgreSQL output spelling.
func (c *ClusterTableConstraints) CoerceTypedColumns(document []byte, maxDocumentBytes int) ([]byte, error) {
	if c == nil || !c.hasTypedCols {
		return document, nil
	}
	return coerceTypedColumns(document, c.meta, maxDocumentBytes)
}

// HasDeleteTriggers distinguishes DELETE from writes that supply NEW.
func (c *ClusterTableConstraints) HasDeleteTriggers() bool {
	return c != nil && hasDeleteTriggers(c.meta)
}

// HasTriggers reports whether the table declares a row trigger.
func (c *ClusterTableConstraints) HasTriggers() bool {
	return c != nil && c.meta != nil && len(c.meta.Triggers) != 0
}

// HasChecks includes both BEFORE validators and CHECK constraints.
func (c *ClusterTableConstraints) HasChecks() bool {
	return c != nil && c.hasCheck
}

// HasSchema reports whether the table declares a compiled column schema
// (NOT NULL and column type constraints).
func (c *ClusterTableConstraints) HasSchema() bool {
	return c != nil && c.schema != nil
}

// ValidateSchema validates document against the table's declared column types
// and NOT NULL constraints, returning *store.SchemaViolationError on failure.
func (c *ClusterTableConstraints) ValidateSchema(document []byte, maxDocumentBytes int) error {
	if c == nil || c.schema == nil {
		return nil
	}
	var tape []vibejson.IndexEntry
	return validateDocument(c.schema, document, maxDocumentBytes, &tape)
}

// ApplyDefaults injects declared column DEFAULT values and computes GENERATED
// ALWAYS AS (...) STORED columns into document on INSERT.
func (c *ClusterTableConstraints) ApplyDefaults(document []byte, maxDocumentBytes int) ([]byte, error) {
	return c.ApplyDefaultsWithIdentity(document, maxDocumentBytes, vibesql.InsertOverridingNone, ExprEnv{})
}

// ClusterIdentitySource is a session-scoped sequence provider that also
// names the cluster ID generator backing SERIAL and IDENTITY columns.
type ClusterIdentitySource interface {
	query.SequenceProvider
	ClusterIdentityGenerator() *ClusterIDGenerator
}

type clusterSeqDispatchProvider struct {
	identitySeqs *bytemap.Set
	idGen        query.SequenceProvider
	sequences    query.SequenceProvider
}

// ExpectRows passes on [sequence.Session.ExpectRows].
func (p *clusterSeqDispatchProvider) ExpectRows(n int) {
	if session, ok := p.sequences.(rowExpecter); ok {
		session.ExpectRows(n)
	}
}

func (p *clusterSeqDispatchProvider) NextVal(name string) (int64, error) {
	if p.identitySeqs != nil && p.identitySeqs.Has(byteview.Bytes(name)) && p.idGen != nil {
		return p.idGen.NextVal(name)
	}
	if p.sequences != nil {
		return p.sequences.NextVal(name)
	}
	return 0, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
}

func (p *clusterSeqDispatchProvider) CurrVal(name string) (int64, error) {
	if p.sequences != nil {
		return p.sequences.CurrVal(name)
	}
	return 0, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
}

func (p *clusterSeqDispatchProvider) SetVal(name string, value int64, isCalled bool) (int64, error) {
	if p.sequences != nil {
		return p.sequences.SetVal(name, value, isCalled)
	}
	return 0, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
}

func (p *clusterSeqDispatchProvider) LastVal() (int64, error) {
	if p.sequences != nil {
		return p.sequences.LastVal()
	}
	return 0, fmt.Errorf("%w: lastval is not yet defined in this session", ErrSequenceStateNotInitialized)
}

func (c *ClusterTableConstraints) resolveSequenceProvider(env ExprEnv) ExprEnv {
	switch seq := env.Sequences.(type) {
	case *ClusterIDGenerator:
		// The ID generator serves identity columns by itself; only explicit
		// nextval(...) defaults need the named-sequence provider.
		if seq == nil || !c.hasSeqDefault {
			return env
		}
		env.Sequences = &clusterSeqDispatchProvider{
			identitySeqs: &c.identitySeqs,
			idGen:        seq,
			sequences:    seq.boundSequences(),
		}
	case ClusterIdentitySource:
		// A session-scoped provider owns named sequences (and currval and
		// lastval); SERIAL and IDENTITY columns still draw from the
		// cluster's ID generator, exactly as autocommit statements do.
		idGen := seq.ClusterIdentityGenerator()
		if idGen == nil || c.identitySeqs.Len() == 0 {
			return env
		}
		env.Sequences = &clusterSeqDispatchProvider{
			identitySeqs: &c.identitySeqs,
			idGen:        idGen,
			sequences:    seq,
		}
	}
	return env
}

// ApplyDefaultsWithIdentity injects DEFAULT, SERIAL/IDENTITY (using
// env), and GENERATED ALWAYS AS (...) STORED values on INSERT,
// enforcing OVERRIDING SYSTEM VALUE on GENERATED ALWAYS AS IDENTITY columns.
func (c *ClusterTableConstraints) ApplyDefaultsWithIdentity(
	document []byte,
	maxDocumentBytes int,
	overriding vibesql.InsertOverriding,
	env ExprEnv,
) ([]byte, error) {
	if c == nil || (!c.hasDefault && !c.hasIdentity && !c.hasGenerated && !c.hasJSONCols && !c.hasTypedCols) {
		return document, nil
	}
	resolved := c.resolveSequenceProvider(env)
	return applyColumnDefaultsAndIdentity(document, c.meta, maxDocumentBytes, overriding, resolved)
}

// ApplyGenerated recomputes all GENERATED ALWAYS AS (...) STORED columns on
// document after an UPDATE (and coerces JSON/JSONB and timestamp string literals when present).
func (c *ClusterTableConstraints) ApplyGenerated(document []byte, maxDocumentBytes int) ([]byte, error) {
	if c == nil || (!c.hasGenerated && !c.hasJSONCols && !c.hasTypedCols) {
		return document, nil
	}
	return applyGeneratedColumns(document, c.meta, maxDocumentBytes, false)
}

// ValidateUpdateAssignments rejects explicit non-DEFAULT assignments to
// GENERATED ALWAYS AS (...) STORED columns with ErrGeneratedColumnWrite.
func (c *ClusterTableConstraints) ValidateUpdateAssignments(assignments []vibesql.UpdateAssignment) error {
	if c == nil || !c.hasGenerated {
		return nil
	}
	for i := range assignments {
		if isGeneratedColumn(c.meta, assignments[i].Column) && assignments[i].Value.Kind != vibesql.OperandDefault {
			return fmt.Errorf("%w: column %q", ErrGeneratedColumnWrite, assignments[i].Column)
		}
	}
	return nil
}

// ValidateCheck evaluates every declared CHECK constraint against document,
// returning ErrCheckViolation (SQLSTATE 23514) when any predicate evaluates to
// FALSE. clock is the statement's SQL clock.
func (c *ClusterTableConstraints) ValidateCheck(document []byte, clock query.Clock) error {
	if c == nil || !c.hasCheck {
		return nil
	}
	return validateAfterBeforeRow(c.meta, document, clock)
}

type dryRunSequenceProvider struct{}

func (dryRunSequenceProvider) NextVal(name string) (int64, error) {
	if strings.TrimSpace(name) == "" {
		return 0, fmt.Errorf("%w: empty sequence name", ErrInvalidSequenceDefinition)
	}
	return 1, nil
}

func (dryRunSequenceProvider) CurrVal(string) (int64, error) {
	return 0, fmt.Errorf("currval() is not supported in column DEFAULT")
}

func (dryRunSequenceProvider) SetVal(string, int64, bool) (int64, error) {
	return 0, fmt.Errorf("setval() is not supported in column DEFAULT")
}

func (dryRunSequenceProvider) LastVal() (int64, error) {
	return 0, fmt.Errorf("lastval() is not supported in column DEFAULT")
}

func isSeqFuncIdentByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '_'
}

func containsSQLFuncCall(lower, name string) bool {
	offset := 0
	for {
		idx := strings.Index(lower[offset:], name)
		if idx < 0 {
			return false
		}
		pos := offset + idx
		beforeOK := pos == 0 || !isSeqFuncIdentByte(lower[pos-1])
		after := pos + len(name)
		for after < len(lower) && (lower[after] == ' ' || lower[after] == '\t' || lower[after] == '\n' || lower[after] == '\r') {
			after++
		}
		if beforeOK && after < len(lower) && lower[after] == '(' {
			return true
		}
		offset = pos + len(name)
	}
}

func containsSQLFuncCallFold(src, name string) bool {
	if len(name) == 0 || len(src) < len(name) {
		return false
	}
	first := sota5ToLowerASCII(name[0])
	offset := 0
	for offset <= len(src)-len(name) {
		idx := -1
		for i := offset; i <= len(src)-len(name); i++ {
			if sota5ToLowerASCII(src[i]) != first {
				continue
			}
			matched := true
			for j := 1; j < len(name); j++ {
				if sota5ToLowerASCII(src[i+j]) != name[j] {
					matched = false
					break
				}
			}
			if matched {
				idx = i
				break
			}
		}
		if idx < 0 {
			return false
		}
		beforeOK := idx == 0 || !isSeqFuncIdentByte(sota5ToLowerASCII(src[idx-1]))
		after := idx + len(name)
		for after < len(src) && (src[after] == ' ' || src[after] == '\t' || src[after] == '\n' || src[after] == '\r') {
			after++
		}
		if beforeOK && after < len(src) && src[after] == '(' {
			return true
		}
		offset = idx + len(name)
	}
	return false
}

func validateClusterDefaultExpression(text string, pos int, column *vibesql.ColumnDef) error {
	refuse := func(reason string) error {
		return vibesql.NewFeatureNotSupportedError(text, pos, reason)
	}
	if column.Path == nil || len(column.Path.Segments) != 1 || column.Path.Segments[0].IsIndex {
		return refuse("nested column DEFAULT is not supported on the cluster endpoint")
	}
	defaultSQL := strings.TrimSpace(column.DefaultSQL)
	if defaultSQL == "" {
		return refuse("empty column DEFAULT is not supported on the cluster endpoint")
	}
	if containsSQLFuncCallFold(defaultSQL, "currval") ||
		containsSQLFuncCallFold(defaultSQL, "lastval") ||
		containsSQLFuncCallFold(defaultSQL, "setval") {
		return refuse("sequence-backed column DEFAULT (" + defaultSQL + ") is not supported on the cluster endpoint: only nextval() is supported in DEFAULT")
	}
	if _, ok := parseStaticDefaultLiteralJSON(defaultSQL); ok {
		return nil
	}
	var env ExprEnv
	if containsSQLFuncCallFold(defaultSQL, "nextval") {
		env.Sequences = dryRunSequenceProvider{}
	}
	if _, err := evalDefaultExpressionJSON(defaultSQL, 64*1024, env); err != nil {
		return refuse("column DEFAULT (" + defaultSQL + ") is not supported on the cluster endpoint: " + err.Error())
	}
	return nil
}

func validateClusterCheckExpression(text string, pos int, checkSQL string) error {
	trimmed := strings.TrimSpace(checkSQL)
	if trimmed == "" {
		return vibesql.NewFeatureNotSupportedError(text, pos, "empty CHECK constraint is not supported on the cluster endpoint")
	}
	stmt, err := query.PrepareStatement(checkQuery(trimmed))
	if err != nil {
		return vibesql.NewFeatureNotSupportedError(text, pos, "CHECK constraint ("+trimmed+") cannot be evaluated on the cluster endpoint: "+err.Error())
	}
	stmt.Release()
	return refuseLocalPredicate(text, pos, "CHECK constraint", trimmed, checkQuery(trimmed))
}

func validateClusterForeignKeyDef(text string, fk *vibesql.ForeignKeyDef) error {
	if fk == nil {
		return nil
	}
	refuse := func(reason string) error {
		return vibesql.NewFeatureNotSupportedError(text, fk.Pos, reason)
	}
	if len(fk.Columns) > 4 || len(fk.RefColumns) > 4 {
		return refuse("FOREIGN KEY constraints on the cluster endpoint support at most 4 columns")
	}
	if len(fk.RefColumns) > 0 && len(fk.Columns) > 0 && len(fk.Columns) != len(fk.RefColumns) {
		return fmt.Errorf("%w: number of referencing (%d) and referenced (%d) columns do not match", ErrInvalidForeignKey, len(fk.Columns), len(fk.RefColumns))
	}
	if len(fk.Columns) > 1 {
		for i, p := range fk.Columns {
			if p == nil {
				return fmt.Errorf("%w: invalid foreign key column", ErrInvalidForeignKey)
			}
			for j := range i {
				if fkPathEqual(fk.Columns[j], p) {
					return fmt.Errorf("%w: duplicate column %q in foreign key", ErrInvalidForeignKey, string(p.AppendPointer(nil)))
				}
			}
		}
	}
	if len(fk.RefColumns) > 1 {
		for i, p := range fk.RefColumns {
			if p == nil {
				return fmt.Errorf("%w: invalid referenced column", ErrInvalidForeignKey)
			}
			for j := range i {
				if fkPathEqual(fk.RefColumns[j], p) {
					return fmt.Errorf("%w: duplicate referenced column %q in foreign key", ErrInvalidForeignKey, string(p.AppendPointer(nil)))
				}
			}
		}
	}
	return nil
}

func fkPathEqual(a, b *vibesql.PathExpr) bool {
	if a == nil || b == nil || len(a.Segments) != len(b.Segments) {
		return a == b
	}
	for i := range a.Segments {
		if a.Segments[i] != b.Segments[i] {
			return false
		}
	}
	return true
}
