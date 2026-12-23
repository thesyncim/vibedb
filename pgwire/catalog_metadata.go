package pgwire

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// catalogColumnMeta holds column-level metadata derived from DDL statements
// that is not carried by sqldriver.ColumnInfo (defaults, identity, generated).
type catalogColumnMeta struct {
	DefaultSQL         string
	IsIdentity         bool
	IdentityGeneration string // "ALWAYS" or "BY DEFAULT"
	IdentitySequence   string
	IsGenerated        bool
	GenerationExpr     string
}

// catalogUniqueMeta holds a declared UNIQUE constraint on a table.
type catalogUniqueMeta struct {
	Name    string
	Columns []string
}

// catalogCheckMeta holds a declared CHECK constraint on a table.
type catalogCheckMeta struct {
	Name string
	Expr string
}

// catalogForeignKeyMeta holds a declared FOREIGN KEY constraint on a table.
type catalogForeignKeyMeta struct {
	Name       string
	Columns    []string
	RefTable   string
	RefColumns []string
	OnUpdate   string
	OnDelete   string
}

// catalogTableMeta holds table-level constraint and column metadata tracked
// across DDL statements executed on a Server.
type catalogTableMeta struct {
	PrimaryKey  []string
	Columns     map[string]catalogColumnMeta
	Uniques     []catalogUniqueMeta
	Checks      []catalogCheckMeta
	ForeignKeys []catalogForeignKeyMeta
}

// catalogSequenceMeta holds sequence metadata for pg_catalog.pg_sequences and
// information_schema.sequences.
type catalogSequenceMeta struct {
	Name           string
	DataType       string // "smallint", "integer", "bigint"
	StartValue     int64
	MinValue       int64
	MaxValue       int64
	IncrementBy    int64
	Cycle          bool
	CacheSize      int64
	HasLast        bool
	LastValue      int64
	restarted      bool
	preRestartLast int64
	OwnerTable     string
	OwnerColumn    string
}

// catalogMetadataSnapshot is an immutable, deep-copied view of the server's
// tracked DDL metadata for one virtual catalog query.
type catalogMetadataSnapshot struct {
	version   uint64
	tables    map[string]catalogTableMeta
	sequences []catalogSequenceMeta
}

// catalogMetadataRegistry tracks DDL metadata (sequences, constraints,
// generated/identity columns) on a Server for live virtual catalog views.
type catalogMetadataRegistry struct {
	mu        sync.RWMutex
	version   atomic.Uint64
	snap      atomic.Pointer[catalogMetadataSnapshot]
	tables    map[string]*catalogTableMeta
	sequences map[string]*catalogSequenceMeta
}

func newCatalogMetadataRegistry() *catalogMetadataRegistry {
	return &catalogMetadataRegistry{
		tables:    make(map[string]*catalogTableMeta),
		sequences: make(map[string]*catalogSequenceMeta),
	}
}

func (srv *Server) recordCatalogDDL(src string) {
	srv.recordCatalogDDLWithProbe(src, nil)
}

func (srv *Server) recordCatalogDDLWithProbe(src string, probeCurrval func(string) (int64, bool)) {
	if srv == nil || srv.catalogMeta == nil {
		return
	}
	srv.catalogMeta.recordDDL(src, probeCurrval)
}

func (srv *Server) catalogMetaSnapshot() *catalogMetadataSnapshot {
	if srv == nil || srv.catalogMeta == nil {
		return nil
	}
	return srv.catalogMeta.snapshot()
}

func (srv *Server) updateSequenceLastValue(name string, val int64) {
	if srv == nil || srv.catalogMeta == nil {
		return
	}
	srv.catalogMeta.setSequenceLastValue(name, val)
}

func (srv *Server) deleteCatalogSequence(name string) {
	if srv == nil || srv.catalogMeta == nil {
		return
	}
	srv.catalogMeta.deleteSequence(name)
}

func (r *catalogMetadataRegistry) setSequenceLastValue(name string, val int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if seq, ok := r.sequences[name]; ok {
		seq.HasLast = true
		seq.LastValue = val
		seq.restarted = false
		r.version.Add(1)
	}
}

func (r *catalogMetadataRegistry) deleteSequence(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.sequences[name]; ok {
		delete(r.sequences, name)
		r.version.Add(1)
	}
}

func (r *catalogMetadataRegistry) snapshot() *catalogMetadataSnapshot {
	ver := r.version.Load()
	if cached := r.snap.Load(); cached != nil && cached.version == ver {
		return cached
	}
	r.mu.RLock()
	ver = r.version.Load()
	if cached := r.snap.Load(); cached != nil && cached.version == ver {
		r.mu.RUnlock()
		return cached
	}
	snap := &catalogMetadataSnapshot{
		version:   ver,
		tables:    make(map[string]catalogTableMeta, len(r.tables)),
		sequences: make([]catalogSequenceMeta, 0, len(r.sequences)),
	}
	for name, tm := range r.tables {
		cp := catalogTableMeta{
			PrimaryKey:  slices.Clone(tm.PrimaryKey),
			Columns:     make(map[string]catalogColumnMeta, len(tm.Columns)),
			Uniques:     make([]catalogUniqueMeta, len(tm.Uniques)),
			Checks:      slices.Clone(tm.Checks),
			ForeignKeys: make([]catalogForeignKeyMeta, len(tm.ForeignKeys)),
		}
		for col, cm := range tm.Columns {
			cp.Columns[col] = cm
		}
		for i, u := range tm.Uniques {
			cp.Uniques[i] = catalogUniqueMeta{
				Name:    u.Name,
				Columns: slices.Clone(u.Columns),
			}
		}
		for i, fk := range tm.ForeignKeys {
			cp.ForeignKeys[i] = catalogForeignKeyMeta{
				Name:       fk.Name,
				Columns:    slices.Clone(fk.Columns),
				RefTable:   fk.RefTable,
				RefColumns: slices.Clone(fk.RefColumns),
				OnUpdate:   fk.OnUpdate,
				OnDelete:   fk.OnDelete,
			}
		}
		snap.tables[name] = cp
	}
	for _, seq := range r.sequences {
		snap.sequences = append(snap.sequences, *seq)
	}
	sort.Slice(snap.sequences, func(i, j int) bool {
		return snap.sequences[i].Name < snap.sequences[j].Name
	})
	r.mu.RUnlock()
	for {
		cur := r.snap.Load()
		if cur != nil && cur.version >= ver {
			return cur
		}
		if r.snap.CompareAndSwap(cur, snap) {
			return snap
		}
	}
}

func (r *catalogMetadataRegistry) recordDDL(src string, probeCurrval func(string) (int64, bool)) {
	lowered, _, err := lowerPublicRelations(src, nil)
	if err != nil {
		return
	}
	stmt, err := sqlast.ParseStatement(lowered)
	if err != nil {
		return
	}

	var probedLast int64
	var hasProbedLast bool
	if stmt.Kind == sqlast.KindAlterSequence &&
		stmt.AlterSequence != nil &&
		stmt.AlterSequence.Options.HasRestart &&
		probeCurrval != nil {
		probedLast, hasProbedLast = probeCurrval(stmt.AlterSequence.Name)
	}

	r.mu.Lock()
	defer func() {
		r.version.Add(1)
		r.mu.Unlock()
	}()

	switch stmt.Kind {
	case sqlast.KindCreateTable:
		if stmt.CreateTable != nil && !stmt.CreateTable.Temporary {
			r.applyCreateTableLocked(stmt.CreateTable)
		}
	case sqlast.KindAlterTable:
		if stmt.AlterTable != nil {
			r.applyAlterTableLocked(stmt.AlterTable)
		}
	case sqlast.KindDropTable:
		if stmt.DropTable != nil {
			r.applyDropTableLocked(stmt.DropTable)
		}
	case sqlast.KindCreateSequence:
		if stmt.CreateSequence != nil {
			r.applyCreateSequenceLocked(stmt.CreateSequence)
		}
	case sqlast.KindAlterSequence:
		if stmt.AlterSequence != nil {
			r.applyAlterSequenceLocked(stmt.AlterSequence, probedLast, hasProbedLast)
		}
	case sqlast.KindDropSequence:
		if stmt.DropSequence != nil {
			delete(r.sequences, stmt.DropSequence.Name)
		}
	}
}

func pathToColumnName(p *sqlast.PathExpr) string {
	if p == nil {
		return ""
	}
	return strings.TrimPrefix(string(p.AppendPointer(nil)), "/")
}

func pathsToColumnNames(paths []*sqlast.PathExpr) []string {
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		if name := pathToColumnName(p); name != "" {
			out = append(out, name)
		}
	}
	return out
}

func (r *catalogMetadataRegistry) allocateOwnedSequenceNameLocked(tableName, colName string) string {
	base := tableName + "_" + colName + "_seq"
	if _, exists := r.sequences[base]; !exists {
		return base
	}
	for suffix := 1; ; suffix++ {
		candidate := fmt.Sprintf("%s%d", base, suffix)
		if _, exists := r.sequences[candidate]; !exists {
			return candidate
		}
	}
}

func (r *catalogMetadataRegistry) allocateUniqueNameLocked(tm *catalogTableMeta, tableName string, cols []string) string {
	base := fmt.Sprintf("%s_%s_key", tableName, strings.Join(cols, "_"))
	exists := func(cand string) bool {
		for _, u := range tm.Uniques {
			if u.Name == cand {
				return true
			}
		}
		return false
	}
	if !exists(base) {
		return base
	}
	for suffix := 1; ; suffix++ {
		cand := fmt.Sprintf("%s%d", base, suffix)
		if !exists(cand) {
			return cand
		}
	}
}

func (r *catalogMetadataRegistry) allocateCheckNameLocked(tm *catalogTableMeta, tableName, colName string) string {
	base := tableName + "_check"
	if colName != "" {
		base = tableName + "_" + colName + "_check"
	}
	exists := func(cand string) bool {
		for _, c := range tm.Checks {
			if c.Name == cand {
				return true
			}
		}
		return false
	}
	if !exists(base) {
		return base
	}
	for suffix := 1; ; suffix++ {
		cand := fmt.Sprintf("%s%d", base, suffix)
		if !exists(cand) {
			return cand
		}
	}
}

func (r *catalogMetadataRegistry) allocateForeignKeyNameLocked(tm *catalogTableMeta, tableName string, cols []string) string {
	base := fmt.Sprintf("%s_%s_fkey", tableName, strings.Join(cols, "_"))
	exists := func(cand string) bool {
		for _, fk := range tm.ForeignKeys {
			if fk.Name == cand {
				return true
			}
		}
		return false
	}
	if !exists(base) {
		return base
	}
	for suffix := 1; ; suffix++ {
		cand := fmt.Sprintf("%s_%d", base, suffix)
		if !exists(cand) {
			return cand
		}
	}
}

func (r *catalogMetadataRegistry) applyCreateTableLocked(ct *sqlast.CreateTableStmt) {
	if ct.IfNotExists {
		if _, exists := r.tables[ct.Table]; exists {
			return
		}
	}
	tm := &catalogTableMeta{
		PrimaryKey: pathsToColumnNames(ct.PrimaryKey),
		Columns:    make(map[string]catalogColumnMeta, len(ct.Columns)),
	}
	for _, col := range ct.Columns {
		r.addColumnToTableLocked(ct.Table, tm, col)
	}
	for _, uq := range ct.UniqueConstraints {
		cols := pathsToColumnNames(uq)
		if len(cols) > 0 {
			name := r.allocateUniqueNameLocked(tm, ct.Table, cols)
			tm.Uniques = append(tm.Uniques, catalogUniqueMeta{Name: name, Columns: cols})
		}
	}
	for _, chkSQL := range ct.CheckSQLs {
		if chkSQL != "" {
			name := r.allocateCheckNameLocked(tm, ct.Table, "")
			tm.Checks = append(tm.Checks, catalogCheckMeta{Name: name, Expr: chkSQL})
		}
	}
	for _, fk := range ct.ForeignKeys {
		r.addForeignKeyToTableLocked(ct.Table, tm, fk)
	}
	r.tables[ct.Table] = tm
}

func (r *catalogMetadataRegistry) addColumnToTableLocked(tableName string, tm *catalogTableMeta, col sqlast.ColumnDef) {
	colName := pathToColumnName(col.Path)
	if colName == "" {
		return
	}
	cm := catalogColumnMeta{}
	if col.HasDefault {
		cm.DefaultSQL = col.DefaultSQL
	}
	if col.Serial != sqlast.SerialNone {
		seqName := r.allocateOwnedSequenceNameLocked(tableName, colName)
		dt := "INTEGER"
		switch col.Serial {
		case sqlast.SerialSmall:
			dt = "SMALLINT"
		case sqlast.SerialBig:
			dt = "BIGINT"
		}
		seq := buildCatalogSequenceMeta(seqName, sqlast.SequenceOptions{}, dt, tableName, colName)
		r.sequences[seqName] = seq
		cm.DefaultSQL = fmt.Sprintf("nextval('%s'::regclass)", seqName)
	}
	if col.Identity != sqlast.IdentityNone {
		seqName := r.allocateOwnedSequenceNameLocked(tableName, colName)
		var opts sqlast.SequenceOptions
		if col.IdentityOptions != nil {
			opts = *col.IdentityOptions
		}
		seq := buildCatalogSequenceMeta(seqName, opts, "BIGINT", tableName, colName)
		r.sequences[seqName] = seq
		cm.IsIdentity = true
		cm.IdentitySequence = seqName
		if col.Identity == sqlast.IdentityAlways {
			cm.IdentityGeneration = "ALWAYS"
		} else {
			cm.IdentityGeneration = "BY DEFAULT"
		}
	}
	if col.HasGenerated {
		cm.IsGenerated = true
		cm.GenerationExpr = col.GeneratedSQL
	}
	tm.Columns[colName] = cm

	if col.Unique {
		name := r.allocateUniqueNameLocked(tm, tableName, []string{colName})
		tm.Uniques = append(tm.Uniques, catalogUniqueMeta{Name: name, Columns: []string{colName}})
	}
	if col.CheckSQL != "" {
		name := r.allocateCheckNameLocked(tm, tableName, colName)
		tm.Checks = append(tm.Checks, catalogCheckMeta{Name: name, Expr: col.CheckSQL})
	}
}

func (r *catalogMetadataRegistry) addForeignKeyToTableLocked(tableName string, tm *catalogTableMeta, fk sqlast.ForeignKeyDef) {
	cols := pathsToColumnNames(fk.Columns)
	refCols := pathsToColumnNames(fk.RefColumns)
	if len(refCols) == 0 {
		if refTable, ok := r.tables[fk.RefTable]; ok && len(refTable.PrimaryKey) > 0 {
			refCols = slices.Clone(refTable.PrimaryKey)
		} else if fk.RefTable == tableName && len(tm.PrimaryKey) > 0 {
			refCols = slices.Clone(tm.PrimaryKey)
		}
	}
	name := fk.Name
	if name == "" {
		name = r.allocateForeignKeyNameLocked(tm, tableName, cols)
	}
	tm.ForeignKeys = append(tm.ForeignKeys, catalogForeignKeyMeta{
		Name:       name,
		Columns:    cols,
		RefTable:   fk.RefTable,
		RefColumns: refCols,
		OnUpdate:   fk.OnUpdate.String(),
		OnDelete:   fk.OnDelete.String(),
	})
}

func (r *catalogMetadataRegistry) applyAlterTableLocked(at *sqlast.AlterTableStmt) {
	tm, ok := r.tables[at.Table]
	if !ok {
		tm = &catalogTableMeta{Columns: make(map[string]catalogColumnMeta)}
		r.tables[at.Table] = tm
	}
	switch at.Action {
	case sqlast.AlterAddColumn:
		if at.IfNotExists {
			if colName := pathToColumnName(at.Column.Path); colName != "" {
				if _, exists := tm.Columns[colName]; exists {
					return
				}
			}
		}
		r.addColumnToTableLocked(at.Table, tm, at.Column)
		if at.Column.ForeignKey != nil {
			fk := *at.Column.ForeignKey
			if len(fk.Columns) == 0 && at.Column.Path != nil {
				fk.Columns = []*sqlast.PathExpr{at.Column.Path}
			}
			r.addForeignKeyToTableLocked(at.Table, tm, fk)
		}
	case sqlast.AlterDropColumn:
		colName := pathToColumnName(at.Column.Path)
		delete(tm.Columns, colName)
		for seqName, seq := range r.sequences {
			if seq.OwnerTable == at.Table && seq.OwnerColumn == colName {
				delete(r.sequences, seqName)
			}
		}
		tm.ForeignKeys = slices.DeleteFunc(tm.ForeignKeys, func(fk catalogForeignKeyMeta) bool {
			return slices.Contains(fk.Columns, colName)
		})
		tm.Uniques = slices.DeleteFunc(tm.Uniques, func(u catalogUniqueMeta) bool {
			return slices.Contains(u.Columns, colName)
		})
	case sqlast.AlterSetDefault:
		colName := pathToColumnName(at.Column.Path)
		cm := tm.Columns[colName]
		cm.DefaultSQL = at.Column.DefaultSQL
		tm.Columns[colName] = cm
	case sqlast.AlterDropDefault:
		colName := pathToColumnName(at.Column.Path)
		cm := tm.Columns[colName]
		cm.DefaultSQL = ""
		tm.Columns[colName] = cm
	case sqlast.AlterRenameColumn:
		oldName := pathToColumnName(at.Column.Path)
		newName := at.NewName
		if cm, exists := tm.Columns[oldName]; exists {
			delete(tm.Columns, oldName)
			tm.Columns[newName] = cm
		}
		for i, pk := range tm.PrimaryKey {
			if pk == oldName {
				tm.PrimaryKey[i] = newName
			}
		}
		for i := range tm.Uniques {
			for j, c := range tm.Uniques[i].Columns {
				if c == oldName {
					tm.Uniques[i].Columns[j] = newName
				}
			}
		}
		for i := range tm.ForeignKeys {
			for j, c := range tm.ForeignKeys[i].Columns {
				if c == oldName {
					tm.ForeignKeys[i].Columns[j] = newName
				}
			}
		}
		for _, other := range r.tables {
			for i := range other.ForeignKeys {
				if other.ForeignKeys[i].RefTable == at.Table {
					for j, c := range other.ForeignKeys[i].RefColumns {
						if c == oldName {
							other.ForeignKeys[i].RefColumns[j] = newName
						}
					}
				}
			}
		}
		for _, seq := range r.sequences {
			if seq.OwnerTable == at.Table && seq.OwnerColumn == oldName {
				seq.OwnerColumn = newName
			}
		}
	case sqlast.AlterRenameTable:
		delete(r.tables, at.Table)
		r.tables[at.NewName] = tm
		for _, seq := range r.sequences {
			if seq.OwnerTable == at.Table {
				seq.OwnerTable = at.NewName
			}
		}
		for _, other := range r.tables {
			for i := range other.ForeignKeys {
				if other.ForeignKeys[i].RefTable == at.Table {
					other.ForeignKeys[i].RefTable = at.NewName
				}
			}
		}
	case sqlast.AlterAddConstraint:
		if len(at.PrimaryKey) > 0 {
			tm.PrimaryKey = pathsToColumnNames(at.PrimaryKey)
		} else if len(at.UniqueColumns) > 0 {
			cols := pathsToColumnNames(at.UniqueColumns)
			name := at.NewName
			if name == "" {
				name = fmt.Sprintf("%s_%s_key", at.Table, strings.Join(cols, "_"))
			}
			tm.Uniques = append(tm.Uniques, catalogUniqueMeta{Name: name, Columns: cols})
		} else if at.ForeignKey != nil {
			r.addForeignKeyToTableLocked(at.Table, tm, *at.ForeignKey)
		} else if at.Column.CheckSQL != "" {
			name := at.NewName
			if name == "" {
				name = r.allocateCheckNameLocked(tm, at.Table, "")
			}
			tm.Checks = append(tm.Checks, catalogCheckMeta{Name: name, Expr: at.Column.CheckSQL})
		}
	case sqlast.AlterDropConstraint:
		target := at.NewName
		tm.ForeignKeys = slices.DeleteFunc(tm.ForeignKeys, func(fk catalogForeignKeyMeta) bool {
			return fk.Name == target
		})
		tm.Checks = slices.DeleteFunc(tm.Checks, func(c catalogCheckMeta) bool {
			return c.Name == target
		})
		tm.Uniques = slices.DeleteFunc(tm.Uniques, func(u catalogUniqueMeta) bool {
			return u.Name == target
		})
	}
}

func (r *catalogMetadataRegistry) applyDropTableLocked(dt *sqlast.DropTableStmt) {
	delete(r.tables, dt.Table)
	for seqName, seq := range r.sequences {
		if seq.OwnerTable == dt.Table {
			delete(r.sequences, seqName)
		}
	}
	for _, other := range r.tables {
		other.ForeignKeys = slices.DeleteFunc(other.ForeignKeys, func(fk catalogForeignKeyMeta) bool {
			return fk.RefTable == dt.Table
		})
	}
}

func (r *catalogMetadataRegistry) applyCreateSequenceLocked(cs *sqlast.CreateSequenceStmt) {
	if cs.IfNotExists {
		if _, exists := r.sequences[cs.Name]; exists {
			return
		}
	}
	r.sequences[cs.Name] = buildCatalogSequenceMeta(cs.Name, cs.Options, "BIGINT", "", "")
}

func (r *catalogMetadataRegistry) applyAlterSequenceLocked(as *sqlast.AlterSequenceStmt, probedLast int64, hasProbedLast bool) {
	seq, exists := r.sequences[as.Name]
	if !exists {
		return
	}
	opts := as.Options
	if opts.HasDataType {
		seq.DataType = strings.ToLower(opts.DataType)
		typeMin, typeMax := catalogSequenceTypeBounds(seq.DataType)
		if !opts.HasMinValue && seq.MinValue < typeMin {
			seq.MinValue = typeMin
		}
		if !opts.HasMaxValue && seq.MaxValue > typeMax {
			seq.MaxValue = typeMax
		}
	}
	if opts.HasIncrement {
		seq.IncrementBy = opts.Increment
	}
	typeMin, typeMax := catalogSequenceTypeBounds(seq.DataType)
	if opts.HasMinValue {
		seq.MinValue = opts.MinValue
	} else if opts.NoMinValue {
		if seq.IncrementBy > 0 {
			seq.MinValue = 1
		} else {
			seq.MinValue = typeMin
		}
	}
	if opts.HasMaxValue {
		seq.MaxValue = opts.MaxValue
	} else if opts.NoMaxValue {
		if seq.IncrementBy > 0 {
			seq.MaxValue = typeMax
		} else {
			seq.MaxValue = -1
		}
	}
	if opts.HasStart {
		seq.StartValue = opts.Start
	}
	if opts.HasCache {
		seq.CacheSize = opts.Cache
	}
	if opts.HasCycle {
		seq.Cycle = opts.Cycle
	}
	if opts.HasOwnedBy {
		if opts.OwnedByNone {
			seq.OwnerTable = ""
			seq.OwnerColumn = ""
		} else {
			seq.OwnerTable = opts.OwnedByTable
			seq.OwnerColumn = opts.OwnedByColumn
		}
	}
	if opts.HasRestart {
		if hasProbedLast {
			seq.preRestartLast = probedLast
			seq.restarted = true
		} else if seq.HasLast {
			seq.preRestartLast = seq.LastValue
			seq.restarted = true
		}
		seq.HasLast = false
		seq.LastValue = 0
	}
}

func catalogSequenceTypeBounds(dataType string) (int64, int64) {
	switch {
	case eqUpperASCII(dataType, "SMALLINT"):
		return math.MinInt16, math.MaxInt16
	case eqUpperASCII(dataType, "INTEGER"):
		return math.MinInt32, math.MaxInt32
	default:
		return math.MinInt64, math.MaxInt64
	}
}

func catalogSequenceNumericPrecision(dataType string) string {
	switch {
	case eqUpperASCII(dataType, "SMALLINT"):
		return "16"
	case eqUpperASCII(dataType, "INTEGER"):
		return "32"
	default:
		return "64"
	}
}

func buildCatalogSequenceMeta(
	name string,
	opts sqlast.SequenceOptions,
	defaultDataType string,
	ownerTable string,
	ownerColumn string,
) *catalogSequenceMeta {
	dt := strings.ToLower(defaultDataType)
	if opts.HasDataType {
		dt = strings.ToLower(opts.DataType)
	}
	typeMin, typeMax := catalogSequenceTypeBounds(dt)

	inc := int64(1)
	if opts.HasIncrement {
		inc = opts.Increment
	}
	var minVal, maxVal int64
	if inc > 0 {
		minVal = 1
		maxVal = typeMax
	} else {
		minVal = typeMin
		maxVal = -1
	}
	if opts.HasMinValue {
		minVal = opts.MinValue
	}
	if opts.HasMaxValue {
		maxVal = opts.MaxValue
	}
	var startVal int64
	if opts.HasStart {
		startVal = opts.Start
	} else if inc > 0 {
		startVal = minVal
	} else {
		startVal = maxVal
	}
	cacheSize := int64(1)
	if opts.HasCache {
		cacheSize = opts.Cache
	}
	cycle := false
	if opts.HasCycle {
		cycle = opts.Cycle
	}
	return &catalogSequenceMeta{
		Name:        name,
		DataType:    dt,
		StartValue:  startVal,
		MinValue:    minVal,
		MaxValue:    maxVal,
		IncrementBy: inc,
		Cycle:       cycle,
		CacheSize:   cacheSize,
		OwnerTable:  ownerTable,
		OwnerColumn: ownerColumn,
	}
}
