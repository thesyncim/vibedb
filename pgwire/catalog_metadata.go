package pgwire

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	sqlast "github.com/thesyncim/vibedb/sql"
)

const catalogMetaIndexThreshold = 8

// catalogColumnMeta holds column-level metadata derived from DDL statements
// that is not carried by sqldriver.ColumnInfo (defaults, identity, generated).
type catalogColumnMeta struct {
	Name               string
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
	Name        string
	PrimaryKey  []string
	Columns     []catalogColumnMeta
	colIdx      *bytemap.Table[uint32]
	Uniques     []catalogUniqueMeta
	Checks      []catalogCheckMeta
	ForeignKeys []catalogForeignKeyMeta
}

func (tm *catalogTableMeta) findColumn(name string) (int, bool) {
	if tm.colIdx != nil {
		idx, ok := tm.colIdx.GetString(name)
		return int(idx), ok
	}
	for i := range tm.Columns {
		if tm.Columns[i].Name == name {
			return i, true
		}
	}
	return -1, false
}

func (tm *catalogTableMeta) columnByName(name string) (catalogColumnMeta, bool) {
	idx, ok := tm.findColumn(name)
	if !ok {
		return catalogColumnMeta{}, false
	}
	return tm.Columns[idx], true
}

func (tm *catalogTableMeta) ensureColIndex() {
	if tm.colIdx != nil || len(tm.Columns) <= catalogMetaIndexThreshold {
		return
	}
	idx := bytemap.NewTable[uint32](len(tm.Columns))
	for i := range tm.Columns {
		idx.PutString(tm.Columns[i].Name, uint32(i))
	}
	tm.colIdx = idx
}

func (tm *catalogTableMeta) setColumn(cm catalogColumnMeta) {
	if i, ok := tm.findColumn(cm.Name); ok {
		tm.Columns[i] = cm
		return
	}
	i := uint32(len(tm.Columns))
	tm.Columns = append(tm.Columns, cm)
	if tm.colIdx != nil {
		tm.colIdx.PutString(cm.Name, i)
	} else {
		tm.ensureColIndex()
	}
}

func (tm *catalogTableMeta) deleteColumn(name string) {
	i, ok := tm.findColumn(name)
	if !ok {
		return
	}
	last := len(tm.Columns) - 1
	if tm.colIdx != nil {
		tm.colIdx.DeleteString(name)
	}
	if i < last {
		moved := tm.Columns[last]
		tm.Columns[i] = moved
		if tm.colIdx != nil {
			tm.colIdx.PutString(moved.Name, uint32(i))
		}
	}
	tm.Columns[last] = catalogColumnMeta{}
	tm.Columns = tm.Columns[:last]
}

func (tm *catalogTableMeta) renameColumn(oldName, newName string) {
	i, ok := tm.findColumn(oldName)
	if !ok {
		return
	}
	if tm.colIdx != nil {
		tm.colIdx.DeleteString(oldName)
	}
	tm.Columns[i].Name = newName
	if tm.colIdx != nil {
		tm.colIdx.PutString(newName, uint32(i))
	}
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
	tables    []catalogTableMeta
	tableIdx  *bytemap.Table[uint32]
	sequences []catalogSequenceMeta
}

func (s *catalogMetadataSnapshot) tableByName(name string) (catalogTableMeta, bool) {
	if s == nil || len(s.tables) == 0 {
		return catalogTableMeta{}, false
	}
	if s.tableIdx != nil {
		idx, ok := s.tableIdx.GetString(name)
		if !ok {
			return catalogTableMeta{}, false
		}
		return s.tables[idx], true
	}
	for i := range s.tables {
		if s.tables[i].Name == name {
			return s.tables[i], true
		}
	}
	return catalogTableMeta{}, false
}

// catalogMetadataRegistry tracks DDL metadata (sequences, constraints,
// generated/identity columns) on a Server for live virtual catalog views.
type catalogMetadataRegistry struct {
	mu       sync.RWMutex
	version  atomic.Uint64
	snap     atomic.Pointer[catalogMetadataSnapshot]
	tables   []catalogTableMeta
	tableIdx *bytemap.Table[uint32]
	seqs     []catalogSequenceMeta
	seqIdx   *bytemap.Table[uint32]
}

func newCatalogMetadataRegistry() *catalogMetadataRegistry {
	return &catalogMetadataRegistry{}
}

func (r *catalogMetadataRegistry) findTableLocked(name string) (int, bool) {
	if r.tableIdx != nil {
		idx, ok := r.tableIdx.GetString(name)
		return int(idx), ok
	}
	for i := range r.tables {
		if r.tables[i].Name == name {
			return i, true
		}
	}
	return -1, false
}

func (r *catalogMetadataRegistry) ensureTableIdxLocked() {
	if r.tableIdx != nil || len(r.tables) <= catalogMetaIndexThreshold {
		return
	}
	idx := bytemap.NewTable[uint32](len(r.tables))
	for i := range r.tables {
		idx.PutString(r.tables[i].Name, uint32(i))
	}
	r.tableIdx = idx
}

func (r *catalogMetadataRegistry) putTableLocked(tm catalogTableMeta) int {
	if i, ok := r.findTableLocked(tm.Name); ok {
		r.tables[i] = tm
		return i
	}
	i := len(r.tables)
	r.tables = append(r.tables, tm)
	if r.tableIdx != nil {
		r.tableIdx.PutString(tm.Name, uint32(i))
	} else {
		r.ensureTableIdxLocked()
	}
	return i
}

func (r *catalogMetadataRegistry) deleteTableAtLocked(i int) {
	last := len(r.tables) - 1
	if r.tableIdx != nil {
		r.tableIdx.DeleteString(r.tables[i].Name)
	}
	if i < last {
		moved := r.tables[last]
		r.tables[i] = moved
		if r.tableIdx != nil {
			r.tableIdx.PutString(moved.Name, uint32(i))
		}
	}
	r.tables[last] = catalogTableMeta{}
	r.tables = r.tables[:last]
}

func (r *catalogMetadataRegistry) findSequenceLocked(name string) (int, bool) {
	if r.seqIdx != nil {
		idx, ok := r.seqIdx.GetString(name)
		return int(idx), ok
	}
	for i := range r.seqs {
		if r.seqs[i].Name == name {
			return i, true
		}
	}
	return -1, false
}

func (r *catalogMetadataRegistry) ensureSeqIdxLocked() {
	if r.seqIdx != nil || len(r.seqs) <= catalogMetaIndexThreshold {
		return
	}
	idx := bytemap.NewTable[uint32](len(r.seqs))
	for i := range r.seqs {
		idx.PutString(r.seqs[i].Name, uint32(i))
	}
	r.seqIdx = idx
}

func (r *catalogMetadataRegistry) putSequenceLocked(seq catalogSequenceMeta) {
	if i, ok := r.findSequenceLocked(seq.Name); ok {
		r.seqs[i] = seq
		return
	}
	i := len(r.seqs)
	r.seqs = append(r.seqs, seq)
	if r.seqIdx != nil {
		r.seqIdx.PutString(seq.Name, uint32(i))
	} else {
		r.ensureSeqIdxLocked()
	}
}

func (r *catalogMetadataRegistry) deleteSequenceAtLocked(i int) {
	last := len(r.seqs) - 1
	if r.seqIdx != nil {
		r.seqIdx.DeleteString(r.seqs[i].Name)
	}
	if i < last {
		moved := r.seqs[last]
		r.seqs[i] = moved
		if r.seqIdx != nil {
			r.seqIdx.PutString(moved.Name, uint32(i))
		}
	}
	r.seqs[last] = catalogSequenceMeta{}
	r.seqs = r.seqs[:last]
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
	if idx, ok := r.findSequenceLocked(name); ok {
		seq := &r.seqs[idx]
		seq.HasLast = true
		seq.LastValue = val
		seq.restarted = false
		r.version.Add(1)
	}
}

func (r *catalogMetadataRegistry) deleteSequence(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if idx, ok := r.findSequenceLocked(name); ok {
		r.deleteSequenceAtLocked(idx)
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
		tables:    make([]catalogTableMeta, len(r.tables)),
		sequences: slices.Clone(r.seqs),
	}
	if len(r.tables) > catalogMetaIndexThreshold {
		snap.tableIdx = bytemap.NewTable[uint32](len(r.tables))
	}
	for i := range r.tables {
		tm := &r.tables[i]
		cp := catalogTableMeta{
			Name:        tm.Name,
			PrimaryKey:  slices.Clone(tm.PrimaryKey),
			Columns:     slices.Clone(tm.Columns),
			Uniques:     make([]catalogUniqueMeta, len(tm.Uniques)),
			Checks:      slices.Clone(tm.Checks),
			ForeignKeys: make([]catalogForeignKeyMeta, len(tm.ForeignKeys)),
		}
		if len(cp.Columns) > catalogMetaIndexThreshold {
			cidx := bytemap.NewTable[uint32](len(cp.Columns))
			for ci := range cp.Columns {
				cidx.PutString(cp.Columns[ci].Name, uint32(ci))
			}
			cp.colIdx = cidx
		}
		for ui, u := range tm.Uniques {
			cp.Uniques[ui] = catalogUniqueMeta{
				Name:    u.Name,
				Columns: slices.Clone(u.Columns),
			}
		}
		for fi, fk := range tm.ForeignKeys {
			cp.ForeignKeys[fi] = catalogForeignKeyMeta{
				Name:       fk.Name,
				Columns:    slices.Clone(fk.Columns),
				RefTable:   fk.RefTable,
				RefColumns: slices.Clone(fk.RefColumns),
				OnUpdate:   fk.OnUpdate,
				OnDelete:   fk.OnDelete,
			}
		}
		snap.tables[i] = cp
		if snap.tableIdx != nil {
			snap.tableIdx.PutString(cp.Name, uint32(i))
		}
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
			if idx, ok := r.findSequenceLocked(stmt.DropSequence.Name); ok {
				r.deleteSequenceAtLocked(idx)
			}
		}
	}
}

func pathToColumnName(p *sqlast.PathExpr) string {
	if p == nil {
		return ""
	}
	var buf [128]byte
	raw := p.AppendPointer(buf[:0])
	if len(raw) > 0 && raw[0] == '/' {
		raw = raw[1:]
	}
	return string(raw)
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
	if _, exists := r.findSequenceLocked(base); !exists {
		return base
	}
	for suffix := 1; ; suffix++ {
		candidate := fmt.Sprintf("%s%d", base, suffix)
		if _, exists := r.findSequenceLocked(candidate); !exists {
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
		if _, exists := r.findTableLocked(ct.Table); exists {
			return
		}
	}
	tm := catalogTableMeta{
		Name:       ct.Table,
		PrimaryKey: pathsToColumnNames(ct.PrimaryKey),
		Columns:    make([]catalogColumnMeta, 0, len(ct.Columns)),
	}
	for _, col := range ct.Columns {
		r.addColumnToTableLocked(ct.Table, &tm, col)
	}
	for _, uq := range ct.UniqueConstraints {
		cols := pathsToColumnNames(uq)
		if len(cols) > 0 {
			name := r.allocateUniqueNameLocked(&tm, ct.Table, cols)
			tm.Uniques = append(tm.Uniques, catalogUniqueMeta{Name: name, Columns: cols})
		}
	}
	for _, chkSQL := range ct.CheckSQLs {
		if chkSQL != "" {
			name := r.allocateCheckNameLocked(&tm, ct.Table, "")
			tm.Checks = append(tm.Checks, catalogCheckMeta{Name: name, Expr: chkSQL})
		}
	}
	for _, fk := range ct.ForeignKeys {
		r.addForeignKeyToTableLocked(ct.Table, &tm, fk)
	}
	r.putTableLocked(tm)
}

func (r *catalogMetadataRegistry) addColumnToTableLocked(tableName string, tm *catalogTableMeta, col sqlast.ColumnDef) {
	colName := pathToColumnName(col.Path)
	if colName == "" {
		return
	}
	cm := catalogColumnMeta{Name: colName}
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
		r.putSequenceLocked(buildCatalogSequenceMeta(seqName, sqlast.SequenceOptions{}, dt, tableName, colName))
		cm.DefaultSQL = fmt.Sprintf("nextval('%s'::regclass)", seqName)
	}
	if col.Identity != sqlast.IdentityNone {
		seqName := r.allocateOwnedSequenceNameLocked(tableName, colName)
		var opts sqlast.SequenceOptions
		if col.IdentityOptions != nil {
			opts = *col.IdentityOptions
		}
		r.putSequenceLocked(buildCatalogSequenceMeta(seqName, opts, "BIGINT", tableName, colName))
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
	tm.setColumn(cm)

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
		if refIdx, ok := r.findTableLocked(fk.RefTable); ok && len(r.tables[refIdx].PrimaryKey) > 0 {
			refCols = slices.Clone(r.tables[refIdx].PrimaryKey)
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
	ti, ok := r.findTableLocked(at.Table)
	if !ok {
		ti = r.putTableLocked(catalogTableMeta{Name: at.Table})
	}
	tm := &r.tables[ti]
	switch at.Action {
	case sqlast.AlterAddColumn:
		if at.IfNotExists {
			if colName := pathToColumnName(at.Column.Path); colName != "" {
				if _, exists := tm.findColumn(colName); exists {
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
		tm.deleteColumn(colName)
		for i := len(r.seqs) - 1; i >= 0; i-- {
			if r.seqs[i].OwnerTable == at.Table && r.seqs[i].OwnerColumn == colName {
				r.deleteSequenceAtLocked(i)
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
		cm, _ := tm.columnByName(colName)
		cm.Name = colName
		cm.DefaultSQL = at.Column.DefaultSQL
		tm.setColumn(cm)
	case sqlast.AlterDropDefault:
		colName := pathToColumnName(at.Column.Path)
		cm, _ := tm.columnByName(colName)
		cm.Name = colName
		cm.DefaultSQL = ""
		tm.setColumn(cm)
	case sqlast.AlterRenameColumn:
		oldName := pathToColumnName(at.Column.Path)
		newName := at.NewName
		tm.renameColumn(oldName, newName)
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
		for oi := range r.tables {
			other := &r.tables[oi]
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
		for i := range r.seqs {
			if r.seqs[i].OwnerTable == at.Table && r.seqs[i].OwnerColumn == oldName {
				r.seqs[i].OwnerColumn = newName
			}
		}
	case sqlast.AlterRenameTable:
		if r.tableIdx != nil {
			r.tableIdx.DeleteString(at.Table)
		}
		tm.Name = at.NewName
		if r.tableIdx != nil {
			r.tableIdx.PutString(at.NewName, uint32(ti))
		}
		for i := range r.seqs {
			if r.seqs[i].OwnerTable == at.Table {
				r.seqs[i].OwnerTable = at.NewName
			}
		}
		for oi := range r.tables {
			other := &r.tables[oi]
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
	if ti, ok := r.findTableLocked(dt.Table); ok {
		r.deleteTableAtLocked(ti)
	}
	for i := len(r.seqs) - 1; i >= 0; i-- {
		if r.seqs[i].OwnerTable == dt.Table {
			r.deleteSequenceAtLocked(i)
		}
	}
	for oi := range r.tables {
		other := &r.tables[oi]
		other.ForeignKeys = slices.DeleteFunc(other.ForeignKeys, func(fk catalogForeignKeyMeta) bool {
			return fk.RefTable == dt.Table
		})
	}
}

func (r *catalogMetadataRegistry) applyCreateSequenceLocked(cs *sqlast.CreateSequenceStmt) {
	if cs.IfNotExists {
		if _, exists := r.findSequenceLocked(cs.Name); exists {
			return
		}
	}
	r.putSequenceLocked(buildCatalogSequenceMeta(cs.Name, cs.Options, "BIGINT", "", ""))
}

func (r *catalogMetadataRegistry) applyAlterSequenceLocked(as *sqlast.AlterSequenceStmt, probedLast int64, hasProbedLast bool) {
	idx, exists := r.findSequenceLocked(as.Name)
	if !exists {
		return
	}
	seq := &r.seqs[idx]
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
) catalogSequenceMeta {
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
	return catalogSequenceMeta{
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
