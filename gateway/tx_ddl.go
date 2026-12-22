package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

const (
	// maxClusterTxDDLStatements bounds the number of catalog DDL operations
	// staged in one explicit cluster transaction.
	maxClusterTxDDLStatements = 64
	// maxClusterTxEphemeralRows bounds rows buffered in one session-local
	// ephemeral table created inside BEGIN ... COMMIT.
	maxClusterTxEphemeralRows = 16384
	// defaultClusterEphemeralDocBytes is the per-document bound used when a
	// newly created shadow table has no committed profile yet.
	defaultClusterEphemeralDocBytes = 1 << 20
)

type stagedClusterDDL struct {
	kind         sqlast.Kind
	sql          string
	table        string
	isCatalogDDL bool
	isViewDDL    bool
	isSeqDDL     bool
}

type deferredClusterWrite struct {
	sql        string
	table      string
	params     []shardservice.Param
	paramTypes []driver.ParamType
}

type ephemeralClusterTable struct {
	name              string
	primaryKeys       []string
	createSQL         string
	info              driver.TableInfo
	constraints       *driver.ClusterTableConstraints
	uniqueConstraints [][]string
	rows              map[string][]byte
	order             []string
	deleted           map[string]bool
	truncated         bool
}

func (e *ephemeralClusterTable) clone() *ephemeralClusterTable {
	if e == nil {
		return nil
	}
	out := &ephemeralClusterTable{
		name:        e.name,
		primaryKeys: slices.Clone(e.primaryKeys),
		createSQL:   e.createSQL,
		info:        cloneTableInfo(e.info),
		constraints: e.constraints,
		rows:        make(map[string][]byte, len(e.rows)),
		order:       slices.Clone(e.order),
		truncated:   e.truncated,
	}
	if len(e.uniqueConstraints) > 0 {
		out.uniqueConstraints = make([][]string, len(e.uniqueConstraints))
		for i := range e.uniqueConstraints {
			out.uniqueConstraints[i] = slices.Clone(e.uniqueConstraints[i])
		}
	}
	for k, doc := range e.rows {
		out.rows[k] = bytes.Clone(doc)
	}
	if len(e.deleted) > 0 {
		out.deleted = make(map[string]bool, len(e.deleted))
		for k, v := range e.deleted {
			out.deleted[k] = v
		}
	}
	return out
}

func cloneTableInfo(in driver.TableInfo) driver.TableInfo {
	out := driver.TableInfo{
		Name:        in.Name,
		PrimaryKey:  in.PrimaryKey,
		PrimaryKeys: slices.Clone(in.PrimaryKeys),
		Columns:     slices.Clone(in.Columns),
		Checks:      slices.Clone(in.Checks),
		Triggers:    slices.Clone(in.Triggers),
		CheckNames:  slices.Clone(in.CheckNames),
	}
	if len(in.Indexes) > 0 {
		out.Indexes = make([]driver.IndexInfo, len(in.Indexes))
		for i := range in.Indexes {
			out.Indexes[i] = driver.IndexInfo{
				Name:   in.Indexes[i].Name,
				Unique: in.Indexes[i].Unique,
				Paths:  slices.Clone(in.Indexes[i].Paths),
			}
		}
	}
	if len(in.ForeignKeys) > 0 {
		out.ForeignKeys = make([]driver.ForeignKeyInfo, len(in.ForeignKeys))
		for i := range in.ForeignKeys {
			out.ForeignKeys[i] = driver.ForeignKeyInfo{
				Name:       in.ForeignKeys[i].Name,
				Columns:    slices.Clone(in.ForeignKeys[i].Columns),
				RefTable:   in.ForeignKeys[i].RefTable,
				RefColumns: slices.Clone(in.ForeignKeys[i].RefColumns),
				OnDelete:   in.ForeignKeys[i].OnDelete,
				OnUpdate:   in.ForeignKeys[i].OnUpdate,
			}
		}
	}
	if in.MaterializedView != nil {
		mv := *in.MaterializedView
		mv.Columns = slices.Clone(mv.Columns)
		mv.Outputs = slices.Clone(mv.Outputs)
		out.MaterializedView = &mv
	}
	return out
}

type sessionDDLState struct {
	baseCatalogGen     uint64
	baseTableExisted   map[string]bool
	baseTableSchemaGen map[string]uint64
	baseTableDecl      map[string]string
	epoch              uint64

	ops []stagedClusterDDL

	shadowTables      map[string]driver.TableInfo
	shadowTableDecls  map[string]string
	shadowConstraints map[string]*driver.ClusterTableConstraints
	shadowIndexes     map[string][]driver.IndexInfo

	shadowViews  map[string]driver.ViewInfo
	viewsTouched bool
	createdViews map[string]bool
	droppedViews map[string]bool

	shadowSequences  map[string]ClusterSequenceRecord
	sequencesTouched bool
	createdSequences map[string]bool
	alteredSequences map[string]bool
	droppedSequences map[string]bool

	createdTables   map[string]bool
	droppedTables   map[string]bool
	alteredTables   map[string]bool
	truncatedTables map[string]bool
	renamedFrom     map[string]string

	newTables             map[string]*ephemeralClusterTable
	alteredOverlays       map[string]*ephemeralClusterTable
	alteredDeferredWrites []deferredClusterWrite
}

type sessionDDLSavepoint struct {
	portalMark uint64
	name       string
	state      *sessionDDLState // nil means no DDL had occurred at this savepoint
}

func (st *sessionDDLState) clone() *sessionDDLState {
	if st == nil {
		return nil
	}
	out := &sessionDDLState{
		baseCatalogGen:        st.baseCatalogGen,
		baseTableExisted:      cloneBoolMap(st.baseTableExisted),
		baseTableSchemaGen:    cloneUint64Map(st.baseTableSchemaGen),
		baseTableDecl:         cloneStringMap(st.baseTableDecl),
		epoch:                 st.epoch,
		ops:                   slices.Clone(st.ops),
		shadowTables:          make(map[string]driver.TableInfo, len(st.shadowTables)),
		shadowTableDecls:      cloneStringMap(st.shadowTableDecls),
		shadowConstraints:     make(map[string]*driver.ClusterTableConstraints, len(st.shadowConstraints)),
		shadowIndexes:         make(map[string][]driver.IndexInfo, len(st.shadowIndexes)),
		shadowViews:           make(map[string]driver.ViewInfo, len(st.shadowViews)),
		viewsTouched:          st.viewsTouched,
		createdViews:          cloneBoolMap(st.createdViews),
		droppedViews:          cloneBoolMap(st.droppedViews),
		shadowSequences:       make(map[string]ClusterSequenceRecord, len(st.shadowSequences)),
		sequencesTouched:      st.sequencesTouched,
		createdSequences:      cloneBoolMap(st.createdSequences),
		alteredSequences:      cloneBoolMap(st.alteredSequences),
		droppedSequences:      cloneBoolMap(st.droppedSequences),
		createdTables:         cloneBoolMap(st.createdTables),
		droppedTables:         cloneBoolMap(st.droppedTables),
		alteredTables:         cloneBoolMap(st.alteredTables),
		truncatedTables:       cloneBoolMap(st.truncatedTables),
		renamedFrom:           cloneStringMap(st.renamedFrom),
		newTables:             make(map[string]*ephemeralClusterTable, len(st.newTables)),
		alteredOverlays:       make(map[string]*ephemeralClusterTable, len(st.alteredOverlays)),
		alteredDeferredWrites: slices.Clone(st.alteredDeferredWrites),
	}
	for k, v := range st.shadowTables {
		out.shadowTables[k] = cloneTableInfo(v)
	}
	for k, v := range st.shadowConstraints {
		out.shadowConstraints[k] = v
	}
	for k, list := range st.shadowIndexes {
		copied := make([]driver.IndexInfo, len(list))
		for i := range list {
			copied[i] = driver.IndexInfo{
				Name:   list[i].Name,
				Unique: list[i].Unique,
				Paths:  slices.Clone(list[i].Paths),
			}
		}
		out.shadowIndexes[k] = copied
	}
	for k, v := range st.shadowViews {
		out.shadowViews[k] = cloneViewInfo(v)
	}
	for k, v := range st.shadowSequences {
		out.shadowSequences[k] = v
	}
	for k, v := range st.newTables {
		out.newTables[k] = v.clone()
	}
	for k, v := range st.alteredOverlays {
		out.alteredOverlays[k] = v.clone()
	}
	return out
}

func cloneBoolMap(src map[string]bool) map[string]bool {
	dst := make(map[string]bool, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func cloneStringMap(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func cloneUint64Map(src map[string]uint64) map[string]uint64 {
	dst := make(map[string]uint64, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// CoalesceClusterDDLBatch eliminates trivial in-transaction CREATE TABLE ...
// followed by DROP TABLE ... pairs (including intermediate ALTER TABLE /
// CREATE INDEX / DROP INDEX / TRUNCATE / RENAME statements targeting that same
// newly created table). It returns the reduced ordered statement list and the
// surviving table names created by this batch (in creation order) so callers
// can issue compensating DROP TABLE IF EXISTS on failure.
func CoalesceClusterDDLBatch(statements []string) (effective []string, createdTables []string, err error) {
	if len(statements) == 0 {
		return nil, nil, nil
	}
	type opMeta struct {
		sql   string
		alive bool
	}
	ops := make([]opMeta, len(statements))
	for i, text := range statements {
		ops[i] = opMeta{sql: text, alive: true}
	}
	// ephemeralOps maps the current name of a table created in this batch to
	// the indices of all statements in ops that belong exclusively to it.
	ephemeralOps := make(map[string][]int)

	for i, text := range statements {
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if pErr := parser.ParseStatement(&parsed, text); pErr != nil {
			return nil, nil, pErr
		}
		switch parsed.Kind {
		case sqlast.KindCreateTable:
			if parsed.CreateTable != nil {
				tbl := parsed.CreateTable.Table
				if _, exists := ephemeralOps[tbl]; !exists {
					ephemeralOps[tbl] = []int{i}
				} else {
					ephemeralOps[tbl] = append(ephemeralOps[tbl], i)
				}
			}
		case sqlast.KindDropTable:
			if parsed.DropTable != nil {
				tbl := parsed.DropTable.Table
				if indices, isEphemeral := ephemeralOps[tbl]; isEphemeral {
					for _, idx := range indices {
						ops[idx].alive = false
					}
					ops[i].alive = false
					delete(ephemeralOps, tbl)
				}
			}
		case sqlast.KindAlterTable:
			if parsed.AlterTable != nil {
				tbl := parsed.AlterTable.Table
				if indices, isEphemeral := ephemeralOps[tbl]; isEphemeral {
					indices = append(indices, i)
					if parsed.AlterTable.Action == sqlast.AlterRenameTable {
						delete(ephemeralOps, tbl)
						ephemeralOps[parsed.AlterTable.NewName] = indices
					} else {
						ephemeralOps[tbl] = indices
					}
				}
			}
		case sqlast.KindCreateIndex:
			if parsed.CreateIndex != nil {
				tbl := parsed.CreateIndex.Table
				if indices, isEphemeral := ephemeralOps[tbl]; isEphemeral {
					ephemeralOps[tbl] = append(indices, i)
				}
			}
		case sqlast.KindDropIndex:
			if parsed.DropIndex != nil && parsed.DropIndex.HasTable {
				tbl := parsed.DropIndex.Table
				if indices, isEphemeral := ephemeralOps[tbl]; isEphemeral {
					ephemeralOps[tbl] = append(indices, i)
				}
			}
		case sqlast.KindTruncate:
			if parsed.Truncate != nil {
				tables := parsed.Truncate.Tables
				if len(tables) == 0 && parsed.Truncate.Table != "" {
					tables = []string{parsed.Truncate.Table}
				}
				if len(tables) == 1 {
					if indices, isEphemeral := ephemeralOps[tables[0]]; isEphemeral {
						ephemeralOps[tables[0]] = append(indices, i)
					}
				}
			}
		}
	}

	effective = make([]string, 0, len(ops))
	for _, op := range ops {
		if op.alive {
			effective = append(effective, op.sql)
		}
	}
	if len(ephemeralOps) > 0 {
		createdTables = make([]string, 0, len(ephemeralOps))
		for name := range ephemeralOps {
			createdTables = append(createdTables, name)
		}
		slices.Sort(createdTables)
	}
	return effective, createdTables, nil
}

// ensureTxDDLState lazily seeds s.txDDL from the current committed catalog,
// view registry, and sequence manager on the first DDL inside BEGIN.
func (s *postgresSession) ensureTxDDLState() *sessionDDLState {
	if s.txDDL != nil {
		return s.txDDL
	}
	st := &sessionDDLState{
		baseTableExisted:   make(map[string]bool),
		baseTableSchemaGen: make(map[string]uint64),
		baseTableDecl:      make(map[string]string),
		epoch:              1,
		shadowTables:       make(map[string]driver.TableInfo),
		shadowTableDecls:   make(map[string]string),
		shadowConstraints:  make(map[string]*driver.ClusterTableConstraints),
		shadowIndexes:      make(map[string][]driver.IndexInfo),
		shadowViews:        make(map[string]driver.ViewInfo),
		createdViews:       make(map[string]bool),
		droppedViews:       make(map[string]bool),
		shadowSequences:    make(map[string]ClusterSequenceRecord),
		createdSequences:   make(map[string]bool),
		alteredSequences:   make(map[string]bool),
		droppedSequences:   make(map[string]bool),
		createdTables:      make(map[string]bool),
		droppedTables:      make(map[string]bool),
		alteredTables:      make(map[string]bool),
		truncatedTables:    make(map[string]bool),
		renamedFrom:        make(map[string]string),
		newTables:          make(map[string]*ephemeralClusterTable),
		alteredOverlays:    make(map[string]*ephemeralClusterTable),
	}
	if s.backend != nil && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
		if snap := s.backend.Executor.catalog.Current(); snap != nil {
			st.baseCatalogGen = snap.Generation()
			profiles := snap.ReplicatedTableProfiles()
			infos := replicatedTableInfos(snap, profiles)
			for _, info := range infos {
				if strings.HasPrefix(info.Name, clusterMatViewBackingPrefix) {
					continue
				}
				st.shadowTables[info.Name] = cloneTableInfo(info)
				st.shadowIndexes[info.Name] = slices.Clone(info.Indexes)
				if c := snap.declaredTableConstraints(info.Name); c != nil {
					st.shadowConstraints[info.Name] = c
				}
			}
			for _, p := range profiles {
				if strings.HasPrefix(p.Table, clusterMatViewBackingPrefix) {
					continue
				}
				st.baseTableExisted[p.Table] = true
				st.baseTableSchemaGen[p.Table] = p.SchemaGeneration
			}
			for _, decl := range snap.ReplicatedTableDeclarations() {
				if strings.HasPrefix(decl.Table, clusterMatViewBackingPrefix) {
					continue
				}
				st.shadowTableDecls[decl.Table] = decl.CreateTable
				st.baseTableDecl[decl.Table] = decl.CreateTable
			}
			for _, pl := range snap.config.Placements {
				if strings.HasPrefix(pl.Table, clusterMatViewBackingPrefix) || strings.HasPrefix(pl.Table, "__gidx_") {
					continue
				}
				if _, exists := st.shadowTables[pl.Table]; !exists {
					info, ok := snap.declaredTableInfo(pl.Table)
					if !ok {
						pk := "/id"
						var pks []string
						if len(pl.Columns) > 0 && pl.Columns[0] != "" {
							pk = pl.Columns[0]
							pks = slices.Clone(pl.Columns)
						} else {
							pks = []string{pk}
						}
						info = driver.TableInfo{Name: pl.Table, PrimaryKey: pk, PrimaryKeys: pks}
					}
					st.shadowTables[pl.Table] = info
					st.baseTableExisted[pl.Table] = true
				}
			}
		}
	}
	if s.backend != nil {
		reg := s.backend.viewRegistry()
		reg.mu.RLock()
		for name, info := range reg.views {
			st.shadowViews[name] = cloneViewInfo(info)
		}
		reg.mu.RUnlock()

		mgr := s.backend.sequenceManager()
		mgr.mu.RLock()
		for name, rt := range mgr.sequences {
			rt.mu.Lock()
			if !rt.dropped {
				rec := rt.meta
				rec.LastValue = rt.curValue
				rec.IsCalled = rt.curCalled
				st.shadowSequences[name] = rec
			}
			rt.mu.Unlock()
		}
		mgr.mu.RUnlock()
	}
	s.txDDL = st
	return st
}

func (st *sessionDDLState) tableInfos() []driver.TableInfo {
	out := make([]driver.TableInfo, 0, len(st.shadowTables))
	for _, info := range st.shadowTables {
		cp := cloneTableInfo(info)
		cp.Indexes = slices.Clone(st.shadowIndexes[info.Name])
		out = append(out, cp)
	}
	slices.SortFunc(out, func(a, b driver.TableInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (st *sessionDDLState) viewInfos() []driver.ViewInfo {
	out := make([]driver.ViewInfo, 0, len(st.shadowViews))
	for _, v := range st.shadowViews {
		if v.Materialized {
			continue
		}
		out = append(out, cloneViewInfo(v))
	}
	slices.SortFunc(out, func(a, b driver.ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (st *sessionDDLState) sequenceInfos() []driver.SequenceInfo {
	out := make([]driver.SequenceInfo, 0, len(st.shadowSequences))
	for _, rec := range st.shadowSequences {
		dt := rec.DataType
		if dt == "" {
			dt = "BIGINT"
		}
		out = append(out, driver.SequenceInfo{
			Name:      rec.Name,
			DataType:  dt,
			Start:     rec.Start,
			MinValue:  rec.MinValue,
			MaxValue:  rec.MaxValue,
			Increment: rec.Increment,
			Cycle:     rec.Cycle,
			Cache:     rec.Cache,
			HasLast:   rec.IsCalled,
			LastValue: rec.LastValue,
		})
	}
	slices.SortFunc(out, func(a, b driver.SequenceInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (st *sessionDDLState) expandViews(text string, tree *sqlast.SelectStmt) (string, bool, error) {
	if st == nil || len(st.shadowViews) == 0 {
		return text, false, nil
	}
	tempReg := &distributedViewRegistry{
		views:             st.shadowViews,
		inlineTransparent: true,
	}
	return tempReg.expandViewAndMatViewSQL(text, tree)
}

func (st *sessionDDLState) hasRelation(name string) bool {
	if st == nil {
		return false
	}
	if _, ok := st.shadowTables[name]; ok {
		return true
	}
	if _, ok := st.shadowViews[name]; ok {
		return true
	}
	return false
}

// buildShadowTableInfoAndConstraints compiles a canonical CREATE TABLE SQL
// string into TableInfo, ClusterTableConstraints, and secondary unique constraints.
func buildShadowTableInfoAndConstraints(
	createSQL string,
	ct *sqlast.CreateTableStmt,
) (driver.TableInfo, *driver.ClusterTableConstraints, [][]string, error) {
	canonicalSQL := renderReplicatedCreateTable(ct)
	constraints, err := driver.CompileClusterTableConstraints(canonicalSQL)
	if err != nil {
		return driver.TableInfo{}, nil, nil, err
	}
	pkPtrs := make([]string, 0, len(ct.PrimaryKey))
	for _, p := range ct.PrimaryKey {
		if p != nil {
			pkPtrs = append(pkPtrs, string(p.AppendPointer(nil)))
		}
	}
	pkPtr := ""
	if len(pkPtrs) > 0 {
		pkPtr = pkPtrs[0]
	}
	info := driver.TableInfo{
		Name:        strings.Clone(ct.Table),
		PrimaryKey:  pkPtr,
		PrimaryKeys: pkPtrs,
	}
	var checkNames []string
	addCheck := func(name, sqlText string) {
		trimmed := strings.TrimSpace(sqlText)
		if trimmed == "" {
			return
		}
		info.Checks = append(info.Checks, trimmed)
		checkNames = append(checkNames, name)
	}
	var uniqueConstraints [][]string
	for _, column := range ct.Columns {
		if column.Path == nil {
			continue
		}
		ptr := string(column.Path.AppendPointer(nil))
		colInfo := driver.ColumnInfo{
			Path:          ptr,
			Types:         column.Type,
			Required:      column.Required,
			SQLType:       column.SQLType,
			DefaultSQL:    column.DefaultSQL,
			GeneratedExpr: column.GeneratedSQL,
		}
		if column.Identity == sqlast.IdentityAlways {
			colInfo.Identity = "always"
		} else if column.Identity == sqlast.IdentityByDefault {
			colInfo.Identity = "by_default"
		}
		info.Columns = append(info.Columns, colInfo)
		if column.Unique && ptr != pkPtr {
			uniqueConstraints = append(uniqueConstraints, []string{ptr})
		}
		if strings.TrimSpace(column.CheckSQL) != "" {
			addCheck(column.CheckName, column.CheckSQL)
		}
	}
	for _, uc := range ct.UniqueConstraints {
		if len(uc) == 0 {
			continue
		}
		ptrs := make([]string, 0, len(uc))
		for _, p := range uc {
			if p != nil {
				ptrs = append(ptrs, string(p.AppendPointer(nil)))
			}
		}
		if len(ptrs) == 1 && ptrs[0] == pkPtr {
			continue
		}
		if len(ptrs) > 0 {
			uniqueConstraints = append(uniqueConstraints, ptrs)
		}
	}
	if err := collectTableValidators(&info, ct, addCheck); err != nil {
		return driver.TableInfo{}, nil, nil, err
	}
	for _, cn := range checkNames {
		if cn != "" {
			info.CheckNames = checkNames
			break
		}
	}
	if constraints != nil {
		for _, fk := range constraints.ForeignKeys() {
			var refCols []string
			if len(fk.RefColumns) > 0 {
				refCols = make([]string, len(fk.RefColumns))
				for j, rc := range fk.RefColumns {
					refCols[j] = columnToJSONPointer(rc)
				}
			}
			info.ForeignKeys = append(info.ForeignKeys, driver.ForeignKeyInfo{
				Name:       fk.Name,
				Columns:    slices.Clone(fk.Pointers),
				RefTable:   fk.RefTable,
				RefColumns: refCols,
				OnDelete:   fk.OnDelete.String(),
				OnUpdate:   fk.OnUpdate.String(),
			})
		}
	}
	return info, constraints, uniqueConstraints, nil
}

// execTransactionalDDL validates and stages a DDL statement inside an explicit
// cluster transaction. Validation failures leave s.txDDL untouched and transition
// the session to SessionFailedTransaction (SQLSTATE 25P02 for subsequent commands).
func (s *postgresSession) execTransactionalDDL(
	ctx context.Context,
	p *postgresDDLStatement,
) (driver.Result, error) {
	if s.txReadOnly {
		s.MarkFailed()
		return driver.Result{}, driver.ErrReadOnlyTransaction
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return driver.Result{}, driver.ErrTransactionFailed
	}
	var parser sqlast.Parser
	var parsed sqlast.Statement
	if err := parser.ParseStatement(&parsed, p.text); err != nil {
		s.MarkFailed()
		return driver.Result{}, err
	}
	if err := ValidateClusterDDL(p.text, &parsed); err != nil {
		s.MarkFailed()
		return driver.Result{}, err
	}
	if err := rejectReplicatedUniqueIndex(p.text, &parsed); err != nil {
		s.MarkFailed()
		return driver.Result{}, err
	}

	// Clone or lazily initialize shadow state on a candidate copy so ANY
	// validation failure leaves s.txDDL 100% unmodified!
	var work *sessionDDLState
	if s.txDDL == nil {
		work = s.ensureTxDDLState().clone()
		// ensureTxDDLState attached an empty snapshot; reset s.txDDL if validation fails.
		s.txDDL = nil
	} else {
		work = s.txDDL.clone()
	}

	if len(work.ops) >= maxClusterTxDDLStatements {
		s.MarkFailed()
		return driver.Result{}, fmt.Errorf("%w: transaction exceeds %d staged DDL statements", driver.ErrTransactionTooLarge, maxClusterTxDDLStatements)
	}

	res, err := s.applyStagedDDLToWork(ctx, work, p.text, &parsed)
	if err != nil {
		s.MarkFailed()
		return driver.Result{}, err
	}
	work.epoch++
	s.txDDL = work
	return res, nil
}

func (s *postgresSession) applyStagedDDLToWork(
	ctx context.Context,
	work *sessionDDLState,
	text string,
	parsed *sqlast.Statement,
) (driver.Result, error) {
	switch parsed.Kind {
	case sqlast.KindCreateTable:
		return s.stageClusterCreateTable(ctx, work, text, parsed.CreateTable)
	case sqlast.KindDropTable:
		return s.stageClusterDropTable(work, text, parsed.DropTable)
	case sqlast.KindAlterTable:
		return s.stageClusterAlterTable(work, text, parsed.AlterTable)
	case sqlast.KindCreateIndex:
		return s.stageClusterCreateIndex(work, text, parsed.CreateIndex)
	case sqlast.KindDropIndex:
		return s.stageClusterDropIndex(work, text, parsed.DropIndex)
	case sqlast.KindTruncate:
		return s.stageClusterTruncate(work, text, parsed.Truncate)
	case sqlast.KindCreateView:
		return s.stageClusterCreateView(work, text, parsed.CreateView)
	case sqlast.KindDropView:
		return s.stageClusterDropView(work, parsed.DropView)
	case sqlast.KindCreateSequence:
		return s.stageClusterCreateSequence(work, text, parsed.CreateSequence)
	case sqlast.KindAlterSequence:
		return s.stageClusterAlterSequence(work, text, parsed.AlterSequence)
	case sqlast.KindDropSequence:
		return s.stageClusterDropSequence(work, text, parsed.DropSequence)
	default:
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(text, 0, "statement is not supported inside a cluster DDL transaction")
	}
}

func (s *postgresSession) stageClusterCreateTable(
	ctx context.Context,
	work *sessionDDLState,
	text string,
	ct *sqlast.CreateTableStmt,
) (driver.Result, error) {
	if ct == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	if ct.AsQuery != nil {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(text, 0, "CREATE TABLE AS SELECT inside a transaction is not yet supported on the cluster endpoint")
	}
	name := ct.Table
	if err := driver.ValidateReplicatedUserTableName(name); err != nil {
		return driver.Result{}, err
	}
	if _, exists := work.shadowTables[name]; exists {
		if ct.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, name)
	}
	if _, exists := work.shadowViews[name]; exists {
		if ct.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, name)
	}
	if _, exists := work.shadowSequences[name]; exists {
		if ct.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, name)
	}
	// Validate FKs against the shadow catalog (including tables created earlier in this tx).
	if err := validateShadowCreateTableForeignKeys(work, ct); err != nil {
		return driver.Result{}, err
	}
	if _, recorded := work.baseTableExisted[name]; !recorded {
		work.baseTableExisted[name] = false
	}
	canonicalCT := *ct
	canonicalCT.IfNotExists = false
	info, constraints, uniqueConstraints, err := buildShadowTableInfoAndConstraints(text, &canonicalCT)
	if err != nil {
		return driver.Result{}, err
	}
	canonicalSQL := renderReplicatedCreateTable(&canonicalCT)
	work.shadowTables[name] = info
	work.shadowTableDecls[name] = canonicalSQL
	work.shadowConstraints[name] = constraints
	work.shadowIndexes[name] = nil
	delete(work.droppedTables, name)
	work.createdTables[name] = true
	work.newTables[name] = &ephemeralClusterTable{
		name:              name,
		primaryKeys:       tableInfoPrimaryKeys(info),
		createSQL:         canonicalSQL,
		info:              cloneTableInfo(info),
		constraints:       constraints,
		uniqueConstraints: uniqueConstraints,
		rows:              make(map[string][]byte),
	}
	work.ops = append(work.ops, stagedClusterDDL{
		kind:         sqlast.KindCreateTable,
		sql:          strings.Clone(text),
		table:        name,
		isCatalogDDL: true,
	})
	return driver.Result{}, nil
}

func tableInfoPrimaryKeys(info driver.TableInfo) []string {
	if len(info.PrimaryKeys) > 0 {
		return slices.Clone(info.PrimaryKeys)
	}
	if info.PrimaryKey != "" {
		return []string{info.PrimaryKey}
	}
	return nil
}

func validateShadowCreateTableForeignKeys(work *sessionDDLState, create *sqlast.CreateTableStmt) error {
	if create == nil {
		return nil
	}
	colSet := make(map[string]struct{}, len(create.Columns))
	for i := range create.Columns {
		if create.Columns[i].Path != nil {
			colSet[string(create.Columns[i].Path.AppendPointer(nil))] = struct{}{}
		}
	}
	selfUniqueSets := make([][]string, 0, 1+len(create.UniqueConstraints))
	var selfPKPtrs []string
	if len(create.PrimaryKey) > 0 {
		selfPKPtrs = make([]string, 0, len(create.PrimaryKey))
		for _, p := range create.PrimaryKey {
			if p != nil {
				selfPKPtrs = append(selfPKPtrs, string(p.AppendPointer(nil)))
			}
		}
		if len(selfPKPtrs) == len(create.PrimaryKey) {
			selfUniqueSets = append(selfUniqueSets, selfPKPtrs)
		} else {
			selfPKPtrs = nil
		}
	}
	for i := range create.Columns {
		if create.Columns[i].Unique && create.Columns[i].Path != nil {
			selfUniqueSets = append(selfUniqueSets, []string{string(create.Columns[i].Path.AppendPointer(nil))})
		}
	}
	for _, uq := range create.UniqueConstraints {
		ptrs := make([]string, 0, len(uq))
		for _, p := range uq {
			if p != nil {
				ptrs = append(ptrs, string(p.AppendPointer(nil)))
			}
		}
		if len(ptrs) == len(uq) && len(ptrs) > 0 {
			selfUniqueSets = append(selfUniqueSets, ptrs)
		}
	}

	validateOne := func(childPtrs []string, refTable string, refPtrs []string) error {
		if len(childPtrs) < 1 || len(childPtrs) > 4 {
			return fmt.Errorf("%w: foreign key must specify between 1 and 4 columns", driver.ErrInvalidForeignKey)
		}
		if len(colSet) > 0 {
			for _, cp := range childPtrs {
				if _, exists := colSet[cp]; !exists {
					return fmt.Errorf("%w: column %q referenced in foreign key constraint does not exist",
						query.ErrUndefinedColumn, unescapePointerColumn(cp))
				}
			}
		}
		if len(refPtrs) > 0 && len(refPtrs) != len(childPtrs) {
			return fmt.Errorf("%w: number of referencing (%d) and referenced (%d) columns do not match",
				driver.ErrInvalidForeignKey, len(childPtrs), len(refPtrs))
		}
		if strings.EqualFold(refTable, create.Table) {
			targetPtrs := refPtrs
			if len(targetPtrs) == 0 {
				if len(selfPKPtrs) == 0 || len(childPtrs) != len(selfPKPtrs) {
					return fmt.Errorf("%w: referenced table %q has no matching primary key", driver.ErrInvalidForeignKey, refTable)
				}
				targetPtrs = selfPKPtrs
			}
			for _, uq := range selfUniqueSets {
				if matchPointerSets(uq, targetPtrs) {
					return nil
				}
			}
			return fmt.Errorf("%w: there is no unique constraint matching given keys for referenced table %q",
				driver.ErrInvalidForeignKey, refTable)
		}
		parentInfo, hasParent := work.shadowTables[refTable]
		if !hasParent {
			return nil
		}
		parentPKs := tableInfoPrimaryKeys(parentInfo)
		targetPtrs := refPtrs
		if len(targetPtrs) == 0 {
			if len(parentPKs) == 0 || len(childPtrs) != len(parentPKs) {
				return fmt.Errorf("%w: number of referencing (%d) and referenced (%d) columns do not match for table %q",
					driver.ErrInvalidForeignKey, len(childPtrs), len(parentPKs), refTable)
			}
			targetPtrs = parentPKs
		}
		if len(parentPKs) > 0 && matchPointerSets(parentPKs, targetPtrs) {
			return nil
		}
		for _, idx := range work.shadowIndexes[refTable] {
			if idx.Unique && matchPointerSets(idx.Paths, targetPtrs) {
				return nil
			}
		}
		if nt := work.newTables[refTable]; nt != nil {
			for _, uq := range nt.uniqueConstraints {
				if matchPointerSets(uq, targetPtrs) {
					return nil
				}
			}
		}
		return fmt.Errorf("%w: there is no unique constraint matching given keys for referenced table %q",
			driver.ErrInvalidForeignKey, refTable)
	}

	for _, col := range create.Columns {
		if col.ForeignKey != nil && col.Path != nil {
			refPtrs := make([]string, 0, len(col.ForeignKey.RefColumns))
			for _, p := range col.ForeignKey.RefColumns {
				if p != nil {
					refPtrs = append(refPtrs, string(p.AppendPointer(nil)))
				}
			}
			if err := validateOne([]string{string(col.Path.AppendPointer(nil))}, col.ForeignKey.RefTable, refPtrs); err != nil {
				return err
			}
		}
	}
	for _, fk := range create.ForeignKeys {
		childPtrs := make([]string, 0, len(fk.Columns))
		for _, p := range fk.Columns {
			if p != nil {
				childPtrs = append(childPtrs, string(p.AppendPointer(nil)))
			}
		}
		refPtrs := make([]string, 0, len(fk.RefColumns))
		for _, p := range fk.RefColumns {
			if p != nil {
				refPtrs = append(refPtrs, string(p.AppendPointer(nil)))
			}
		}
		if err := validateOne(childPtrs, fk.RefTable, refPtrs); err != nil {
			return err
		}
	}
	return nil
}

func (s *postgresSession) stageClusterDropTable(
	work *sessionDDLState,
	text string,
	drop *sqlast.DropTableStmt,
) (driver.Result, error) {
	if drop == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	name := drop.Table
	if info, isView := work.shadowViews[name]; isView {
		if info.Materialized {
			return driver.Result{}, fmt.Errorf("%w: %q is a materialized view, not a table", driver.ErrWrongObjectType, name)
		}
		return driver.Result{}, fmt.Errorf("%w: %q is a view, not a table", driver.ErrWrongObjectType, name)
	}
	if _, exists := work.shadowTables[name]; !exists {
		if drop.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, name)
	}
	// Check incoming foreign key references from other shadow tables.
	for otherName, otherInfo := range work.shadowTables {
		if otherName == name {
			continue
		}
		for _, fk := range otherInfo.ForeignKeys {
			if fk.RefTable == name {
				return driver.Result{}, fmt.Errorf("%w: cannot drop table %q because foreign key constraint %q on table %q depends on it",
					driver.ErrDependentObjects, name, fk.Name, otherName)
			}
		}
	}
	delete(work.shadowTables, name)
	delete(work.shadowTableDecls, name)
	delete(work.shadowConstraints, name)
	delete(work.shadowIndexes, name)
	delete(work.createdTables, name)
	delete(work.alteredTables, name)
	delete(work.truncatedTables, name)
	delete(work.newTables, name)
	delete(work.alteredOverlays, name)
	work.droppedTables[name] = true
	work.ops = append(work.ops, stagedClusterDDL{
		kind:         sqlast.KindDropTable,
		sql:          strings.Clone(text),
		table:        name,
		isCatalogDDL: true,
	})
	return driver.Result{}, nil
}

func (s *postgresSession) stageClusterAlterTable(
	work *sessionDDLState,
	text string,
	alt *sqlast.AlterTableStmt,
) (driver.Result, error) {
	if alt == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	table := alt.Table
	if info, isView := work.shadowViews[table]; isView {
		if info.Materialized {
			return driver.Result{}, fmt.Errorf("%w: %q is a materialized view, not a table", driver.ErrWrongObjectType, table)
		}
		return driver.Result{}, fmt.Errorf("%w: %q is a view, not a table", driver.ErrWrongObjectType, table)
	}
	tblInfo, exists := work.shadowTables[table]
	if len(tblInfo.Triggers) != 0 {
		return driver.Result{}, errClusterTriggerDependency
	}
	if !exists {
		if alt.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, table)
	}

	// Build a parsed CREATE TABLE AST from shadowTableDecls (synthesizing one if
	// an existing test fixture table had no explicit CreateTable declaration).
	declSQL := work.shadowTableDecls[table]
	if declSQL == "" {
		declSQL = synthesizeCreateTableSQLFromInfo(tblInfo)
	}
	var p sqlast.Parser
	var createdStmt sqlast.Statement
	if err := p.ParseStatement(&createdStmt, declSQL); err != nil || createdStmt.CreateTable == nil {
		return driver.Result{}, fmt.Errorf("gateway: parse shadow declaration for %q: %w", table, err)
	}
	ct := createdStmt.CreateTable
	pkPaths := tableInfoPrimaryKeys(tblInfo)
	if len(pkPaths) == 0 && len(ct.PrimaryKey) > 0 {
		for _, p := range ct.PrimaryKey {
			if p != nil {
				pkPaths = append(pkPaths, string(p.AppendPointer(nil)))
			}
		}
	}
	findCol := func(ptr string) int {
		for j := range ct.Columns {
			if ct.Columns[j].Path != nil && string(ct.Columns[j].Path.AppendPointer(nil)) == ptr {
				return j
			}
		}
		return -1
	}

	switch alt.Action {
	case sqlast.AlterAddColumn:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		if findCol(ptr) >= 0 {
			if alt.IfNotExists {
				return driver.Result{}, nil
			}
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrColumnExists, alt.Column.Path.Spec())
		}
		ct.Columns = append(ct.Columns, alt.Column)

	case sqlast.AlterDropColumn:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		colName := strings.TrimPrefix(ptr, "/")
		if slices.Contains(pkPaths, ptr) {
			return driver.Result{}, fmt.Errorf("%w: ALTER TABLE cannot drop primary key column %q", driver.ErrDependentObjects, ptr)
		}
		idx := findCol(ptr)
		if idx < 0 {
			if alt.IfExists {
				return driver.Result{}, nil
			}
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
		}
		for _, index := range work.shadowIndexes[table] {
			if slices.Contains(index.Paths, ptr) {
				return driver.Result{}, fmt.Errorf("%w: cannot drop indexed column %q of table %q", driver.ErrDependentObjects, colName, table)
			}
		}
		if genCol := driver.ColumnReferencedByGeneratedSQL(ct.Columns, ptr); genCol != "" {
			return driver.Result{}, fmt.Errorf("%w: cannot drop column %q of table %q because generated column %q depends on it", driver.ErrDependentObjects, colName, table, genCol)
		}
		ct.Columns = append(ct.Columns[:idx], ct.Columns[idx+1:]...)

	case sqlast.AlterSetNotNull:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		idx := findCol(ptr)
		if idx < 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
		}
		ct.Columns[idx].Required = true
		ct.Columns[idx].Type &^= sqlast.TypeNull

	case sqlast.AlterDropNotNull:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		if slices.Contains(pkPaths, ptr) {
			return driver.Result{}, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", driver.ErrInvalidTableDefinition, ptr)
		}
		idx := findCol(ptr)
		if idx < 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
		}
		ct.Columns[idx].Required = false
		ct.Columns[idx].Type |= sqlast.TypeNull

	case sqlast.AlterSetType:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		colName := strings.TrimPrefix(ptr, "/")
		idx := findCol(ptr)
		if idx < 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
		}
		col := &ct.Columns[idx]
		oldKind := col.Type &^ sqlast.TypeNull
		newKind := alt.Column.Type &^ sqlast.TypeNull
		usingSQL := strings.TrimSpace(alt.UsingSQL)
		if slices.Contains(pkPaths, ptr) && (oldKind != newKind || usingSQL != "") {
			return driver.Result{}, sqlast.NewFeatureNotSupportedError(text, alt.Pos,
				fmt.Sprintf("ALTER TABLE cannot change data type of primary key column %q on a cluster table", colName))
		}
		if err := driver.ValidateAlterTypeCompatibility(col.Type, alt.Column.Type, usingSQL != ""); err != nil {
			return driver.Result{}, err
		}
		nextType := newKind
		if !col.Required {
			nextType |= sqlast.TypeNull
		}
		col.Type = nextType
		col.ExactNumeric = alt.Column.ExactNumeric
		col.SQLType = alt.Column.SQLType

	case sqlast.AlterSetDefault:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		idx := findCol(ptr)
		if idx < 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
		}
		defSQL := strings.TrimSpace(alt.Column.DefaultSQL)
		if err := driver.ValidateAlterTypeDefaultCompatibility(defSQL, ct.Columns[idx].Type); err != nil {
			return driver.Result{}, err
		}
		ct.Columns[idx].HasDefault = true
		ct.Columns[idx].DefaultExpr = alt.Column.DefaultExpr
		ct.Columns[idx].DefaultSQL = defSQL

	case sqlast.AlterDropDefault:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		idx := findCol(ptr)
		if idx < 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
		}
		ct.Columns[idx].HasDefault = false
		ct.Columns[idx].DefaultExpr = nil
		ct.Columns[idx].DefaultSQL = ""

	case sqlast.AlterAddConstraint:
		chkSQL := strings.TrimSpace(alt.Column.CheckSQL)
		if chkSQL == "" {
			return driver.Result{}, ErrSchemaRollout
		}
		if alt.NewName != "" && slices.Contains(collectDDLConstraintNames(table, ct), alt.NewName) {
			return driver.Result{}, fmt.Errorf("%w: constraint %q for relation %q already exists", driver.ErrConstraintExists, alt.NewName, table)
		}
		for len(ct.CheckNames) < len(ct.CheckSQLs) {
			ct.CheckNames = append(ct.CheckNames, "")
		}
		ct.CheckConstraints = append(ct.CheckConstraints, alt.Column.CheckExpr)
		ct.CheckSQLs = append(ct.CheckSQLs, chkSQL)
		ct.CheckNames = append(ct.CheckNames, alt.NewName)

	case sqlast.AlterDropConstraint:
		cname := alt.NewName
		removed := false
		for j := range ct.CheckSQLs {
			if j < len(ct.CheckNames) && ct.CheckNames[j] == cname {
				ct.CheckSQLs = append(ct.CheckSQLs[:j], ct.CheckSQLs[j+1:]...)
				ct.CheckNames = append(ct.CheckNames[:j], ct.CheckNames[j+1:]...)
				if j < len(ct.CheckConstraints) {
					ct.CheckConstraints = append(ct.CheckConstraints[:j], ct.CheckConstraints[j+1:]...)
				}
				removed = true
				break
			}
		}
		if !removed {
			for j := range ct.Columns {
				if ct.Columns[j].CheckSQL != "" && ct.Columns[j].CheckName == cname {
					ct.Columns[j].CheckName = ""
					ct.Columns[j].CheckSQL = ""
					ct.Columns[j].CheckExpr = nil
					removed = true
					break
				}
			}
		}
		if !removed {
			if alt.IfExists {
				return driver.Result{}, nil
			}
			return driver.Result{}, fmt.Errorf("%w: constraint %q of relation %q does not exist", driver.ErrConstraintNotFound, cname, table)
		}

	case sqlast.AlterRenameConstraint:
		oldName, newName := alt.OldName, alt.NewName
		existing := collectDDLConstraintNames(table, ct)
		if slices.Contains(existing, newName) {
			return driver.Result{}, fmt.Errorf("%w: constraint %q for relation %q already exists", driver.ErrConstraintExists, newName, table)
		}
		renamed := false
		for j := range ct.CheckNames {
			if ct.CheckNames[j] == oldName {
				ct.CheckNames[j] = newName
				renamed = true
				break
			}
		}
		if !renamed {
			for j := range ct.Columns {
				if ct.Columns[j].CheckSQL != "" && ct.Columns[j].CheckName == oldName {
					ct.Columns[j].CheckName = newName
					renamed = true
					break
				}
			}
		}
		if !renamed {
			return driver.Result{}, fmt.Errorf("%w: constraint %q of relation %q does not exist", driver.ErrConstraintNotFound, oldName, table)
		}

	case sqlast.AlterRenameColumn:
		oldPtr := string(alt.Column.Path.AppendPointer(nil))
		oldCol := strings.TrimPrefix(oldPtr, "/")
		newCol := alt.NewName
		newPtr := "/" + newCol
		if slices.Contains(pkPaths, oldPtr) {
			return driver.Result{}, sqlast.NewFeatureNotSupportedError(text, alt.Pos,
				fmt.Sprintf("ALTER TABLE cannot rename primary key column %q on a cluster table", oldCol))
		}
		idx := findCol(oldPtr)
		if idx < 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, oldPtr)
		}
		if findCol(newPtr) >= 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrColumnExists, newPtr)
		}
		for _, index := range work.shadowIndexes[table] {
			if slices.Contains(index.Paths, oldPtr) {
				return driver.Result{}, fmt.Errorf("%w: cannot rename indexed column %q of table %q", driver.ErrDependentObjects, oldCol, table)
			}
		}
		ct.Columns[idx].Path = &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: newCol}}}

	case sqlast.AlterRenameTable:
		newName := alt.NewName
		if err := driver.ValidateReplicatedUserTableName(newName); err != nil {
			return driver.Result{}, err
		}
		if newName == table || work.hasRelation(newName) {
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, newName)
		}
		if _, exists := work.shadowSequences[newName]; exists {
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, newName)
		}
		ct.Table = newName
		info, constraints, uqs, err := buildShadowTableInfoAndConstraints(text, ct)
		if err != nil {
			return driver.Result{}, err
		}
		info.Indexes = slices.Clone(work.shadowIndexes[table])
		delete(work.shadowTables, table)
		delete(work.shadowTableDecls, table)
		delete(work.shadowConstraints, table)
		idxs := work.shadowIndexes[table]
		delete(work.shadowIndexes, table)
		work.shadowTables[newName] = info
		work.shadowTableDecls[newName] = renderReplicatedCreateTable(ct)
		work.shadowConstraints[newName] = constraints
		work.shadowIndexes[newName] = idxs
		work.droppedTables[table] = true
		delete(work.droppedTables, newName)
		if work.createdTables[table] {
			delete(work.createdTables, table)
			work.createdTables[newName] = true
			if nt := work.newTables[table]; nt != nil {
				delete(work.newTables, table)
				nt.name = newName
				nt.info = cloneTableInfo(info)
				nt.constraints = constraints
				nt.uniqueConstraints = uqs
				work.newTables[newName] = nt
			}
		} else {
			orig := table
			if prev, ok := work.renamedFrom[table]; ok {
				orig = prev
				delete(work.renamedFrom, table)
			}
			work.renamedFrom[newName] = orig
			work.alteredTables[newName] = true
			if ov := work.alteredOverlays[table]; ov != nil {
				delete(work.alteredOverlays, table)
				ov.name = newName
				work.alteredOverlays[newName] = ov
			}
		}
		work.ops = append(work.ops, stagedClusterDDL{
			kind:         sqlast.KindAlterTable,
			sql:          strings.Clone(text),
			table:        newName,
			isCatalogDDL: true,
		})
		return driver.Result{}, nil

	default:
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(text, 0, "unsupported ALTER TABLE action in transaction")
	}

	info, constraints, uqs, err := buildShadowTableInfoAndConstraints(text, ct)
	if err != nil {
		return driver.Result{}, err
	}
	info.Indexes = slices.Clone(work.shadowIndexes[table])

	// If table was created inside this tx, validate existing ephemeral rows against new constraints.
	if nt := work.newTables[table]; nt != nil {
		backfillDefault := alt.Action == sqlast.AlterAddColumn && alt.Column.HasDefault && constraints.HasDefaults()
		for _, k := range nt.order {
			doc := nt.rows[k]
			if backfillDefault {
				updated, err := constraints.ApplyDefaultsWithIdentity(doc, defaultClusterEphemeralDocBytes, sqlast.InsertOverridingNone, driver.ExprEnv{Clock: s.clock.current})
				if err != nil {
					return driver.Result{}, err
				}
				doc = updated
				nt.rows[k] = doc
			}
			if constraints.HasSchema() {
				if err := constraints.ValidateSchema(doc, defaultClusterEphemeralDocBytes); err != nil {
					return driver.Result{}, err
				}
			}
			if constraints.HasChecks() {
				if err := constraints.ValidateCheck(doc, s.clock.current); err != nil {
					return driver.Result{}, err
				}
			}
		}
		nt.createSQL = renderReplicatedCreateTable(ct)
		nt.info = cloneTableInfo(info)
		nt.constraints = constraints
		nt.uniqueConstraints = uqs
	} else {
		work.alteredTables[table] = true
	}

	work.shadowTables[table] = info
	work.shadowTableDecls[table] = renderReplicatedCreateTable(ct)
	work.shadowConstraints[table] = constraints
	work.ops = append(work.ops, stagedClusterDDL{
		kind:         sqlast.KindAlterTable,
		sql:          strings.Clone(text),
		table:        table,
		isCatalogDDL: true,
	})
	return driver.Result{}, nil
}

func synthesizeCreateTableSQLFromInfo(info driver.TableInfo) string {
	var b strings.Builder
	b.WriteString("CREATE TABLE ")
	b.WriteString(quoteSQLIdentifier(info.Name))
	b.WriteString(" (")
	pkPaths := tableInfoPrimaryKeys(info)
	if len(info.Columns) == 0 {
		if len(pkPaths) == 0 {
			pkPaths = []string{"/id"}
		}
		for i, p := range pkPaths {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(quoteSQLIdentifier(strings.TrimPrefix(p, "/")))
			b.WriteString(" TEXT")
			if len(pkPaths) == 1 {
				b.WriteString(" PRIMARY KEY")
			} else {
				b.WriteString(" NOT NULL")
			}
		}
		if len(pkPaths) > 1 {
			b.WriteString(", PRIMARY KEY (")
			for i, p := range pkPaths {
				if i > 0 {
					b.WriteString(", ")
				}
				b.WriteString(quoteSQLIdentifier(strings.TrimPrefix(p, "/")))
			}
			b.WriteByte(')')
		}
	} else {
		for i, col := range info.Columns {
			if i > 0 {
				b.WriteString(", ")
			}
			colName := strings.TrimPrefix(col.Path, "/")
			b.WriteString(quoteSQLIdentifier(colName))
			b.WriteByte(' ')
			b.WriteString(columnSQLTypeFromInfo(col))
			if len(pkPaths) == 1 && col.Path == pkPaths[0] {
				b.WriteString(" PRIMARY KEY")
			} else if col.Required || slices.Contains(pkPaths, col.Path) {
				b.WriteString(" NOT NULL")
			}
		}
		if len(pkPaths) > 1 {
			b.WriteString(", PRIMARY KEY (")
			for i, p := range pkPaths {
				if i > 0 {
					b.WriteString(", ")
				}
				b.WriteString(quoteSQLIdentifier(strings.TrimPrefix(p, "/")))
			}
			b.WriteByte(')')
		}
	}
	b.WriteByte(')')
	return b.String()
}

func columnSQLTypeFromInfo(col driver.ColumnInfo) string {
	if col.SQLType != "" {
		return col.SQLType
	}
	nonNull := col.Types &^ sqlast.TypeNull
	switch nonNull {
	case sqlast.TypeInteger:
		return "INTEGER"
	case sqlast.TypeNumber, sqlast.TypeNumber | sqlast.TypeInteger:
		return "DOUBLE PRECISION"
	case sqlast.TypeBool:
		return "BOOLEAN"
	case sqlast.TypeString:
		return "TEXT"
	default:
		return "JSONB"
	}
}

func (s *postgresSession) stageClusterCreateIndex(
	work *sessionDDLState,
	text string,
	ci *sqlast.CreateIndexStmt,
) (driver.Result, error) {
	if ci == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	table := ci.Table
	if info, isView := work.shadowViews[table]; isView && !info.Materialized {
		return driver.Result{}, fmt.Errorf("%w: cannot create index on view %q", driver.ErrWrongObjectType, table)
	}
	tblInfo, exists := work.shadowTables[table]
	if !exists {
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, table)
	}
	for _, existing := range work.shadowIndexes[table] {
		if existing.Name == ci.Name {
			if ci.IfNotExists {
				return driver.Result{}, nil
			}
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrIndexExists, ci.Name)
		}
	}
	paths := make([]string, len(ci.Paths))
	for i, p := range ci.Paths {
		if p != nil {
			paths[i] = string(p.AppendPointer(nil))
		}
	}
	// If UNIQUE index on newly created ephemeral table, verify existing ephemeral rows don't violate it!
	if ci.Unique {
		if nt := work.newTables[table]; nt != nil {
			if err := nt.checkUniqueConstraint(ci.Name, paths); err != nil {
				return driver.Result{}, err
			}
			nt.uniqueConstraints = append(nt.uniqueConstraints, slices.Clone(paths))
		}
	}
	idxInfo := driver.IndexInfo{
		Name:   ci.Name,
		Unique: ci.Unique,
		Paths:  paths,
	}
	work.shadowIndexes[table] = append(work.shadowIndexes[table], idxInfo)
	tblInfo.Indexes = slices.Clone(work.shadowIndexes[table])
	work.shadowTables[table] = tblInfo
	if !work.createdTables[table] {
		work.alteredTables[table] = true
	}
	work.ops = append(work.ops, stagedClusterDDL{
		kind:         sqlast.KindCreateIndex,
		sql:          strings.Clone(text),
		table:        table,
		isCatalogDDL: true,
	})
	return driver.Result{}, nil
}

func (s *postgresSession) stageClusterDropIndex(
	work *sessionDDLState,
	text string,
	di *sqlast.DropIndexStmt,
) (driver.Result, error) {
	if di == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	var targetTable string
	found := false
	if di.HasTable {
		if info, isView := work.shadowViews[di.Table]; isView && !info.Materialized {
			return driver.Result{}, fmt.Errorf("%w: %q is a view, not a table", driver.ErrWrongObjectType, di.Table)
		}
		if _, exists := work.shadowTables[di.Table]; !exists {
			if di.IfExists {
				return driver.Result{}, nil
			}
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, di.Table)
		}
		targetTable = di.Table
		for _, idx := range work.shadowIndexes[targetTable] {
			if idx.Name == di.Name {
				found = true
				break
			}
		}
	} else {
		for tblName, idxs := range work.shadowIndexes {
			for _, idx := range idxs {
				if idx.Name == di.Name {
					if found {
						return driver.Result{}, fmt.Errorf("%w: %q exists on multiple tables; specify ON table", driver.ErrIndexAmbiguous, di.Name)
					}
					found = true
					targetTable = tblName
				}
			}
		}
	}
	if !found {
		if di.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrIndexNotFound, di.Name)
	}
	nextIdxs := make([]driver.IndexInfo, 0, len(work.shadowIndexes[targetTable])-1)
	for _, idx := range work.shadowIndexes[targetTable] {
		if idx.Name != di.Name {
			nextIdxs = append(nextIdxs, idx)
		}
	}
	work.shadowIndexes[targetTable] = nextIdxs
	tblInfo := work.shadowTables[targetTable]
	tblInfo.Indexes = slices.Clone(nextIdxs)
	work.shadowTables[targetTable] = tblInfo
	if !work.createdTables[targetTable] {
		work.alteredTables[targetTable] = true
	}
	work.ops = append(work.ops, stagedClusterDDL{
		kind:         sqlast.KindDropIndex,
		sql:          strings.Clone(text),
		table:        targetTable,
		isCatalogDDL: true,
	})
	return driver.Result{}, nil
}

func (s *postgresSession) stageClusterTruncate(
	work *sessionDDLState,
	text string,
	tr *sqlast.TruncateStmt,
) (driver.Result, error) {
	if tr == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	tables := tr.Tables
	if len(tables) == 0 && tr.Table != "" {
		tables = []string{tr.Table}
	}
	for _, tbl := range tables {
		if info, isView := work.shadowViews[tbl]; isView {
			if info.Materialized {
				return driver.Result{}, fmt.Errorf("%w: cannot TRUNCATE materialized view %q", driver.ErrWrongObjectType, tbl)
			}
			return driver.Result{}, fmt.Errorf("%w: cannot TRUNCATE view %q", driver.ErrWrongObjectType, tbl)
		}
		if _, exists := work.shadowTables[tbl]; !exists {
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, tbl)
		}
	}
	for _, tbl := range tables {
		if nt := work.newTables[tbl]; nt != nil {
			nt.rows = make(map[string][]byte)
			nt.order = nil
		} else {
			work.truncatedTables[tbl] = true
			work.alteredTables[tbl] = true
			info := work.shadowTables[tbl]
			work.alteredOverlays[tbl] = &ephemeralClusterTable{
				name:        tbl,
				primaryKeys: tableInfoPrimaryKeys(info),
				info:        cloneTableInfo(info),
				constraints: work.shadowConstraints[tbl],
				rows:        make(map[string][]byte),
				truncated:   true,
			}
		}
	}
	target := ""
	if len(tables) == 1 {
		target = tables[0]
	}
	work.ops = append(work.ops, stagedClusterDDL{
		kind:         sqlast.KindTruncate,
		sql:          strings.Clone(text),
		table:        target,
		isCatalogDDL: true,
	})
	return driver.Result{}, nil
}

func (s *postgresSession) stageClusterCreateView(
	work *sessionDDLState,
	text string,
	cv *sqlast.CreateViewStmt,
) (driver.Result, error) {
	if cv == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	if cv.Materialized {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(text, 0, "CREATE MATERIALIZED VIEW inside a cluster transaction is not supported")
	}
	name := cv.Name
	if strings.HasPrefix(name, clusterMatViewBackingPrefix) {
		return driver.Result{}, fmt.Errorf("gateway: view name %q uses reserved internal prefix", name)
	}
	if _, isTbl := work.shadowTables[name]; isTbl {
		if cv.OrReplace {
			return driver.Result{}, fmt.Errorf("%w: %q is a table, not a view", driver.ErrWrongObjectType, name)
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, name)
	}
	if prev, exists := work.shadowViews[name]; exists {
		if prev.Materialized {
			if cv.OrReplace {
				return driver.Result{}, fmt.Errorf("%w: %q is a materialized view, not a view", driver.ErrWrongObjectType, name)
			}
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrViewExists, name)
		}
		if cv.IfNotExists {
			return driver.Result{}, nil
		}
		if !cv.OrReplace {
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrViewExists, name)
		}
	}
	querySQL := cv.QuerySQL
	if querySQL == "" {
		querySQL = extractCreateViewQuery(text, cv)
	}
	if querySQL == "" {
		return driver.Result{}, ErrMalformedRequest
	}
	work.shadowViews[name] = driver.ViewInfo{
		Name:    name,
		Query:   querySQL,
		Columns: slices.Clone(cv.Columns),
	}
	work.viewsTouched = true
	work.createdViews[name] = true
	delete(work.droppedViews, name)
	work.ops = append(work.ops, stagedClusterDDL{
		kind:      sqlast.KindCreateView,
		sql:       strings.Clone(text),
		table:     name,
		isViewDDL: true,
	})
	return driver.Result{}, nil
}

func (s *postgresSession) stageClusterDropView(
	work *sessionDDLState,
	dv *sqlast.DropViewStmt,
) (driver.Result, error) {
	if dv == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	if dv.Materialized {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError("", 0, "DROP MATERIALIZED VIEW inside a cluster transaction is not supported")
	}
	name := dv.Name
	prev, exists := work.shadowViews[name]
	if exists && prev.Materialized {
		return driver.Result{}, fmt.Errorf("%w: %q is a materialized view, not a view", driver.ErrWrongObjectType, name)
	}
	if !exists {
		if _, isTbl := work.shadowTables[name]; isTbl {
			return driver.Result{}, fmt.Errorf("%w: %q is a table, not a view", driver.ErrWrongObjectType, name)
		}
		if dv.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrViewNotFound, name)
	}
	delete(work.shadowViews, name)
	work.viewsTouched = true
	delete(work.createdViews, name)
	work.droppedViews[name] = true
	work.ops = append(work.ops, stagedClusterDDL{
		kind:      sqlast.KindDropView,
		table:     name,
		isViewDDL: true,
	})
	return driver.Result{}, nil
}

func (s *postgresSession) stageClusterCreateSequence(
	work *sessionDDLState,
	text string,
	cs *sqlast.CreateSequenceStmt,
) (driver.Result, error) {
	if cs == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	name := normalizeClusterSequenceName(cs.Name)
	if name == "" {
		return driver.Result{}, fmt.Errorf("%w: empty sequence name", driver.ErrInvalidSequenceDefinition)
	}
	if _, exists := work.shadowSequences[name]; exists {
		if cs.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrSequenceExists, name)
	}
	if work.hasRelation(name) {
		return driver.Result{}, fmt.Errorf("%w: relation %q already exists", driver.ErrSequenceExists, name)
	}
	rec, err := buildClusterSequenceRecord(name, cs.Options, 1)
	if err != nil {
		return driver.Result{}, err
	}
	work.shadowSequences[name] = rec
	work.sequencesTouched = true
	work.createdSequences[name] = true
	delete(work.droppedSequences, name)
	work.ops = append(work.ops, stagedClusterDDL{
		kind:     sqlast.KindCreateSequence,
		sql:      strings.Clone(text),
		table:    name,
		isSeqDDL: true,
	})
	return driver.Result{}, nil
}

func (s *postgresSession) stageClusterAlterSequence(
	work *sessionDDLState,
	text string,
	as *sqlast.AlterSequenceStmt,
) (driver.Result, error) {
	if as == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	name := normalizeClusterSequenceName(as.Name)
	rec, exists := work.shadowSequences[name]
	if !exists {
		if as.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}
	opts := as.Options
	dt := rec.DataType
	if dt == "" {
		dt = "BIGINT"
	}
	if opts.HasDataType {
		dt = strings.ToUpper(opts.DataType)
		rec.DataType = dt
	}
	typeMin, typeMax := clusterSequenceTypeBounds(dt)
	if opts.HasIncrement {
		if opts.Increment == 0 {
			return driver.Result{}, fmt.Errorf("%w: INCREMENT must not be zero", driver.ErrInvalidSequenceDefinition)
		}
		rec.Increment = opts.Increment
	}
	if opts.NoMinValue {
		if rec.Increment > 0 {
			rec.MinValue = 1
		} else {
			rec.MinValue = typeMin
		}
	} else if opts.HasMinValue {
		rec.MinValue = opts.MinValue
	}
	if opts.NoMaxValue {
		if rec.Increment > 0 {
			rec.MaxValue = typeMax
		} else {
			rec.MaxValue = -1
		}
	} else if opts.HasMaxValue {
		rec.MaxValue = opts.MaxValue
	}
	if rec.MinValue >= rec.MaxValue || rec.MinValue < typeMin || rec.MaxValue > typeMax {
		return driver.Result{}, fmt.Errorf("%w: invalid sequence bounds [%d, %d]", driver.ErrInvalidSequenceDefinition, rec.MinValue, rec.MaxValue)
	}
	if opts.HasStart {
		if opts.Start < rec.MinValue || opts.Start > rec.MaxValue {
			return driver.Result{}, fmt.Errorf("%w: START value out of range", driver.ErrInvalidSequenceDefinition)
		}
		rec.Start = opts.Start
	}
	if opts.HasCache {
		if opts.Cache < 1 {
			return driver.Result{}, fmt.Errorf("%w: CACHE must be positive", driver.ErrInvalidSequenceDefinition)
		}
		rec.Cache = opts.Cache
	}
	if opts.HasCycle {
		rec.Cycle = opts.Cycle
	}
	if opts.HasRestart {
		if opts.HasRestartValue {
			rec.LastValue = opts.RestartValue
		} else {
			rec.LastValue = rec.Start
		}
		rec.IsCalled = false
	}
	if err := validateClusterSequenceRecord(rec); err != nil {
		return driver.Result{}, err
	}
	work.shadowSequences[name] = rec
	work.sequencesTouched = true
	work.alteredSequences[name] = true
	work.ops = append(work.ops, stagedClusterDDL{
		kind:     sqlast.KindAlterSequence,
		sql:      strings.Clone(text),
		table:    name,
		isSeqDDL: true,
	})
	return driver.Result{}, nil
}

func (s *postgresSession) stageClusterDropSequence(
	work *sessionDDLState,
	text string,
	ds *sqlast.DropSequenceStmt,
) (driver.Result, error) {
	if ds == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	name := normalizeClusterSequenceName(ds.Name)
	if _, exists := work.shadowSequences[name]; !exists {
		if ds.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}
	delete(work.shadowSequences, name)
	work.sequencesTouched = true
	delete(work.createdSequences, name)
	delete(work.alteredSequences, name)
	work.droppedSequences[name] = true
	work.ops = append(work.ops, stagedClusterDDL{
		kind:     sqlast.KindDropSequence,
		sql:      strings.Clone(text),
		table:    name,
		isSeqDDL: true,
	})
	return driver.Result{}, nil
}

// --- Ephemeral Shadow Table DML & RYOW Execution ---

func (e *ephemeralClusterTable) checkUniqueConstraint(name string, paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	ptrs := make([]vibejson.CompiledPointer, len(paths))
	for i, p := range paths {
		cp, err := vibejson.CompilePointer(p)
		if err != nil {
			return err
		}
		ptrs[i] = cp
	}
	seen := make(map[string]struct{}, len(e.rows))
	for _, k := range e.order {
		doc := e.rows[k]
		tuple, ok, err := extractEphemeralUniqueTuple(doc, ptrs)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if _, dup := seen[tuple]; dup {
			return fmt.Errorf("%w: index %q duplicate value", driver.ErrUniqueConstraint, name)
		}
		seen[tuple] = struct{}{}
	}
	return nil
}

func (e *ephemeralClusterTable) checkAllUniqueConstraintsForRow(pk string, doc []byte) error {
	for idx, paths := range e.uniqueConstraints {
		ptrs := make([]vibejson.CompiledPointer, len(paths))
		for i, p := range paths {
			cp, err := vibejson.CompilePointer(p)
			if err != nil {
				return err
			}
			ptrs[i] = cp
		}
		cand, ok, err := extractEphemeralUniqueTuple(doc, ptrs)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		for _, otherKey := range e.order {
			if otherKey == pk {
				continue
			}
			otherTuple, otherOK, err := extractEphemeralUniqueTuple(e.rows[otherKey], ptrs)
			if err != nil {
				return err
			}
			if otherOK && otherTuple == cand {
				return fmt.Errorf("%w: unique constraint %d on %q", driver.ErrUniqueConstraint, idx+1, e.name)
			}
		}
	}
	return nil
}

func extractEphemeralUniqueTuple(doc []byte, ptrs []vibejson.CompiledPointer) (string, bool, error) {
	var buf []byte
	for _, cp := range ptrs {
		val, found, err := cp.GetRaw(doc)
		if err != nil {
			return "", false, err
		}
		if !found || val.IsNull() {
			return "", false, nil
		}
		var ok bool
		switch val.Kind() {
		case jsondoc.Bool:
			b, _ := val.Bool()
			buf, ok = orderedkey.AppendBool(buf, b, orderedkey.Ascending)
		case jsondoc.Number:
			num, _ := val.NumberBytes()
			buf, ok = orderedkey.AppendNumber(buf, num, orderedkey.Ascending)
		case jsondoc.String:
			buf, ok = orderedkey.AppendJSONString(buf, val.Bytes(), orderedkey.Ascending)
		default:
			return "", false, store.ErrIndexScalar
		}
		if !ok {
			return "", false, store.ErrIndexScalar
		}
	}
	return string(buf), true, nil
}

func (e *ephemeralClusterTable) putDoc(pk string, doc []byte) {
	if _, exists := e.rows[pk]; !exists {
		e.order = append(e.order, pk)
	}
	e.rows[pk] = bytes.Clone(doc)
	if e.deleted != nil {
		delete(e.deleted, pk)
	}
}

func (e *ephemeralClusterTable) deleteDoc(pk string) bool {
	if _, exists := e.rows[pk]; !exists {
		if e.deleted == nil {
			e.deleted = make(map[string]bool)
		}
		e.deleted[pk] = true
		return false
	}
	delete(e.rows, pk)
	for i, k := range e.order {
		if k == pk {
			e.order = append(e.order[:i], e.order[i+1:]...)
			break
		}
	}
	if e.deleted == nil {
		e.deleted = make(map[string]bool)
	}
	e.deleted[pk] = true
	return true
}

func (e *ephemeralClusterTable) populateStoreDB(db *store.Database) error {
	col, err := db.CreateTable(e.name, store.Options{})
	if err != nil {
		return err
	}
	for _, k := range e.order {
		if _, err := col.Put(k, e.rows[k]); err != nil {
			return err
		}
	}
	return nil
}

// txDDLQueryTables checks whether a SELECT inside a tx with staged DDL hits any
// dropped table (returning 42P01) or any shadow-managed table (created,
// truncated, or overlaid altered table) requiring session-local merged execution.
func (s *postgresSession) txDDLQueryTables(tree *sqlast.SelectStmt) (tables []string, localNeeded bool, err error) {
	if s.txDDL == nil || tree == nil {
		return nil, false, nil
	}
	refs := collectSelectPhysicalTables(tree)
	for _, name := range refs {
		if s.txDDL.droppedTables[name] {
			return nil, false, fmt.Errorf("%w: %q", driver.ErrTableNotFound, name)
		}
		if s.txDDL.createdTables[name] || s.txDDL.truncatedTables[name] ||
			s.txDDL.alteredOverlays[name] != nil || s.txDDL.renamedFrom[name] != "" {
			localNeeded = true
		}
	}
	return refs, localNeeded, nil
}

// queryTxDDLLocalInto executes a SELECT referencing one or more shadow-managed
// tables (created/truncated/altered/renamed in this tx) by building a merged
// in-memory store.Database containing ephemeral rows + committed rows of any
// joined existing tables.
func (s *postgresSession) queryTxDDLLocalInto(
	ctx context.Context,
	p *postgresStatement,
	args []any,
	rows *pgwire.BackendRows,
) error {
	var db store.Database
	refs := collectSelectPhysicalTables(p.tree)
	for _, name := range refs {
		if nt := s.txDDL.newTables[name]; nt != nil {
			if err := nt.populateStoreDB(&db); err != nil {
				return err
			}
			continue
		}
		if s.txDDL.truncatedTables[name] {
			ov := s.txDDL.alteredOverlays[name]
			if ov != nil {
				if err := ov.populateStoreDB(&db); err != nil {
					return err
				}
			} else {
				if _, err := db.CreateTable(name, store.Options{}); err != nil {
					return err
				}
			}
			continue
		}
		// Pre-existing table (possibly altered or renamed): load committed docs
		// and overlay any alteredOverlays[name] edits!
		sourceTable := name
		if orig, ok := s.txDDL.renamedFrom[name]; ok && orig != "" {
			sourceTable = orig
		}
		col, err := db.CreateTable(name, store.Options{})
		if err != nil {
			return err
		}
		committedDocs, err := s.fetchTableDocsForShadowQuery(ctx, sourceTable)
		if err != nil {
			return err
		}
		ov := s.txDDL.alteredOverlays[name]
		pkPtrs := tableInfoPrimaryKeys(s.txDDL.shadowTables[name])
		for i, doc := range committedDocs {
			pk := strconv.Itoa(i)
			if len(pkPtrs) > 0 {
				if _, extracted, pkErr := extractDistributedPrimaryKey(doc, pkPtrs); pkErr == nil {
					pk = extracted
				}
			}
			if ov != nil {
				if ov.deleted[pk] {
					continue
				}
				if repl, shadowed := ov.rows[pk]; shadowed {
					doc = repl
				}
			}
			if _, err := col.Put(pk, doc); err != nil {
				return err
			}
		}
		if ov != nil {
			for _, pk := range ov.order {
				if _, err := col.Put(pk, ov.rows[pk]); err != nil {
					return err
				}
			}
		}
	}

	driving := p.compiled.Table()
	if driving == "" && len(refs) > 0 {
		driving = refs[0]
	}
	exec := &query.Exec{Options: query.ExecOptions{
		Clock:             s.clock.current,
		Cancel:            s.flag,
		Memory:            s.statementMemory(),
		ResultRows:        s.rows,
		ResultBytes:       s.bytes,
		IntermediateBytes: s.intermediate,
		SpillBytes:        s.tempFileLimit,
		Sequences:         s.sequenceSession(),
		Extensions:        s.queryExtensions(),
	}}
	cursor, err := p.compiled.RunInto(exec, query.FromDatabase(db.Snapshot(), driving), args)
	if err != nil {
		exec.Release()
		return err
	}
	if setErr := rows.SetMaterialized(cursor, func() error { exec.Release(); return nil }); setErr != nil {
		exec.Release()
		return setErr
	}
	return nil
}

func (s *postgresSession) fetchTableDocsForShadowQuery(ctx context.Context, tableName string) ([][]byte, error) {
	if s.backend == nil || s.backend.Executor == nil {
		return nil, nil
	}
	selectSQL := `SELECT "$doc" FROM ` + quoteSQLIdentifier(tableName)
	if s.distTx != nil {
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, selectSQL); err != nil {
			return nil, err
		}
		compiled, err := query.PrepareParsedStatement(selectSQL, parsed.Select)
		if err != nil {
			return nil, err
		}
		defer compiled.Release()
		cursor, release, err := s.distTx.QueryPrepared(ctx, compiled, parsed.Select, nil, query.ExecOptions{
			Clock:  s.clock.current,
			Cancel: s.flag, ResultRows: s.rows, ResultBytes: s.bytes, Extensions: s.queryExtensions(),
		})
		if err != nil {
			return nil, err
		}
		var docs [][]byte
		for cursor.Next() {
			cell := cursor.Cell(0)
			if !cell.IsNull() {
				docs = append(docs, bytes.Clone(cell.Payload()))
			}
		}
		if release != nil {
			_ = release()
		}
		return docs, nil
	}
	res, err := s.backend.Executor.queryForMutation(ctx, Query{SQL: selectSQL, Class: ClassBatch})
	if err != nil {
		return nil, err
	}
	docs := make([][]byte, 0, len(res.Rows))
	for _, r := range res.Rows {
		if len(r) > 0 && !r[0].Null {
			docs = append(docs, bytes.Clone(r[0].Bytes))
		}
	}
	return docs, nil
}

// execTxDDLWrite executes INSERT/UPDATE/DELETE targeting a table created,
// altered, or truncated inside the current cluster transaction.
func (s *postgresSession) execTxDDLWrite(
	ctx context.Context,
	p *postgresWriteStatement,
	args []any,
) (*Result, error) {
	if s.txReadOnly {
		return nil, driver.ErrReadOnlyTransaction
	}
	if s.txDDL == nil {
		return nil, driver.ErrTransactionFailed
	}
	table := p.table
	if s.txDDL.droppedTables[table] {
		return nil, fmt.Errorf("%w: %q", driver.ErrTableNotFound, table)
	}
	if len(args) != p.params {
		return nil, ErrPlanParameters
	}
	var parser sqlast.Parser
	var parsed sqlast.Statement
	if err := parser.ParseStatement(&parsed, p.text); err != nil {
		return nil, err
	}
	types := make([]sqlast.SQLType, parsed.Params())
	if err := (gatewayColumnResolver{session: s}).bindTypes(ctx, &parsed, types); err != nil {
		return nil, err
	}
	args, err := coerceStatementArgs(ctx, args, types)
	if err != nil {
		return nil, err
	}

	isNew := s.txDDL.createdTables[table]
	var target *ephemeralClusterTable
	if isNew {
		target = s.txDDL.newTables[table]
	} else {
		// Pre-existing altered/truncated table: ensure an overlay exists for RYOW
		// and validate against shadowConstraints; also record a deferred write to
		// replay after DDLBatch at COMMIT!
		target = s.txDDL.alteredOverlays[table]
		if target == nil {
			info := s.txDDL.shadowTables[table]
			target = &ephemeralClusterTable{
				name:        table,
				primaryKeys: tableInfoPrimaryKeys(info),
				info:        cloneTableInfo(info),
				constraints: s.txDDL.shadowConstraints[table],
				rows:        make(map[string][]byte),
				truncated:   s.txDDL.truncatedTables[table],
			}
			s.txDDL.alteredOverlays[table] = target
		} else {
			target.constraints = s.txDDL.shadowConstraints[table]
		}
	}

	var res *Result
	switch parsed.Kind {
	case sqlast.KindInsert:
		res, err = s.execEphemeralInsert(ctx, target, p.text, &parsed, args, isNew)
	case sqlast.KindUpdate:
		res, err = s.execEphemeralUpdate(ctx, target, p.text, &parsed, args, isNew)
	case sqlast.KindDelete:
		res, err = s.execEphemeralDelete(ctx, target, p.text, &parsed, args, isNew)
	default:
		return nil, sqlast.NewFeatureNotSupportedError(p.text, 0, "unsupported DML on transactional DDL table")
	}
	if err != nil {
		return nil, err
	}
	if !isNew {
		// Record deferred write with owned parameter copies to replay after DDLBatch!
		var paramBuf []byte
		ownedParams := make([]shardservice.Param, len(args))
		for i, v := range args {
			param, perr := postgresWriteParamInto(v, p.ParamKind(i) == driver.ParamDocument, &paramBuf)
			if perr != nil {
				return nil, perr
			}
			if (param.Kind == shardservice.ParamString || param.Kind == shardservice.ParamDocument) && len(param.Bytes) > 0 {
				start := len(paramBuf)
				paramBuf = append(paramBuf, param.Bytes...)
				param.Bytes = paramBuf[start:len(paramBuf):len(paramBuf)]
			}
			ownedParams[i] = param
		}
		s.txDDL.alteredDeferredWrites = append(s.txDDL.alteredDeferredWrites, deferredClusterWrite{
			sql:        p.text,
			table:      table,
			params:     ownedParams,
			paramTypes: slices.Clone(p.paramTypes),
		})
	}
	return res, nil
}

func (s *postgresSession) execEphemeralInsert(
	ctx context.Context,
	target *ephemeralClusterTable,
	text string,
	parsed *sqlast.Statement,
	args []any,
	isNew bool,
) (*Result, error) {
	insert := parsed.Insert
	if insert == nil {
		return nil, ErrMalformedRequest
	}
	dml, err := query.PrepareParsedDML(text, parsed)
	if err != nil {
		return nil, err
	}
	defer dml.Release()

	constraints := target.constraints
	seqProv := driver.ExprEnv{Sequences: s.sequenceSession(), Clock: s.clock.current}
	var docs [][]byte
	switch {
	case len(insert.Columns) > 0:
		encoder, encErr := constraints.PrepareFlatInsertEncoder(insert)
		if encErr != nil {
			return nil, encErr
		}
		encoder.BindExpressions(text, seqProv)
		for i := range insert.Rows {
			doc, rowErr := encoder.Encode(&insert.Rows[i], args, defaultClusterEphemeralDocBytes)
			if rowErr != nil {
				return nil, rowErr
			}
			if constraints != nil && constraints.HasDefaults() {
				doc, rowErr = constraints.ApplyDefaultsWithIdentity(doc, defaultClusterEphemeralDocBytes, insert.Overriding, seqProv)
				if rowErr != nil {
					return nil, rowErr
				}
			}
			doc, rowErr = vibejson.AppendCanonicalize(nil, doc)
			if rowErr != nil {
				return nil, rowErr
			}
			if constraints != nil && constraints.HasSchema() {
				if err := constraints.ValidateSchema(doc, defaultClusterEphemeralDocBytes); err != nil {
					return nil, err
				}
			}
			if constraints != nil && constraints.HasChecks() {
				if err := constraints.ValidateCheck(doc, sqlClockFrom(ctx)); err != nil {
					return nil, err
				}
			}
			docs = append(docs, doc)
		}
	default:
		for i := range insert.Rows {
			if len(insert.Rows[i].Values) != 1 {
				return nil, ErrPlanParameters
			}
			doc, rowErr := dml.Document(insert.Rows[i].Values[0], args)
			if rowErr != nil {
				return nil, rowErr
			}
			if constraints != nil && constraints.HasDefaults() {
				doc, rowErr = constraints.ApplyDefaultsWithIdentity(doc, defaultClusterEphemeralDocBytes, insert.Overriding, seqProv)
				if rowErr != nil {
					return nil, rowErr
				}
			}
			doc, rowErr = vibejson.AppendCanonicalize(nil, doc)
			if rowErr != nil {
				return nil, rowErr
			}
			if constraints != nil && constraints.HasSchema() {
				if err := constraints.ValidateSchema(doc, defaultClusterEphemeralDocBytes); err != nil {
					return nil, err
				}
			}
			if constraints != nil && constraints.HasChecks() {
				if err := constraints.ValidateCheck(doc, sqlClockFrom(ctx)); err != nil {
					return nil, err
				}
			}
			docs = append(docs, doc)
		}
	}

	// Stage on a temporary copy first so statement-level failure is atomic!
	stage := target.clone()
	var returningDocs [][]byte
	var affected int64
	for _, doc := range docs {
		if len(stage.rows) >= maxClusterTxEphemeralRows {
			return nil, fmt.Errorf("%w: ephemeral table %q exceeds %d rows", driver.ErrTransactionTooLarge, target.name, maxClusterTxEphemeralRows)
		}
		_, pk, pkErr := extractDistributedPrimaryKey(doc, stage.primaryKeys)
		if pkErr != nil {
			return nil, pkErr
		}
		if _, exists := stage.rows[pk]; exists {
			if insert.OnConflictDoNothing {
				continue
			}
			return nil, driver.ErrDuplicatePrimaryKey
		}
		if isNew {
			if err := stage.checkAllUniqueConstraintsForRow(pk, doc); err != nil {
				if insert.OnConflictDoNothing {
					continue
				}
				return nil, err
			}
		}
		stage.putDoc(pk, doc)
		if parsed.ReturnsRows() {
			returningDocs = append(returningDocs, doc)
		}
		affected++
	}
	*target = *stage
	return &Result{
		Kind:          shardservice.ResponseCompletion,
		RowsAffected:  affected,
		ReturningDocs: returningDocs,
	}, nil
}

func (s *postgresSession) execEphemeralUpdate(
	ctx context.Context,
	target *ephemeralClusterTable,
	text string,
	parsed *sqlast.Statement,
	args []any,
	isNew bool,
) (*Result, error) {
	update := parsed.Update
	if update == nil {
		return nil, ErrMalformedRequest
	}
	constraints := target.constraints
	if constraints != nil && len(update.Assignments) > 0 {
		if err := constraints.ValidateUpdateAssignments(update.Assignments); err != nil {
			return nil, err
		}
	}
	dml, err := query.PrepareParsedDML(text, parsed)
	if err != nil {
		return nil, err
	}
	defer dml.Release()

	// Build candidate list from ephemeral rows (plus committed rows if existing non-truncated).
	candidates := make([]distributedCandidateRow, 0, len(target.order))
	if !isNew && !target.truncated {
		sourceTable := target.name
		if orig, ok := s.txDDL.renamedFrom[target.name]; ok && orig != "" {
			sourceTable = orig
		}
		committedDocs, err := s.fetchTableDocsForShadowQuery(ctx, sourceTable)
		if err != nil {
			return nil, err
		}
		for _, doc := range committedDocs {
			_, pk, pkErr := extractDistributedPrimaryKey(doc, target.primaryKeys)
			if pkErr != nil {
				continue
			}
			if target.deleted[pk] {
				continue
			}
			if _, shadowed := target.rows[pk]; shadowed {
				continue
			}
			candidates = append(candidates, distributedCandidateRow{pk: pk, doc: doc})
		}
	}
	for _, pk := range target.order {
		candidates = append(candidates, distributedCandidateRow{pk: pk, doc: target.rows[pk]})
	}
	matched, err := filterDistributedCandidates(dml, candidates, args, s.clock.current)
	if err != nil {
		return nil, err
	}
	if len(matched) == 0 {
		return &Result{Kind: shardservice.ResponseCompletion}, nil
	}

	var exprExec *query.Exec
	if dml.HasUpdateExpressions() {
		exprExec = &query.Exec{Options: query.ExecOptions{Clock: s.clock.current}}
		defer exprExec.Release()
	}
	seqProv := driver.ExprEnv{Sequences: s.sequenceSession(), Clock: s.clock.current}
	stage := target.clone()
	var returningDocs [][]byte
	for _, row := range matched {
		var newDoc []byte
		if len(update.Assignments) == 0 {
			doc, docErr := dml.Document(update.Doc, args)
			if docErr != nil {
				return nil, docErr
			}
			newDoc = doc
		} else if exprExec != nil {
			doc, docErr := driver.MaterializePreparedUpdateAssignmentsWithDefaults(dml, exprExec, row.doc, args, defaultClusterEphemeralDocBytes, constraints, seqProv)
			if docErr != nil {
				return nil, docErr
			}
			newDoc = doc
		} else {
			doc, docErr := driver.ApplyColumnAssignmentsWithDefaults(row.doc, update.Assignments, args, defaultClusterEphemeralDocBytes, constraints, seqProv)
			if docErr != nil {
				return nil, docErr
			}
			newDoc = doc
		}
		if constraints != nil && constraints.HasGenerated() {
			var gErr error
			newDoc, gErr = constraints.ApplyGenerated(newDoc, defaultClusterEphemeralDocBytes)
			if gErr != nil {
				return nil, gErr
			}
		}
		var cErr error
		newDoc, cErr = vibejson.AppendCanonicalize(nil, newDoc)
		if cErr != nil {
			return nil, cErr
		}
		_, newPK, pkErr := extractDistributedPrimaryKey(newDoc, stage.primaryKeys)
		if pkErr != nil {
			return nil, pkErr
		}
		if newPK != row.pk {
			return nil, driver.ErrUpdatePrimaryKey
		}
		if constraints != nil && constraints.HasSchema() {
			if err := constraints.ValidateSchema(newDoc, defaultClusterEphemeralDocBytes); err != nil {
				return nil, err
			}
		}
		if constraints != nil && constraints.HasChecks() {
			if err := constraints.ValidateCheck(newDoc, sqlClockFrom(ctx)); err != nil {
				return nil, err
			}
		}
		if isNew {
			if err := stage.checkAllUniqueConstraintsForRow(newPK, newDoc); err != nil {
				return nil, err
			}
		}
		stage.putDoc(newPK, newDoc)
		if parsed.ReturnsRows() {
			returningDocs = append(returningDocs, newDoc)
		}
	}
	*target = *stage
	return &Result{
		Kind:          shardservice.ResponseCompletion,
		RowsAffected:  int64(len(matched)),
		ReturningDocs: returningDocs,
	}, nil
}

func (s *postgresSession) execEphemeralDelete(
	ctx context.Context,
	target *ephemeralClusterTable,
	text string,
	parsed *sqlast.Statement,
	args []any,
	isNew bool,
) (*Result, error) {
	if parsed.Delete == nil {
		return nil, ErrMalformedRequest
	}
	dml, err := query.PrepareParsedDML(text, parsed)
	if err != nil {
		return nil, err
	}
	defer dml.Release()

	candidates := make([]distributedCandidateRow, 0, len(target.order))
	if !isNew && !target.truncated {
		sourceTable := target.name
		if orig, ok := s.txDDL.renamedFrom[target.name]; ok && orig != "" {
			sourceTable = orig
		}
		committedDocs, err := s.fetchTableDocsForShadowQuery(ctx, sourceTable)
		if err != nil {
			return nil, err
		}
		for _, doc := range committedDocs {
			_, pk, pkErr := extractDistributedPrimaryKey(doc, target.primaryKeys)
			if pkErr != nil {
				continue
			}
			if target.deleted[pk] {
				continue
			}
			if _, shadowed := target.rows[pk]; shadowed {
				continue
			}
			candidates = append(candidates, distributedCandidateRow{pk: pk, doc: doc})
		}
	}
	for _, pk := range target.order {
		candidates = append(candidates, distributedCandidateRow{pk: pk, doc: target.rows[pk]})
	}
	matched, err := filterDistributedCandidates(dml, candidates, args, s.clock.current)
	if err != nil {
		return nil, err
	}
	var returningDocs [][]byte
	for _, row := range matched {
		target.deleteDoc(row.pk)
		if parsed.ReturnsRows() {
			returningDocs = append(returningDocs, row.doc)
		}
	}
	return &Result{
		Kind:          shardservice.ResponseCompletion,
		RowsAffected:  int64(len(matched)),
		ReturningDocs: returningDocs,
	}, nil
}

// --- Shadow Sequence Runtime Integration ---

func (st *sessionDDLState) nextShadowSequenceValue(name string) (int64, bool, error) {
	if st == nil || !st.sequencesTouched {
		return 0, false, nil
	}
	if st.droppedSequences[name] {
		return 0, true, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}
	if !st.createdSequences[name] && !st.alteredSequences[name] {
		return 0, false, nil
	}
	rec, ok := st.shadowSequences[name]
	if !ok {
		return 0, true, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}
	var next int64
	if !rec.IsCalled {
		next = rec.Start
	} else {
		var err error
		next, _, err = stepClusterSequenceValue(rec.Name, rec.LastValue, rec.Increment, rec.MinValue, rec.MaxValue, rec.Cycle)
		if err != nil {
			return 0, true, err
		}
	}
	rec.LastValue = next
	rec.IsCalled = true
	st.shadowSequences[name] = rec
	return next, true, nil
}

func (st *sessionDDLState) setShadowSequenceValue(name string, value int64, isCalled bool) (int64, bool, error) {
	if st == nil || !st.sequencesTouched {
		return 0, false, nil
	}
	if st.droppedSequences[name] {
		return 0, true, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}
	if !st.createdSequences[name] && !st.alteredSequences[name] {
		return 0, false, nil
	}
	rec, ok := st.shadowSequences[name]
	if !ok {
		return 0, true, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}
	if value < rec.MinValue || value > rec.MaxValue {
		return 0, true, fmt.Errorf("%w: setval value %d out of range [%d, %d]", driver.ErrSequenceValueOutOfRange, value, rec.MinValue, rec.MaxValue)
	}
	rec.LastValue = value
	rec.IsCalled = isCalled
	st.shadowSequences[name] = rec
	return value, true, nil
}

func (st *sessionDDLState) shadowSequenceExists(name string) (exists bool, handled bool) {
	if st == nil || !st.sequencesTouched {
		return false, false
	}
	if st.droppedSequences[name] {
		return false, true
	}
	if st.createdSequences[name] || st.alteredSequences[name] {
		_, ok := st.shadowSequences[name]
		return ok, true
	}
	return false, false
}

// --- Cluster-Coordinated Atomic Commit of Transactional DDL ---

// commitTxDDL commits staged cluster DDL alongside any pre-DDL or post-DDL DML,
// strictly obeying the shard-level invariant:
//
//	schema-transition=refused-over-active-transaction
//
// Ordering:
//  1. Preflight catalog-generation CAS conflict check on all touched base tables.
//  2. Terminate any open interactive dtx BEFORE running DDLBatch:
//     - If dtx has staged pre-DDL writes (or txWrites non-empty), commit them FIRST.
//     - If dtx is clean (no writes), roll it back so ActiveTransactionCount == 0!
//  3. Execute coalesced catalog DDL statements via DDLBatch (or fallback DDL).
//  4. Replay rows buffered in newTables + alteredDeferredWrites atomically; on
//     failure, issue compensating DROP TABLE IF EXISTS for every surviving newly
//     created table so no half-created schema leaks.
//  5. Commit shadow views and shadow sequences.
func (s *postgresSession) commitTxDDL(
	ctx context.Context,
	st *sessionDDLState,
	dtx *DistributedTxSession,
	pendingWrites []Query,
) (resultErr error) {
	if st == nil {
		return nil
	}

	ctx, j, err := s.backend.jobs.Begin(ctx, s.sessionUser, "", "DDL BATCH")
	if err != nil {
		if dtx != nil {
			_ = dtx.Rollback(context.WithoutCancel(ctx))
		}
		return err
	}
	defer func() { resultErr = j.Complete(ctx, resultErr) }()
	if err := SealSchemaJob(ctx); err != nil {
		if dtx != nil {
			_ = dtx.Rollback(context.WithoutCancel(ctx))
		}
		return err
	}
	// Collect catalog DDL SQL statements in execution order and coalesce trivial
	// CREATE TABLE t; ...; DROP TABLE t; pairs into net no-ops.
	var rawCatalogSQLs []string
	for _, op := range st.ops {
		if op.isCatalogDDL {
			rawCatalogSQLs = append(rawCatalogSQLs, op.sql)
		}
	}
	effectiveSQLs, survivingCreatedTables, err := CoalesceClusterDDLBatch(rawCatalogSQLs)
	if err != nil {
		if dtx != nil {
			_ = dtx.Rollback(context.WithoutCancel(ctx))
		}
		return err
	}

	// 1. Preflight catalog-generation CAS conflict check against current catalog.
	if len(effectiveSQLs) > 0 {
		if conflictErr := s.checkTxDDLCatalogConflicts(st); conflictErr != nil {
			if dtx != nil {
				_ = dtx.Rollback(context.WithoutCancel(ctx))
			}
			return conflictErr
		}
	}

	// 2. Terminate dtx / flush pre-DDL txWrites BEFORE running schema transitions
	//    so ActiveTransactionCount == 0 during every shard schema cut!
	if dtx != nil {
		if !dtx.IsClean() {
			if _, err := dtx.Commit(ctx); err != nil {
				_ = dtx.Rollback(context.WithoutCancel(ctx))
				return err
			}
		} else {
			if err := dtx.Rollback(ctx); err != nil {
				return err
			}
		}
	} else if len(pendingWrites) > 0 {
		if s.backend != nil && s.backend.WriteBatch != nil {
			if _, err := s.backend.WriteBatch(ctx, s.authority, pendingWrites); err != nil {
				return commitWriteFailure(ctx, err)
			}
		} else if s.backend != nil && s.backend.Write != nil {
			for _, q := range pendingWrites {
				if _, err := s.backend.Write(ctx, s.authority, q); err != nil {
					return commitWriteFailure(ctx, err)
				}
			}
		}
	}

	// 3. Execute coalesced catalog DDL batch while ActiveTransactionCount == 0.
	if len(effectiveSQLs) > 0 {
		if s.backend != nil && s.backend.DDLBatch != nil {
			if err := s.backend.DDLBatch(ctx, s.authority, st.baseCatalogGen, effectiveSQLs); err != nil {
				return err
			}
		} else if s.backend != nil && s.backend.DDL != nil {
			var createdSoFar []string
			for _, stmtSQL := range effectiveSQLs {
				if err := s.backend.DDL(ctx, s.authority, stmtSQL); err != nil {
					s.compensateDropCreatedTables(ctx, createdSoFar)
					return err
				}
				var p sqlast.Parser
				var parsed sqlast.Statement
				if p.ParseStatement(&parsed, stmtSQL) == nil && parsed.CreateTable != nil {
					createdSoFar = append(createdSoFar, parsed.CreateTable.Table)
				}
			}
		} else {
			return sqlast.NewFeatureNotSupportedError(effectiveSQLs[0], 0, "coordinated SQL DDL is not configured for this endpoint")
		}
	}

	// 4. Replay rows buffered in surviving newly created tables + deferred altered writes.
	replayQueries := buildReplayQueriesForTxDDL(st, survivingCreatedTables)
	if len(replayQueries) > 0 {
		if err := s.replayTxDDLWrites(ctx, replayQueries); err != nil {
			s.compensateDropCreatedTables(ctx, survivingCreatedTables)
			return err
		}
	}

	// 5. Apply shadow views and shadow sequences.
	if st.viewsTouched && s.backend != nil {
		if err := s.commitShadowViews(st); err != nil {
			return err
		}
	}
	if st.sequencesTouched && s.backend != nil {
		if err := s.commitShadowSequences(ctx, st); err != nil {
			return err
		}
	}
	return nil
}

func (s *postgresSession) checkTxDDLCatalogConflicts(st *sessionDDLState) error {
	if s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil
	}
	cur := s.backend.Executor.catalog.Current()
	if cur == nil || cur.Generation() == st.baseCatalogGen {
		return nil
	}
	// Catalog generation advanced concurrently: verify no table touched by this
	// transaction changed existence, schema generation, or declaration!
	curProfiles := make(map[string]ReplicatedTableProfile)
	for _, p := range cur.ReplicatedTableProfiles() {
		curProfiles[p.Table] = p
	}
	curDecls := make(map[string]string)
	for _, d := range cur.ReplicatedTableDeclarations() {
		curDecls[d.Table] = d.CreateTable
	}
	touched := make(map[string]struct{})
	for _, op := range st.ops {
		if op.isCatalogDDL && op.table != "" {
			touched[op.table] = struct{}{}
		}
	}
	for tbl := range touched {
		existed := st.baseTableExisted[tbl]
		curProf, curExists := curProfiles[tbl]
		if !existed {
			if curExists {
				return fmt.Errorf("%w: table %q was created concurrently", driver.ErrTransactionConflict, tbl)
			}
			continue
		}
		if !curExists {
			return fmt.Errorf("%w: table %q was dropped concurrently", driver.ErrTransactionConflict, tbl)
		}
		if curProf.SchemaGeneration != st.baseTableSchemaGen[tbl] || curDecls[tbl] != st.baseTableDecl[tbl] {
			return fmt.Errorf("%w: table %q schema was modified concurrently", driver.ErrTransactionConflict, tbl)
		}
	}
	return nil
}

func buildReplayQueriesForTxDDL(st *sessionDDLState, survivingCreated []string) []Query {
	var queries []Query
	for _, tableName := range survivingCreated {
		nt := st.newTables[tableName]
		if nt == nil || len(nt.order) == 0 {
			continue
		}
		var insSQL strings.Builder
		insSQL.WriteString("INSERT INTO ")
		insSQL.WriteString(quoteSQLIdentifier(tableName))
		insSQL.WriteString(" VALUES ")
		params := make([]shardservice.Param, 0, len(nt.order))
		for i, pk := range nt.order {
			if i > 0 {
				insSQL.WriteString(", ")
			}
			insSQL.WriteString("(?)")
			params = append(params, shardservice.DocumentBytesParam(bytes.Clone(nt.rows[pk])))
		}
		queries = append(queries, Query{
			SQL:    insSQL.String(),
			Params: params,
			Class:  ClassBatch,
		})
	}
	for _, dw := range st.alteredDeferredWrites {
		queries = append(queries, Query{
			SQL:        dw.sql,
			Params:     dw.params,
			ParamTypes: dw.paramTypes,
			Class:      ClassBatch,
		})
	}
	return queries
}

func (s *postgresSession) replayTxDDLWrites(ctx context.Context, queries []Query) error {
	if len(queries) == 0 || s.backend == nil {
		return nil
	}
	// Prefer an atomic DistributedTxSession when DistributedTxn is configured.
	if s.backend.DistributedTxn != nil {
		replayDtx, err := s.beginStandaloneTx(ctx, driver.TxOptions{})
		if err != nil {
			return err
		}
		for _, q := range queries {
			args := decodeShardParamsToArgs(q.Params)
			if _, err := replayDtx.ExecSQL(ctx, q.SQL, args); err != nil {
				_ = replayDtx.Rollback(context.WithoutCancel(ctx))
				return err
			}
		}
		if _, err := replayDtx.Commit(ctx); err != nil {
			_ = replayDtx.Rollback(context.WithoutCancel(ctx))
			return err
		}
		return nil
	}
	if s.backend.WriteBatch != nil {
		_, err := s.backend.WriteBatch(ctx, s.authority, queries)
		return commitWriteFailure(ctx, err)
	}
	if s.backend.Write != nil {
		for _, q := range queries {
			if _, err := s.backend.Write(ctx, s.authority, q); err != nil {
				return commitWriteFailure(ctx, err)
			}
		}
		return nil
	}
	return driver.ErrReadOnlyTransaction
}

func decodeShardParamsToArgs(params []shardservice.Param) []any {
	if len(params) == 0 {
		return nil
	}
	out := make([]any, len(params))
	for i, p := range params {
		switch p.Kind {
		case shardservice.ParamNull:
			out[i] = nil
		case shardservice.ParamBool:
			out[i] = p.Bool
		case shardservice.ParamString:
			out[i] = string(p.Bytes)
		case shardservice.ParamDocument:
			out[i] = bytes.Clone(p.Bytes)
		case shardservice.ParamNumber:
			out[i] = query.Number(string(p.Bytes))
		default:
			out[i] = string(p.Bytes)
		}
	}
	return out
}

func (s *postgresSession) compensateDropCreatedTables(ctx context.Context, createdTables []string) {
	if len(createdTables) == 0 || s.backend == nil {
		return
	}
	compCtx := context.WithoutCancel(ctx)
	dropSQLs := make([]string, 0, len(createdTables))
	for i := len(createdTables) - 1; i >= 0; i-- {
		dropSQLs = append(dropSQLs, "DROP TABLE IF EXISTS "+quoteSQLIdentifier(createdTables[i]))
	}
	if s.backend.DDLBatch != nil {
		_ = s.backend.DDLBatch(compCtx, s.authority, 0, dropSQLs)
		return
	}
	if s.backend.DDL != nil {
		for _, sqlText := range dropSQLs {
			_ = s.backend.DDL(compCtx, s.authority, sqlText)
		}
	}
}

func (s *postgresSession) commitShadowViews(st *sessionDDLState) error {
	reg := s.backend.viewRegistry()
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if reg.loadErr != nil {
		return reg.loadErr
	}
	saved := make(map[string]driver.ViewInfo, len(reg.views))
	for k, v := range reg.views {
		saved[k] = v
	}
	for name := range st.droppedViews {
		if _, created := st.createdViews[name]; !created {
			delete(reg.views, name)
		}
	}
	for name := range st.createdViews {
		if info, ok := st.shadowViews[name]; ok {
			reg.views[name] = cloneViewInfo(info)
		}
	}
	if reg.store != nil {
		if err := reg.store.Save(context.Background(), reg.snapshotLocked()); err != nil {
			reg.views = saved
			return err
		}
	}
	reg.generation++
	return nil
}

func (s *postgresSession) commitShadowSequences(ctx context.Context, st *sessionDDLState) error {
	mgr := s.backend.sequenceManager()
	for _, op := range st.ops {
		if !op.isSeqDDL {
			continue
		}
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, op.sql); err != nil {
			return err
		}
		switch parsed.Kind {
		case sqlast.KindCreateSequence:
			if err := mgr.CreateSequence(ctx, parsed.CreateSequence, s.hasClusterRelation); err != nil {
				return err
			}
		case sqlast.KindAlterSequence:
			if err := mgr.AlterSequence(ctx, parsed.AlterSequence); err != nil {
				return err
			}
		case sqlast.KindDropSequence:
			if err := mgr.DropSequence(ctx, parsed.DropSequence); err != nil {
				return err
			}
		}
	}
	// Sync any nextval/setval advances performed on shadow sequences inside the tx.
	for name := range st.createdSequences {
		if rec, ok := st.shadowSequences[name]; ok && rec.IsCalled {
			_, _ = mgr.SetVal(name, rec.LastValue, true)
		}
	}
	return nil
}

// Unused import guards.
var _ = errors.Is
