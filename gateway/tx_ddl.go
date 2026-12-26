package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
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
}

type deferredClusterWrite struct {
	sql        string
	table      string
	params     []shardservice.Param
	paramTypes []driver.ParamType
}

const ephemeralDocDeleted = ^uint32(0)

// ephemeralByteSlab stores variable-length key/document bytes for a
// session-local ephemeral table in flat, pointer-free arrays (0 GC pointers).
type ephemeralByteSlab struct {
	data []byte
	offs []uint32
	lens []uint32
}

func (s *ephemeralByteSlab) append(b []byte) uint32 {
	idx := uint32(len(s.offs))
	s.offs = append(s.offs, uint32(len(s.data)))
	s.lens = append(s.lens, uint32(len(b)))
	s.data = append(s.data, b...)
	return idx
}

func (s *ephemeralByteSlab) get(idx uint32) []byte {
	off := s.offs[idx]
	end := off + s.lens[idx]
	return s.data[off:end:end]
}

func (s *ephemeralByteSlab) reset() {
	s.data = s.data[:0]
	s.offs = s.offs[:0]
	s.lens = s.lens[:0]
}

func (s ephemeralByteSlab) clone() ephemeralByteSlab {
	return ephemeralByteSlab{
		data: slices.Clone(s.data),
		offs: slices.Clone(s.offs),
		lens: slices.Clone(s.lens),
	}
}

func cloneUint32Bytemap(src *bytemap.Table[uint32]) *bytemap.Table[uint32] {
	if src == nil || src.Len() == 0 {
		return nil
	}
	dst := bytemap.NewTable[uint32](src.Len())
	src.Iterate(func(k []byte, v uint32) bool {
		dst.Put(k, v)
		return true
	})
	return dst
}

func cloneBytemapSet(src *bytemap.Set) *bytemap.Set {
	if src == nil || src.Len() == 0 {
		return nil
	}
	dst := bytemap.NewSet(src.Len())
	src.Iterate(func(k []byte) bool {
		dst.Add(k)
		return true
	})
	return dst
}

func appendEphemeralPK(dst, doc []byte, pkPointers []string) ([]byte, error) {
	dst = append(dst, 0)
	return appendDistributedPrimaryKey(dst, doc, pkPointers)
}

type ephemeralClusterTable struct {
	name              string
	primaryKeys       []string
	createSQL         string
	info              driver.TableInfo
	constraints       *driver.ClusterTableConstraints
	uniqueConstraints [][]string
	rows              *bytemap.Table[uint32] // "\x00"+orderedKey -> entry index
	keys              ephemeralByteSlab      // entry index -> "\x00"+orderedKey
	docs              ephemeralByteSlab      // doc index -> JSON doc bytes
	docOf             []uint32               // entry index -> doc index (ephemeralDocDeleted if removed)
	order             []uint32               // live entry indices in insertion order
	deleted           *bytemap.Set           // deleted "\x00"+orderedKey bytes
	truncated         bool
}

func (e *ephemeralClusterTable) rowCount() int {
	if e == nil || e.rows == nil {
		return 0
	}
	return e.rows.Len()
}

func (e *ephemeralClusterTable) hasRow(pk []byte) bool {
	if e == nil || e.rows == nil {
		return false
	}
	return e.rows.Has(pk)
}

func (e *ephemeralClusterTable) getDoc(pk []byte) ([]byte, bool) {
	if e == nil || e.rows == nil {
		return nil, false
	}
	idx, ok := e.rows.Get(pk)
	if !ok {
		return nil, false
	}
	di := e.docOf[idx]
	if di == ephemeralDocDeleted {
		return nil, false
	}
	return e.docs.get(di), true
}

func (e *ephemeralClusterTable) docAtEntry(idx uint32) []byte {
	return e.docs.get(e.docOf[idx])
}

func (e *ephemeralClusterTable) setDocAtEntry(idx uint32, doc []byte) {
	e.docOf[idx] = e.docs.append(doc)
}

func (e *ephemeralClusterTable) isDeleted(pk []byte) bool {
	return e != nil && e.deleted != nil && e.deleted.Has(pk)
}

func (e *ephemeralClusterTable) resetRows() {
	if e.rows != nil {
		e.rows.Reset()
	}
	e.keys.reset()
	e.docs.reset()
	e.docOf = e.docOf[:0]
	e.order = e.order[:0]
	if e.deleted != nil {
		e.deleted.Reset()
	}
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
		rows:        cloneUint32Bytemap(e.rows),
		keys:        e.keys.clone(),
		docs:        e.docs.clone(),
		docOf:       slices.Clone(e.docOf),
		order:       slices.Clone(e.order),
		deleted:     cloneBytemapSet(e.deleted),
		truncated:   e.truncated,
	}
	if len(e.uniqueConstraints) > 0 {
		out.uniqueConstraints = make([][]string, len(e.uniqueConstraints))
		for i := range e.uniqueConstraints {
			out.uniqueConstraints[i] = slices.Clone(e.uniqueConstraints[i])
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

type ddlTableFlags uint16

const (
	ddlTblBaseRecorded ddlTableFlags = 1 << iota
	ddlTblBaseExisted
	ddlTblShadow
	ddlTblCreated
	ddlTblDropped
	ddlTblAltered
	ddlTblTruncated
)

type ddlTableEntry struct {
	name           string
	flags          ddlTableFlags
	baseSchemaGen  uint64
	baseDecl       string
	shadowInfo     driver.TableInfo
	shadowDecl     string
	constraints    *driver.ClusterTableConstraints
	indexes        []driver.IndexInfo
	renamedFrom    string
	newTable       *ephemeralClusterTable
	alteredOverlay *ephemeralClusterTable
}

type ddlViewFlags uint8

const (
	ddlViewShadow ddlViewFlags = 1 << iota
	ddlViewCreated
	ddlViewDropped
)

type ddlViewEntry struct {
	name  string
	flags ddlViewFlags
	info  driver.ViewInfo
}

type ddlSeqEntry struct {
	name      string
	staged    *stagedSequence
	droppedID uint64 // committed sequence ID dropped in this tx
}

type sessionDDLState struct {
	baseCatalogGen uint64
	epoch          uint64
	ops            []stagedClusterDDL
	viewsTouched   bool

	tables       *bytemap.Table[uint32]
	tableEntries []ddlTableEntry

	views       *bytemap.Table[uint32]
	viewEntries []ddlViewEntry

	sequences  *bytemap.Table[uint32]
	seqEntries []ddlSeqEntry

	alteredDeferredWrites []deferredClusterWrite
}

type sessionDDLSavepoint struct {
	portalMark uint64
	name       string
	state      *sessionDDLState // nil means no DDL had occurred at this savepoint
}

func (st *sessionDDLState) tableEntry(name string) (*ddlTableEntry, bool) {
	if st == nil || st.tables == nil {
		return nil, false
	}
	idx, ok := st.tables.GetString(name)
	if !ok {
		return nil, false
	}
	return &st.tableEntries[idx], true
}

func (st *sessionDDLState) ensureTableEntry(name string) *ddlTableEntry {
	if st.tables == nil {
		st.tables = bytemap.NewTable[uint32](8)
	}
	if idx, ok := st.tables.GetString(name); ok {
		return &st.tableEntries[idx]
	}
	idx := uint32(len(st.tableEntries))
	st.tableEntries = append(st.tableEntries, ddlTableEntry{name: name})
	st.tables.PutString(name, idx)
	return &st.tableEntries[idx]
}

func (st *sessionDDLState) shadowTable(name string) (driver.TableInfo, bool) {
	e, ok := st.tableEntry(name)
	if !ok || e.flags&ddlTblShadow == 0 {
		return driver.TableInfo{}, false
	}
	return e.shadowInfo, true
}

func (st *sessionDDLState) isDroppedTable(name string) bool {
	e, ok := st.tableEntry(name)
	return ok && e.flags&ddlTblDropped != 0
}

func (st *sessionDDLState) tableNeedsShadowWrite(name string) bool {
	e, ok := st.tableEntry(name)
	return ok && e.flags&(ddlTblCreated|ddlTblAltered|ddlTblTruncated) != 0
}

func (st *sessionDDLState) tableNeedsTxDDLWrite(name string) bool {
	e, ok := st.tableEntry(name)
	return ok && e.flags&(ddlTblCreated|ddlTblAltered|ddlTblTruncated|ddlTblDropped) != 0
}

func (st *sessionDDLState) viewEntry(name string) (*ddlViewEntry, bool) {
	if st == nil || st.views == nil {
		return nil, false
	}
	idx, ok := st.views.GetString(name)
	if !ok {
		return nil, false
	}
	return &st.viewEntries[idx], true
}

func (st *sessionDDLState) ensureViewEntry(name string) *ddlViewEntry {
	if st.views == nil {
		st.views = bytemap.NewTable[uint32](4)
	}
	if idx, ok := st.views.GetString(name); ok {
		return &st.viewEntries[idx]
	}
	idx := uint32(len(st.viewEntries))
	st.viewEntries = append(st.viewEntries, ddlViewEntry{name: name})
	st.views.PutString(name, idx)
	return &st.viewEntries[idx]
}

func (st *sessionDDLState) shadowView(name string) (driver.ViewInfo, bool) {
	e, ok := st.viewEntry(name)
	if !ok || e.flags&ddlViewShadow == 0 {
		return driver.ViewInfo{}, false
	}
	return e.info, true
}

func (st *sessionDDLState) hasAnyShadowView() bool {
	if st == nil {
		return false
	}
	for i := range st.viewEntries {
		if st.viewEntries[i].flags&ddlViewShadow != 0 {
			return true
		}
	}
	return false
}

func (st *sessionDDLState) seqEntry(name string) (*ddlSeqEntry, bool) {
	if st == nil || st.sequences == nil {
		return nil, false
	}
	idx, ok := st.sequences.GetString(name)
	if !ok {
		return nil, false
	}
	return &st.seqEntries[idx], true
}

func (st *sessionDDLState) ensureSeqEntry(name string) *ddlSeqEntry {
	if st.sequences == nil {
		st.sequences = bytemap.NewTable[uint32](4)
	}
	if idx, ok := st.sequences.GetString(name); ok {
		return &st.seqEntries[idx]
	}
	idx := uint32(len(st.seqEntries))
	st.seqEntries = append(st.seqEntries, ddlSeqEntry{name: name})
	st.sequences.PutString(name, idx)
	return &st.seqEntries[idx]
}

func (st *sessionDDLState) firstDependentShadowView(target string) (string, bool) {
	var best string
	var bestMat bool
	for i := range st.viewEntries {
		e := &st.viewEntries[i]
		if e.flags&ddlViewShadow == 0 || e.info.Name == target {
			continue
		}
		read, err := sqlast.Parse(e.info.Query)
		if err != nil || !slices.Contains(coordinatorPhysicalTables(read), target) {
			continue
		}
		if best == "" || e.info.Name < best {
			best, bestMat = e.info.Name, e.info.Materialized
		}
	}
	return best, bestMat
}

func (st *sessionDDLState) dependentOrdinaryShadowViews(target string) ([]string, string) {
	if len(st.viewEntries) == 0 {
		return nil, ""
	}
	var out []string
	var seen []bool
	var matDep string
	for i := range st.viewEntries {
		e := &st.viewEntries[i]
		if e.flags&ddlViewShadow == 0 || e.info.Name == target {
			continue
		}
		read, err := sqlast.Parse(e.info.Query)
		if err != nil || !slices.Contains(coordinatorPhysicalTables(read), target) {
			continue
		}
		if e.info.Materialized {
			if matDep == "" || e.info.Name < matDep {
				matDep = e.info.Name
			}
			continue
		}
		if seen == nil {
			seen = make([]bool, len(st.viewEntries))
		}
		seen[i] = true
		out = append(out, e.info.Name)
	}
	for head := 0; head < len(out); head++ {
		cur := out[head]
		for i := range st.viewEntries {
			e := &st.viewEntries[i]
			if e.flags&ddlViewShadow == 0 || e.info.Name == target || seen[i] {
				continue
			}
			read, err := sqlast.Parse(e.info.Query)
			if err != nil || !slices.Contains(coordinatorPhysicalTables(read), cur) {
				continue
			}
			if e.info.Materialized {
				if matDep == "" || e.info.Name < matDep {
					matDep = e.info.Name
				}
				continue
			}
			seen[i] = true
			out = append(out, e.info.Name)
		}
	}
	slices.Sort(out)
	return out, matDep
}

func cloneIndexSlice(list []driver.IndexInfo) []driver.IndexInfo {
	if len(list) == 0 {
		return nil
	}
	copied := make([]driver.IndexInfo, len(list))
	for i := range list {
		copied[i] = driver.IndexInfo{
			Name:   list[i].Name,
			Unique: list[i].Unique,
			Paths:  slices.Clone(list[i].Paths),
		}
	}
	return copied
}

func (st *sessionDDLState) clone() *sessionDDLState {
	if st == nil {
		return nil
	}
	out := &sessionDDLState{
		baseCatalogGen:        st.baseCatalogGen,
		epoch:                 st.epoch,
		ops:                   slices.Clone(st.ops),
		viewsTouched:          st.viewsTouched,
		tables:                cloneUint32Bytemap(st.tables),
		views:                 cloneUint32Bytemap(st.views),
		sequences:             cloneUint32Bytemap(st.sequences),
		seqEntries:            slices.Clone(st.seqEntries),
		alteredDeferredWrites: slices.Clone(st.alteredDeferredWrites),
	}
	if len(st.tableEntries) > 0 {
		out.tableEntries = make([]ddlTableEntry, len(st.tableEntries))
		for i := range st.tableEntries {
			src := &st.tableEntries[i]
			dst := ddlTableEntry{
				name:           src.name,
				flags:          src.flags,
				baseSchemaGen:  src.baseSchemaGen,
				baseDecl:       src.baseDecl,
				shadowDecl:     src.shadowDecl,
				constraints:    src.constraints,
				indexes:        cloneIndexSlice(src.indexes),
				renamedFrom:    src.renamedFrom,
				newTable:       src.newTable.clone(),
				alteredOverlay: src.alteredOverlay.clone(),
			}
			if src.flags&ddlTblShadow != 0 {
				dst.shadowInfo = cloneTableInfo(src.shadowInfo)
			}
			out.tableEntries[i] = dst
		}
	}
	if len(st.viewEntries) > 0 {
		out.viewEntries = make([]ddlViewEntry, len(st.viewEntries))
		for i := range st.viewEntries {
			src := &st.viewEntries[i]
			dst := ddlViewEntry{
				name:  src.name,
				flags: src.flags,
			}
			if src.flags&ddlViewShadow != 0 {
				dst.info = cloneViewInfo(src.info)
			}
			out.viewEntries[i] = dst
		}
	}
	return out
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
	// ephemeralIdx maps the current name of a table created in this batch to
	// its entry index in ephemeralEntries, holding all statement indices in ops
	// that belong exclusively to it.
	type ephemeralOpEntry struct {
		table   string
		indices []int
	}
	var ephemeralIdx bytemap.Table[uint32]
	var ephemeralEntries []ephemeralOpEntry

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
				if idx, exists := ephemeralIdx.GetString(tbl); !exists {
					idx = uint32(len(ephemeralEntries))
					ephemeralEntries = append(ephemeralEntries, ephemeralOpEntry{table: tbl, indices: []int{i}})
					ephemeralIdx.PutString(tbl, idx)
				} else {
					ephemeralEntries[idx].indices = append(ephemeralEntries[idx].indices, i)
				}
			}
		case sqlast.KindDropTable:
			if parsed.DropTable != nil {
				tbl := parsed.DropTable.Table
				if idx, isEphemeral := ephemeralIdx.DeleteString(tbl); isEphemeral {
					for _, opIdx := range ephemeralEntries[idx].indices {
						ops[opIdx].alive = false
					}
					ops[i].alive = false
					ephemeralEntries[idx].indices = nil
				}
			}
		case sqlast.KindAlterTable:
			if parsed.AlterTable != nil {
				tbl := parsed.AlterTable.Table
				if idx, isEphemeral := ephemeralIdx.GetString(tbl); isEphemeral {
					ephemeralEntries[idx].indices = append(ephemeralEntries[idx].indices, i)
					if parsed.AlterTable.Action == sqlast.AlterRenameTable {
						ephemeralIdx.DeleteString(tbl)
						ephemeralEntries[idx].table = parsed.AlterTable.NewName
						ephemeralIdx.PutString(parsed.AlterTable.NewName, idx)
					}
				}
			}
		case sqlast.KindCreateIndex:
			if parsed.CreateIndex != nil {
				tbl := parsed.CreateIndex.Table
				if idx, isEphemeral := ephemeralIdx.GetString(tbl); isEphemeral {
					ephemeralEntries[idx].indices = append(ephemeralEntries[idx].indices, i)
				}
			}
		case sqlast.KindDropIndex:
			if parsed.DropIndex != nil && parsed.DropIndex.HasTable {
				tbl := parsed.DropIndex.Table
				if idx, isEphemeral := ephemeralIdx.GetString(tbl); isEphemeral {
					ephemeralEntries[idx].indices = append(ephemeralEntries[idx].indices, i)
				}
			}
		case sqlast.KindTruncate:
			if parsed.Truncate != nil {
				tables := parsed.Truncate.Tables
				if len(tables) == 0 && parsed.Truncate.Table != "" {
					tables = []string{parsed.Truncate.Table}
				}
				if len(tables) == 1 {
					if idx, isEphemeral := ephemeralIdx.GetString(tables[0]); isEphemeral {
						ephemeralEntries[idx].indices = append(ephemeralEntries[idx].indices, i)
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
	if ephemeralIdx.Len() > 0 {
		createdTables = make([]string, 0, ephemeralIdx.Len())
		ephemeralIdx.Iterate(func(k []byte, _ uint32) bool {
			createdTables = append(createdTables, string(k))
			return true
		})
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
	st := &sessionDDLState{epoch: 1}
	if s.backend != nil && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
		if snap := s.backend.Executor.catalog.Current(); snap != nil {
			st.baseCatalogGen = snap.Generation()
			profiles := snap.ReplicatedTableProfiles()
			infos := replicatedTableInfos(snap, profiles)
			for _, info := range infos {
				if strings.HasPrefix(info.Name, clusterMatViewBackingPrefix) {
					continue
				}
				e := st.ensureTableEntry(info.Name)
				e.shadowInfo = cloneTableInfo(info)
				e.indexes = slices.Clone(info.Indexes)
				e.flags |= ddlTblShadow
				if c := snap.declaredTableConstraints(info.Name); c != nil {
					e.constraints = c
				}
			}
			for _, p := range profiles {
				if strings.HasPrefix(p.Table, clusterMatViewBackingPrefix) {
					continue
				}
				e := st.ensureTableEntry(p.Table)
				e.flags |= ddlTblBaseRecorded | ddlTblBaseExisted
				e.baseSchemaGen = p.SchemaGeneration
			}
			for _, decl := range snap.ReplicatedTableDeclarations() {
				if strings.HasPrefix(decl.Table, clusterMatViewBackingPrefix) {
					continue
				}
				e := st.ensureTableEntry(decl.Table)
				e.shadowDecl = decl.CreateTable
				e.baseDecl = decl.CreateTable
			}
			for _, pl := range snap.config.Placements {
				if strings.HasPrefix(pl.Table, clusterMatViewBackingPrefix) || strings.HasPrefix(pl.Table, "__gidx_") {
					continue
				}
				if _, exists := st.shadowTable(pl.Table); !exists {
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
					e := st.ensureTableEntry(pl.Table)
					e.shadowInfo = info
					e.flags |= ddlTblShadow | ddlTblBaseRecorded | ddlTblBaseExisted
				}
			}
		}
	}
	if s.backend != nil {
		reg := s.backend.viewRegistry()
		reg.mu.RLock()
		for i := range reg.views.entries {
			info := reg.views.entries[i]
			e := st.ensureViewEntry(info.Name)
			e.info = cloneViewInfo(info)
			e.flags |= ddlViewShadow
		}
		reg.mu.RUnlock()
	}
	s.txDDL = st
	return st
}

func (st *sessionDDLState) tableInfos() []driver.TableInfo {
	out := make([]driver.TableInfo, 0, len(st.tableEntries))
	for i := range st.tableEntries {
		e := &st.tableEntries[i]
		if e.flags&ddlTblShadow == 0 {
			continue
		}
		cp := cloneTableInfo(e.shadowInfo)
		cp.Indexes = slices.Clone(e.indexes)
		out = append(out, cp)
	}
	slices.SortFunc(out, func(a, b driver.TableInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (st *sessionDDLState) viewInfos() []driver.ViewInfo {
	out := make([]driver.ViewInfo, 0, len(st.viewEntries))
	for i := range st.viewEntries {
		e := &st.viewEntries[i]
		if e.flags&ddlViewShadow == 0 || e.info.Materialized {
			continue
		}
		out = append(out, cloneViewInfo(e.info))
	}
	slices.SortFunc(out, func(a, b driver.ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (st *sessionDDLState) hasRelation(name string) bool {
	if st == nil {
		return false
	}
	if _, ok := st.shadowTable(name); ok {
		return true
	}
	if _, ok := st.shadowView(name); ok {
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
	if err == nil {
		err = s.followTableDDL(ctx, work, &parsed)
	}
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
	case sqlast.KindCreateSequence, sqlast.KindAlterSequence, sqlast.KindDropSequence:
		if err := s.executeSequenceDDL(ctx, work, parsed); err != nil {
			return driver.Result{}, err
		}
		work.ops = append(work.ops, stagedClusterDDL{kind: parsed.Kind, sql: strings.Clone(text)})
		return driver.Result{}, nil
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
	if _, exists := work.shadowTable(name); exists {
		if ct.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, name)
	}
	if _, exists := work.shadowView(name); exists {
		if ct.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, name)
	}
	if s.sequenceExists(work, name) {
		if ct.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, name)
	}
	// Validate FKs against the shadow catalog (including tables created earlier in this tx).
	if err := validateShadowCreateTableForeignKeys(work, ct); err != nil {
		return driver.Result{}, err
	}
	e := work.ensureTableEntry(name)
	if e.flags&ddlTblBaseRecorded == 0 {
		e.flags |= ddlTblBaseRecorded
	}
	canonicalCT := *ct
	canonicalCT.IfNotExists = false
	info, constraints, uniqueConstraints, err := buildShadowTableInfoAndConstraints(text, &canonicalCT)
	if err != nil {
		return driver.Result{}, err
	}
	canonicalSQL := renderReplicatedCreateTable(&canonicalCT)
	e.shadowInfo = info
	e.shadowDecl = canonicalSQL
	e.constraints = constraints
	e.indexes = nil
	e.flags &^= ddlTblDropped
	e.flags |= ddlTblShadow | ddlTblCreated
	e.newTable = &ephemeralClusterTable{
		name:              name,
		primaryKeys:       tableInfoPrimaryKeys(info),
		createSQL:         canonicalSQL,
		info:              cloneTableInfo(info),
		constraints:       constraints,
		uniqueConstraints: uniqueConstraints,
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
	var colSet bytemap.Set
	var ptrBuf [128]byte
	if len(create.Columns) > 0 {
		colSet.Reserve(len(create.Columns))
		for i := range create.Columns {
			if create.Columns[i].Path != nil {
				colSet.Add(create.Columns[i].Path.AppendPointer(ptrBuf[:0]))
			}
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
		if colSet.Len() > 0 {
			for _, cp := range childPtrs {
				if !colSet.Has(appendStringKey(ptrBuf[:0], cp)) {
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
		parentEntry, hasParent := work.tableEntry(refTable)
		if !hasParent || parentEntry.flags&ddlTblShadow == 0 {
			return nil
		}
		parentPKs := tableInfoPrimaryKeys(parentEntry.shadowInfo)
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
		for _, idx := range parentEntry.indexes {
			if idx.Unique && matchPointerSets(idx.Paths, targetPtrs) {
				return nil
			}
		}
		if nt := parentEntry.newTable; nt != nil {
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

// checkReferencedTable is checkReferencedTable over the transaction's tables.
func (work *sessionDDLState) checkReferencedTable(table string, drop bool) error {
	for i := range work.tableEntries {
		e := &work.tableEntries[i]
		if e.flags&ddlTblShadow == 0 || e.name == table {
			continue
		}
		for _, fk := range e.shadowInfo.ForeignKeys {
			if fk.RefTable == table {
				return &driver.ReferencedTableError{Table: table, Child: e.name, Constraint: fk.Name, Drop: drop}
			}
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
	if info, isView := work.shadowView(name); isView {
		if info.Materialized {
			return driver.Result{}, fmt.Errorf("%w: %q is a materialized view, not a table", driver.ErrWrongObjectType, name)
		}
		return driver.Result{}, fmt.Errorf("%w: %q is a view, not a table", driver.ErrWrongObjectType, name)
	}
	tblEntry, exists := work.tableEntry(name)
	if !exists || tblEntry.flags&ddlTblShadow == 0 {
		if drop.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, name)
	}
	if err := work.checkReferencedTable(name, true); err != nil {
		return driver.Result{}, err
	}
	if drop.Cascade {
		deps, mat := work.dependentOrdinaryShadowViews(name)
		if mat != "" {
			return driver.Result{}, fmt.Errorf("%w: table %q is required by materialized view %q; DROP dependent views first", driver.ErrDependentObjects, name, mat)
		}
		if len(deps) != 0 {
			for _, dep := range deps {
				ve := work.ensureViewEntry(dep)
				ve.flags &^= ddlViewShadow | ddlViewCreated
				ve.flags |= ddlViewDropped
				ve.info = driver.ViewInfo{}
			}
			work.viewsTouched = true
		}
	} else if dep, isMat := work.firstDependentShadowView(name); dep != "" {
		kind := "view"
		if isMat {
			kind = "materialized view"
		}
		return driver.Result{}, fmt.Errorf("%w: table %q is required by %s %q; DROP dependent views first", driver.ErrDependentObjects, name, kind, dep)
	}
	tblEntry.flags &^= ddlTblShadow | ddlTblCreated | ddlTblAltered | ddlTblTruncated
	tblEntry.flags |= ddlTblDropped
	tblEntry.shadowInfo = driver.TableInfo{}
	tblEntry.shadowDecl = ""
	tblEntry.constraints = nil
	tblEntry.indexes = nil
	tblEntry.newTable = nil
	tblEntry.alteredOverlay = nil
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
	if info, isView := work.shadowView(table); isView {
		if info.Materialized {
			return driver.Result{}, fmt.Errorf("%w: %q is a materialized view, not a table", driver.ErrWrongObjectType, table)
		}
		return driver.Result{}, fmt.Errorf("%w: %q is a view, not a table", driver.ErrWrongObjectType, table)
	}
	tblEntry, exists := work.tableEntry(table)
	if !exists || tblEntry.flags&ddlTblShadow == 0 {
		if alt.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, table)
	}
	tblInfo := tblEntry.shadowInfo
	if len(tblInfo.Triggers) != 0 {
		return driver.Result{}, errClusterTriggerDependency
	}

	// Build a parsed CREATE TABLE AST from shadowDecl (synthesizing one if
	// an existing test fixture table had no explicit CreateTable declaration).
	declSQL := tblEntry.shadowDecl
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
		for _, index := range tblEntry.indexes {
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
		for _, index := range tblEntry.indexes {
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
		if s.sequenceExists(work, newName) {
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, newName)
		}
		ct.Table = newName
		info, constraints, uqs, err := buildShadowTableInfoAndConstraints(text, ct)
		if err != nil {
			return driver.Result{}, err
		}
		oldEntry := work.ensureTableEntry(table)
		oldIdx := oldEntry.indexes
		oldFlags := oldEntry.flags
		oldRenamed := oldEntry.renamedFrom
		oldNT := oldEntry.newTable
		oldOV := oldEntry.alteredOverlay
		info.Indexes = slices.Clone(oldIdx)
		oldEntry.flags &^= ddlTblShadow | ddlTblCreated | ddlTblAltered | ddlTblTruncated
		oldEntry.flags |= ddlTblDropped
		oldEntry.shadowInfo = driver.TableInfo{}
		oldEntry.shadowDecl = ""
		oldEntry.constraints = nil
		oldEntry.indexes = nil
		oldEntry.renamedFrom = ""
		oldEntry.newTable = nil
		oldEntry.alteredOverlay = nil

		newEntry := work.ensureTableEntry(newName)
		newEntry.shadowInfo = info
		newEntry.shadowDecl = renderReplicatedCreateTable(ct)
		newEntry.constraints = constraints
		newEntry.indexes = oldIdx
		newEntry.flags &^= ddlTblDropped
		newEntry.flags |= ddlTblShadow
		if oldFlags&ddlTblCreated != 0 {
			newEntry.flags |= ddlTblCreated
			if oldNT != nil {
				oldNT.name = newName
				oldNT.info = cloneTableInfo(info)
				oldNT.constraints = constraints
				oldNT.uniqueConstraints = uqs
				newEntry.newTable = oldNT
			}
		} else {
			orig := table
			if oldRenamed != "" {
				orig = oldRenamed
			}
			newEntry.renamedFrom = orig
			newEntry.flags |= ddlTblAltered
			if oldOV != nil {
				oldOV.name = newName
				newEntry.alteredOverlay = oldOV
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
	info.Indexes = slices.Clone(tblEntry.indexes)

	// If table was created inside this tx, validate existing ephemeral rows against new constraints.
	if nt := tblEntry.newTable; nt != nil {
		backfillDefault := alt.Action == sqlast.AlterAddColumn && alt.Column.HasDefault && constraints.HasDefaults()
		for _, idx := range nt.order {
			doc := nt.docAtEntry(idx)
			if backfillDefault {
				updated, err := constraints.ApplyDefaultsWithIdentity(doc, defaultClusterEphemeralDocBytes, sqlast.InsertOverridingNone, driver.ExprEnv{Clock: s.clock.current})
				if err != nil {
					return driver.Result{}, err
				}
				doc = updated
				nt.setDocAtEntry(idx, doc)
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
		tblEntry.flags |= ddlTblAltered
	}

	tblEntry.shadowInfo = info
	tblEntry.shadowDecl = renderReplicatedCreateTable(ct)
	tblEntry.constraints = constraints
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
	if info, isView := work.shadowView(table); isView && !info.Materialized {
		return driver.Result{}, fmt.Errorf("%w: cannot create index on view %q", driver.ErrWrongObjectType, table)
	}
	tblEntry, exists := work.tableEntry(table)
	if !exists || tblEntry.flags&ddlTblShadow == 0 {
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, table)
	}
	for _, existing := range tblEntry.indexes {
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
		if nt := tblEntry.newTable; nt != nil {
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
	tblEntry.indexes = append(tblEntry.indexes, idxInfo)
	tblEntry.shadowInfo.Indexes = slices.Clone(tblEntry.indexes)
	if tblEntry.flags&ddlTblCreated == 0 {
		tblEntry.flags |= ddlTblAltered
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
	var targetEntry *ddlTableEntry
	found := false
	if di.HasTable {
		if info, isView := work.shadowView(di.Table); isView && !info.Materialized {
			return driver.Result{}, fmt.Errorf("%w: %q is a view, not a table", driver.ErrWrongObjectType, di.Table)
		}
		e, exists := work.tableEntry(di.Table)
		if !exists || e.flags&ddlTblShadow == 0 {
			if di.IfExists {
				return driver.Result{}, nil
			}
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, di.Table)
		}
		targetEntry = e
		for _, idx := range e.indexes {
			if idx.Name == di.Name {
				found = true
				break
			}
		}
	} else {
		for i := range work.tableEntries {
			e := &work.tableEntries[i]
			if e.flags&ddlTblShadow == 0 {
				continue
			}
			for _, idx := range e.indexes {
				if idx.Name == di.Name {
					if found {
						return driver.Result{}, fmt.Errorf("%w: %q exists on multiple tables; specify ON table", driver.ErrIndexAmbiguous, di.Name)
					}
					found = true
					targetEntry = e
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
	nextIdxs := make([]driver.IndexInfo, 0, len(targetEntry.indexes)-1)
	for _, idx := range targetEntry.indexes {
		if idx.Name != di.Name {
			nextIdxs = append(nextIdxs, idx)
		}
	}
	targetEntry.indexes = nextIdxs
	targetEntry.shadowInfo.Indexes = slices.Clone(nextIdxs)
	if targetEntry.flags&ddlTblCreated == 0 {
		targetEntry.flags |= ddlTblAltered
	}
	work.ops = append(work.ops, stagedClusterDDL{
		kind:         sqlast.KindDropIndex,
		sql:          strings.Clone(text),
		table:        targetEntry.name,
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
	if err := checkSingleTruncateTarget(text, tr); err != nil {
		return driver.Result{}, err
	}
	for _, tbl := range tables {
		if info, isView := work.shadowView(tbl); isView {
			if info.Materialized {
				return driver.Result{}, fmt.Errorf("%w: cannot TRUNCATE materialized view %q", driver.ErrWrongObjectType, tbl)
			}
			return driver.Result{}, fmt.Errorf("%w: cannot TRUNCATE view %q", driver.ErrWrongObjectType, tbl)
		}
		if _, exists := work.shadowTable(tbl); !exists {
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, tbl)
		}
		if err := work.checkReferencedTable(tbl, false); err != nil {
			return driver.Result{}, err
		}
	}
	for _, tbl := range tables {
		e := work.ensureTableEntry(tbl)
		if nt := e.newTable; nt != nil {
			nt.resetRows()
		} else {
			e.flags |= ddlTblTruncated | ddlTblAltered
			e.alteredOverlay = &ephemeralClusterTable{
				name:        tbl,
				primaryKeys: tableInfoPrimaryKeys(e.shadowInfo),
				info:        cloneTableInfo(e.shadowInfo),
				constraints: e.constraints,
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
	if _, isTbl := work.shadowTable(name); isTbl {
		if cv.OrReplace {
			return driver.Result{}, fmt.Errorf("%w: %q is a table, not a view", driver.ErrWrongObjectType, name)
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, name)
	}
	prev, exists := work.shadowView(name)
	if exists {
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
	if cv.QuerySQL == "" {
		return driver.Result{}, ErrMalformedRequest
	}
	newOutputs := selectOutputNames(cv.QuerySQL, cv.Columns)
	if exists && cv.OrReplace && !prev.Materialized {
		if oldOutputs := viewOutputNames(prev); len(oldOutputs) != 0 && len(newOutputs) != 0 {
			if err := driver.CheckViewReplaceColumns(name, oldOutputs, newOutputs); err != nil {
				return driver.Result{}, err
			}
		}
	}
	ve := work.ensureViewEntry(name)
	ve.info = driver.ViewInfo{
		Name:    name,
		Query:   cv.QuerySQL,
		Columns: slices.Clone(cv.Columns),
		Outputs: slices.Clone(newOutputs),
	}
	ve.flags &^= ddlViewDropped
	ve.flags |= ddlViewShadow | ddlViewCreated
	work.viewsTouched = true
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
	ve, veExists := work.viewEntry(name)
	exists := veExists && ve.flags&ddlViewShadow != 0
	if exists && ve.info.Materialized {
		return driver.Result{}, fmt.Errorf("%w: %q is a materialized view, not a view", driver.ErrWrongObjectType, name)
	}
	if !exists {
		if _, isTbl := work.shadowTable(name); isTbl {
			return driver.Result{}, fmt.Errorf("%w: %q is a table, not a view", driver.ErrWrongObjectType, name)
		}
		if dv.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrViewNotFound, name)
	}
	if dep, isMat := work.firstDependentShadowView(name); dep != "" {
		kind := "view"
		if isMat {
			kind = "materialized view"
		}
		return driver.Result{}, fmt.Errorf("%w: view %q is required by %s %q; DROP dependent views first", driver.ErrDependentObjects, name, kind, dep)
	}
	ve.flags &^= ddlViewShadow | ddlViewCreated
	ve.flags |= ddlViewDropped
	ve.info = driver.ViewInfo{}
	work.viewsTouched = true
	work.ops = append(work.ops, stagedClusterDDL{
		kind:      sqlast.KindDropView,
		table:     name,
		isViewDDL: true,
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
	seen := bytemap.NewSet(e.rowCount())
	var tupleBuf []byte
	for _, idx := range e.order {
		doc := e.docAtEntry(idx)
		var ok bool
		var err error
		tupleBuf, ok, err = appendEphemeralUniqueTuple(tupleBuf[:0], doc, ptrs)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if !seen.Add(tupleBuf) {
			return fmt.Errorf("%w: index %q duplicate value", driver.ErrUniqueConstraint, name)
		}
	}
	return nil
}

func (e *ephemeralClusterTable) checkAllUniqueConstraintsForRow(pk, doc []byte) error {
	var candBuf, otherBuf [128]byte
	for idx, paths := range e.uniqueConstraints {
		ptrs := make([]vibejson.CompiledPointer, len(paths))
		for i, p := range paths {
			cp, err := vibejson.CompilePointer(p)
			if err != nil {
				return err
			}
			ptrs[i] = cp
		}
		cand, ok, err := appendEphemeralUniqueTuple(candBuf[:0], doc, ptrs)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		for _, otherIdx := range e.order {
			if bytes.Equal(e.keys.get(otherIdx), pk) {
				continue
			}
			other, otherOK, oerr := appendEphemeralUniqueTuple(otherBuf[:0], e.docAtEntry(otherIdx), ptrs)
			if oerr != nil {
				return oerr
			}
			if otherOK && bytes.Equal(other, cand) {
				return fmt.Errorf("%w: unique constraint %d on %q", driver.ErrUniqueConstraint, idx+1, e.name)
			}
		}
	}
	return nil
}

func appendEphemeralUniqueTuple(dst, doc []byte, ptrs []vibejson.CompiledPointer) ([]byte, bool, error) {
	buf := dst
	for _, cp := range ptrs {
		val, found, err := cp.GetRaw(doc)
		if err != nil {
			return buf, false, err
		}
		if !found || val.IsNull() {
			return buf, false, nil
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
			return buf, false, store.ErrIndexScalar
		}
		if !ok {
			return buf, false, store.ErrIndexScalar
		}
	}
	return buf, true, nil
}

func (e *ephemeralClusterTable) putDoc(pk, doc []byte) {
	if e.rows == nil {
		e.rows = bytemap.NewTable[uint32](16)
	}
	docIdx := e.docs.append(doc)
	if idx, exists := e.rows.Get(pk); exists {
		e.docOf[idx] = docIdx
	} else {
		idx = e.keys.append(pk)
		e.docOf = append(e.docOf, docIdx)
		e.rows.Put(pk, idx)
		e.order = append(e.order, idx)
	}
	if e.deleted != nil {
		e.deleted.Delete(pk)
	}
}

func (e *ephemeralClusterTable) deleteDoc(pk []byte) bool {
	if e.rows == nil {
		if e.deleted == nil {
			e.deleted = bytemap.NewSet(8)
		}
		e.deleted.Add(pk)
		return false
	}
	idx, exists := e.rows.Delete(pk)
	if !exists {
		if e.deleted == nil {
			e.deleted = bytemap.NewSet(8)
		}
		e.deleted.Add(pk)
		return false
	}
	e.docOf[idx] = ephemeralDocDeleted
	for i, k := range e.order {
		if k == idx {
			e.order = append(e.order[:i], e.order[i+1:]...)
			break
		}
	}
	if e.deleted == nil {
		e.deleted = bytemap.NewSet(8)
	}
	e.deleted.Add(pk)
	return true
}

func (e *ephemeralClusterTable) populateStoreDB(db *store.Database) error {
	col, err := db.CreateTable(e.name, store.Options{})
	if err != nil {
		return err
	}
	for _, idx := range e.order {
		if _, err := col.Put(string(e.keys.get(idx)), e.docAtEntry(idx)); err != nil {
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
		e, ok := s.txDDL.tableEntry(name)
		if !ok {
			continue
		}
		if e.flags&ddlTblDropped != 0 {
			return nil, false, fmt.Errorf("%w: %q", driver.ErrTableNotFound, name)
		}
		if e.flags&(ddlTblCreated|ddlTblTruncated) != 0 || e.alteredOverlay != nil || e.renamedFrom != "" {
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
		e, _ := s.txDDL.tableEntry(name)
		if e != nil && e.newTable != nil {
			if err := e.newTable.populateStoreDB(&db); err != nil {
				return err
			}
			continue
		}
		if e != nil && e.flags&ddlTblTruncated != 0 {
			if e.alteredOverlay != nil {
				if err := e.alteredOverlay.populateStoreDB(&db); err != nil {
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
		// and overlay any alteredOverlay edits!
		sourceTable := name
		if e != nil && e.renamedFrom != "" {
			sourceTable = e.renamedFrom
		}
		col, err := db.CreateTable(name, store.Options{})
		if err != nil {
			return err
		}
		committedDocs, err := s.fetchTableDocsForShadowQuery(ctx, sourceTable)
		if err != nil {
			return err
		}
		var ov *ephemeralClusterTable
		var pkPtrs []string
		if e != nil {
			ov = e.alteredOverlay
			if e.flags&ddlTblShadow != 0 {
				pkPtrs = tableInfoPrimaryKeys(e.shadowInfo)
			}
		}
		var pkBuf [128]byte
		for i, doc := range committedDocs {
			var pk []byte
			if len(pkPtrs) > 0 {
				if extracted, pkErr := appendEphemeralPK(pkBuf[:0], doc, pkPtrs); pkErr == nil {
					pk = extracted
				}
			}
			if pk == nil {
				pk = strconv.AppendInt(pkBuf[:0], int64(i), 10)
			}
			if ov != nil {
				if ov.isDeleted(pk) {
					continue
				}
				if repl, shadowed := ov.getDoc(pk); shadowed {
					doc = repl
				}
			}
			if _, err := col.Put(string(pk), doc); err != nil {
				return err
			}
		}
		if ov != nil {
			for _, idx := range ov.order {
				if _, err := col.Put(string(ov.keys.get(idx)), ov.docAtEntry(idx)); err != nil {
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
	docs := make([][]byte, 0, res.Rows.Len())
	if res.Rows.Columns() > 0 {
		for _, cell := range res.Rows.Column(0) {
			if !cell.IsNull() {
				docs = append(docs, cell.AppendJSON(nil))
			}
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
	tblEntry := s.txDDL.ensureTableEntry(table)
	if tblEntry.flags&ddlTblDropped != 0 {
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

	isNew := tblEntry.flags&ddlTblCreated != 0
	var target *ephemeralClusterTable
	if isNew {
		target = tblEntry.newTable
	} else {
		// Pre-existing altered/truncated table: ensure an overlay exists for RYOW
		// and validate against constraints; also record a deferred write to
		// replay after DDLBatch at COMMIT!
		target = tblEntry.alteredOverlay
		if target == nil {
			target = &ephemeralClusterTable{
				name:        table,
				primaryKeys: tableInfoPrimaryKeys(tblEntry.shadowInfo),
				info:        cloneTableInfo(tblEntry.shadowInfo),
				constraints: tblEntry.constraints,
				truncated:   tblEntry.flags&ddlTblTruncated != 0,
			}
			tblEntry.alteredOverlay = target
		} else {
			target.constraints = tblEntry.constraints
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
	rows := constraints.InsertRows(len(insert.Rows), insert.Overriding, seqProv, defaultClusterEphemeralDocBytes, nil)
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
			if doc, rowErr = rows.Prepare(doc, false); rowErr != nil {
				return nil, rowErr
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
			if doc, rowErr = rows.Prepare(doc, false); rowErr != nil {
				return nil, rowErr
			}
			docs = append(docs, doc)
		}
	}

	// Stage on a temporary copy first so statement-level failure is atomic!
	stage := target.clone()
	var returningDocs [][]byte
	var affected int64
	var pkBuf [128]byte
	for _, doc := range docs {
		if stage.rowCount() >= maxClusterTxEphemeralRows {
			return nil, fmt.Errorf("%w: ephemeral table %q exceeds %d rows", driver.ErrTransactionTooLarge, target.name, maxClusterTxEphemeralRows)
		}
		pk, pkErr := appendEphemeralPK(pkBuf[:0], doc, stage.primaryKeys)
		if pkErr != nil {
			return nil, pkErr
		}
		if stage.hasRow(pk) {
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
		if e, ok := s.txDDL.tableEntry(target.name); ok && e.renamedFrom != "" {
			sourceTable = e.renamedFrom
		}
		committedDocs, err := s.fetchTableDocsForShadowQuery(ctx, sourceTable)
		if err != nil {
			return nil, err
		}
		var pkBuf [128]byte
		for _, doc := range committedDocs {
			pk, pkErr := appendEphemeralPK(pkBuf[:0], doc, target.primaryKeys)
			if pkErr != nil {
				continue
			}
			if target.isDeleted(pk) {
				continue
			}
			if target.hasRow(pk) {
				continue
			}
			candidates = append(candidates, distributedCandidateRow{pk: string(pk), doc: doc})
		}
	}
	for _, idx := range target.order {
		candidates = append(candidates, distributedCandidateRow{pk: string(target.keys.get(idx)), doc: target.docAtEntry(idx)})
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
	var pkBuf [128]byte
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
		newPK, pkErr := appendEphemeralPK(pkBuf[:0], newDoc, stage.primaryKeys)
		if pkErr != nil {
			return nil, pkErr
		}
		if string(newPK) != row.pk {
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
		if e, ok := s.txDDL.tableEntry(target.name); ok && e.renamedFrom != "" {
			sourceTable = e.renamedFrom
		}
		committedDocs, err := s.fetchTableDocsForShadowQuery(ctx, sourceTable)
		if err != nil {
			return nil, err
		}
		var pkBuf [128]byte
		for _, doc := range committedDocs {
			pk, pkErr := appendEphemeralPK(pkBuf[:0], doc, target.primaryKeys)
			if pkErr != nil {
				continue
			}
			if target.isDeleted(pk) {
				continue
			}
			if target.hasRow(pk) {
				continue
			}
			candidates = append(candidates, distributedCandidateRow{pk: string(pk), doc: doc})
		}
	}
	for _, idx := range target.order {
		candidates = append(candidates, distributedCandidateRow{pk: string(target.keys.get(idx)), doc: target.docAtEntry(idx)})
	}
	matched, err := filterDistributedCandidates(dml, candidates, args, s.clock.current)
	if err != nil {
		return nil, err
	}
	var returningDocs [][]byte
	for _, row := range matched {
		target.deleteDoc([]byte(row.pk))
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

// --- Cluster-Coordinated Atomic Commit of Transactional DDL ---

// commitTxDDL commits staged cluster DDL alongside any pre-DDL or post-DDL DML,
// strictly obeying the shard-level invariant:
//
//	schema-transition=refused-over-active-transaction
//
// Ordering:
//  1. Preflight catalog-generation CAS conflict check on all touched base tables.
//     Created and altered sequences follow, before any row that holds one of
//     their values.
//  2. Terminate any open interactive dtx BEFORE running DDLBatch:
//     - If dtx has staged pre-DDL writes (or txWrites non-empty), commit them FIRST.
//     - If dtx is clean (no writes), roll it back so ActiveTransactionCount == 0!
//  3. Execute coalesced catalog DDL statements via DDLBatch (or fallback DDL).
//  4. Replay rows buffered in newTables + alteredDeferredWrites atomically; on
//     failure, issue compensating DROP TABLE IF EXISTS for every surviving newly
//     created table so no half-created schema leaks.
//  5. Commit shadow views and drop sequences.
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

	undoSequences, err := s.commitSequences(ctx, st)
	rowsCommitted := false
	defer func() {
		// A stored row may hold a value drawn since, which must not come up again.
		if resultErr != nil && !rowsCommitted && !errors.Is(resultErr, ErrCommitOutcomeUnknown) &&
			!errors.Is(resultErr, distributedtxn.ErrCommitOutcomeUnknown) {
			undoSequences()
		}
	}()
	if err != nil {
		if dtx != nil {
			_ = dtx.Rollback(context.WithoutCancel(ctx))
		}
		return err
	}

	// 2. Terminate dtx / flush pre-DDL txWrites BEFORE running schema transitions
	//    so ActiveTransactionCount == 0 during every shard schema cut!
	if dtx != nil {
		if !dtx.IsClean() {
			if _, err := dtx.Commit(ctx); err != nil {
				_ = dtx.Rollback(context.WithoutCancel(ctx))
				return err
			}
			rowsCommitted = true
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
			rowsCommitted = true
		} else if s.backend != nil && s.backend.Write != nil {
			for _, q := range pendingWrites {
				if _, err := s.backend.Write(ctx, s.authority, q); err != nil {
					return commitWriteFailure(ctx, err)
				}
				rowsCommitted = true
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

	// 5. Apply shadow views and drop sequences.
	if st.viewsTouched && s.backend != nil {
		replaced, err := s.commitShadowViews(st)
		if err != nil {
			return err
		}
		if replaced {
			s.endOldLeases()
		}
	}
	return s.dropCommittedSequences(ctx, st)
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
	profiles := cur.ReplicatedTableProfiles()
	var profileIdx bytemap.Table[uint32]
	if len(profiles) > 0 {
		profileIdx.Reserve(len(profiles))
		for i := range profiles {
			profileIdx.PutString(profiles[i].Table, uint32(i))
		}
	}
	decls := cur.ReplicatedTableDeclarations()
	var declIdx bytemap.Table[uint32]
	if len(decls) > 0 {
		declIdx.Reserve(len(decls))
		for i := range decls {
			declIdx.PutString(decls[i].Table, uint32(i))
		}
	}
	var touched bytemap.Set
	for _, op := range st.ops {
		if !op.isCatalogDDL || op.table == "" {
			continue
		}
		if !touched.AddString(op.table) {
			continue
		}
		tbl := op.table
		e, _ := st.tableEntry(tbl)
		existed := e != nil && e.flags&ddlTblBaseExisted != 0
		pIdx, curExists := profileIdx.GetString(tbl)
		if !existed {
			if curExists {
				return fmt.Errorf("%w: table %q was created concurrently", driver.ErrTransactionConflict, tbl)
			}
			continue
		}
		if !curExists {
			return fmt.Errorf("%w: table %q was dropped concurrently", driver.ErrTransactionConflict, tbl)
		}
		var curDecl string
		if dIdx, ok := declIdx.GetString(tbl); ok {
			curDecl = decls[dIdx].CreateTable
		}
		if profiles[pIdx].SchemaGeneration != e.baseSchemaGen || curDecl != e.baseDecl {
			return fmt.Errorf("%w: table %q schema was modified concurrently", driver.ErrTransactionConflict, tbl)
		}
	}
	return nil
}

func buildReplayQueriesForTxDDL(st *sessionDDLState, survivingCreated []string) []Query {
	var queries []Query
	for _, tableName := range survivingCreated {
		e, ok := st.tableEntry(tableName)
		if !ok || e.newTable == nil || len(e.newTable.order) == 0 {
			continue
		}
		nt := e.newTable
		var insSQL strings.Builder
		insSQL.WriteString("INSERT INTO ")
		insSQL.WriteString(quoteSQLIdentifier(tableName))
		insSQL.WriteString(" VALUES ")
		params := make([]shardservice.Param, 0, len(nt.order))
		for i, idx := range nt.order {
			if i > 0 {
				insSQL.WriteString(", ")
			}
			insSQL.WriteString("(?)")
			params = append(params, shardservice.DocumentBytesParam(bytes.Clone(nt.docAtEntry(idx))))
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

// commitShadowViews publishes a transaction's view changes. replaced reports
// that one took away or changed a view that already existed.
func (s *postgresSession) commitShadowViews(st *sessionDDLState) (replaced bool, err error) {
	reg := s.backend.viewRegistry()
	reg.mu.Lock()
	defer reg.mu.Unlock()
	saved := reg.views.clone()
	for i := range st.viewEntries {
		e := &st.viewEntries[i]
		if e.flags&ddlViewDropped != 0 && e.flags&ddlViewCreated == 0 {
			_, had := saved.get(e.name)
			reg.views.delete(e.name)
			replaced = replaced || had
		}
		if e.flags&ddlViewCreated != 0 && e.flags&ddlViewShadow != 0 {
			_, had := saved.get(e.name)
			replaced = replaced || had
			reg.views.set(cloneViewInfo(e.info))
		}
	}
	if err := reg.saveLocked(context.Background()); err != nil {
		reg.views = saved
		return false, err
	}
	return replaced, nil
}

// Unused import guards.
var _ = errors.Is
