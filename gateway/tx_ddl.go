package gateway

import (
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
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
