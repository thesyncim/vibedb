package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"unicode/utf8"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/rowkey"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

var errNoLastInsertID = errors.New("vibedb: LastInsertId is unavailable; primary keys come from JSON documents")

type result struct{ affected int64 }

var _ sqldriver.Result = result{}

var cachedAffectedResults = [65]sqldriver.Result{
	0:  result{affected: 0},
	1:  result{affected: 1},
	2:  result{affected: 2},
	3:  result{affected: 3},
	4:  result{affected: 4},
	5:  result{affected: 5},
	6:  result{affected: 6},
	7:  result{affected: 7},
	8:  result{affected: 8},
	9:  result{affected: 9},
	10: result{affected: 10},
	11: result{affected: 11},
	12: result{affected: 12},
	13: result{affected: 13},
	14: result{affected: 14},
	15: result{affected: 15},
	16: result{affected: 16},
	17: result{affected: 17},
	18: result{affected: 18},
	19: result{affected: 19},
	20: result{affected: 20},
	21: result{affected: 21},
	22: result{affected: 22},
	23: result{affected: 23},
	24: result{affected: 24},
	25: result{affected: 25},
	26: result{affected: 26},
	27: result{affected: 27},
	28: result{affected: 28},
	29: result{affected: 29},
	30: result{affected: 30},
	31: result{affected: 31},
	32: result{affected: 32},
	33: result{affected: 33},
	34: result{affected: 34},
	35: result{affected: 35},
	36: result{affected: 36},
	37: result{affected: 37},
	38: result{affected: 38},
	39: result{affected: 39},
	40: result{affected: 40},
	41: result{affected: 41},
	42: result{affected: 42},
	43: result{affected: 43},
	44: result{affected: 44},
	45: result{affected: 45},
	46: result{affected: 46},
	47: result{affected: 47},
	48: result{affected: 48},
	49: result{affected: 49},
	50: result{affected: 50},
	51: result{affected: 51},
	52: result{affected: 52},
	53: result{affected: 53},
	54: result{affected: 54},
	55: result{affected: 55},
	56: result{affected: 56},
	57: result{affected: 57},
	58: result{affected: 58},
	59: result{affected: 59},
	60: result{affected: 60},
	61: result{affected: 61},
	62: result{affected: 62},
	63: result{affected: 63},
	64: result{affected: 64},
}

func affectedResult(n int64) sqldriver.Result {
	if n >= 0 && n < int64(len(cachedAffectedResults)) {
		return cachedAffectedResults[n]
	}
	return result{affected: n}
}

func (result) LastInsertId() (int64, error) { return 0, errNoLastInsertID }
func (r result) RowsAffected() (int64, error) {
	return r.affected, nil
}

func (c *conn) execMutation(statement *query.DMLStatement, args []any) (sqldriver.Result, error) {
	return c.execMutationContext(backgroundContext, statement, args)
}

func (c *conn) execMutationContext(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
) (sqldriver.Result, error) {
	return c.execMutationCoreContext(ctx, statement, args, nil, 0)
}

func (c *conn) execPreparedMutationContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
) (sqldriver.Result, error) {
	if prepared == nil {
		return nil, errors.New("vibedb: internal prepared mutation is nil")
	}
	return c.execMutationCoreContext(ctx, prepared.mutation, args, prepared, 0)
}

func (c *conn) execMutationCoreContext(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	prepared *stmt, jobID uint64,
) (res sqldriver.Result, err error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	// The connection-local flag only mirrors this request's Done channel.
	// Preserve independent CancelRequest flags from protocol adapters.
	if c.exec.Options.Cancel != &c.requestCancel.local || !c.requestCancel.local.ObservesDone(ctx.Done()) {
		ctx = withCooperativeCancellation(ctx, c.exec.Options.Cancel)
	}
	d := c.db
	if statement.Kind() == query.DDLCreateIndex {
		return d.createIndexContextJob(ctx, statement, jobID)
	}
	switch statement.Kind() {
	case query.DMLInsert, query.DMLUpdate, query.DMLDelete:
		c.turn.set(c, ctx, statement, args, prepared)
		res, trigger, err := d.runTurn(&c.turn)
		if trigger {
			return c.triggerAutocommit(ctx, statement, args, prepared, nil, nil)
		}
		return res, err
	}
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if err := d.settleCatalogLocked(); err != nil {
		return nil, err
	}
	if prepared != nil {
		if err := prepared.validateViewDependenciesLocked(); err != nil {
			return nil, err
		}
	}
	if err := d.validateViewTableTargetLocked(statement.Tree()); err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	switch statement.Kind() {
	case query.DDLCreateTable:
		return d.createTableLockedContextJob(ctx, statement, jobID)
	case query.DDLAlterTable:
		if alt := statement.Tree().AlterTable; alt != nil {
			switch alt.Action {
			case sqlast.AlterOwnerTo:
				if err := c.checkOwnerChangeAllowed(alt.NewName, "ALTER TABLE OWNER TO"); err != nil {
					return nil, err
				}
			case sqlast.AlterAttachPartition:
				if err := d.attachPartitionLocked(ctx, alt); err != nil {
					return nil, err
				}
				return result{}, nil
			case sqlast.AlterDetachPartition:
				if err := d.detachPartitionLocked(ctx, alt); err != nil {
					return nil, err
				}
				return result{}, nil
			case sqlast.AlterExpirePartitions:
				dropped, err := d.expirePartitionsLocked(ctx, alt)
				if err != nil {
					return nil, err
				}
				return result{affected: dropped}, nil
			case sqlast.AlterSeal:
				t, ok := d.tables[alt.Table]
				if !ok {
					if alt.TableIfExists {
						return result{}, nil
					}
					return nil, fmt.Errorf("%w: %q", ErrTableNotFound, alt.Table)
				}
				if err := d.sealTableStorage(ctx, alt.Table, t); err != nil {
					return nil, err
				}
				return result{}, nil
			}
		}
		if err := d.alterTableLockedContext(ctx, statement, c.exprEnv()); err != nil {
			return nil, err
		}
		return result{}, nil
	case query.DDLDropTable:
		return d.dropTableLockedContextJob(ctx, statement, jobID)
	case query.DDLTruncate:
		if err := d.truncateTablesLockedContext(
			ctx, c, statement.Tree().Truncate,
		); err != nil {
			return nil, err
		}
		return result{}, nil
	case query.DDLDropIndex:
		if handled, hnswErr := d.tryDropHNSWIndexLocked(statement.Tree().DropIndex); handled {
			if hnswErr != nil {
				return nil, hnswErr
			}
			return result{}, nil
		}
		if handled, scErr := d.tryDropSidecarIndexLocked(statement.Tree().DropIndex); handled {
			if scErr != nil {
				return nil, scErr
			}
			return result{}, nil
		}
		tableName, found, err := d.resolveDropIndexLocked(statement.Tree().DropIndex)
		if err != nil {
			return nil, err
		}
		if !found {
			return result{}, nil
		}
		if err := d.dropIndexStorageLockedContext(
			ctx, tableName, statement.Tree().DropIndex.Name,
		); err != nil {
			return nil, err
		}
		return result{}, nil
	}
	return nil, fmt.Errorf("vibedb: unsupported statement %s", statement.Kind())
}

func (d *database) createTableLocked(statement *query.DMLStatement) (sqldriver.Result, error) {
	return d.createTableLockedContext(backgroundContext, statement)
}

// dropTableLockedContext publishes the namespace removal before attempting
// physical cleanup. That ordering is the essential durability rule: a crash
// after the catalog rename may leave an unreachable table file, but a crash
// after deleting the file must never leave the catalog claiming the table
// still exists. Existing snapshots are retained in retired until their
// table can close, so DROP remains safe with cursors that outlive it.
func (d *database) dropTableLockedContext(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	return d.dropTableLockedContextJob(ctx, statement, 0)
}
func (d *database) dropTableLockedContextJob(
	ctx context.Context,
	statement *query.DMLStatement,
	jobID uint64,
) (sqldriver.Result, error) {
	drop := statement.Tree().DropTable
	name := drop.Table
	t, exists := d.tables[name]
	if !exists {
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if !drop.Cascade {
		if dependent := d.firstDependentViewLocked(name, false); dependent != "" {
			return nil, fmt.Errorf(
				"%w: table %q is required by view %q; DROP dependent views first",
				ErrDependentObjects, name, dependent,
			)
		}
	}
	if !drop.Cascade {
		if dep := d.firstDependentPropertyGraphLocked(name); dep != "" {
			return nil, fmt.Errorf(
				"%w: table %q is required by property graph %q; drop the property graph or use DROP TABLE ... CASCADE",
				ErrDependentObjects, name, dep,
			)
		}
		if childTable, fkName := d.firstReferencingForeignKeyLocked(name, true); childTable != "" {
			return nil, fmt.Errorf(
				"%w: table %q is referenced by foreign key constraint %q on table %q; drop the constraint or use DROP TABLE ... CASCADE",
				ErrDependentObjects, name, fkName, childTable,
			)
		}
	}
	if !drop.Cascade && t.meta != nil && t.meta.Partitioning.isParent() {
		pm := t.meta.Partitioning
		if len(pm.Children) > 0 || pm.DefaultChild != "" {
			return nil, fmt.Errorf(
				"%w: partitioned table %q has %d attached partition(s); DROP partitions or use DROP TABLE ... CASCADE",
				ErrDependentObjects, name, len(pm.Children),
			)
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if drop.Cascade && t.meta != nil && t.meta.Partitioning.isParent() {
		pm := t.meta.Partitioning
		var childNames []string
		for i := range pm.Children {
			childNames = append(childNames, pm.Children[i].Name)
		}
		if pm.DefaultChild != "" {
			childNames = append(childNames, pm.DefaultChild)
		}
		for len(childNames) > 0 {
			avail := maxRetiredTables - len(d.retired)
			if avail <= 0 {
				if err := d.settleDroppedTablesLocked(); err != nil {
					return nil, err
				}
				avail = maxRetiredTables - len(d.retired)
				if avail <= 0 {
					return nil, fmt.Errorf("%w: retirement queue full during CASCADE DROP", ErrTooManyRetiredTables)
				}
			}
			n := len(childNames)
			if n > avail {
				n = avail
			}
			if _, err := d.dropPartitionBatchLocked(ctx, name, pm, childNames[:n]); err != nil {
				return nil, err
			}
			childNames = childNames[n:]
		}
	}
	retire := t.collection != nil || t.file != nil
	if retire {
		if err := d.checkRetirementCapacityLocked(1); err != nil {
			return nil, err
		}
	}
	detached := false
	if t.collection != nil {
		if d.txnLog == nil {
			return nil, errors.New("vibedb: database transaction log is not open")
		}
		if err := d.txnLog.DetachTable(t.collection); err != nil {
			return nil, fmt.Errorf(
				"vibedb: detach dropped table %q from transaction log: %w",
				name, err,
			)
		}
		detached = true
	}
	previousPending := d.catalogWritePending
	retiredBefore := len(d.retired)
	meta := d.catalog.Tables[name]
	storagePath := d.tablePathForMeta(meta)
	type savedOwnedSeq struct {
		name string
		meta *sequenceMeta
	}
	type savedTableFKs struct {
		table string
		fks   []foreignKeyMeta
	}
	type savedViewEntry struct {
		name string
		meta *viewMeta
	}
	var rb struct {
		ownedSeqs           []savedOwnedSeq
		savedFKs            []savedTableFKs
		savedViews          []savedViewEntry
		savedPropGraphMetas map[string]*propertyGraphMeta
		savedPropGraphs     map[string]*propertyGraph
	}
	var ownedSeqNames []string
	for seqName, seqMeta := range d.catalog.Sequences {
		if seqMeta != nil && seqMeta.OwnerTable == name {
			ownedSeqNames = append(ownedSeqNames, seqName)
			rb.ownedSeqs = append(rb.ownedSeqs, savedOwnedSeq{name: seqName, meta: seqMeta})
		}
	}
	savedGrants := cloneCatalogGrants(d.catalog.Grants)
	grantsChanged := false
	if drop.Cascade {
		if depViews := dependentViews(d.catalog.Views, name, false); len(depViews) != 0 {
			rb.savedViews = make([]savedViewEntry, 0, len(depViews))
			for _, dep := range depViews {
				rb.savedViews = append(rb.savedViews, savedViewEntry{name: dep, meta: d.catalog.Views[dep]})
				delete(d.catalog.Views, dep)
				if d.removeObjectGrantsLocked(dep) {
					grantsChanged = true
				}
			}
		}
		_, rb.savedPropGraphMetas, rb.savedPropGraphs = d.dropDependentPropertyGraphsLocked(name)
		for otherName, otherTable := range d.tables {
			if otherName == name || otherTable == nil || otherTable.meta == nil || len(otherTable.meta.ForeignKeys) == 0 {
				continue
			}
			var remaining []foreignKeyMeta
			changed := false
			for i := range otherTable.meta.ForeignKeys {
				if otherTable.meta.ForeignKeys[i].RefTable == name {
					changed = true
					continue
				}
				remaining = append(remaining, otherTable.meta.ForeignKeys[i])
			}
			if changed {
				rb.savedFKs = append(rb.savedFKs, savedTableFKs{table: otherName, fks: otherTable.meta.ForeignKeys})
				otherTable.meta.ForeignKeys = remaining
			}
		}
	}
	for _, seqName := range ownedSeqNames {
		delete(d.catalog.Sequences, seqName)
	}
	if d.removeObjectGrantsLocked(name) {
		grantsChanged = true
	}
	restoreParentPartition := d.detachDroppedChildFromParentLocked(name, meta)
	delete(d.catalog.Tables, name)
	delete(d.tables, name)
	if retire {
		d.retired = append(d.retired, retiredTable{
			name: name, path: storagePath,
			journal: durable.RecoveryJournalPath(storagePath),
			file:    t.file, collection: t.collection,
		})
	}
	published, err := d.persistCatalogJobLocked(jobID)
	if err != nil {
		if !published {
			if restoreParentPartition != nil {
				restoreParentPartition()
			}
			if grantsChanged {
				d.catalog.Grants = savedGrants
			}
			for _, sf := range rb.savedFKs {
				if otherTable := d.tables[sf.table]; otherTable != nil && otherTable.meta != nil {
					otherTable.meta.ForeignKeys = sf.fks
				}
			}
			for _, os := range rb.ownedSeqs {
				d.catalog.Sequences[os.name] = os.meta
			}
			for gName, gMeta := range rb.savedPropGraphMetas {
				d.catalog.PropertyGraphs[gName] = gMeta
			}
			for gName, gVal := range rb.savedPropGraphs {
				if gVal != nil {
					d.propertyGraphs[gName] = gVal
				}
			}
			for _, sv := range rb.savedViews {
				d.catalog.Views[sv.name] = sv.meta
			}
			d.catalog.Tables[name] = meta
			d.tables[name] = t
			d.retired = d.retired[:retiredBefore]
			d.catalogWritePending = previousPending
			if detached {
				adoptErr := d.txnLog.AdoptTable(t.collection)
				if adoptErr != nil {
					d.retainTxnReattachLocked(t.collection)
				}
				err = errors.Join(err, adoptErr)
			}
		} else {
			if grantsChanged {
				d.publishRBACSnapshotLocked()
			}
			_ = d.retireSequences(ownedSeqNames)
			d.advanceLayoutEpochLocked()
		}
		return nil, err
	}
	if grantsChanged {
		d.publishRBACSnapshotLocked()
	}
	_ = d.retireSequences(ownedSeqNames)
	d.hnswOnDropTableLocked(name)
	d.sidecarsOnDropTableLocked(name)
	d.advanceLayoutEpochLocked()
	if err := d.settleDroppedTablesLocked(); err != nil {
		return nil, err
	}
	return result{}, nil
}

func (d *database) createTableLockedContext(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	return d.createTableLockedContextJob(ctx, statement, 0)
}
func (d *database) createTableLockedContextJob(
	ctx context.Context,
	statement *query.DMLStatement,
	jobID uint64,
) (sqldriver.Result, error) {
	if ct := statement.Tree().CreateTable; ct != nil && ct.PartitionOf != nil {
		return d.createPartitionChildLockedContextJob(ctx, statement, jobID)
	}
	definition, err := statement.LowerTable()
	if err != nil {
		return nil, err
	}
	if err := validateCatalogTableName(definition.Name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE: %w", err)
	}
	if _, exists := d.tables[definition.Name]; exists {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableExists, definition.Name)
	}
	if _, exists := d.catalog.Views[definition.Name]; exists {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf(
			"%w: relation %q is an ordinary view", ErrTableExists, definition.Name,
		)
	}
	if _, exists := d.catalog.PropertyGraphs[definition.Name]; exists {
		return nil, fmt.Errorf("%w: relation %q is a property graph", ErrTableExists, definition.Name)
	}
	if err := checkCatalogTableCount(len(d.tables) + 1); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE %q: %w",
			definition.Name, err)
	}
	if len(definition.PrimaryKey) > maxPrimaryKeyColumns {
		return nil, fmt.Errorf("vibedb: CREATE TABLE requires at most %d PRIMARY KEY JSON paths", maxPrimaryKeyColumns)
	}
	var pointers []string
	var primaries []vibejson.CompiledPointer
	var pointer string
	var primary vibejson.CompiledPointer
	if len(definition.PrimaryKey) == 0 {
		pointer = syntheticRowIDPath
		compiled, cpErr := vibejson.CompilePointer(pointer)
		if cpErr != nil {
			return nil, fmt.Errorf("vibedb: compile synthetic primary-key path %q: %w", pointer, cpErr)
		}
		primary = compiled
		pointers = []string{pointer}
		primaries = []vibejson.CompiledPointer{primary}
	} else {
		pkPaths := statement.Tree().CreateTable.PrimaryKey
		pointers = make([]string, len(pkPaths))
		primaries = make([]vibejson.CompiledPointer, len(pkPaths))
		for i, path := range pkPaths {
			ptr := string(path.AppendPointer(nil))
			pointers[i] = ptr
			compiled, cpErr := vibejson.CompilePointer(ptr)
			if cpErr != nil {
				return nil, fmt.Errorf("vibedb: compile primary-key path %q: %w", ptr, cpErr)
			}
			primaries[i] = compiled
			if err := validatePrimarySchema(ptr, definition.Schema); err != nil {
				return nil, fmt.Errorf(
					"vibedb: CREATE TABLE %q primary key: %w",
					definition.Name, err,
				)
			}
		}
		pointer = pointers[0]
		primary = primaries[0]
	}
	if err := d.cluster.validatePlacementLocality(definition.Name, pointers); err != nil {
		return nil, err
	}
	storage, err := d.newStorageIdentityLocked()
	if err != nil {
		return nil, err
	}
	var uniqueIndexes []indexMeta
	if ct := statement.Tree().CreateTable; ct != nil {
		addUnique := func(paths []string) {
			if len(paths) == 0 || slices.Equal(paths, pointers) {
				return
			}
			colNames := make([]string, len(paths))
			for i, p := range paths {
				colNames[i] = columnNameFromPointer(p)
			}
			base := fmt.Sprintf("%s_%s_key", definition.Name, strings.Join(colNames, "_"))
			name := base
			for suffix := 1; ; suffix++ {
				dup := false
				for _, existing := range uniqueIndexes {
					if existing.Name == name {
						dup = true
						break
					}
				}
				if !dup {
					break
				}
				name = fmt.Sprintf("%s%d", base, suffix)
			}
			uniqueIndexes = append(uniqueIndexes, indexMeta{
				Name:   name,
				Paths:  paths,
				Unique: true,
			})
		}
		for _, col := range ct.Columns {
			if col.Unique && col.Path != nil {
				addUnique([]string{string(col.Path.AppendPointer(nil))})
			}
		}
		for _, uq := range ct.UniqueConstraints {
			paths := make([]string, 0, len(uq))
			for _, p := range uq {
				if p != nil {
					paths = append(paths, string(p.AppendPointer(nil)))
				}
			}
			addUnique(paths)
		}
	}
	var primaryKeysMeta []string
	var tablePrimaries []vibejson.CompiledPointer
	if len(pointers) > 1 {
		primaryKeysMeta = pointers
		tablePrimaries = primaries
	}
	schemaMetaVal := schemaMetaForCreate(definition.Schema, statement.Tree().CreateTable)
	var checkSQLs []string
	var checkNames []string
	addCheck := func(name, sqlText string) {
		if sqlText == "" {
			return
		}
		checkSQLs = append(checkSQLs, sqlText)
		checkNames = append(checkNames, name)
	}
	var createdSequences map[string]*sequenceMeta
	if ct := statement.Tree().CreateTable; ct != nil {
		var funcResolver func(string) bool
		if d.wasmFuncs != nil && d.wasmFuncs.Count() > 0 {
			funcResolver = d.wasmFuncs.HasFunc
		}
		if err := validateGeneratedColumnDefsWithResolver(ct.Columns, funcResolver); err != nil {
			return nil, err
		}
		if schemaMetaVal != nil {
			type createColumnMeta struct {
				pathOff      uint32
				pathLen      uint32
				defaultSQL   string
				identity     string
				identitySeq  string
				generatedSQL string
				sqlType      string
				exactNumeric bool
			}
			var colMetaIdx bytemap.Table[uint32]
			var colMetas []createColumnMeta
			var ptrArena []byte
			var ptrBuf []byte
			useIdx := len(ct.Columns) > 16
			lookupColMeta := func(ptr []byte) (int, bool) {
				if useIdx {
					idx, ok := colMetaIdx.Get(ptr)
					return int(idx), ok
				}
				for i := range colMetas {
					cm := &colMetas[i]
					if int(cm.pathLen) == len(ptr) && string(ptrArena[cm.pathOff:cm.pathOff+cm.pathLen]) == string(ptr) {
						return i, true
					}
				}
				return -1, false
			}
			lookupColMetaString := func(ptr string) (int, bool) {
				if useIdx {
					idx, ok := colMetaIdx.GetString(ptr)
					return int(idx), ok
				}
				for i := range colMetas {
					cm := &colMetas[i]
					if int(cm.pathLen) == len(ptr) && string(ptrArena[cm.pathOff:cm.pathOff+cm.pathLen]) == ptr {
						return i, true
					}
				}
				return -1, false
			}
			ensureColMeta := func(ptr []byte) *createColumnMeta {
				if idx, ok := lookupColMeta(ptr); ok {
					return &colMetas[idx]
				}
				off := uint32(len(ptrArena))
				ptrArena = append(ptrArena, ptr...)
				idx := len(colMetas)
				colMetas = append(colMetas, createColumnMeta{
					pathOff: off,
					pathLen: uint32(len(ptr)),
				})
				if useIdx {
					colMetaIdx.Put(ptr, uint32(idx))
				}
				return &colMetas[idx]
			}
			for _, col := range ct.Columns {
				if col.Path != nil {
					hasDef := col.HasDefault && col.DefaultSQL != ""
					hasGen := col.HasGenerated && col.GeneratedSQL != ""
					hasSeq := col.Serial != sqlast.SerialNone || col.Identity != sqlast.IdentityNone
					hasAttr := hasDef || hasGen || col.ExactNumeric || col.SQLType != "" || hasSeq
					if hasAttr {
						ptrBuf = col.Path.AppendPointer(ptrBuf[:0])
						cm := ensureColMeta(ptrBuf)
						if hasDef {
							cm.defaultSQL = col.DefaultSQL
						}
						if hasGen {
							cm.generatedSQL = col.GeneratedSQL
						}
						if col.ExactNumeric {
							cm.exactNumeric = true
						}
						if col.SQLType != "" {
							cm.sqlType = col.SQLType
						}
						if hasSeq {
							colName := strings.TrimPrefix(string(ptrBuf), "/")
							if createdSequences == nil {
								createdSequences = make(map[string]*sequenceMeta)
							}
							seqName := d.allocateOwnedSequenceNameLocked(definition.Name, colName, createdSequences)
							state, seqErr := columnSequence(col.Serial, col.IdentityOptions, definition.Name, colName)
							if seqErr != nil {
								return nil, seqErr
							}
							createdSequences[seqName] = &state
							cm.identitySeq = seqName
							if col.Serial != sqlast.SerialNone {
								cm.defaultSQL = "nextval('" + escapeSQLSingleQuote(seqName) + "')"
							} else if col.Identity == sqlast.IdentityAlways {
								cm.identity = "always"
							} else if col.Identity == sqlast.IdentityByDefault {
								cm.identity = "by_default"
							}
						}
					}
				}
				if col.CheckSQL != "" {
					chkName := col.CheckName
					if chkName == "" && col.Path != nil {
						ptrBuf = col.Path.AppendPointer(ptrBuf[:0])
						colName := columnNameFromPointer(string(ptrBuf))
						base := definition.Name + "_" + colName + "_check"
						chkName = base
						for suffix := 1; slices.Contains(checkNames, chkName); suffix++ {
							chkName = fmt.Sprintf("%s%d", base, suffix)
						}
					}
					addCheck(chkName, col.CheckSQL)
				}
			}
			if len(colMetas) > 0 {
				for i := range schemaMetaVal.Fields {
					idx, ok := lookupColMetaString(schemaMetaVal.Fields[i].Path)
					if !ok {
						continue
					}
					cm := &colMetas[idx]
					if cm.defaultSQL != "" {
						schemaMetaVal.Fields[i].DefaultSQL = cm.defaultSQL
					}
					if cm.identity != "" {
						schemaMetaVal.Fields[i].Identity = cm.identity
					}
					if cm.identitySeq != "" {
						schemaMetaVal.Fields[i].IdentitySequence = cm.identitySeq
					}
					if cm.generatedSQL != "" {
						schemaMetaVal.Fields[i].GeneratedExpr = cm.generatedSQL
					}
					if cm.exactNumeric {
						schemaMetaVal.Fields[i].ExactNumeric = true
					}
					if cm.sqlType != "" {
						schemaMetaVal.Fields[i].SQLType = cm.sqlType
					}
				}
			}
		} else {
			var ptrBuf []byte
			for _, col := range ct.Columns {
				if col.CheckSQL != "" {
					chkName := col.CheckName
					if chkName == "" && col.Path != nil {
						ptrBuf = col.Path.AppendPointer(ptrBuf[:0])
						colName := columnNameFromPointer(string(ptrBuf))
						base := definition.Name + "_" + colName + "_check"
						chkName = base
						for suffix := 1; slices.Contains(checkNames, chkName); suffix++ {
							chkName = fmt.Sprintf("%s%d", base, suffix)
						}
					}
					addCheck(chkName, col.CheckSQL)
				}
			}
		}
		for i, chkSQL := range ct.CheckSQLs {
			if chkSQL != "" {
				chkName := ""
				if i < len(ct.CheckNames) {
					chkName = ct.CheckNames[i]
				}
				addCheck(chkName, chkSQL)
			}
		}
	}
	if !hasNonEmptyString(checkNames) {
		checkNames = nil
	}
	if len(createdSequences) > 0 {
		if err := checkCatalogSequenceCount(len(d.catalog.Sequences) + len(createdSequences)); err != nil {
			return nil, fmt.Errorf("vibedb: CREATE TABLE %q: %w", definition.Name, err)
		}
	}
	columnar := false
	if ct := statement.Tree().CreateTable; ct != nil && ct.AccessMethod != "" {
		switch ct.AccessMethod {
		case "columnar":
			columnar = true
		case "row", "heap", "document":
		default:
			return nil, fmt.Errorf("vibedb: unsupported table access method %q", ct.AccessMethod)
		}
	}
	var partMeta *tablePartitionMeta
	if ct := statement.Tree().CreateTable; ct != nil && (ct.PartitionBy != nil || len(ct.StorageOptions) > 0) {
		retNS, intNS, clusterBy, skipCols, optErr := parsePartitionOptions(ct.StorageOptions)
		if optErr != nil {
			return nil, optErr
		}
		if ct.PartitionBy != nil {
			keyPtr := string(ct.PartitionBy.Column.AppendPointer(nil))
			keyType := ""
			if schemaMetaVal != nil {
				for i := range schemaMetaVal.Fields {
					if schemaMetaVal.Fields[i].Path == keyPtr {
						if schemaMetaVal.Fields[i].SQLType != "" {
							keyType = schemaMetaVal.Fields[i].SQLType
						} else {
							nonNull := store.SchemaType(schemaMetaVal.Fields[i].Types) &^ store.SchemaNull
							switch nonNull {
							case store.SchemaInteger:
								keyType = "BIGINT"
							case store.SchemaNumber, store.SchemaNumber | store.SchemaInteger:
								keyType = "NUMBER"
							case store.SchemaString:
								keyType = "TEXT"
							}
						}
						break
					}
				}
			}
			partMeta = &tablePartitionMeta{
				KeyColumn:   keyPtr,
				KeyType:     keyType,
				RetentionNS: retNS,
				IntervalNS:  intNS,
				ClusterBy:   clusterBy,
				SkipColumns: skipCols,
			}
		} else if retNS != 0 || intNS != 0 || len(clusterBy) != 0 || len(skipCols) != 0 {
			return nil, errors.New("vibedb: partition WITH options (retention, partition_interval, cluster_by, skip_columns) require PARTITION BY RANGE (...)")
		}
	}
	meta := &tableMeta{
		PrimaryKey:   pointer,
		PrimaryKeys:  primaryKeysMeta,
		Schema:       schemaMetaVal,
		Indexes:      uniqueIndexes,
		Checks:       checkSQLs,
		CheckNames:   checkNames,
		Storage:      storage,
		Columnar:     columnar,
		Partitioning: partMeta,
	}
	if err := meta.validateRules(); err != nil {
		return nil, err
	}
	if ct := statement.Tree().CreateTable; ct != nil {
		fkDefs := collectCreateTableForeignKeys(ct)
		if len(fkDefs) > 0 {
			if d.catalog.ShardStore != nil || d.catalog.ReplicatedShardStore != nil {
				fks := make([]foreignKeyMeta, 0, len(fkDefs))
				for _, fk := range fkDefs {
					cols := make([]string, 0, len(fk.Columns))
					for _, p := range fk.Columns {
						if p != nil {
							cols = append(cols, string(p.AppendPointer(nil)))
						}
					}
					refCols := make([]string, 0, len(fk.RefColumns))
					for _, p := range fk.RefColumns {
						if p != nil {
							refCols = append(refCols, string(p.AppendPointer(nil)))
						}
					}
					name := fk.Name
					if name == "" {
						name = allocateForeignKeyName(definition.Name, cols, fks)
					}
					fks = append(fks, foreignKeyMeta{
						Name:       name,
						Columns:    cols,
						RefTable:   fk.RefTable,
						RefColumns: refCols,
						OnDelete:   referentialActionToMeta(fk.OnDelete),
						OnUpdate:   referentialActionToMeta(fk.OnUpdate),
					})
				}
				meta.ForeignKeys = fks
			} else {
				fks, fkErr := d.buildForeignKeysMetaLocked(definition.Name, meta, fkDefs)
				if fkErr != nil {
					return nil, fkErr
				}
				meta.ForeignKeys = fks
			}
		}
	}
	candidate := &table{
		meta: meta, schema: definition.Schema, primary: primary, primaries: tablePrimaries,
		schemaRev: d.nextTableSchemaRevLocked(),
	}
	if err := candidate.initColumnarLayout(); err != nil {
		return nil, err
	}
	if err := durable.ValidateOptions(durableOptions(candidate)); err != nil {
		return nil, fmt.Errorf(
			"vibedb: CREATE TABLE %q cannot be represented durably: %w",
			definition.Name, err)
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	for seqName, seqMeta := range createdSequences {
		d.catalog.Sequences[seqName] = seqMeta
	}
	d.catalog.Tables[definition.Name] = meta
	d.tables[definition.Name] = candidate
	if published, err := d.persistCatalogJobLocked(jobID); err != nil {
		if !published {
			for seqName := range createdSequences {
				delete(d.catalog.Sequences, seqName)
			}
			delete(d.catalog.Tables, definition.Name)
			delete(d.tables, definition.Name)
		} else {
			for seqName, seqMeta := range createdSequences {
				d.installSequence(seqName, *seqMeta)
			}
			d.advanceLayoutEpochLocked()
		}
		return nil, err
	}
	for seqName, seqMeta := range createdSequences {
		d.installSequence(seqName, *seqMeta)
	}
	if ct := statement.Tree().CreateTable; ct != nil && len(ct.Excludes) > 0 {
		if err := d.registerTableExcludeConstraintsLocked(definition.Name, d.tables[definition.Name], ct.Excludes); err != nil {
			return nil, err
		}
	}
	d.advanceLayoutEpochLocked()
	return result{}, nil
}

func (d *database) createIndexLocked(statement *query.DMLStatement) (sqldriver.Result, error) {
	return d.createIndexLockedContext(backgroundContext, statement, 0)
}

// validateIndexDefinition checks a lowered CREATE INDEX against the index
// family it declares: exact definitions compile as exact, USING tin
// definitions compile as tin. Routing by Kind keeps a tin definition from
// reaching the exact compiler, which rejects it as corruption-shaped, and
// keeps an exact definition from entering the tin catalog section.
func validateIndexDefinition(definition query.IndexDefinition) error {
	if definition.Definition.Kind == store.IndexTin {
		if _, err := store.CompileTinDefinition(definition.Definition); err != nil {
			return fmt.Errorf("vibedb: CREATE INDEX: %w", err)
		}
		return nil
	}
	if _, err := store.CompileExactIndex(definition.Definition); err != nil {
		return fmt.Errorf("vibedb: CREATE INDEX: %w", err)
	}
	return nil
}

// indexDefinitionMethod reports the catalog access-method spelling for a
// lowered CREATE INDEX: "tin" for full-text declarations, "" for exact.
func indexDefinitionMethod(definition query.IndexDefinition) string {
	if definition.Definition.Kind == store.IndexTin {
		return indexMethodTin
	}
	return ""
}

// compileReplicatedLocalIndex validates one local index definition for a
// replicated schema image, preserving its access method: exact definitions
// compile as exact, USING tin definitions compile as tin. Every replicated
// path must route through here; compiling by family keeps a tin declaration
// from failing closed as "not an exact index" or, worse, materializing as
// exact on a replica while the primary answers full text.
func compileReplicatedLocalIndex(definition store.IndexDefinition) (indexMeta, error) {
	if definition.Kind == store.IndexTin {
		if _, err := store.CompileTinDefinition(definition); err != nil {
			return indexMeta{}, err
		}
		return indexMeta{
			Name:   definition.Name,
			Paths:  append([]string(nil), definition.Paths...),
			Method: indexMethodTin,
		}, nil
	}
	compiled, err := store.CompileExactIndex(definition)
	if err != nil {
		return indexMeta{}, err
	}
	return indexMeta{
		Name: definition.Name, Paths: compiled.Specs[:compiled.N],
	}, nil
}

// createIndexContext keeps the catalog mutex only around validation and the
// final metadata publication. A materialized table delegates the expensive
// scan to durable.Table.CreateIndexContext, whose optimistic leaf
// reconciliation leaves concurrent SQL reads and writes running.
func (d *database) createIndexContext(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	return d.createIndexContextJob(ctx, statement, 0)
}
func (d *database) createIndexContextJob(
	ctx context.Context,
	statement *query.DMLStatement,
	jobID uint64,
) (sqldriver.Result, error) {
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	if d.closed {
		d.mu.Unlock()
		return nil, sqldriver.ErrBadConn
	}
	if d.catalog.ReplicatedShardStore != nil {
		d.mu.Unlock()
		return nil, ErrDirectWriteFenced
	}
	if err := d.settleCatalogLocked(); err != nil {
		d.mu.Unlock()
		return nil, err
	}
	if err := d.validateViewTableTargetLocked(statement.Tree()); err != nil {
		d.mu.Unlock()
		return nil, err
	}
	definition, err := statement.LowerIndex()
	if err != nil {
		d.mu.Unlock()
		return nil, err
	}
	if err := validateIndexDefinition(definition); err != nil {
		d.mu.Unlock()
		return nil, err
	}
	t, exists := d.tables[definition.Table]
	if !exists {
		d.mu.Unlock()
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, definition.Table)
	}
	if definition.Unique {
		if err := d.cluster.validateUniqueIndexLocality(
			definition.Table, definition.Definition.Name,
			definition.Definition.Paths,
		); err != nil {
			d.mu.Unlock()
			return nil, err
		}
	}
	for _, index := range t.meta.Indexes {
		if index.Name == definition.Definition.Name {
			d.mu.Unlock()
			if definition.IfNotExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrIndexExists, index.Name)
		}
	}
	if t.isColumnar() {
		defer d.mu.Unlock()
		return d.createIndexLockedContext(ctx, statement, jobID)
	}
	if jobID != 0 && t.collection != nil {
		if f, ok := d.jobs.Store.(*dbjob.FileStore); ok {
			if err := f.Flush(ctx); err != nil {
				d.mu.Unlock()
				return nil, err
			}
		}
	}
	if definition.Unique && t.collection != nil {
		defer d.mu.Unlock()
		return d.createUniqueIndexMaterializedLockedContext(
			ctx, definition, t, jobID,
		)
	}
	if t.collection == nil {
		defer d.mu.Unlock()
		return d.createIndexLockedContext(ctx, statement, jobID)
	}
	collection := t.collection
	if err := contextCheckpoint(ctx); err != nil {
		d.mu.Unlock()
		return nil, err
	}
	d.mu.Unlock()

	_, err = collection.CreateIndexContext(ctx, definition.Definition)
	if err != nil {
		// CreateIndexContext observes cancellation only before its atomic
		// publication transaction, so a cancellation result proves no index was
		// committed. Return it before reacquiring the catalog lock: another DDL
		// may hold that lock while replacing this table, and cancellation must not
		// block again or be rewritten as a later serialization conflict.
		if cancelErr := contextCancellationError(ctx); cancelErr != nil &&
			errors.Is(err, cancelErr) {
			return nil, err
		}
	}
	// Catalog DDL may replace the table while the durable online build is
	// running without the catalog mutex. Check the exact object identity before
	// interpreting any durable result: retirement can deliberately close the
	// old table, and that implementation detail must surface as a logical
	// serialization conflict rather than ErrClosed. A second identity check is
	// still required under the publication lock below because replacement can
	// race this observation.
	d.mu.RLock()
	current, exists := d.tables[definition.Table]
	d.mu.RUnlock()
	if !exists || current != t {
		return nil, fmt.Errorf(
			"%w: table %q storage changed during CREATE INDEX",
			ErrTransactionConflict, definition.Table,
		)
	}
	if errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		// The durable root may already expose the new index. Mirror whatever can
		// be observed, retain a pending SQL-catalog repair even if the poisoned
		// table cannot be snapshotted, and fence the retained/unknown layout
		// before returning the durability error.
		d.mu.Lock()
		if current, exists := d.tables[definition.Table]; !exists || current != t {
			d.mu.Unlock()
			return nil, fmt.Errorf(
				"%w: table %q storage changed during CREATE INDEX",
				ErrTransactionConflict, definition.Table,
			)
		}
		_, _ = syncTableIndexMeta(t)
		d.catalogWritePending = true
		d.advanceLayoutEpochLocked()
		d.mu.Unlock()
		return nil, err
	}
	if errors.Is(err, store.ErrIndexExists) && definition.IfNotExists {
		err = nil
	}
	if errors.Is(err, store.ErrIndexExists) {
		return nil, fmt.Errorf(
			"%w: %q", ErrIndexExists, definition.Definition.Name,
		)
	}
	if errors.Is(err, durable.ErrIndexBuildInProgress) {
		return nil, fmt.Errorf(
			"%w: table %q", ErrIndexBuildInProgress, definition.Table,
		)
	}
	if err != nil {
		return nil, err
	}

	if err := lockContext(ctx, &d.mu); err != nil {
		// The durable catalog is already authoritative for this exact storage
		// incarnation. A canceled SQL metadata mirror is repaired on reopen or by
		// the next catalog settlement. If catalog DDL replaced the incarnation
		// while the online build ran, the committed index belongs only to retired
		// storage and must never be acknowledged as part of the current table.
		d.mu.Lock()
		if current, exists := d.tables[definition.Table]; !exists || current != t {
			d.mu.Unlock()
			return nil, fmt.Errorf(
				"%w: table %q storage changed during CREATE INDEX",
				ErrTransactionConflict, definition.Table,
			)
		}
		_, _ = syncTableIndexMeta(t)
		d.catalogWritePending = true
		d.advanceLayoutEpochLocked()
		d.mu.Unlock()
		return nil, fmt.Errorf(
			"%w: durable index committed before SQL catalog cancellation: %v",
			durable.ErrCommitOutcomeUnknown, err,
		)
	}
	defer d.mu.Unlock()
	if current, exists := d.tables[definition.Table]; !exists || current != t {
		return nil, fmt.Errorf(
			"%w: table %q storage changed during CREATE INDEX",
			ErrTransactionConflict, definition.Table,
		)
	}
	// The durable index publication is already visible through snapshots of
	// this exact table object, even if refreshing or persisting its SQL mirror
	// fails below.
	t.schemaRev = d.nextTableSchemaRevLocked()
	d.advanceLayoutEpochLocked()
	if _, syncErr := syncTableIndexMeta(t); syncErr != nil {
		d.catalogWritePending = true
		return nil, fmt.Errorf(
			"%w: durable index committed before SQL catalog refresh: %v",
			durable.ErrCommitOutcomeUnknown, syncErr,
		)
	}
	published, persistErr := d.persistCatalogJobLocked(jobID)
	if persistErr != nil {
		d.catalogWritePending = !published
		if published {
			return nil, persistErr
		}
		return nil, fmt.Errorf(
			"%w: durable index committed before SQL catalog publication: %v",
			durable.ErrCommitOutcomeUnknown, persistErr,
		)
	}
	return result{}, nil
}

// createUniqueIndexMaterializedLockedContext holds db.mu across the durable
// build and SQL-catalog publication. Until the uniqueness bit is visible in
// the in-memory layout, that fence prevents an ordinary SQL writer from
// inserting a duplicate after durable validation but before metadata install.
// The durable alias also persists Unique, so crash recovery cannot downgrade a
// successfully published constraint when the SQL mirror trails it.
func (d *database) createUniqueIndexMaterializedLockedContext(
	ctx context.Context,
	definition query.IndexDefinition,
	t *table,
	jobID uint64,
) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	_, err := t.collection.CreateUniqueIndexContext(ctx, definition.Definition)
	if err != nil {
		if errors.Is(err, store.ErrUniqueIndexViolation) {
			return nil, fmt.Errorf(
				"%w: index %q found duplicate existing values",
				ErrUniqueConstraint, definition.Definition.Name,
			)
		}
		if errors.Is(err, store.ErrIndexExists) && definition.IfNotExists {
			return result{}, nil
		}
		if errors.Is(err, store.ErrIndexExists) {
			return nil, fmt.Errorf(
				"%w: %q", ErrIndexExists, definition.Definition.Name,
			)
		}
		if errors.Is(err, durable.ErrIndexBuildInProgress) {
			return nil, fmt.Errorf(
				"%w: table %q", ErrIndexBuildInProgress, definition.Table,
			)
		}
		if errors.Is(err, durable.ErrCommitOutcomeUnknown) {
			// The durable page catalog is authoritative for the Unique bit. Mirror
			// whatever is observable and retain a pending SQL-catalog repair.
			_, _ = syncTableIndexMeta(t)
			d.catalogWritePending = true
			d.advanceLayoutEpochLocked()
			return nil, err
		}
		return nil, err
	}

	// A nil durable result proves publication. Install the in-memory constraint
	// even if reading the durable catalog or persisting its SQL mirror fails;
	// subsequent SQL writes must remain fenced by the new invariant.
	t.meta.Indexes = append(t.meta.Indexes, indexMeta{
		Name:   definition.Definition.Name,
		Paths:  append([]string(nil), definition.Definition.Paths...),
		Unique: true,
	})
	if _, syncErr := syncTableIndexMeta(t); syncErr != nil {
		d.catalogWritePending = true
		d.advanceLayoutEpochLocked()
		return nil, fmt.Errorf(
			"%w: durable unique index committed before SQL catalog refresh: %v",
			durable.ErrCommitOutcomeUnknown, syncErr,
		)
	}
	t.schemaRev = d.nextTableSchemaRevLocked()
	d.advanceLayoutEpochLocked()
	published, persistErr := d.persistCatalogJobLocked(jobID)
	if persistErr != nil {
		d.catalogWritePending = !published
		if published {
			return nil, persistErr
		}
		return nil, fmt.Errorf(
			"%w: durable unique index committed before SQL catalog publication: %v",
			durable.ErrCommitOutcomeUnknown, persistErr,
		)
	}
	return result{}, nil
}

func (d *database) createIndexLockedContext(
	ctx context.Context,
	statement *query.DMLStatement,
	jobID uint64,
) (sqldriver.Result, error) {
	if d.catalog.ReplicatedShardStore != nil {
		return nil, ErrDirectWriteFenced
	}
	if err := d.validateViewTableTargetLocked(statement.Tree()); err != nil {
		return nil, err
	}
	definition, err := statement.LowerIndex()
	if err != nil {
		return nil, err
	}
	if err := validateIndexDefinition(definition); err != nil {
		return nil, err
	}
	t, exists := d.tables[definition.Table]
	if !exists {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, definition.Table)
	}
	if definition.Unique {
		if err := d.cluster.validateUniqueIndexLocality(
			definition.Table, definition.Definition.Name,
			definition.Definition.Paths,
		); err != nil {
			return nil, err
		}
	}
	for _, index := range t.meta.Indexes {
		if index.Name == definition.Definition.Name {
			if definition.IfNotExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrIndexExists, index.Name)
		}
	}
	if t.collection != nil && !t.isColumnar() {
		return nil, errors.New(
			"vibedb: materialized CREATE INDEX reached the catalog-only path",
		)
	}
	proposed := append([]indexMeta(nil), t.meta.Indexes...)
	proposed = append(proposed, indexMeta{
		Name:   definition.Definition.Name,
		Paths:  append([]string(nil), definition.Definition.Paths...),
		Unique: definition.Unique,
		Method: indexDefinitionMethod(definition),
	})
	candidateMeta := cloneTableMeta(t.meta)
	candidateMeta.Indexes = proposed
	if err := durable.ValidateOptions(durableOptions(&table{
		meta: candidateMeta, schema: t.schema,
	})); err != nil {
		return nil, fmt.Errorf(
			"vibedb: CREATE INDEX %q cannot be represented durably: %w",
			definition.Definition.Name, err)
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	previous := t.meta.Indexes
	t.meta.Indexes = proposed
	if published, err := d.persistCatalogJobLocked(jobID); err != nil {
		if !published {
			t.meta.Indexes = previous
		} else {
			d.advanceLayoutEpochLocked()
		}
		return nil, err
	}
	t.schemaRev = d.nextTableSchemaRevLocked()
	d.advanceLayoutEpochLocked()
	return result{}, nil
}

// mutationReturningContext executes a mutation and materializes its RETURNING
// projection before publication. A projection or result-budget failure leaves
// storage untouched, and the successful path performs no storage reread for
// INSERT/UPDATE; DELETE captures the old documents before removing them.

func (c *conn) preparedMutationReturningContext(
	ctx context.Context,
	prepared *stmt,
	args []any,
) (query.Cursor, error) {
	if prepared == nil {
		return query.Cursor{}, errors.New("vibedb: internal prepared mutation is nil")
	}
	return c.mutationReturningCoreContext(
		ctx, prepared.mutation, args, prepared.query, prepared,
	)
}

func (c *conn) mutationReturningCoreContext(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	returning *query.Statement,
	prepared *stmt,
) (cursor query.Cursor, err error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return cursor, err
	}
	if returning == nil {
		return cursor, errors.New(
			"vibedb: internal returning execution requires a RETURNING projection",
		)
	}
	switch statement.Kind() {
	case query.DMLInsert, query.DMLUpdate, query.DMLDelete:
	default:
		return cursor, fmt.Errorf("vibedb: %s does not support RETURNING", statement.Kind())
	}
	c.turn.set(c, ctx, statement, args, prepared)
	c.turn.returning, c.turn.cursor = returning, &cursor
	_, trigger, err := c.db.runTurn(&c.turn)
	if trigger {
		_, err = c.triggerAutocommit(ctx, statement, args, prepared, returning, &cursor)
		return cursor, err
	}
	if err != nil {
		return query.Cursor{}, err
	}
	return cursor, nil
}

func (c *conn) resetColScratch() {
	if cap(c.colKeys) > maxRetainedColScratch {
		c.colKeys = nil
	} else {
		clear(c.colKeys)
		c.colKeys = c.colKeys[:0]
	}
	if cap(c.colDocs) > maxRetainedColScratch {
		c.colDocs = nil
	} else {
		clear(c.colDocs)
		c.colDocs = c.colDocs[:0]
	}
}

func tableMutationLimits(t *table) (durable.Options, error) {
	if t.collection != nil {
		return durable.Options{
			MaxKeyBytes:       t.collection.MaxKeyBytes(),
			MaxDocumentBytes:  t.collection.MaxDocumentBytes(),
			MaxBatchDocuments: t.collection.MaxBatchDocuments(),
			MaxBatchBytes:     t.collection.MaxBatchBytes(),
		}, nil
	}
	return durable.NormalizeOptions(durableOptions(t))
}

func operandDocument(statement *query.DMLStatement, operand sqlast.Operand, args []any) ([]byte, error) {
	if operand.Kind == sqlast.OperandParam && operand.Ordinal < len(args) {
		switch value := args[operand.Ordinal].(type) {
		case *string:
			if value == nil {
				return nil, errors.New(
					"vibedb: a document cannot be bound from a nil *string")
			}
			return byteview.Bytes(*value), nil
		case *[]byte:
			if value == nil {
				return nil, errors.New(
					"vibedb: a document cannot be bound from a nil *[]byte")
			}
			return *value, nil
		}
	}
	return statement.Document(operand, args)
}

func operandValue(operand sqlast.Operand, args []any) (any, error) {
	return operandValueWithValidation(operand, args, true, true, nil, "")
}

func operandValueWithValidation(
	operand sqlast.Operand,
	args []any,
	validateUTF8 bool,
	validateRaw bool,
	meta *tableMeta,
	column string,
) (any, error) {
	switch operand.Kind {
	case sqlast.OperandParam:
		if operand.Ordinal >= len(args) {
			return nil, fmt.Errorf("vibedb: placeholder %d was not bound", operand.Ordinal+1)
		}
		arg := args[operand.Ordinal]
		switch value := arg.(type) {
		case nil, bool,
			int, int8, int16, int32, int64,
			uint, uint8, uint16, uint32, uint64:
			// Return the caller's existing interface box. Returning the
			// type-switched local would allocate a second box for every warm
			// predicate bind.
			return arg, nil
		case float32:
			if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
				return nil, errors.New(
					"vibedb: numeric parameters must be finite JSON numbers")
			}
			return arg, nil
		case float64:
			if math.IsNaN(value) || math.IsInf(value, 0) {
				return nil, errors.New(
					"vibedb: numeric parameters must be finite JSON numbers")
			}
			return arg, nil
		case string:
			if validateUTF8 && !utf8.ValidString(value) {
				return nil, errors.New(
					"vibedb: a flat INSERT string must be valid UTF-8")
			}
			return arg, nil
		case query.Number:
			return arg, nil
		case vibejson.RawValue:
			if validateRaw {
				if _, ok := flatInsertRawValueBytes(value); !ok {
					return nil, errors.New(
						"vibedb: raw scalar parameter must be a JSON number, object, or array")
				}
			}
			return arg, nil
		case []byte:
			if validateUTF8 && !utf8.Valid(value) {
				return nil, errors.New(
					"vibedb: a flat INSERT string must be valid UTF-8")
			}
			return arg, nil
		case *bool:
			if value == nil {
				return nil, nil
			}
			return arg, nil
		case *int64:
			if value == nil {
				return nil, nil
			}
			return arg, nil
		case *float64:
			if value == nil {
				return nil, nil
			}
			if math.IsNaN(*value) || math.IsInf(*value, 0) {
				return nil, errors.New(
					"vibedb: numeric parameters must be finite JSON numbers")
			}
			return arg, nil
		case *string:
			if value == nil {
				return nil, nil
			}
			if validateUTF8 && !utf8.ValidString(*value) {
				return nil, errors.New(
					"vibedb: a flat INSERT string must be valid UTF-8")
			}
			return arg, nil
		case *query.Number:
			if value == nil {
				return nil, nil
			}
			return arg, nil
		default:
			return nil, fmt.Errorf("vibedb: %T is not a JSON scalar driver value", value)
		}
	case sqlast.OperandString:
		// JSON clients send the literal 'null' for nil maps and slices.
		// Resolve it before encoding the row. At document level it would
		// be indistinguishable from an existing JSON string containing null.
		if operand.Text == "null" && isJSONColumn(meta, column) {
			return nil, nil
		}
		if validateUTF8 && !utf8.ValidString(operand.Text) {
			return nil, errors.New(
				"vibedb: a flat INSERT string must be valid UTF-8")
		}
		return operand.Text, nil
	case sqlast.OperandBool:
		return operand.Bool, nil
	case sqlast.OperandNumber:
		return query.Number(operand.Text), nil
	case sqlast.OperandNull:
		return nil, nil
	}
	return nil, errors.New("vibedb: flat INSERT values must be JSON scalars or placeholders")
}

func tableDocumentKey(t *table, document []byte, maxKeyBytes int) (string, error) {
	if len(t.primaries) <= 1 {
		return documentKey(document, t.meta.PrimaryKey, t.primary, maxKeyBytes)
	}
	var scratch [128]byte
	buf := scratch[:0]
	for i, cp := range t.primaries {
		var err error
		buf, _, err = appendDocumentKey(buf, document, t.meta.PrimaryKeys[i], cp, maxKeyBytes-len(buf))
		if err != nil {
			return "", err
		}
	}
	return string(buf), nil
}

func appendTableDocumentKeyBudgeted(
	dst []byte,
	document []byte,
	t *table,
	maxKeyBytes int,
	budget *insertSelectIntermediateBudget,
) ([]byte, string, int64, error) {
	if len(t.primaries) <= 1 {
		return appendDocumentKeyBudgeted(dst, document, t.meta.PrimaryKey, t.primary, maxKeyBytes, budget)
	}
	start := len(dst)
	remaining := maxKeyBytes
	var totalCharge int64
	for i, cp := range t.primaries {
		var charge int64
		var err error
		dst, _, charge, err = appendDocumentKeyBudgetedPart(
			dst, document, t.meta.PrimaryKeys[i], cp, remaining, budget, i == 0,
		)
		if err != nil {
			if budget != nil && totalCharge > 0 {
				budget.release(totalCharge)
			}
			return dst[:start], "", 0, err
		}
		totalCharge += charge
		remaining = maxKeyBytes - (len(dst) - start)
	}
	return dst, byteview.String(dst[start:]), totalCharge, nil
}

func documentKey(
	document []byte,
	pointer string,
	primary vibejson.CompiledPointer,
	maxKeyBytes int,
) (string, error) {
	var scratch [128]byte
	buf, _, err := appendDocumentKey(scratch[:0], document, pointer, primary, maxKeyBytes)
	if err != nil {
		return "", err
	}
	return string(buf), nil
}

// appendDocumentKey is documentKey with caller-owned packed storage. It is the
// INSERT SELECT hot form: after one comparable execution, keys and their map
// views are rebuilt without per-row heap allocation. The returned string is a
// read-only view into returned and remains valid until that byte arena is
// reused.
func appendDocumentKey(
	dst []byte,
	document []byte,
	pointer string,
	primary vibejson.CompiledPointer,
	maxKeyBytes int,
) ([]byte, string, error) {
	if isSyntheticRowID(pointer) {
		if maxKeyBytes < syntheticRowIDKeyBytes {
			return dst, "", durable.ErrKeyTooLarge
		}
		var key string
		dst, key = appendSyntheticRowIDKey(dst)
		return dst, key, nil
	}
	start := len(dst)
	dst, err := rowkey.AppendColumn(dst, document, pointer, primary, maxKeyBytes)
	if err != nil {
		return dst, "", err
	}
	return dst, byteview.String(dst[start:]), nil
}

// appendDocumentKeyBudgeted admits the exact retained key/map footprint before
// growing dst. The caller may release charge and truncate dst when a later
// duplicate check proves this encoded copy is not retained.
func appendDocumentKeyBudgeted(
	dst []byte,
	document []byte,
	pointer string,
	primary vibejson.CompiledPointer,
	maxKeyBytes int,
	budget *insertSelectIntermediateBudget,
) ([]byte, string, int64, error) {
	return appendDocumentKeyBudgetedPart(
		dst, document, pointer, primary, maxKeyBytes, budget, true,
	)
}

func appendDocumentKeyBudgetedPart(
	dst []byte,
	document []byte,
	pointer string,
	primary vibejson.CompiledPointer,
	maxKeyBytes int,
	budget *insertSelectIntermediateBudget,
	includeMapOverhead bool,
) ([]byte, string, int64, error) {
	if isSyntheticRowID(pointer) {
		if syntheticRowIDKeyBytes > maxKeyBytes {
			return dst, "", 0, durable.ErrKeyTooLarge
		}
		charge := int64(syntheticRowIDKeyBytes)
		if includeMapOverhead {
			charge = insertSelectSeenKeyBytesLen(syntheticRowIDKeyBytes)
		}
		if err := budget.admit(charge); err != nil {
			return dst, "", 0, err
		}
		var key string
		dst, key = appendSyntheticRowIDKey(dst)
		return dst, key, charge, nil
	}
	value, err := rowkey.Lookup(document, pointer, primary)
	if err != nil {
		return dst, "", 0, err
	}
	encoded, err := rowkey.Size(value, pointer)
	if err != nil {
		return dst, "", 0, err
	}
	if encoded > maxKeyBytes {
		return dst, "", 0, durable.ErrKeyTooLarge
	}
	charge := int64(encoded)
	if includeMapOverhead {
		charge = insertSelectSeenKeyBytesLen(encoded)
	}
	if err := budget.admit(charge); err != nil {
		return dst, "", 0, err
	}
	start := len(dst)
	dst = rowkey.AppendValue(dst, value)
	return dst, byteview.String(dst[start:]), charge, nil
}

func validateDocument(
	schema *store.Schema,
	document []byte,
	maxDocumentBytes int,
	tape *[]vibejson.IndexEntry,
) error {
	if len(document) > maxDocumentBytes {
		return durable.ErrDocumentTooLarge
	}
	need := len(document)/8 + 8
	limit := len(document) + 2
	for {
		if cap(*tape) < need {
			*tape = make([]vibejson.IndexEntry, need)
		}
		index, err := vibejson.BuildIndex(
			document, (*tape)[:cap(*tape)],
		)
		if err != jsondoc.ErrIndexFull || cap(*tape) >= limit {
			if err != nil {
				return fmt.Errorf("vibedb: invalid JSON document: %w", err)
			}
			*tape = index.Entries
			if schema == nil {
				return nil
			}
			return schema.ValidateIndex(index)
		}
		need = min(2*cap(*tape), limit)
	}
}

func validateDocumentWithIntermediateBudget(
	schema *store.Schema,
	document []byte,
	maxDocumentBytes int,
	tape *[]vibejson.IndexEntry,
	budget *insertSelectIntermediateBudget,
) error {
	if len(document) > maxDocumentBytes {
		return durable.ErrDocumentTooLarge
	}
	need := len(document)/8 + 8
	limit := len(document) + 2
	entryBytes := int64(unsafe.Sizeof(vibejson.IndexEntry{}))
	for {
		scratch := int64(need) * entryBytes
		if err := budget.admit(scratch); err != nil {
			return err
		}
		if cap(*tape) < need {
			*tape = make([]vibejson.IndexEntry, need)
		}
		work := (*tape)[:need:need]
		index, err := vibejson.BuildIndex(document, work)
		if err == jsondoc.ErrIndexFull && need < limit {
			budget.release(scratch)
			need = min(2*need, limit)
			continue
		}
		if err != nil {
			budget.release(scratch)
			return fmt.Errorf("vibedb: invalid JSON document: %w", err)
		}
		validationErr := error(nil)
		if schema != nil {
			validationErr = schema.ValidateIndex(index)
		}
		*tape = (*tape)[:len(index.Entries)]
		budget.release(scratch)
		return validationErr
	}
}
