package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	vibejsonsimd "github.com/thesyncim/vibejson/simd"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/scanner"
)

var errNoLastInsertID = errors.New("vibedb: LastInsertId is unavailable; primary keys come from JSON documents")

// insertSelectPlan is the driver-owned catalog binding for the independently
// compiled source of INSERT ... SELECT. The query.Statement itself is owned
// and released by DMLStatement. Prepare the routing and target fields once
// so each execution can reuse the same encoded keys.
type insertSelectPlan struct {
	statement    *query.Statement
	tree         *sqlast.SelectStmt
	dependencies []physicalDependency
	catalogJoin  bool
	fields       []insertSelectField
	// snapshot, during one execution whose query reads temporary tables,
	// is that query's source.
	snapshot *query.Source
	// page is the source as a pageable SELECT, built on first streamed use.
	page *stmt
}

type insertSelectField struct {
	key     []byte
	integer bool
}

func (c *conn) prepareInsertSelectFields(ctx context.Context, plan *insertSelectPlan, table string, columns []*sqlast.PathExpr) error {
	if c.db != nil {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return err
		}
		defer c.db.mu.RUnlock()
	}
	meta := c.columnTableMetaLocked(table)
	plan.fields = make([]insertSelectField, len(columns))
	var buf [128]byte
	for i, col := range columns {
		key := col.Segments[0].Key
		field := &plan.fields[i]
		field.key = append(appendJSONString(nil, key), ':')
		if meta == nil || meta.Schema == nil {
			continue
		}
		ptr := appendUpdateColumnPointer(buf[:0], key)
		for j := range meta.Schema.Fields {
			decl := &meta.Schema.Fields[j]
			if decl.Path == string(ptr) {
				field.integer = store.SchemaType(decl.Types)&^store.SchemaNull == store.SchemaInteger
				break
			}
		}
	}
	return nil
}

// Computed SQL numbers may have exact exponent notation (e.g. 1e1). A
// declared integer needs the plain spelling. Never round a fractional value
// or convert through float64, and leave decimal or document columns untouched.
func (plan *insertSelectPlan) appendRow(dst []byte, cursor *query.Cursor, maxBytes int) []byte {
	dst = append(dst, '{')
	var buf [32]byte
	for i, field := range plan.fields {
		if i != 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, field.key...)
		cell := cursor.Cell(i)
		if field.integer && cell.Kind() == query.TypeNumber {
			if v, ok := cell.Int64(); ok {
				dst = strconv.AppendInt(dst, v, 10)
				continue
			}
			if raw := cell.Payload(); len(raw) != 0 {
				if integer, ok := canonicalComputedIntegerInto(buf[:0], raw, maxBytes-len(dst)); ok {
					dst = append(dst, integer...)
					continue
				}
			}
		}
		dst = cell.AppendJSON(dst)
	}
	return append(dst, '}')
}

const insertSelectIntermediateResource = "INSERT SELECT source, atomic staging, and RETURNING"

type insertSelectIntermediateBudget struct {
	limit int64
	used  int64
}

func newInsertSelectIntermediateBudget(
	options query.ExecOptions,
	sourceBytes int64,
) (insertSelectIntermediateBudget, error) {
	limit := options.IntermediateBytes
	switch {
	case limit < -1:
		return insertSelectIntermediateBudget{}, fmt.Errorf(
			"query: IntermediateBytes must be -1, zero, or positive, got %d",
			limit,
		)
	case limit == 0:
		limit = query.DefaultIntermediateBytes
	}
	budget := insertSelectIntermediateBudget{limit: limit}
	if err := budget.admit(sourceBytes); err != nil {
		return insertSelectIntermediateBudget{}, err
	}
	return budget, nil
}

func (b *insertSelectIntermediateBudget) admit(bytes int64) error {
	if bytes <= 0 {
		return nil
	}
	required := b.used + bytes
	if required < b.used {
		required = math.MaxInt64
	}
	if b.limit >= 0 && required > b.limit {
		return &query.IntermediateBudgetError{
			Resource: insertSelectIntermediateResource,
			Bytes:    required,
			Limit:    b.limit,
		}
	}
	b.used = required
	return nil
}

func (b *insertSelectIntermediateBudget) release(bytes int64) {
	if bytes <= 0 {
		return
	}
	b.used -= bytes
	if b.used < 0 {
		b.used = 0
	}
}

func insertSelectStagedRowBytes(
	document []byte,
	key string,
	tape []vibejson.IndexEntry,
) int64 {
	return insertSelectStagedRowBytesFor(
		document, key, tape, int64(unsafe.Sizeof(seedDocument{})),
	)
}

func insertSelectStagedRowBytesFor(
	document []byte,
	key string,
	tape []vibejson.IndexEntry,
	recordBytes int64,
) int64 {
	bytes := insertSelectSaturatedAdd(int64(len(document)), int64(len(key)))
	// pointDocs rebuilds and retains one equivalent classic tape per staged
	// document. The validation tape supplies its exact entry cardinality.
	tapeBytes := insertSelectSaturatedProduct(
		len(tape), int64(unsafe.Sizeof(vibejson.IndexEntry{})),
	)
	bytes = insertSelectSaturatedAdd(bytes, tapeBytes)
	// The logical staging account includes the retained publication record and
	// document handle in addition to their variable-width bytes. This is
	// conservative for compact/shape-taped Segment representations and keeps
	// admission independent of whichever representation Segment selects.
	bytes = insertSelectSaturatedAdd(bytes, recordBytes)
	bytes = insertSelectSaturatedAdd(
		bytes, int64(unsafe.Sizeof(vibejson.Index{})),
	)
	return bytes
}

func insertSelectSaturatedAdd(left, right int64) int64 {
	if left < 0 || right < 0 || left > math.MaxInt64-right {
		return math.MaxInt64
	}
	return left + right
}

func insertSelectSaturatedProduct(count int, width int64) int64 {
	if count < 0 || width < 0 || (width != 0 && int64(count) > math.MaxInt64/width) {
		return math.MaxInt64
	}
	return int64(count) * width
}

// runInsertSelectReturning executes RETURNING inside the same logical
// IntermediateBytes account as the source and atomic staging. RETURNING
// invalidates the source root Result, so only that root is released; nested
// source spools and every staged document remain live until publication.
func runInsertSelectReturning(
	returning *query.Statement,
	exec *query.Exec,
	source query.Source,
	budget *insertSelectIntermediateBudget,
	sourceRootBytes int64,
) (query.Cursor, error) {
	if returning == nil || exec == nil || budget == nil {
		return query.Cursor{}, errors.New(
			"vibedb: internal INSERT SELECT RETURNING account is incomplete",
		)
	}
	if sourceRootBytes < 0 || sourceRootBytes > budget.used {
		return query.Cursor{}, fmt.Errorf(
			"vibedb: internal INSERT SELECT source root charge %d exceeds live charge %d",
			sourceRootBytes, budget.used,
		)
	}
	budget.release(sourceRootBytes)
	base := budget.used
	remaining := int64(-1)
	if budget.limit >= 0 {
		remaining = budget.limit - base
	}

	options := exec.Options
	childLimit := remaining
	if childLimit == 0 {
		// Zero selects query's default limit. Use the smallest real limit instead
		// so RunIntermediateInto still invalidates the source Result, arbitrates
		// ResultRows/ResultBytes normally, and reports the exact first rejected
		// RETURNING shape. A valid SQL RETURNING list always retains more than one
		// byte; the parent admission below remains the fail-closed backstop.
		childLimit = 1
	}
	exec.Options.IntermediateBytes = childLimit
	cursor, retained, err := returning.RunIntermediateInto(exec, source, nil)
	exec.Options = options
	if err != nil {
		var intermediate *query.IntermediateBudgetError
		if errors.As(err, &intermediate) {
			return query.Cursor{}, &query.IntermediateBudgetError{
				Resource: insertSelectIntermediateResource,
				Bytes: insertSelectSaturatedAdd(
					base, intermediate.Bytes,
				),
				Limit: budget.limit,
			}
		}
		return query.Cursor{}, err
	}
	// The child just proved this admission against the exact remainder. Keep
	// the parent account honest for the cancellation/publication tail.
	if err := budget.admit(retained); err != nil {
		return query.Cursor{}, err
	}
	return cursor, nil
}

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
) (sqldriver.Result, error) {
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
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	if !d.closed && (c.triggerTargetLocked(statement) || c.streamInsertTargetLocked(statement, prepared)) {
		d.mu.Unlock()
		return c.triggerAutocommit(ctx, statement, args, prepared, nil, nil)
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
		if alt := statement.Tree().AlterTable; alt != nil && alt.Action == sqlast.AlterOwnerTo {
			if err := c.checkOwnerChangeAllowed(alt.NewName, "ALTER TABLE OWNER TO"); err != nil {
				return nil, err
			}
		}
		if err := d.alterTableAddColumnStorageLockedContext(ctx, statement); err != nil {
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
	t, ok := d.tables[statement.Table()]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, statement.Table())
	}
	switch statement.Kind() {
	case query.DMLInsert:
		var source *insertSelectPlan
		if prepared != nil {
			source = prepared.insertSource
		}
		return c.insertLocked(ctx, statement, args, t, source, nil, nil)
	case query.DMLUpdate:
		return c.updateLocked(ctx, statement, args, t)
	case query.DMLDelete:
		return c.deleteLocked(ctx, statement, args, t)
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
	if dependent := d.firstDependentViewLocked(name, false); dependent != "" {
		return nil, fmt.Errorf(
			"%w: table %q is required by view %q; DROP dependent views first",
			ErrDependentObjects, name, dependent,
		)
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
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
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
	var ownedSeqNames []string
	var ownedSeqMetas map[string]*sequenceMeta
	for seqName, seqMeta := range d.catalog.Sequences {
		if seqMeta != nil && seqMeta.OwnerTable == name {
			if ownedSeqMetas == nil {
				ownedSeqMetas = make(map[string]*sequenceMeta)
			}
			ownedSeqNames = append(ownedSeqNames, seqName)
			ownedSeqMetas[seqName] = seqMeta
		}
	}
	var savedFKs map[string][]foreignKeyMeta
	var savedPropGraphMetas map[string]*propertyGraphMeta
	var savedPropGraphs map[string]*propertyGraph
	if drop.Cascade {
		_, savedPropGraphMetas, savedPropGraphs = d.dropDependentPropertyGraphsLocked(name)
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
				if savedFKs == nil {
					savedFKs = make(map[string][]foreignKeyMeta)
				}
				savedFKs[otherName] = otherTable.meta.ForeignKeys
				otherTable.meta.ForeignKeys = remaining
			}
		}
	}
	for _, seqName := range ownedSeqNames {
		delete(d.catalog.Sequences, seqName)
	}
	savedGrants := cloneCatalogGrants(d.catalog.Grants)
	grantsChanged := d.removeObjectGrantsLocked(name)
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
			if grantsChanged {
				d.catalog.Grants = savedGrants
			}
			for otherName, prevFKs := range savedFKs {
				if otherTable := d.tables[otherName]; otherTable != nil && otherTable.meta != nil {
					otherTable.meta.ForeignKeys = prevFKs
				}
			}
			for seqName, seqMeta := range ownedSeqMetas {
				d.catalog.Sequences[seqName] = seqMeta
			}
			for gName, gMeta := range savedPropGraphMetas {
				d.catalog.PropertyGraphs[gName] = gMeta
			}
			for gName, gVal := range savedPropGraphs {
				if gVal != nil {
					d.propertyGraphs[gName] = gVal
				}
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
			d.advanceLayoutEpochLocked()
		}
		return nil, err
	}
	if grantsChanged {
		d.publishRBACSnapshotLocked()
	}
	if len(ownedSeqNames) > 0 {
		d.seqMu.Lock()
		for _, seqName := range ownedSeqNames {
			if rt, ok := d.sequences[seqName]; ok {
				rt.mu.Lock()
				rt.dropped = true
				rt.mu.Unlock()
				delete(d.sequences, seqName)
			}
		}
		d.seqMu.Unlock()
		_ = d.deletePersistedSequenceEntries(ownedSeqNames)
	}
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
			defaultByPath := make(map[string]string)
			identityByPath := make(map[string]string)
			identitySeqByPath := make(map[string]string)
			generatedByPath := make(map[string]string)
			exactNumericByPath := make(map[string]bool)
			sqlTypeByPath := make(map[string]string)
			for _, col := range ct.Columns {
				if col.Path != nil {
					colPath := string(col.Path.AppendPointer(nil))
					colName := strings.TrimPrefix(colPath, "/")
					if col.HasDefault && col.DefaultSQL != "" {
						defaultByPath[colPath] = col.DefaultSQL
					}
					if col.HasGenerated && col.GeneratedSQL != "" {
						generatedByPath[colPath] = col.GeneratedSQL
					}
					if col.ExactNumeric {
						exactNumericByPath[colPath] = true
					}
					if col.SQLType != "" {
						sqlTypeByPath[colPath] = col.SQLType
					}
					if col.Serial != sqlast.SerialNone || col.Identity != sqlast.IdentityNone {
						if createdSequences == nil {
							createdSequences = make(map[string]*sequenceMeta)
						}
						seqName := d.allocateOwnedSequenceNameLocked(definition.Name, colName, createdSequences)
						d.seqGen++
						var seqOpts sqlast.SequenceOptions
						defaultDT := "BIGINT"
						if col.Serial != sqlast.SerialNone {
							defaultDT = serialDefaultDataType(col.Serial)
						} else if col.IdentityOptions != nil {
							seqOpts = *col.IdentityOptions
						}
						seqMeta, seqErr := buildSequenceMetaFromOptions(
							seqName, seqOpts, defaultDT, definition.Name, colName, d.seqGen,
						)
						if seqErr != nil {
							return nil, seqErr
						}
						createdSequences[seqName] = seqMeta
						identitySeqByPath[colPath] = seqName
						if col.Serial != sqlast.SerialNone {
							defaultByPath[colPath] = "nextval('" + escapeSQLSingleQuote(seqName) + "')"
						} else if col.Identity == sqlast.IdentityAlways {
							identityByPath[colPath] = "always"
						} else if col.Identity == sqlast.IdentityByDefault {
							identityByPath[colPath] = "by_default"
						}
					}
				}
				if col.CheckSQL != "" {
					chkName := col.CheckName
					if chkName == "" && col.Path != nil {
						colName := columnNameFromPointer(string(col.Path.AppendPointer(nil)))
						base := definition.Name + "_" + colName + "_check"
						chkName = base
						for suffix := 1; slices.Contains(checkNames, chkName); suffix++ {
							chkName = fmt.Sprintf("%s%d", base, suffix)
						}
					}
					addCheck(chkName, col.CheckSQL)
				}
			}
			for i := range schemaMetaVal.Fields {
				p := schemaMetaVal.Fields[i].Path
				if defSQL, ok := defaultByPath[p]; ok {
					schemaMetaVal.Fields[i].DefaultSQL = defSQL
				}
				if idKind, ok := identityByPath[p]; ok {
					schemaMetaVal.Fields[i].Identity = idKind
				}
				if idSeq, ok := identitySeqByPath[p]; ok {
					schemaMetaVal.Fields[i].IdentitySequence = idSeq
				}
				if genSQL, ok := generatedByPath[p]; ok {
					schemaMetaVal.Fields[i].GeneratedExpr = genSQL
				}
				if exactNumericByPath[p] {
					schemaMetaVal.Fields[i].ExactNumeric = true
				}
				if st, ok := sqlTypeByPath[p]; ok {
					schemaMetaVal.Fields[i].SQLType = st
				}
			}
		} else {
			for _, col := range ct.Columns {
				if col.CheckSQL != "" {
					chkName := col.CheckName
					if chkName == "" && col.Path != nil {
						colName := columnNameFromPointer(string(col.Path.AppendPointer(nil)))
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
	meta := &tableMeta{
		PrimaryKey:  pointer,
		PrimaryKeys: primaryKeysMeta,
		Schema:      schemaMetaVal,
		Indexes:     uniqueIndexes,
		Checks:      checkSQLs,
		CheckNames:  checkNames,
		Storage:     storage,
		Columnar:    columnar,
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
			d.advanceLayoutEpochLocked()
		}
		return nil, err
	}
	if len(createdSequences) > 0 {
		d.seqMu.Lock()
		if d.sequences == nil {
			d.sequences = make(map[string]*runtimeSequence)
		}
		for seqName, seqMeta := range createdSequences {
			d.sequences[seqName] = &runtimeSequence{
				name:         seqName,
				meta:         *seqMeta,
				curValue:     seqMeta.Start,
				curCalled:    false,
				logRemaining: 0,
			}
		}
		d.seqMu.Unlock()
		for seqName, seqMeta := range createdSequences {
			_ = d.persistSequenceEntry(seqName, seqMeta.Start, false, seqMeta.Generation)
		}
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

func insertConflictTargetMatchesPrimary(insert *sqlast.InsertStmt, meta *tableMeta) bool {
	if insert.ConflictTarget == nil && len(insert.ConflictTargets) == 0 {
		return true
	}
	if meta == nil || len(meta.PrimaryKeys) > 1 {
		return false
	}
	target := insert.ConflictTarget
	if len(insert.ConflictTargets) == 1 {
		target = insert.ConflictTargets[0]
	} else if len(insert.ConflictTargets) > 1 || target == nil {
		return false
	}
	pk := meta.PrimaryKey
	if len(meta.PrimaryKeys) == 1 {
		pk = meta.PrimaryKeys[0]
	}
	if pk == "" {
		return false
	}
	var scratch [256]byte
	return string(target.AppendPointer(scratch[:0])) == pk
}

func (c *conn) insertLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	source *insertSelectPlan,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	tree := statement.Tree().Insert
	var targetUniqueIdx *indexMeta
	if !insertConflictTargetMatchesPrimary(tree, t.meta) {
		var targetErr error
		targetUniqueIdx, targetErr = resolveInsertConflictTarget(statement.SQL(), tree, t.meta)
		if targetErr != nil {
			return nil, targetErr
		}
	}
	limits, err := tableMutationLimits(t)
	if err != nil {
		return nil, err
	}
	maxInsertRows := limits.MaxBatchDocuments
	maxInsertBytes := limits.MaxBatchBytes
	if t.isColumnar() && source == nil &&
		c.db.replicatedApplyTable == nil && c.db.replicatedChildStageClaim == nil {
		if columnarMaxInsertRows > maxInsertRows {
			maxInsertRows = columnarMaxInsertRows
		}
		if columnarMaxInsertBytes > maxInsertBytes {
			maxInsertBytes = columnarMaxInsertBytes
		}
	}
	if source == nil && len(tree.Rows) > maxInsertRows {
		return nil, fmt.Errorf(
			"vibedb: INSERT has %d rows, durable batch limit is %d: %w",
			len(tree.Rows), maxInsertRows, durable.ErrBatchTooLarge,
		)
	}
	if source != nil {
		return c.insertSelectLocked(
			ctx, statement, args, t, limits, source, returning, returned,
		)
	}
	if t.isColumnar() && returning == nil {
		if res, handled, directErr := c.tryInsertColumnarValuesDirect(ctx, tree, args, t, limits); handled {
			return res, directErr
		}
	}
	conflictUpdate := tree.OnConflictUpdate
	if conflictUpdate != nil {
		if err := validateUpsertConflictAction(
			tree.Table, mutationTargetRelation(tree.Table, tree.Alias),
			t.meta, conflictUpdate,
		); err != nil {
			return nil, err
		}
		if err := validateColumnAssignmentBindings(
			conflictUpdate.Assignments, args,
		); err != nil {
			return nil, err
		}
		if err := statement.ValidateConflictUpdateExpressionBindings(args); err != nil {
			return nil, err
		}
	}

	// Resolve and validate every candidate before deciding which conflict
	// branch it takes. Besides matching SQL constraint order, this lets routing
	// preflight the authored INSERT batch rather than a set of post-images whose
	// conflict updates could conceal a cross-shard candidate.
	clear(c.insertSeeds)
	c.insertSeeds = c.insertSeeds[:0]
	useSeen := len(tree.Rows) > 1
	dropSeen := len(tree.Rows) > maxRetainedInsertSeen
	var seen map[string]struct{}
	if useSeen {
		if c.insertSeen == nil {
			c.insertSeen = make(map[string]struct{}, len(tree.Rows))
		} else {
			clear(c.insertSeen)
		}
		seen = c.insertSeen
	}
	candidateBytes := 0
	cancellable := contextCanCancel(ctx)
	var flatBufPtr *[]byte
	if returning == nil {
		c.flatInsertBuf = c.flatInsertBuf[:0]
		flatBufPtr = &c.flatInsertBuf
	}
	var keyBufPtr *[]byte
	if len(t.primaries) <= 1 {
		c.insertKeyRaw = c.insertKeyRaw[:0]
		keyBufPtr = &c.insertKeyRaw
	}
	defer c.resetInsertScratch(returning == nil, useSeen, dropSeen)
	for i := range tree.Rows {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
		}
		document, key, err := resolveInsertRowIntoWithKeyBuf(
			flatBufPtr,
			keyBufPtr,
			statement, tree, &tree.Rows[i], args,
			t.meta, t.primary, limits, c.exprEnv(&c.seqSession),
			c.argsRawValidated,
		)
		if err == nil && len(t.primaries) > 1 {
			key, err = tableDocumentKey(t, document, limits.MaxKeyBytes)
		}
		if err != nil {
			return nil, err
		}
		if err := validateCheckConstraints(t.meta, document, c.sqlClock()); err != nil {
			return nil, err
		}
		if tree.HasConflictAction() {
			if err := validateDocument(
				t.schema, document, limits.MaxDocumentBytes, &c.insertTape,
			); err != nil {
				return nil, err
			}
		}
		if seen != nil {
			if _, duplicate := seen[key]; duplicate {
				if targetUniqueIdx == nil {
					if tree.OnConflictDoNothing {
						continue
					}
					if conflictUpdate != nil {
						return nil, fmt.Errorf(
							"%w: candidate key %q appears twice in one VALUES batch",
							ErrUpsertCardinality, key,
						)
					}
				}
				return nil, fmt.Errorf(
					"%w: %q appears twice in one VALUES batch",
					ErrDuplicatePrimaryKey, key,
				)
			}
			seen[key] = struct{}{}
		}
		if len(key) > maxInsertBytes-candidateBytes ||
			len(document) > maxInsertBytes-candidateBytes-len(key) {
			return nil, fmt.Errorf(
				"vibedb: INSERT exceeds the %d-byte durable batch limit: %w",
				maxInsertBytes, durable.ErrBatchTooLarge,
			)
		}
		candidateBytes += len(key) + len(document)
		c.insertSeeds = append(c.insertSeeds, seedDocument{key: key, document: document})
	}
	if err := c.routeInsertSeeds(tree.Table, c.insertSeeds); err != nil {
		return nil, err
	}

	seeds := c.insertSeeds
	if targetUniqueIdx != nil {
		seeds, err = c.resolveUniqueConflictCandidatesLocked(
			ctx, statement, args, t, targetUniqueIdx, c.insertSeeds, limits,
		)
		if err != nil {
			return nil, err
		}
	} else if tree.HasConflictAction() && t.collection != nil {
		if snapshotErr := t.collection.SnapshotInto(&c.insertSnapshot); snapshotErr != nil {
			return nil, snapshotErr
		}
		defer c.insertSnapshot.Close()

		candidates := c.insertSeeds
		seeds = candidates[:0]
		c.pointRaw = c.pointRaw[:0]
		defer c.resetPointRaw()
		stagedBytes := 0
		for i := range candidates {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
			}
			candidate := candidates[i]
			var found bool
			if tree.OnConflictDoNothing && !t.isColumnar() {
				found, err = c.insertSnapshot.ContainsKey(byteview.Bytes(candidate.key))
			} else {
				c.pointRaw, found, err = snapshotAppendRawForTable(
					t, &c.insertSnapshot, c.pointRaw[:0], byteview.Bytes(candidate.key),
				)
			}
			if err != nil {
				return nil, err
			}
			if found && tree.OnConflictDoNothing {
				continue
			}
			finalDocument := candidate.document
			if found && conflictUpdate != nil {
				var extractKey func([]byte) (string, error)
				if !isSyntheticRowID(t.meta.PrimaryKey) {
					extractKey = func(doc []byte) (string, error) {
						return tableDocumentKey(t, doc, limits.MaxKeyBytes)
					}
				}
				var matched bool
				finalDocument, matched, err = c.resolveConflictUpdateDocument(
					statement, tree.Table, candidate.key, c.pointRaw, candidate.document,
					args, t.schema, t.meta, limits, &c.insertTape, extractKey,
					false,
				)
				if err != nil {
					return nil, err
				}
				if !matched {
					continue
				}
			}
			if len(candidate.key) > limits.MaxBatchBytes-stagedBytes ||
				len(finalDocument) > limits.MaxBatchBytes-stagedBytes-len(candidate.key) {
				return nil, fmt.Errorf(
					"vibedb: INSERT conflict action exceeds the %d-byte mutation batch limit for table %q: %w",
					limits.MaxBatchBytes, tree.Table, durable.ErrBatchTooLarge,
				)
			}
			seeds = append(seeds, seedDocument{
				key: candidate.key, document: finalDocument,
			})
			stagedBytes += len(candidate.key) + len(finalDocument)
		}
		_ = c.insertSnapshot.Close()
	}
	if err := validateTableUniquePostimages(ctx, t, seeds, nil); err != nil {
		return nil, err
	}
	if err := c.db.validateExcludeConstraintsLocked(tree.Table, seeds, nil, tree.HasConflictAction()); err != nil {
		return nil, err
	}
	fkUpsertCascade := conflictUpdate != nil && c.db.hasReferencingForeignKeysLocked(tree.Table)
	if !fkUpsertCascade {
		if err := c.db.validateInsertForeignKeysAutocommitLocked(ctx, tree.Table, t, seeds); err != nil {
			return nil, err
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		for i := range seeds {
			if _, err := c.pointDocs.Append(seeds[i].document); err != nil {
				return nil, err
			}
		}
		cursor, err := returning.RunInto(
			&c.exec, query.FromSegment(&c.pointDocs), nil,
		)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}
	if fkUpsertCascade {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		if handled, fkErr := c.commitUpdateWithFKAutocommitLocked(ctx, tree.Table, t, seeds); handled {
			if fkErr != nil {
				return nil, fkErr
			}
			return affectedResult(int64(len(seeds))), nil
		}
	}
	if t.collection == nil {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		_, err := c.db.materializeLocked(tree.Table, seeds)
		if t.collection != nil {
			// materializeLocked retains the live table when the file was
			// published but its namespace fence could not be acknowledged.
			// Such an unknown outcome is still a logical write for every
			// transaction that began before it.
			t.conflicts.recordSeeds(seeds)
			c.db.hnswOnPutSeedsLocked(tree.Table, t, seeds)
			c.db.sidecarsOnPutSeedsLocked(tree.Table, t, seeds)
		}
		if err != nil {
			return nil, err
		}
		return affectedResult(int64(len(seeds))), nil
	}
	if !tree.HasConflictAction() {
		if err := c.rejectExistingSeedsForTable(ctx, t, seeds); err != nil {
			return nil, err
		}
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	beforeGeneration := t.collection.Generation()
	err = putSeedsAtomicForTable(t, seeds)
	if collectionMutationPublished(t.collection, beforeGeneration, err) {
		t.conflicts.recordSeeds(seeds)
		c.db.hnswOnPutSeedsLocked(tree.Table, t, seeds)
		c.db.sidecarsOnPutSeedsLocked(tree.Table, t, seeds)
	}
	if err != nil {
		return nil, err
	}
	return affectedResult(int64(len(seeds))), nil
}

// insertSelectLocked is the two-phase INSERT ... SELECT executor. The source
// plan is fully materialized from a coherent pre-statement snapshot first.
// Every surviving document, primary key, schema check, conflict decision,
// routing decision, RETURNING row, and cancellation point is then resolved in
// connection-owned staging before the one durable publication primitive runs.
func (c *conn) insertSelectLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	limits durable.Options,
	source *insertSelectPlan,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	tree := statement.Tree().Insert
	conflictUpdate := tree.OnConflictUpdate
	if conflictUpdate != nil {
		if err := validateUpsertConflictAction(
			tree.Table, mutationTargetRelation(tree.Table, tree.Alias),
			t.meta, conflictUpdate,
		); err != nil {
			return nil, err
		}
		if err := validateColumnAssignmentBindings(
			conflictUpdate.Assignments, args,
		); err != nil {
			return nil, err
		}
		if err := statement.ValidateConflictUpdateExpressionBindings(args); err != nil {
			return nil, err
		}
	}
	targetUniqueIdx, err := resolveInsertConflictTarget(statement.SQL(), tree, t.meta)
	if err != nil {
		return nil, err
	}
	cursor, sourceRetained, err := c.runInsertSourceLocked(ctx, source, args)
	if err != nil {
		return nil, err
	}
	intermediate, err := newInsertSelectIntermediateBudget(
		c.exec.Options, sourceRetained,
	)
	if err != nil {
		return nil, err
	}
	sourceRootBytes := c.exec.Result.RetainedBytes()
	uniqueMatcher, err := newUniqueInsertSelectMatcher(t, targetUniqueIdx)
	if err != nil {
		return nil, err
	}
	defer uniqueMatcher.close()
	placement := c.clusterBinding(tree.Table)
	clear(c.insertSeeds)
	seeds := c.insertSeeds[:0]
	c.insertKeyRaw = c.insertKeyRaw[:0]
	if c.insertSeen == nil {
		c.insertSeen = make(map[string]struct{})
	} else {
		clear(c.insertSeen)
	}
	defer func() {
		if cap(seeds) > maxRetainedInsertSeeds {
			c.insertSeeds = nil
		} else {
			clear(seeds)
			c.insertSeeds = seeds[:0]
		}
		if len(c.insertSeen) > maxRetainedInsertSeen {
			c.insertSeen = nil
		} else {
			clear(c.insertSeen)
		}
		c.resetInsertKeyRaw()
	}()
	c.pointDocs.Reset()
	conflictScratch := c.pointRaw[:0]
	var rowDocBuf []byte
	stagedBytes := 0
	cancellable := ctx.Done() != nil
	row := 0
	for {
		next, nextErr := cursor.NextWithCancel(c.exec.Options.Cancel)
		if nextErr != nil {
			c.pointRaw = conflictScratch
			return nil, nextErr
		}
		if !next {
			break
		}
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				c.pointRaw = conflictScratch
				return nil, err
			}
		}
		var document []byte
		if len(source.fields) > 0 {
			rowDocBuf = source.appendRow(rowDocBuf[:0], &cursor, limits.MaxDocumentBytes)
			document = append([]byte(nil), rowDocBuf...)
		} else {
			cell := cursor.Cell(0)
			if cell.Kind() != query.TypeJSON {
				c.pointRaw = conflictScratch
				return nil, &query.InsertSelectShapeError{
					Pos: insertSelectOutputPosition(tree), Columns: 1,
					Type: cell.Kind(), Row: row,
				}
			}
			document = cell.Payload()
		}
		document, err = applyColumnDefaultsAndIdentity(
			document, t.meta, limits.MaxDocumentBytes, tree.Overriding, c.exprEnv(&c.seqSession),
		)
		if err != nil {
			c.pointRaw = conflictScratch
			return nil, err
		}
		if err := validateCheckConstraints(t.meta, document, c.sqlClock()); err != nil {
			c.pointRaw = conflictScratch
			return nil, err
		}
		if err := validateDocumentWithIntermediateBudget(
			t.schema, document, limits.MaxDocumentBytes, &c.insertTape,
			&intermediate,
		); err != nil {
			c.pointRaw = conflictScratch
			return nil, err
		}
		keyStart := len(c.insertKeyRaw)
		var key string
		var keyCharge int64
		c.insertKeyRaw, key, keyCharge, err = appendTableDocumentKeyBudgeted(
			c.insertKeyRaw, document, t, limits.MaxKeyBytes, &intermediate,
		)
		if err != nil {
			c.pointRaw = conflictScratch
			return nil, err
		}
		if _, duplicate := c.insertSeen[key]; duplicate {
			c.insertKeyRaw = c.insertKeyRaw[:keyStart]
			intermediate.release(keyCharge)
			if tree.OnConflictDoNothing && uniqueMatcher == nil {
				row++
				continue
			}
			if conflictUpdate != nil && targetUniqueIdx == nil {
				c.pointRaw = conflictScratch
				return nil, fmt.Errorf(
					"%w: candidate key %q appears twice in one SELECT source",
					ErrUpsertCardinality, key,
				)
			}
			c.pointRaw = conflictScratch
			return nil, fmt.Errorf(
				"%w: %q appears twice in one SELECT source",
				ErrDuplicatePrimaryKey, key,
			)
		}
		if uniqueMatcher != nil && tree.OnConflictDoNothing {
			skip, skipErr := uniqueMatcher.shouldSkipRow(ctx, document, limits.MaxKeyBytes)
			if skipErr != nil {
				c.pointRaw = conflictScratch
				return nil, skipErr
			}
			if skip {
				c.insertKeyRaw = c.insertKeyRaw[:keyStart]
				intermediate.release(keyCharge)
				row++
				continue
			}
		}
		c.insertSeen[key] = struct{}{}
		if tree.OnConflictDoNothing && uniqueMatcher == nil && t.collection != nil {
			var found bool
			found, err = collectionContainsKeyForTable(t, byteview.Bytes(key))
			if err != nil {
				c.pointRaw = conflictScratch
				return nil, err
			}
			if found {
				row++
				continue
			}
		}
		if len(seeds) >= limits.MaxBatchDocuments {
			c.pointRaw = conflictScratch
			return nil, fmt.Errorf(
				"vibedb: INSERT SELECT admits more than %d documents: %w",
				limits.MaxBatchDocuments, durable.ErrBatchTooLarge,
			)
		}
		if len(key) > limits.MaxBatchBytes-stagedBytes ||
			len(document) > limits.MaxBatchBytes-stagedBytes-len(key) {
			c.pointRaw = conflictScratch
			return nil, fmt.Errorf(
				"vibedb: INSERT SELECT exceeds the %d-byte durable batch limit: %w",
				limits.MaxBatchBytes, durable.ErrBatchTooLarge,
			)
		}
		if err := intermediate.admit(insertSelectStagedRowBytesFor(
			document, key, c.insertTape,
			int64(unsafe.Sizeof(seedDocument{})),
		)); err != nil {
			c.pointRaw = conflictScratch
			return nil, err
		}
		ordinal, appendErr := c.pointDocs.Append(document)
		if appendErr != nil {
			c.pointRaw = conflictScratch
			return nil, appendErr
		}
		owned := c.pointDocs.DocAt(ordinal).Src
		// A published key is also retained by the transaction-conflict clock.
		// Detach it from the connection's reusable packed scratch before either
		// storage or that clock can outlive this execution.
		seeds = append(seeds, seedDocument{
			key: strings.Clone(key), document: owned,
		})
		stagedBytes += len(key) + len(document)
		row++
	}
	c.pointRaw = conflictScratch
	if conflictUpdate != nil {
		if err := c.routeInsertSeedsWithBinding(placement, seeds); err != nil {
			return nil, err
		}
		if targetUniqueIdx != nil {
			seeds, err = c.resolveUniqueConflictCandidatesLocked(
				ctx, statement, args, t, targetUniqueIdx, seeds, limits,
			)
			if err != nil {
				return nil, err
			}
		} else if t.collection != nil {
			resolved, resolveErr := func() ([]seedDocument, error) {
				if snapshotErr := t.collection.SnapshotInto(&c.insertSnapshot); snapshotErr != nil {
					return nil, snapshotErr
				}
				defer c.insertSnapshot.Close()
				candidates := seeds
				out := make([]seedDocument, 0, len(candidates))
				c.pointRaw = c.pointRaw[:0]
				defer c.resetPointRaw()
				conflictBytes := 0
				var extractKey func([]byte) (string, error)
				if !isSyntheticRowID(t.meta.PrimaryKey) {
					extractKey = func(doc []byte) (string, error) {
						return tableDocumentKey(t, doc, limits.MaxKeyBytes)
					}
				}
				for i := range candidates {
					if cancellable {
						if err := contextCheckpoint(ctx); err != nil {
							return nil, err
						}
					}
					candidate := candidates[i]
					var found bool
					var snapErr error
					c.pointRaw, found, snapErr = snapshotAppendRawForTable(
						t, &c.insertSnapshot, c.pointRaw[:0], byteview.Bytes(candidate.key),
					)
					if snapErr != nil {
						return nil, snapErr
					}
					var finalDocument []byte
					if found {
						var matched bool
						finalDocument, matched, snapErr = c.resolveConflictUpdateDocument(
							statement, tree.Table, candidate.key, c.pointRaw, candidate.document,
							args, t.schema, t.meta, limits, &c.insertTape, extractKey,
							false,
						)
						if snapErr != nil {
							return nil, snapErr
						}
						if !matched {
							continue
						}
					} else {
						// Clone independently of c.pointDocs, which RETURNING resets below.
						finalDocument = bytes.Clone(candidate.document)
					}
					if len(candidate.key) > limits.MaxBatchBytes-conflictBytes ||
						len(finalDocument) > limits.MaxBatchBytes-conflictBytes-len(candidate.key) {
						return nil, fmt.Errorf(
							"vibedb: INSERT conflict action exceeds the %d-byte mutation batch limit for table %q: %w",
							limits.MaxBatchBytes, tree.Table, durable.ErrBatchTooLarge,
						)
					}
					out = append(out, seedDocument{
						key: candidate.key, document: finalDocument,
					})
					conflictBytes += len(candidate.key) + len(finalDocument)
				}
				return out, nil
			}()
			if resolveErr != nil {
				return nil, resolveErr
			}
			seeds = resolved
		} else {
			// Unmaterialized table: detach documents from c.pointDocs before RETURNING reset.
			for i := range seeds {
				seeds[i].document = bytes.Clone(seeds[i].document)
			}
		}
		if returning != nil {
			c.pointDocs.Reset()
			for i := range seeds {
				if _, err := c.pointDocs.Append(seeds[i].document); err != nil {
					return nil, err
				}
			}
		}
	} else {
		if (!tree.OnConflictDoNothing || uniqueMatcher != nil) && t.collection != nil {
			if err := c.rejectExistingSeedsForTable(ctx, t, seeds); err != nil {
				return nil, err
			}
		}
		if err := c.routeInsertSeedsWithBinding(placement, seeds); err != nil {
			return nil, err
		}
	}
	if err := validateTableUniquePostimages(ctx, t, seeds, nil); err != nil {
		return nil, err
	}
	if err := c.db.validateExcludeConstraintsLocked(tree.Table, seeds, nil, tree.HasConflictAction()); err != nil {
		return nil, err
	}
	// Always validate outgoing foreign keys for all resulting seeds (both brand-new
	// inserts and conflict-updated rows), even when incoming FK cascade propagation
	// runs below or returns handled == false.
	if err := c.db.validateInsertForeignKeysAutocommitLocked(ctx, tree.Table, t, seeds); err != nil {
		return nil, err
	}
	fkUpsertCascade := conflictUpdate != nil && c.db.hasReferencingForeignKeysLocked(tree.Table)
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		resultCursor, err := runInsertSelectReturning(
			returning, &c.exec, query.FromSegment(&c.pointDocs),
			&intermediate, sourceRootBytes,
		)
		if err != nil {
			return nil, err
		}
		*returned = resultCursor
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if len(seeds) == 0 {
		return result{}, nil
	}
	if fkUpsertCascade {
		if handled, fkErr := c.commitUpdateWithFKAutocommitLocked(ctx, tree.Table, t, seeds); handled {
			if fkErr != nil {
				return nil, fkErr
			}
			return result{affected: int64(len(seeds))}, nil
		}
	}
	if t.collection == nil {
		_, err := c.db.materializeLocked(tree.Table, seeds)
		if t.collection != nil {
			t.conflicts.recordSeeds(seeds)
			c.db.hnswOnPutSeedsLocked(tree.Table, t, seeds)
			c.db.sidecarsOnPutSeedsLocked(tree.Table, t, seeds)
		}
		if err != nil {
			return nil, err
		}
		return result{affected: int64(len(seeds))}, nil
	}
	beforeGeneration := t.collection.Generation()
	err = putSeedsAtomicForTable(t, seeds)
	if collectionMutationPublished(t.collection, beforeGeneration, err) {
		t.conflicts.recordSeeds(seeds)
		c.db.hnswOnPutSeedsLocked(tree.Table, t, seeds)
		c.db.sidecarsOnPutSeedsLocked(tree.Table, t, seeds)
	}
	if err != nil {
		return nil, err
	}
	return result{affected: int64(len(seeds))}, nil
}

func insertSelectOutputPosition(insert *sqlast.InsertStmt) int {
	if insert != nil && insert.Source != nil && len(insert.Source.Columns) != 0 {
		return insert.Source.Columns[0].Pos
	}
	if insert != nil {
		return insert.SourcePos
	}
	return 0
}

func (c *conn) runInsertSourceLocked(
	ctx context.Context,
	plan *insertSelectPlan,
	args []any,
) (query.Cursor, int64, error) {
	if plan == nil || plan.statement == nil {
		return query.Cursor{}, 0, errors.New(
			"vibedb: INSERT SELECT has no prepared source plan",
		)
	}
	statement := plan.statement
	if n := statement.NumParams(); len(args) > n {
		args = args[:n]
	}
	if sourceIndependentStatement(statement) {
		return statement.RunIntermediateInto(&c.exec, query.Source{}, args)
	}
	requiresCatalog := statement.RequiresCatalog()
	if requiresCatalog {
		clear(c.joinCatalog)
		collections := c.joinCatalog[:0]
		for _, dependency := range plan.dependencies {
			table := c.db.tables[dependency.name]
			if table == nil {
				c.releaseJoinCatalog(collections)
				return query.Cursor{}, 0, missingTableDependency(
					dependency.name, dependency.pos, false,
				)
			}
			if table.meta.isUnpopulatedMatView() {
				c.releaseJoinCatalog(collections)
				return query.Cursor{}, 0, fmt.Errorf(
					"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
					ErrMaterializedViewNotPopulated, dependency.name,
				)
			}
			collections = append(collections, durable.NamedTable{
				Name: dependency.name, Table: table.collection,
			})
		}
		if err := durable.SnapshotTablesIntoContext(
			ctx, &c.joinSnapshot, collections,
		); err != nil {
			c.releaseJoinCatalog(collections)
			return query.Cursor{}, 0, err
		}
		c.releaseJoinCatalog(collections)
		var (
			cursor   query.Cursor
			retained int64
			err      error
		)
		if statement.UsesDirectCatalogExecution() {
			cursor, retained, err = statement.RunIntermediateInto(
				&c.exec,
				query.FromFileDatabase(c.joinSnapshot, statement.Table()),
				args,
			)
		} else {
			var source query.Source
			source, err = c.materializeDurableJoinSource(
				ctx, &c.joinSnapshot, statement.Table(), plan.dependencies,
			)
			if err == nil {
				cursor, retained, err = statement.RunIntermediateInto(
					&c.exec, source, args,
				)
			}
		}
		closeErr := c.joinSnapshot.Close()
		if err != nil || closeErr != nil {
			return query.Cursor{}, 0, errors.Join(err, closeErr)
		}
		return cursor, retained, nil
	}
	table := c.db.tables[statement.Table()]
	if table == nil {
		return query.Cursor{}, 0, missingTableDependency(
			statement.Table(),
			insertSourceDependencyPosition(plan, statement.Table()), false,
		)
	}
	if table.meta.isUnpopulatedMatView() {
		return query.Cursor{}, 0, fmt.Errorf(
			"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
			ErrMaterializedViewNotPopulated, statement.Table(),
		)
	}
	if table.collection == nil {
		return statement.RunIntermediateInto(
			&c.exec, query.FromSnapshot(store.Snapshot{}), args,
		)
	}
	if err := table.collection.SnapshotInto(&c.insertSnapshot); err != nil {
		return query.Cursor{}, 0, err
	}
	cursor, retained, runErr := statement.RunIntermediateInto(
		&c.exec, query.FromFile(&c.insertSnapshot), args,
	)
	closeErr := c.insertSnapshot.Close()
	if runErr != nil || closeErr != nil {
		return query.Cursor{}, 0, errors.Join(runErr, closeErr)
	}
	return cursor, retained, nil
}

func insertSourceDependencyPosition(plan *insertSelectPlan, name string) int {
	if plan != nil {
		for i := range plan.dependencies {
			if plan.dependencies[i].name == name {
				return plan.dependencies[i].pos
			}
		}
		if plan.tree != nil && len(plan.tree.From) != 0 {
			return plan.tree.From[0].Pos
		}
	}
	return 0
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
) (query.Cursor, error) {
	var cursor query.Cursor
	if err := c.requireDirectWriteAllowed(); err != nil {
		return cursor, err
	}
	d := c.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return cursor, err
	}
	if !d.closed && (c.triggerTargetLocked(statement) || c.streamInsertTargetLocked(statement, prepared)) {
		d.mu.Unlock()
		_, err := c.triggerAutocommit(ctx, statement, args, prepared, returning, &cursor)
		return cursor, err
	}
	defer d.mu.Unlock()
	if d.closed {
		return cursor, sqldriver.ErrBadConn
	}
	if err := contextCheckpoint(ctx); err != nil {
		return cursor, err
	}
	if err := d.settleCatalogLocked(); err != nil {
		return cursor, err
	}
	if prepared != nil {
		if err := prepared.validateViewDependenciesLocked(); err != nil {
			return cursor, err
		}
	}
	if err := d.validateViewTableTargetLocked(statement.Tree()); err != nil {
		return cursor, err
	}
	if returning == nil {
		return cursor, errors.New(
			"vibedb: internal returning execution requires a RETURNING projection",
		)
	}
	t, ok := d.tables[statement.Table()]
	if !ok {
		return cursor, fmt.Errorf(
			"%w: %q", ErrTableNotFound, statement.Table(),
		)
	}
	var err error
	switch statement.Kind() {
	case query.DMLInsert:
		var source *insertSelectPlan
		if prepared != nil {
			source = prepared.insertSource
		}
		_, err = c.insertLocked(
			ctx, statement, args, t, source, returning, &cursor,
		)
	case query.DMLUpdate:
		_, err = c.updateLockedReturning(ctx, statement, args, t, returning, &cursor)
	case query.DMLDelete:
		_, err = c.deleteLockedReturning(ctx, statement, args, t, returning, &cursor)
	default:
		err = fmt.Errorf("vibedb: %s does not support RETURNING", statement.Kind())
	}
	if err != nil {
		return query.Cursor{}, err
	}
	return cursor, nil
}

func (c *conn) rejectExistingSeedsForTable(
	ctx context.Context,
	t *table,
	seeds []seedDocument,
) error {
	if !t.isColumnar() {
		return c.rejectExistingSeeds(ctx, t.collection, seeds)
	}
	cancellable := ctx.Done() != nil
	for _, seed := range seeds {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		found, err := hasColumnarKeyInTable(t.collection, byteview.Bytes(seed.key))
		if err != nil {
			return err
		}
		if found {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, seed.key)
		}
	}
	return nil
}

func (c *conn) rejectExistingSeeds(
	ctx context.Context,
	collection *durable.Table,
	seeds []seedDocument,
) error {
	cancellable := ctx.Done() != nil
	for _, seed := range seeds {
		if cancellable {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		found, err := collection.ContainsKey(byteview.Bytes(seed.key))
		if err != nil {
			return err
		}
		if found {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, seed.key)
		}
	}
	return nil
}

func putSeedsAtomic(collection *durable.Table, seeds []seedDocument) error {
	switch len(seeds) {
	case 0:
		return nil
	case 1:
		_, err := collection.Put(byteview.Bytes(seeds[0].key), seeds[0].document)
		return mapDurableUniqueConstraintError(err)
	}
	return mapDurableUniqueConstraintError(durable.PutBatch(collection, seeds, func(seed seedDocument) ([]byte, []byte) {
		return byteview.Bytes(seed.key), seed.document
	}))
}

const (
	maxRetainedFlatInsertBuf = 256 << 10
	maxRetainedInsertSeeds   = 256
	maxRetainedInsertSeen    = 256
	maxRetainedColScratch    = 256
)

func (c *conn) resetInsertSeeds() {
	if cap(c.insertSeeds) > maxRetainedInsertSeeds {
		c.insertSeeds = nil
		return
	}
	clear(c.insertSeeds)
	c.insertSeeds = c.insertSeeds[:0]
}

func (c *conn) resetInsertKeyRaw() {
	if cap(c.insertKeyRaw) > maxRetainedFlatInsertBuf {
		c.insertKeyRaw = nil
	} else {
		c.insertKeyRaw = c.insertKeyRaw[:0]
	}
}

func (c *conn) resetInsertScratch(resetFlatBuf, resetSeen, dropSeen bool) {
	c.resetInsertSeeds()
	c.resetInsertKeyRaw()
	if resetFlatBuf {
		if cap(c.flatInsertBuf) > maxRetainedFlatInsertBuf {
			c.flatInsertBuf = nil
		} else {
			c.flatInsertBuf = c.flatInsertBuf[:0]
		}
	}
	if resetSeen && c.insertSeen != nil {
		if dropSeen || len(c.insertSeen) > maxRetainedInsertSeen {
			c.insertSeen = nil
		} else {
			clear(c.insertSeen)
		}
	}
}

func (c *conn) resetPointRaw() {
	c.pointRaw = c.pointRaw[:0]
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

func (c *conn) tableHasUpdateForeignKeysLocked(tableName string, t *table) bool {
	return (t.meta != nil && len(t.meta.ForeignKeys) > 0) ||
		c.db.hasReferencingForeignKeysLocked(tableName)
}

func resolveInsertRow(
	statement *query.DMLStatement,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	meta *tableMeta,
	primary vibejson.CompiledPointer,
	limits durable.Options,
	env ExprEnv,
) ([]byte, string, error) {
	return resolveInsertRowInto(nil, statement, insert, row, args, meta, primary, limits, env, false)
}

func resolveInsertRowInto(
	bufPtr *[]byte,
	statement *query.DMLStatement,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	meta *tableMeta,
	primary vibejson.CompiledPointer,
	limits durable.Options,
	env ExprEnv,
	rawValidated bool,
) ([]byte, string, error) {
	return resolveInsertRowIntoWithKeyBuf(
		bufPtr, nil, statement, insert, row, args, meta, primary, limits, env, rawValidated,
	)
}

func resolveInsertRowIntoWithKeyBuf(
	bufPtr *[]byte,
	keyBufPtr *[]byte,
	statement *query.DMLStatement,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	meta *tableMeta,
	primary vibejson.CompiledPointer,
	limits durable.Options,
	env ExprEnv,
	rawValidated bool,
) ([]byte, string, error) {
	var document []byte
	var err error
	if len(insert.Columns) == 0 {
		document, err = operandDocument(statement, row.Values[0], args)
	} else if len(row.Exprs) > 0 {
		document, err = encodeFlatInsertDocumentWithExprs(
			statement.SQL(), insert, row, args, limits.MaxDocumentBytes, env, meta,
		)
	} else if bufPtr != nil {
		start := len(*bufPtr)
		var next []byte
		next, err = encodeFlatInsertDocumentInto(
			*bufPtr,
			statement.InsertFlatFieldOrdinals(), statement.InsertFlatKeyJSONBytes(),
			insert, row, args,
			limits.MaxDocumentBytes,
			rawValidated, meta,
		)
		if err != nil {
			*bufPtr = next[:start]
			return nil, "", err
		}
		*bufPtr = next
		document = next[start:len(next):len(next)]
	} else {
		document, err = encodeFlatInsertDocumentInto(
			nil,
			statement.InsertFlatFieldOrdinals(), statement.InsertFlatKeyJSONBytes(),
			insert, row, args,
			limits.MaxDocumentBytes,
			rawValidated, meta,
		)
	}
	if err != nil {
		return nil, "", err
	}
	document, err = applyColumnDefaultsAndIdentity(
		document, meta, limits.MaxDocumentBytes, insert.Overriding, env,
	)
	if err != nil {
		return nil, "", err
	}
	if len(document) > limits.MaxDocumentBytes {
		return nil, "", durable.ErrDocumentTooLarge
	}
	if keyBufPtr != nil {
		var key string
		*keyBufPtr, key, err = appendDocumentKey(
			*keyBufPtr, document, meta.PrimaryKey, primary, limits.MaxKeyBytes,
		)
		return document, key, err
	}
	key, err := documentKey(
		document, meta.PrimaryKey, primary, limits.MaxKeyBytes,
	)
	return document, key, err
}

type flatInsertDocument struct {
	meta     *tableMeta
	insert   *sqlast.InsertStmt
	row      *sqlast.InsertRow
	args     []any
	ordinals []uint32
	err      error
}

var flatInsertEncoder = sync.OnceValue(compileFlatInsertEncoder)

var flatInsertDocumentPool = sync.Pool{
	New: func() any { return new(flatInsertDocument) },
}

func compileFlatInsertEncoder() vibejson.Encoder[flatInsertDocument] {
	encoder, err := vibejson.CompileEncoder[flatInsertDocument](vibejson.EncoderOptions{})
	if err != nil {
		panic(fmt.Sprintf("vibedb: compile flat INSERT encoder: %v", err))
	}
	return encoder
}

// MarshalVibeJSON writes the already-compiled key order directly through
// vibejson. It deliberately emits one syntactically valid null after a scalar
// error so hook-validation builds still see a valid object; the caller rejects
// the output through d.err and never publishes it.
func (d *flatInsertDocument) MarshalVibeJSON(
	w vibejson.TrustedAppender,
) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	wrote := 0
	for _, ordinal := range d.ordinals {
		if d.row.Values[ordinal].Kind == sqlast.OperandDefault {
			continue
		}
		if wrote != 0 {
			w = w.RawByteUnchecked(',')
		}
		wrote++
		column := d.insert.Columns[ordinal]
		w = w.String(column.Segments[0].Key).RawByteUnchecked(':')
		if d.err != nil {
			w = w.Null()
			continue
		}
		value, err := flatInsertOperand(&d.row.Values[ordinal], d.args, d.meta, column.Segments[0].Key)
		if err == nil {
			w, err = appendFlatInsertScalar(w, value)
		}
		if err != nil {
			d.err = err
			w = w.Null()
		}
	}
	return w.RawByteUnchecked('}')
}

func encodeFlatInsertDocumentWithExprs(
	src string,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	maxDocumentBytes int,
	env ExprEnv,
	meta *tableMeta,
) ([]byte, error) {
	if len(insert.Columns) != len(row.Values) {
		return nil, errors.New("vibedb: internal flat INSERT shape is incomplete")
	}
	var cols []sqlast.ResultColumn
	exprMap := make([]int, len(insert.Columns))
	for i := range insert.Columns {
		exprMap[i] = -1
		if i < len(row.Exprs) && row.Exprs[i] != nil {
			exprMap[i] = len(cols)
			cols = append(cols, sqlast.ResultColumn{Scalar: row.Exprs[i], Pos: row.Exprs[i].Pos})
		}
	}
	var evalExec query.Exec
	env.bind(&evalExec.Options)
	var evalCursor query.Cursor
	if len(cols) > 0 {
		sel := &sqlast.SelectStmt{Columns: cols, Params: len(args)}
		evalStmt, err := query.PrepareParsedStatement(src, sel)
		if err != nil {
			return nil, err
		}
		defer evalStmt.Release()
		defer evalExec.Release()
		cur, err := evalStmt.RunInto(&evalExec, query.Source{}, args)
		if err != nil {
			return nil, err
		}
		if !cur.Next() {
			return nil, errors.New("vibedb: INSERT VALUES expression evaluation returned no row")
		}
		evalCursor = cur
	}
	buf := make([]byte, 0, len(insert.Columns)*24+2)
	buf = append(buf, '{')
	wrote := 0
	for i, col := range insert.Columns {
		if row.Values[i].Kind == sqlast.OperandDefault {
			continue
		}
		if wrote > 0 {
			buf = append(buf, ',')
		}
		wrote++
		buf = appendJSONString(buf, col.Spec())
		buf = append(buf, ':')
		if exprMap[i] >= 0 {
			cell := evalCursor.Cell(exprMap[i])
			if cell.IsNull() {
				buf = append(buf, "null"...)
			} else {
				val := cell.JSON()
				if cell.Kind() == query.TypeNumber {
					if integer, ok := canonicalComputedInteger(val, maxDocumentBytes); ok {
						val = integer
					}
				}
				buf = append(buf, val...)
			}
			continue
		}
		val, err := operandValueWithValidation(row.Values[i], args, false, true, meta, col.Segments[0].Key)
		if err != nil {
			return nil, err
		}
		buf, err = appendScalarJSON(buf, val)
		if err != nil {
			return nil, err
		}
	}
	buf = append(buf, '}')
	if len(buf) > maxDocumentBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return buf, nil
}

func encodeFlatInsertDocument(
	ordinals []uint32,
	keyJSONBytes uint64,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	maxDocumentBytes int,
) ([]byte, error) {
	return encodeFlatInsertDocumentInto(nil, ordinals, keyJSONBytes, insert, row, args, maxDocumentBytes, false, nil)
}

// Prepared numeric and string literals have stable string headers in the AST.
// Borrow it during both the capacity pass and encoding instead of boxing it.
func flatInsertOperand(op *sqlast.Operand, args []any, meta *tableMeta, column string) (any, error) {
	switch op.Kind {
	case sqlast.OperandNumber:
		return (*query.Number)(&op.Text), nil
	case sqlast.OperandString:
		// Keep JSON null coercion in operandValueWithValidation.
		if op.Text != "null" {
			return &op.Text, nil
		}
	}
	return operandValueWithValidation(*op, args, false, false, meta, column)
}

func encodeFlatInsertDocumentInto(
	dst []byte,
	ordinals []uint32,
	keyJSONBytes uint64,
	insert *sqlast.InsertStmt,
	row *sqlast.InsertRow,
	args []any,
	maxDocumentBytes int,
	rawValidated bool,
	meta *tableMeta,
) ([]byte, error) {
	if len(ordinals) == 0 || len(insert.Columns) != len(row.Values) {
		return dst, errors.New("vibedb: internal flat INSERT shape is incomplete")
	}
	if maxDocumentBytes < 0 {
		return dst, durable.ErrDocumentTooLarge
	}
	maxBytes := uint64(maxDocumentBytes)
	encodedBytes := uint64(2)                      // opening and closing object braces
	structuralBytes := uint64(len(insert.Columns)) // one colon per field
	if len(insert.Columns) > 1 {
		structuralBytes += uint64(len(insert.Columns) - 1) // commas
	}
	for index := range insert.Columns {
		if row.Values[index].Kind == sqlast.OperandDefault {
			continue
		}
		value, err := flatInsertOperand(&row.Values[index], args, meta, insert.Columns[index].Segments[0].Key)
		if err != nil {
			return dst, err
		}
		scalarBytes, err := flatScalarEncodedCapacityWithRaw(value, maxBytes, rawValidated)
		if err != nil {
			return dst, err
		}
		if !addFlatEncodedBytes(&encodedBytes, scalarBytes, maxBytes) {
			return dst, durable.ErrDocumentTooLarge
		}
	}
	// Inspect operands before rejecting immutable key/structure overhead so an
	// unbound or malformed scalar retains binding-error priority.
	if !addFlatEncodedBytes(&encodedBytes, keyJSONBytes, maxBytes) ||
		!addFlatEncodedBytes(&encodedBytes, structuralBytes, maxBytes) {
		return dst, durable.ErrDocumentTooLarge
	}
	document := flatInsertDocumentPool.Get().(*flatInsertDocument)
	*document = flatInsertDocument{
		insert: insert, row: row, args: args, ordinals: ordinals, meta: meta,
	}
	need := int(encodedBytes)
	if dst == nil {
		dst = make([]byte, 0, need)
	} else if cap(dst)-len(dst) < need {
		grown := make([]byte, len(dst), len(dst)+max(need, cap(dst)))
		copy(grown, dst)
		dst = grown
	}
	encoded, err := flatInsertEncoder().AppendJSON(dst, document)
	documentErr := document.err
	releaseFlatInsertDocument(document)
	if documentErr != nil {
		return dst, documentErr
	}
	return encoded, err
}

func releaseFlatInsertDocument(document *flatInsertDocument) {
	*document = flatInsertDocument{}
	flatInsertDocumentPool.Put(document)
}

func flatScalarEncodedCapacity(value any, limit uint64) (uint64, error) {
	return flatScalarEncodedCapacityWithRaw(value, limit, false)
}

func flatScalarEncodedCapacityWithRaw(value any, limit uint64, rawValidated bool) (uint64, error) {
	var encoded uint64
	switch value := value.(type) {
	case nil:
		encoded = 4
	case bool:
		if value {
			encoded = 4
		} else {
			encoded = 5
		}
	case int:
		encoded = flatIntBytes(int64(value))
	case int8:
		encoded = flatIntBytes(int64(value))
	case int16:
		encoded = flatIntBytes(int64(value))
	case int32:
		encoded = flatIntBytes(int64(value))
	case int64:
		encoded = flatIntBytes(value)
	case uint:
		encoded = flatUintBytes(uint64(value))
	case uint8:
		encoded = flatUintBytes(uint64(value))
	case uint16:
		encoded = flatUintBytes(uint64(value))
	case uint32:
		encoded = flatUintBytes(uint64(value))
	case uint64:
		encoded = flatUintBytes(value)
	case float32:
		return flatFloat64EncodedBytes(float64(value), limit)
	case float64:
		return flatFloat64EncodedBytes(value, limit)
	case string:
		return flatJSONStringEncodedBytes(value, limit)
	case []byte:
		return flatJSONStringEncodedBytes(byteview.String(value), limit)
	case query.Number:
		encoded = uint64(len(value))
	case vibejson.RawValue:
		if rawValidated {
			encoded = uint64(len(value.TrimSpace().Src))
		} else {
			raw, ok := flatInsertRawValueBytes(value)
			if !ok {
				return 0, errors.New("vibedb: raw scalar parameter must be a JSON number, object, or array")
			}
			encoded = uint64(len(raw))
		}
	case *bool:
		if *value {
			encoded = 4
		} else {
			encoded = 5
		}
	case *int64:
		encoded = flatIntBytes(*value)
	case *float64:
		return flatFloat64EncodedBytes(*value, limit)
	case *string:
		return flatJSONStringEncodedBytes(*value, limit)
	case *query.Number:
		encoded = uint64(len(*value))
	default:
		return 0, fmt.Errorf("vibedb: %T is not a JSON scalar driver value", value)
	}
	if encoded > limit {
		return 0, durable.ErrDocumentTooLarge
	}
	return encoded, nil
}

func flatFloat64EncodedBytes(value float64, limit uint64) (uint64, error) {
	var scratch [32]byte
	encoded, ok := vibejsonsimd.AppendFloat64(scratch[:0], value)
	if !ok {
		return 0, errors.New("vibedb: numeric parameters must be finite JSON numbers")
	}
	if uint64(len(encoded)) > limit {
		return 0, durable.ErrDocumentTooLarge
	}
	return uint64(len(encoded)), nil
}

func addFlatEncodedBytes(total *uint64, additional, limit uint64) bool {
	if *total > limit || additional > limit-*total {
		return false
	}
	*total += additional
	return true
}

// flatJSONStringEncodedBytes validates UTF-8 and returns the exact byte count
// emitted by TrustedAppender.String under HTML-safe JSON escaping. One scanner
// pass therefore replaces a separate validation pass and
// a conservative capacity guess.
func flatJSONStringEncodedBytes(value string, limit uint64) (uint64, error) {
	encoded := uint64(2)
	tooLarge := false
	if !addFlatEncodedBytes(&encoded, uint64(len(value)), limit) {
		tooLarge = true
	}
	raw := byteview.Bytes(value)
	for cursor := 0; cursor < len(raw); {
		special := scanner.IndexHTMLStringSpecial(raw, cursor)
		if special == len(raw) {
			break
		}
		if raw[special] < utf8.RuneSelf {
			extra := uint64(1)
			switch raw[special] {
			case '\b', '\f', '\n', '\r', '\t', '"', '\\':
			default:
				extra = 5
			}
			if !tooLarge && !addFlatEncodedBytes(&encoded, extra, limit) {
				tooLarge = true
			}
			cursor = special + 1
			continue
		}
		r, width := utf8.DecodeRune(raw[special:])
		if r == utf8.RuneError && width == 1 {
			return 0, errors.New("vibedb: a flat INSERT string must be valid UTF-8")
		}
		if (r == '\u2028' || r == '\u2029') && !tooLarge &&
			!addFlatEncodedBytes(&encoded, 3, limit) {
			tooLarge = true
		}
		cursor = special + width
	}
	if tooLarge {
		return 0, durable.ErrDocumentTooLarge
	}
	return encoded, nil
}

func flatIntBytes(value int64) uint64 {
	if value >= 0 {
		return flatUintBytes(uint64(value))
	}
	return 1 + flatUintBytes(uint64(-(value+1))+1)
}

func flatUintBytes(value uint64) uint64 {
	encoded := uint64(1)
	for value >= 10 {
		value /= 10
		encoded++
	}
	return encoded
}

func appendFlatInsertScalar(
	w vibejson.TrustedAppender,
	value any,
) (vibejson.TrustedAppender, error) {
	switch value := value.(type) {
	case nil:
		return w.Null(), nil
	case bool:
		return w.Bool(value), nil
	case int:
		return w.Int(int64(value)), nil
	case int8:
		return w.Int(int64(value)), nil
	case int16:
		return w.Int(int64(value)), nil
	case int32:
		return w.Int(int64(value)), nil
	case int64:
		return w.Int(value), nil
	case uint:
		return w.Uint(uint64(value)), nil
	case uint8:
		return w.Uint(uint64(value)), nil
	case uint16:
		return w.Uint(uint64(value)), nil
	case uint32:
		return w.Uint(uint64(value)), nil
	case uint64:
		return w.Uint(value), nil
	case float32:
		// Preserve the old flat-INSERT rule: widen first, then choose the
		// shortest exact float64 spelling.
		return w.Float64(float64(value)), nil
	case float64:
		return w.Float64(value), nil
	case string:
		return w.String(value), nil
	case []byte:
		return w.String(byteview.String(value)), nil
	case query.Number:
		return appendFlatInsertNumber(w, byteview.Bytes(string(value)))
	case vibejson.RawValue:
		// RawValue was already validated during the capacity pass
		// (flatScalarEncodedCapacityWithRaw / runtimeValues); avoid re-parsing.
		return w.RawBytesUnchecked(value.TrimSpace().Src), nil
	case *bool:
		return w.Bool(*value), nil
	case *int64:
		return w.Int(*value), nil
	case *float64:
		return w.Float64(*value), nil
	case *string:
		return w.String(*value), nil
	case *query.Number:
		return appendFlatInsertNumber(w, byteview.Bytes(string(*value)))
	default:
		return w, fmt.Errorf("vibedb: %T is not a JSON scalar driver value", value)
	}
}

func appendFlatInsertNumber(
	w vibejson.TrustedAppender,
	raw []byte,
) (vibejson.TrustedAppender, error) {
	if !vibejson.ValidNumber(raw) {
		return w, fmt.Errorf("vibedb: invalid JSON number %q", raw)
	}
	return w.RawBytesUnchecked(raw), nil
}

// flatInsertRawValueBytes validates a vibejson.RawValue parameter for flat
// INSERT encoding: exact JSON numbers (zero-copy) or validated JSON objects
// and arrays (for typed OBJECT/ARRAY/ANY/JSON columns).
func flatInsertRawValueBytes(value vibejson.RawValue) ([]byte, bool) {
	raw := value.TrimSpace().Src
	if len(raw) == 0 {
		return nil, false
	}
	if raw[0] == '{' || raw[0] == '[' {
		if vibejson.Valid(raw) {
			return raw, true
		}
		return nil, false
	}
	return value.NumberBytes()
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
	value, found, err := primary.GetRaw(document)
	if err != nil {
		return dst, "", fmt.Errorf("vibedb: invalid JSON document: %w", err)
	}
	if !found {
		return dst, "", fmt.Errorf("vibedb: primary key path %q is missing", pointer)
	}
	if value.IsNull() {
		return dst, "", fmt.Errorf("vibedb: primary key path %q is null", pointer)
	}
	start := len(dst)
	switch value.Kind() {
	case jsondoc.String:
		raw := value.Bytes()
		size, ok := orderedkey.JSONStringEncodedSize(raw)
		if !ok {
			return dst, "", fmt.Errorf(
				"vibedb: primary key path %q has an invalid JSON string", pointer,
			)
		}
		if size > maxKeyBytes {
			return dst, "", durable.ErrKeyTooLarge
		}
		dst, _ = orderedkey.AppendJSONString(dst, raw, orderedkey.Ascending)
	case jsondoc.Bool:
		if maxKeyBytes < 1 {
			return dst, "", durable.ErrKeyTooLarge
		}
		boolean, _ := value.Bool()
		dst, _ = orderedkey.AppendBool(dst, boolean, orderedkey.Ascending)
	case jsondoc.Number:
		number, _ := value.NumberBytes()
		size, ok := orderedkey.NumberEncodedSize(number)
		if !ok {
			return dst, "", fmt.Errorf(
				"vibedb: primary key path %q is not a valid JSON number", pointer,
			)
		}
		if size > maxKeyBytes {
			return dst, "", durable.ErrKeyTooLarge
		}
		dst, _ = orderedkey.AppendNumber(dst, number, orderedkey.Ascending)
	default:
		return dst, "", fmt.Errorf(
			"vibedb: primary key path %q must hold a JSON string, number, or bool",
			pointer,
		)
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
	value, found, err := primary.GetRaw(document)
	if err != nil {
		return dst, "", 0, fmt.Errorf("vibedb: invalid JSON document: %w", err)
	}
	if !found {
		return dst, "", 0, fmt.Errorf("vibedb: primary key path %q is missing", pointer)
	}
	if value.IsNull() {
		return dst, "", 0, fmt.Errorf("vibedb: primary key path %q is null", pointer)
	}
	encoded := 0
	switch value.Kind() {
	case jsondoc.String:
		raw := value.Bytes()
		var ok bool
		encoded, ok = orderedkey.JSONStringEncodedSize(raw)
		if !ok {
			return dst, "", 0, fmt.Errorf(
				"vibedb: primary key path %q has an invalid JSON string", pointer,
			)
		}
	case jsondoc.Bool:
		encoded = 1
	case jsondoc.Number:
		number, _ := value.NumberBytes()
		var ok bool
		encoded, ok = orderedkey.NumberEncodedSize(number)
		if !ok {
			return dst, "", 0, fmt.Errorf(
				"vibedb: primary key path %q is not a valid JSON number", pointer,
			)
		}
	default:
		return dst, "", 0, fmt.Errorf(
			"vibedb: primary key path %q must hold a JSON string, number, or bool",
			pointer,
		)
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
	switch value.Kind() {
	case jsondoc.String:
		dst, _ = orderedkey.AppendJSONString(dst, value.Bytes(), orderedkey.Ascending)
	case jsondoc.Bool:
		boolean, _ := value.Bool()
		dst, _ = orderedkey.AppendBool(dst, boolean, orderedkey.Ascending)
	case jsondoc.Number:
		number, _ := value.NumberBytes()
		dst, _ = orderedkey.AppendNumber(dst, number, orderedkey.Ascending)
	}
	return dst, byteview.String(dst[start:]), charge, nil
}

func insertSelectSeenKeyBytesLen(encoded int) int64 {
	return int64(encoded) + int64(unsafe.Sizeof("")) + 8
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

func (c *conn) updateLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
) (sqldriver.Result, error) {
	return c.updateLockedReturning(ctx, statement, args, t, nil, nil)
}

func (c *conn) updateLockedReturning(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	if assignments := statement.Tree().Update.Assignments; len(assignments) != 0 {
		return c.updateColumnsLockedReturning(
			ctx, statement, args, t, assignments, returning, returned,
		)
	}
	limits, err := tableMutationLimits(t)
	if err != nil {
		return nil, err
	}
	document, err := operandDocument(
		statement, statement.Tree().Update.Doc, args,
	)
	if err != nil {
		return nil, err
	}
	document, err = applyGeneratedColumnsWithRuntime(document, t.meta, limits.MaxDocumentBytes, false, c.db.extensions, c.db.wasmFuncs)
	if err != nil {
		return nil, err
	}
	if len(document) > limits.MaxDocumentBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	if err := c.routeUpdate(statement, args, document); err != nil {
		return nil, err
	}
	keys, err := c.matchingKeysLocked(
		ctx, statement, args, t, limits, len(document))
	if err != nil {
		return nil, err
	}
	if len(keys) > 0 {
		if err := validateCheckConstraints(t.meta, document, c.sqlClock()); err != nil {
			return nil, err
		}
	}
	if !isSyntheticRowID(t.meta.PrimaryKey) {
		var newKey string
		if len(t.primaries) <= 1 {
			c.insertKeyRaw = c.insertKeyRaw[:0]
			defer c.resetInsertKeyRaw()
			c.insertKeyRaw, newKey, err = appendDocumentKey(
				c.insertKeyRaw, document, t.meta.PrimaryKey, t.primary, limits.MaxKeyBytes,
			)
		} else {
			newKey, err = tableDocumentKey(t, document, limits.MaxKeyBytes)
		}
		if err != nil {
			return nil, err
		}
		for _, key := range keys {
			if key != newKey {
				return nil, fmt.Errorf(
					"%w: replacement key %q does not match selected key %q",
					ErrUpdatePrimaryKey, newKey, key,
				)
			}
		}
	}
	seedsBuilt := false
	if tableHasUniqueIndexes(t) || c.db.rangeIdx.hasExcludes(statement.Table()) {
		clear(c.insertSeeds)
		c.insertSeeds = c.insertSeeds[:0]
		defer c.resetInsertSeeds()
		for _, key := range keys {
			c.insertSeeds = append(c.insertSeeds, seedDocument{key: key, document: document})
		}
		seedsBuilt = true
		if tableHasUniqueIndexes(t) {
			if err := validateTableUniquePostimages(ctx, t, c.insertSeeds, keys); err != nil {
				return nil, err
			}
		}
		if err := c.db.validateExcludeConstraintsLocked(statement.Table(), c.insertSeeds, keys, true); err != nil {
			return nil, err
		}
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		for range keys {
			if _, err := c.pointDocs.Append(document); err != nil {
				return nil, err
			}
		}
		cursor, err := returning.RunInto(
			&c.exec, query.FromSegment(&c.pointDocs), nil,
		)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if t.collection == nil {
		return affectedResult(0), nil
	}
	if len(keys) != 0 && c.tableHasUpdateForeignKeysLocked(statement.Table(), t) {
		if !seedsBuilt {
			clear(c.insertSeeds)
			c.insertSeeds = c.insertSeeds[:0]
			defer c.resetInsertSeeds()
			for _, k := range keys {
				c.insertSeeds = append(c.insertSeeds, seedDocument{key: k, document: document})
			}
		}
		if handled, fkErr := c.commitUpdateWithFKAutocommitLocked(ctx, statement.Table(), t, c.insertSeeds); handled {
			if fkErr != nil {
				return nil, fkErr
			}
			return affectedResult(int64(len(keys))), nil
		}
	}
	beforeGeneration := t.collection.Generation()
	var mutationErr error
	if t.isColumnar() {
		c.colKeys = c.colKeys[:0]
		c.colDocs = c.colDocs[:0]
		defer c.resetColScratch()
		for _, key := range keys {
			c.colKeys = append(c.colKeys, byteview.Bytes(key))
			c.colDocs = append(c.colDocs, document)
		}
		mutationErr = putColumnarDocs(t, c.colKeys, c.colDocs)
	} else {
		switch len(keys) {
		case 0:
		case 1:
			_, mutationErr = t.collection.Put(byteview.Bytes(keys[0]), document)
		default:
			mutationErr = t.collection.Update(func(batch *durable.WriteBatch) error {
				for _, key := range keys {
					if err := batch.Put(byteview.Bytes(key), document); err != nil {
						return err
					}
				}
				return nil
			})
		}
	}
	if collectionMutationPublished(
		t.collection, beforeGeneration, mutationErr,
	) {
		t.conflicts.recordKeys(keys)
		c.db.hnswOnPutSingleDocLocked(statement.Table(), t, keys, document)
		c.db.sidecarsOnPutSingleDocLocked(statement.Table(), t, keys, document)
	}
	if mutationErr != nil {
		return nil, mapDurableUniqueConstraintError(mutationErr)
	}
	return affectedResult(int64(len(keys))), nil
}

// readUpdatePoint resolves one equality under the SQL writer lock. Each layout
// reads the current generation, including journaled replacements. Taking a
// scan snapshot here would force the previous write to rebuild its parents.
// The connection owns both the encoded key and preimage through publication.
// Routes that can retain a seed beyond this operation use the ordinary path.
func (c *conn) readUpdatePoint(ctx context.Context, stmt *query.DMLStatement, t *table, args []any, limits durable.Options) ([]string, bool, error) {
	u := stmt.Tree().Update
	if u.Filter == nil || u.Filter.Where == nil || u.Filter.Where.Kind != sqlast.ExprCompare ||
		u.Filter.Where.Negated || u.Limit != nil || len(u.OrderBy) != 0 || stmt.HasUpdateExpressions() ||
		t.collection == nil || len(t.primaries) > 1 || !isPrimaryPredicate(u.Filter.Where, t.meta.PrimaryKey) ||
		len(t.meta.ForeignKeys) != 0 || c.db.hasReferencingForeignKeysLocked(stmt.Table()) ||
		c.db.hnsw != nil && c.db.hnsw.hasTableIndexes(stmt.Table()) ||
		c.db.rangeIdx != nil && c.db.rangeIdx.hasTableEntries(stmt.Table()) ||
		c.db.trgmIdx != nil && c.db.trgmIdx.hasTableIndexes(stmt.Table()) ||
		c.db.sparseIdx != nil && c.db.sparseIdx.hasTableIndexes(stmt.Table()) ||
		c.db.pgftsIdx != nil && c.db.pgftsIdx.hasTableIndexes(stmt.Table()) ||
		t.collection.SnapshotLagExceeded() {
		return nil, false, nil
	}
	keys, err := c.bindPointPredicateKeys(u.Filter.Where, args, limits.MaxKeyBytes)
	if err != nil || len(keys) == 0 {
		return nil, true, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, true, err
	}
	var found bool
	key := byteview.Bytes(keys[0])
	if t.isColumnar() {
		c.pointRaw, found, err = getColumnarRowJSONFromTable(c.pointRaw[:0], t.collection, key)
	} else {
		c.pointRaw, found, err = t.collection.AppendRaw(c.pointRaw[:0], key)
	}
	if err != nil || !found {
		return nil, true, err
	}
	budget := mutationMatchBudget{table: stmt.Table(), maxDocuments: limits.MaxBatchDocuments, maxBytes: limits.MaxBatchBytes}
	return keys, true, budget.admit(len(keys[0]))
}

func (c *conn) updateColumnsLockedReturning(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	assignments []sqlast.UpdateAssignment,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	limits, err := tableMutationLimits(t)
	if err != nil {
		return nil, err
	}
	if err := validateDeclaredColumnAssignments(
		statement.Table(), t.meta, assignments,
	); err != nil {
		return nil, err
	}
	if err := validateColumnAssignmentBindings(assignments, args); err != nil {
		return nil, err
	}
	if err := statement.ValidateUpdateExpressionBindings(args); err != nil {
		return nil, err
	}
	// A declared-column replacement is still subject to UPDATE's single-shard
	// predicate rule even when no row matches. Each materialized document below
	// additionally proves that the assignment did not move its shard key.
	if err := c.routeDelete(statement, args); err != nil {
		return nil, err
	}
	if jf := statement.JoinFilter(); jf != nil {
		return c.updateFromJoinLockedReturning(ctx, statement, jf, args, t, assignments, limits, returning, returned)
	}
	keys, point, err := c.readUpdatePoint(ctx, statement, t, args, limits)
	if !point && err == nil {
		keys, err = c.matchingKeysLocked(ctx, statement, args, t, limits, 0)
	}
	if err != nil {
		return nil, err
	}

	clear(c.insertSeeds)
	c.insertSeeds = c.insertSeeds[:0]
	defer c.resetInsertSeeds()
	defer c.resetInsertKeyRaw()
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
	}
	if len(keys) != 0 {
		if t.collection == nil {
			return nil, errors.New(
				"vibedb: selected UPDATE keys have no materialized table",
			)
		}
		if !point {
			if snapshotErr := t.collection.SnapshotInto(&c.insertSnapshot); snapshotErr != nil {
				return nil, snapshotErr
			}
			defer c.insertSnapshot.Close()
			c.pointRaw = c.pointRaw[:0]
		}
		defer c.resetPointRaw()
		stagedBytes := 0
		cancellable := contextCanCancel(ctx)
		for _, key := range keys {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
			}
			var document []byte
			if point {
				if c.pointUpdate == nil {
					c.pointUpdate = new(columnUpdateScratch)
				}
				document, err = applyColumnAssignmentsInto(c.pointUpdate, c.pointRaw, nil, assignments, args, nil, limits.MaxDocumentBytes, t.meta, c.exprEnv(&c.seqSession))
				if cap(c.pointUpdate.tape) > 16<<10 {
					c.pointUpdate.tape = nil
				}
			} else {
				var found bool
				c.pointRaw, found, err = snapshotAppendRawForTable(
					t, &c.insertSnapshot, c.pointRaw[:0], byteview.Bytes(key),
				)
				if err != nil {
					return nil, err
				}
				if !found {
					return nil, ErrTransactionConflict
				}
				document, err = materializeColumnAssignmentsWithMeta(
					statement, &c.exec, c.pointRaw, assignments, args,
					limits.MaxDocumentBytes, t.meta, c.exprEnv(&c.seqSession),
				)
			}
			if err != nil {
				return nil, err
			}
			document, err = applyGeneratedColumnsWithRuntime(document, t.meta, limits.MaxDocumentBytes, false, c.db.extensions, c.db.wasmFuncs)
			if err != nil {
				return nil, err
			}
			if err := validateDocument(
				t.schema, document, limits.MaxDocumentBytes, &c.insertTape,
			); err != nil {
				return nil, err
			}
			if err := validateCheckConstraints(t.meta, document, c.sqlClock()); err != nil {
				return nil, err
			}
			if err := c.routeUpdate(statement, args, document); err != nil {
				return nil, err
			}
			if !isSyntheticRowID(t.meta.PrimaryKey) {
				var newKey string
				if len(t.primaries) <= 1 {
					c.insertKeyRaw, newKey, err = appendDocumentKey(
						c.insertKeyRaw[:0], document, t.meta.PrimaryKey, t.primary, limits.MaxKeyBytes,
					)
				} else {
					newKey, err = tableDocumentKey(t, document, limits.MaxKeyBytes)
				}
				if err != nil {
					return nil, err
				}
				if key != newKey {
					return nil, fmt.Errorf(
						"%w: replacement key %q does not match selected key %q",
						ErrUpdatePrimaryKey, newKey, key,
					)
				}
			}
			if len(key) > limits.MaxBatchBytes-stagedBytes ||
				len(document) > limits.MaxBatchBytes-stagedBytes-len(key) {
				return nil, fmt.Errorf(
					"vibedb: UPDATE exceeds the %d-byte mutation batch limit for table %q: %w",
					limits.MaxBatchBytes, statement.Table(), durable.ErrBatchTooLarge,
				)
			}
			c.insertSeeds = append(c.insertSeeds, seedDocument{key: key, document: document})
			stagedBytes += len(key) + len(document)
			if returning != nil {
				if _, err := c.pointDocs.Append(document); err != nil {
					return nil, err
				}
			}
		}
		if !point {
			_ = c.insertSnapshot.Close()
		}
	}
	if err := validateTableUniquePostimages(ctx, t, c.insertSeeds, keys); err != nil {
		return nil, err
	}
	if err := c.db.validateExcludeConstraintsLocked(statement.Table(), c.insertSeeds, keys, true); err != nil {
		return nil, err
	}
	if returning != nil {
		cursor, err := returning.RunInto(
			&c.exec, query.FromSegment(&c.pointDocs), nil,
		)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if len(c.insertSeeds) == 0 {
		return affectedResult(0), nil
	}
	if handled, fkErr := c.commitUpdateWithFKAutocommitLocked(ctx, statement.Table(), t, c.insertSeeds); handled {
		if fkErr != nil {
			return nil, fkErr
		}
		return affectedResult(int64(len(c.insertSeeds))), nil
	}
	beforeGeneration := t.collection.Generation()
	mutationErr := putSeedsAtomicForTable(t, c.insertSeeds)
	if collectionMutationPublished(
		t.collection, beforeGeneration, mutationErr,
	) {
		t.conflicts.recordKeys(keys)
		c.db.hnswOnPutSeedsLocked(statement.Table(), t, c.insertSeeds)
		c.db.sidecarsOnPutSeedsLocked(statement.Table(), t, c.insertSeeds)
	}
	if mutationErr != nil {
		return nil, mutationErr
	}
	return affectedResult(int64(len(c.insertSeeds))), nil
}

func (c *conn) deleteLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
) (sqldriver.Result, error) {
	return c.deleteLockedReturning(ctx, statement, args, t, nil, nil)
}

func (c *conn) deleteLockedReturning(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	limits, err := tableMutationLimits(t)
	if err != nil {
		return nil, err
	}
	if err := c.routeDelete(statement, args); err != nil {
		return nil, err
	}
	var keys []string
	if jf := statement.JoinFilter(); jf != nil {
		keys, err = c.matchingJoinKeysLocked(ctx, statement.Tree().Delete.Filter, jf, args, t, limits)
	} else {
		keys, err = c.matchingKeysLocked(ctx, statement, args, t, limits, 0)
	}
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		if err := c.loadReturningDocuments(t, keys); err != nil {
			return nil, err
		}
		cursor, err := returning.RunInto(
			&c.exec, query.FromSegment(&c.pointDocs), nil,
		)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}
	if t.collection == nil {
		return affectedResult(0), nil
	}
	if handled, fkAffected, fkErr := c.commitDeleteWithFKAutocommitLocked(ctx, statement.Table(), t, keys); handled {
		if fkErr != nil {
			return nil, fkErr
		}
		return affectedResult(fkAffected), nil
	}
	beforeGeneration := t.collection.Generation()
	affected, mutationErr := deleteKeysAtomicForTable(t, keys)
	if collectionMutationPublished(
		t.collection, beforeGeneration, mutationErr,
	) {
		t.conflicts.recordKeys(keys)
		c.db.hnswOnDeleteKeysLocked(statement.Table(), t, keys)
		c.db.sidecarsOnDeleteKeysLocked(statement.Table(), t, keys)
	}
	if mutationErr != nil {
		return nil, mutationErr
	}
	return affectedResult(int64(affected)), nil
}

// loadReturningDocuments captures the pre-delete documents in the same key
// order used by the mutation. The caller holds the catalog mutex, so the
// snapshot cannot race a driver-mediated writer; the durable snapshot still
// keeps the read boundary explicit and makes the borrowed page data safe until
// it has been copied into pointDocs.
func (c *conn) loadReturningDocuments(t *table, keys []string) error {
	c.pointDocs.Reset()
	if t.collection == nil {
		return nil
	}
	if err := t.collection.SnapshotInto(&c.insertSnapshot); err != nil {
		return err
	}
	defer c.insertSnapshot.Close()
	for _, key := range keys {
		raw, found, err := snapshotAppendRawForTable(t, &c.insertSnapshot, c.pointRaw[:0], byteview.Bytes(key))
		if err != nil {
			c.pointRaw = raw[:0]
			return err
		}
		if !found {
			c.pointRaw = raw[:0]
			continue
		}
		if _, err := c.pointDocs.Append(raw); err != nil {
			c.pointRaw = raw[:0]
			return err
		}
		c.pointRaw = raw[:0]
	}
	return nil
}

func (c *conn) runJoinFilterLocked(
	ctx context.Context,
	filterTree *sqlast.SelectStmt,
	jf *query.Statement,
	args []any,
	t *table,
) (query.Cursor, error) {
	deps := appendSelectScalarSubqueryDependencies(
		selectExecutablePhysicalDependencies(filterTree), filterTree,
	)
	clear(c.joinCatalog)
	collections := c.joinCatalog[:0]
	hasColumnarDep := false
	for _, dep := range deps {
		tbl := c.db.tables[dep.name]
		if tbl == nil {
			c.releaseJoinCatalog(collections)
			return query.Cursor{}, missingTableDependency(dep.name, dep.pos, false)
		}
		if tbl.isColumnar() {
			hasColumnarDep = true
		}
		collections = append(collections, durable.NamedTable{
			Name: dep.name, Table: tbl.collection,
		})
	}
	if err := durable.SnapshotTablesIntoContext(ctx, &c.joinSnapshot, collections); err != nil {
		c.releaseJoinCatalog(collections)
		return query.Cursor{}, err
	}
	c.releaseJoinCatalog(collections)
	var (
		cursor query.Cursor
		err    error
	)
	if jf.UsesDirectCatalogExecution() && !hasColumnarDep {
		cursor, err = runMutationJoin(jf, &c.exec, query.FromFileDatabase(c.joinSnapshot, jf.Table()), args, t)
	} else {
		var src query.Source
		src, err = c.materializeDurableJoinSource(ctx, &c.joinSnapshot, jf.Table(), deps)
		if err == nil {
			cursor, err = runMutationJoin(jf, &c.exec, src, args, t)
		}
	}
	closeErr := c.joinSnapshot.Close()
	if err != nil || closeErr != nil {
		return query.Cursor{}, errors.Join(err, closeErr)
	}
	return cursor, nil
}

func (c *conn) matchingJoinKeysLocked(
	ctx context.Context,
	filterTree *sqlast.SelectStmt,
	jf *query.Statement,
	args []any,
	t *table,
	limits durable.Options,
) ([]string, error) {
	cursor, err := c.runJoinFilterLocked(ctx, filterTree, jf, args, t)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{})
	var keys []string
	for cursor.Next() {
		key, err := joinedTargetKey(t, &cursor, limits.MaxKeyBytes)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		keys = append(keys, key)
	}
	return keys, nil
}

func (c *conn) updateFromJoinLockedReturning(
	ctx context.Context,
	statement *query.DMLStatement,
	jf *query.Statement,
	args []any,
	t *table,
	assignments []sqlast.UpdateAssignment,
	limits durable.Options,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	var joined joinedReturning
	_, seeds, err := c.materializeUpdateFromJoinLocked(
		ctx, statement, jf, args, t, assignments, limits, false, &joined,
	)
	if err != nil {
		return nil, err
	}

	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		for i, sd := range seeds {
			if _, err := c.pointDocs.Append(joined.document(i, sd.document)); err != nil {
				return nil, err
			}
		}
		retCur, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = retCur
	}
	if t.collection == nil || len(seeds) == 0 {
		return result{affected: int64(len(seeds))}, nil
	}
	if handled, fkErr := c.commitUpdateWithFKAutocommitLocked(ctx, statement.Table(), t, seeds); handled {
		if fkErr != nil {
			return nil, fkErr
		}
		return result{affected: int64(len(seeds))}, nil
	}
	beforeGeneration := t.collection.Generation()
	mutationErr := putSeedsAtomicForTable(t, seeds)
	if collectionMutationPublished(t.collection, beforeGeneration, mutationErr) {
		t.conflicts.recordSeeds(seeds)
		c.db.hnswOnPutSeedsLocked(statement.Table(), t, seeds)
		c.db.sidecarsOnPutSeedsLocked(statement.Table(), t, seeds)
	}
	if mutationErr != nil {
		return nil, mutationErr
	}
	return result{affected: int64(len(seeds))}, nil
}

func (c *conn) matchingKeysLocked(
	ctx context.Context,
	statement *query.DMLStatement,
	args []any,
	t *table,
	limits durable.Options,
	valueBytes int,
) ([]string, error) {
	window, err := newMutationWindow(
		statement, args, t.meta.PrimaryKey, limits.MaxBatchDocuments)
	if err != nil {
		return nil, err
	}
	if window.limited && window.limit == 0 {
		c.matchKeys = c.matchKeys[:0]
		return c.matchKeys, nil
	}
	budget := mutationMatchBudget{
		table:        statement.Table(),
		maxDocuments: limits.MaxBatchDocuments,
		maxBytes:     limits.MaxBatchBytes,
		valueBytes:   valueBytes,
	}
	var where *sqlast.Expr
	switch statement.Tree().Kind {
	case sqlast.KindUpdate:
		if statement.Tree().Update.Filter != nil {
			where = statement.Tree().Update.Filter.Where
		}
	case sqlast.KindDelete:
		if statement.Tree().Delete.Filter != nil {
			where = statement.Tree().Delete.Filter.Where
		}
	}
	var keys []string
	var point bool
	if len(t.primaries) <= 1 {
		keys, point, err = primaryPredicateKeys(
			where, t.meta.PrimaryKey, args, c.pointKeys,
			limits.MaxKeyBytes)
		c.pointKeys = keys
	}
	if point || err != nil {
		if err != nil {
			return nil, err
		}
		if t.collection == nil {
			clear(keys)
			c.pointKeys = keys[:0]
			return c.pointKeys, nil
		}
		present := keys[:0]
		selector := newMutationKeySelector(window, limits.MaxBatchDocuments)
		selector.keys = c.matchKeys[:0]
		cancellable := ctx.Done() != nil
		for _, key := range keys {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
			}
			var found bool
			if t.isColumnar() {
				found, err = hasColumnarKeyInTable(t.collection, byteview.Bytes(key))
			} else {
				found, err = t.collection.ContainsKey(byteview.Bytes(key))
			}
			if err != nil {
				return nil, err
			}
			if found {
				if window.limited {
					selector.add(key)
				} else {
					if err := budget.admit(len(key)); err != nil {
						return nil, err
					}
					present = append(present, key)
				}
			}
		}
		clear(keys[len(present):])
		c.pointKeys = present
		if !window.limited {
			return present, nil
		}
		if err := admitMutationSelection(&budget, selector.keys); err != nil {
			return nil, err
		}
		c.matchKeys = selector.keys
		return c.matchKeys, nil
	}

	clear(c.matchKeys)
	keys = c.matchKeys[:0]
	selector := newMutationKeySelector(window, limits.MaxBatchDocuments)
	selector.keys = keys
	filter, err := statement.Filter(&c.exec, args, func(key, _ []byte) error {
		if window.limited {
			selector.add(string(key))
			return nil
		}
		if err := budget.admit(len(key)); err != nil {
			return err
		}
		keys = append(keys, string(key))
		return nil
	})
	if err != nil {
		return nil, err
	}
	if t.collection == nil {
		if err := filter.Done(); err != nil {
			return nil, err
		}
		if window.limited {
			if err := admitMutationSelection(&budget, selector.keys); err != nil {
				return nil, err
			}
			c.matchKeys = selector.keys
			return c.matchKeys, nil
		}
		c.matchKeys = keys
		return keys, nil
	}
	if err := t.collection.SnapshotInto(&c.insertSnapshot); err != nil {
		return nil, err
	}
	defer c.insertSnapshot.Close()
	if err := rangeTableSnapshotRaw(t, &c.insertSnapshot, limits.MaxKeyBytes, func(key, document []byte) error {
		return filter.Add(key, document)
	}); err != nil {
		return nil, err
	}
	_ = c.insertSnapshot.Close()
	if err := filter.Done(); err != nil {
		return nil, err
	}
	if window.limited {
		if err := admitMutationSelection(&budget, selector.keys); err != nil {
			return nil, err
		}
		c.matchKeys = selector.keys
		return c.matchKeys, nil
	}
	c.matchKeys = keys
	return keys, nil
}

func admitMutationSelection(
	budget *mutationMatchBudget,
	keys []string,
) error {
	for _, key := range keys {
		if err := budget.admit(len(key)); err != nil {
			return err
		}
	}
	return nil
}

// mutationMatchBudget bounds the result of a filtered UPDATE or DELETE while
// the table is still being scanned. The durable batch has the same limits, but
// discovering them only after retaining every matching key would let a
// statement that must fail grow memory with table cardinality.
type mutationMatchBudget struct {
	table        string
	documents    int
	maxDocuments int
	bytes        int
	maxBytes     int
	valueBytes   int
}

func (b *mutationMatchBudget) admit(keyBytes int) error {
	if b.documents >= b.maxDocuments {
		return fmt.Errorf(
			"vibedb: statement matches more than %d documents in table %q: %w",
			b.maxDocuments, b.table, durable.ErrBatchTooLarge,
		)
	}
	if keyBytes > b.maxBytes-b.bytes ||
		b.valueBytes > b.maxBytes-b.bytes-keyBytes {
		return fmt.Errorf(
			"vibedb: statement exceeds the %d-byte mutation batch limit for table %q: %w",
			b.maxBytes, b.table, durable.ErrBatchTooLarge,
		)
	}
	b.documents++
	b.bytes += keyBytes + b.valueBytes
	return nil
}
