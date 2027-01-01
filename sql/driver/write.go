package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"math"
	"unicode/utf8"
	"unsafe"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/rowkey"
	"github.com/thesyncim/vibedb/query"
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
	if flag := c.exec.Options.Cancel; flag != nil &&
		(flag != &c.requestCancel.local || !flag.ObservesDone(ctx.Done())) && ctx != &c.mutationCtx {
		// The connection runs one statement at a time. Even when another
		// client runs our write, runTurn joins it before we detach ctx.
		if c.mutationCtx.Context == nil {
			c.mutationCtx = cooperativeContext{ctx, flag}
			defer func() { c.mutationCtx = cooperativeContext{} }()
			ctx = &c.mutationCtx
		} else {
			ctx = withCooperativeCancellation(ctx, flag)
		}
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
			if handled, pres, perr := c.execPartitionedAutocommit(ctx, statement, args, prepared, nil, nil); handled {
				return pres, perr
			}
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
				t, ok := d.tables.find(alt.Table)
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

// mutationReturningCoreContext executes a mutation and materializes its RETURNING
// projection before publication. A projection or result-budget failure leaves
// storage untouched, and the successful path performs no storage reread for
// INSERT and UPDATE. DELETE captures the old documents before removing them.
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
		if handled, _, perr := c.execPartitionedAutocommit(ctx, statement, args, prepared, returning, &cursor); handled {
			return cursor, perr
		}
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

func (t *table) mutationLimits() (durable.Options, error) {
	if t.collection != nil {
		return durable.Options{
			MaxKeyBytes:       t.collection.MaxKeyBytes(),
			MaxDocumentBytes:  t.collection.MaxDocumentBytes(),
			MaxBatchDocuments: t.collection.MaxBatchDocuments(),
			MaxBatchBytes:     t.collection.MaxBatchBytes(),
		}, nil
	}
	return durable.NormalizeOptions(t.durableOptions())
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
		case *[]byte:
			if value == nil {
				return nil, nil
			}
			if validateUTF8 && !utf8.Valid(*value) {
				return nil, errors.New(
					"vibedb: a flat INSERT string must be valid UTF-8")
			}
			return *value, nil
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
		if operand.Text == "null" && meta.isJSONColumn(column) {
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

func (t *table) appendDocumentKey(dst []byte, document []byte, maxKeyBytes int) ([]byte, error) {
	if len(t.primaries) <= 1 {
		out, _, err := appendDocumentKey(dst, document, t.meta.PrimaryKey, t.primary, maxKeyBytes)
		return out, err
	}
	for i, cp := range t.primaries {
		var err error
		dst, _, err = appendDocumentKey(dst, document, t.meta.PrimaryKeys[i], cp, maxKeyBytes-len(dst))
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func (t *table) documentKey(document []byte, maxKeyBytes int) (string, error) {
	var scratch [128]byte
	buf, err := t.appendDocumentKey(scratch[:0], document, maxKeyBytes)
	if err != nil {
		return "", err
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
	// A wider scalar needs no additional entries. Use byte length only
	// when reserving a new tape or after the parser reports a full one.
	seed := len(document)/8 + 8
	if cap(*tape) == 0 {
		*tape = make([]vibejson.IndexEntry, seed)
	}
	limit := len(document) + 2
	for {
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
		need := min(max(seed, 2*cap(*tape)), limit)
		*tape = make([]vibejson.IndexEntry, need)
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
