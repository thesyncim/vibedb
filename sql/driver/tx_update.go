package driver

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// stageUpdate stages the new version of every row an UPDATE selects.
func (t *tx) stageUpdate(ctx context.Context, m *txStatement, args []any) error {
	statement, state, limits := m.statement, m.state, m.limits
	tableName, actionMeta, event := m.tableName, m.actionMeta, m.event
	after := m.triggers.afterRows
	assignments := statement.Tree().Update.Assignments
	if len(assignments) != 0 {
		if err := validateDeclaredColumnAssignments(
			tableName, state.incarnation.meta, assignments,
		); err != nil {
			return err
		}
		if err := validateColumnAssignmentBindings(assignments, args); err != nil {
			return err
		}
		if err := statement.ValidateUpdateExpressionBindings(args); err != nil {
			return err
		}
		if err := t.conn.routeDelete(statement, args); err != nil {
			return err
		}
		keys, err := t.conn.matchingKeysTransaction(
			ctx, t, statement, args, state, 0,
		)
		if err != nil {
			return err
		}
		if err := t.consumePrimaryMutationGuard(tableName, keys); err != nil {
			return err
		}
		scratch := t.conn.pointRaw[:0]
		cancellable := contextCanCancel(ctx)
		prospectiveBytes := state.stagedBytes
		peakBytes := max(state.highWaterBytes, prospectiveBytes)
		var (
			moveLive  map[string]bool
			moveProbe []byte
		)
		for _, key := range keys {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					t.conn.pointRaw = scratch
					return err
				}
			}
			var found bool
			scratch, found, err = state.appendRaw(scratch[:0], key)
			if err != nil {
				t.conn.pointRaw = scratch
				return err
			}
			if !found {
				t.conn.pointRaw = scratch
				return ErrTransactionConflict
			}
			var updateMeta *tableMeta
			if state.incarnation != nil {
				updateMeta = state.incarnation.meta
			}
			document, err := materializeColumnAssignmentsWithMeta(
				statement, &t.conn.exec, scratch, assignments, args,
				limits.MaxDocumentBytes, updateMeta, t.conn.exprEnv(&t.conn.seqSession),
			)
			if err != nil {
				t.conn.pointRaw = scratch
				return err
			}
			if actionMeta != nil {
				if after {
					if err := m.prior.add(scratch, limits.MaxBatchBytes); err != nil {
						return err
					}
				}
				document, err = rewriteTriggerImagesInto(nil, actionMeta, document, scratch, event, limits.MaxDocumentBytes)
				if err != nil {
					return err
				}
			}
			if updateMeta != nil {
				if t.conn.db != nil {
					document, err = applyGeneratedColumnsWithRuntime(document, updateMeta, limits.MaxDocumentBytes, false, t.conn.db.extensions, t.conn.db.wasmFuncs)
				} else {
					document, err = applyGeneratedColumns(document, updateMeta, limits.MaxDocumentBytes, false)
				}
				if err != nil {
					t.conn.pointRaw = scratch
					return err
				}
			}
			if err := validateDocument(
				state.schema, document, limits.MaxDocumentBytes,
				&state.validationTape,
			); err != nil {
				t.conn.pointRaw = scratch
				return err
			}
			if state.incarnation != nil && state.incarnation.meta != nil {
				if err := validateAfterBeforeRow(state.incarnation.meta, document, t.conn.sqlClock()); err != nil {
					t.conn.pointRaw = scratch
					return err
				}
			}
			if err := t.conn.routeUpdate(statement, args, document); err != nil {
				t.conn.pointRaw = scratch
				return err
			}
			if !isSyntheticRowID(state.primaryKey) {
				var newKey string
				if state.incarnation != nil {
					newKey, err = tableDocumentKey(state.incarnation, document, limits.MaxKeyBytes)
				} else {
					newKey, err = documentKey(
						document, state.primaryKey, state.primary,
						limits.MaxKeyBytes,
					)
				}
				if err != nil {
					t.conn.pointRaw = scratch
					return err
				}
				if key != newKey {
					// The row moves to newKey. Like PostgreSQL's immediate
					// primary-key check, rows move in scan order and a new
					// key still live at that point is a duplicate.
					if moveLive == nil {
						moveLive = make(map[string]bool, 4)
					}
					moveLive[key] = false
					live, tracked := moveLive[newKey]
					if !tracked {
						var found bool
						moveProbe, found, err = state.appendRaw(moveProbe[:0], newKey)
						if err != nil {
							t.conn.pointRaw = scratch
							return err
						}
						live = found
					}
					if live {
						t.conn.pointRaw = scratch
						return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, newKey)
					}
					newKey = strings.Clone(newKey)
					moveLive[newKey] = true
					prospectiveBytes += len(newKey) + len(document)
					peakBytes = max(peakBytes, prospectiveBytes)
					if peakBytes > limits.MaxBatchBytes {
						t.conn.pointRaw = scratch
						return fmt.Errorf(
							"%w: UPDATE would stage %d key/document bytes for table %q, limit %d: %w",
							ErrTransactionTooLarge, peakBytes, tableName,
							limits.MaxBatchBytes, durable.ErrBatchTooLarge,
						)
					}
					m.moved = append(m.moved, txRowMove{index: len(m.staged), from: key})
					m.staged = append(m.staged, stagedTxMutation{key: newKey, document: document})
					continue
				}
			}
			if previous, ok := state.writes.get(key); ok {
				prospectiveBytes -= len(key) + len(previous.document())
			}
			if len(key) > limits.MaxBatchBytes-prospectiveBytes ||
				len(document) > limits.MaxBatchBytes-prospectiveBytes-len(key) {
				t.conn.pointRaw = scratch
				return fmt.Errorf(
					"%w: UPDATE would stage more than %d key/document bytes for table %q: %w",
					ErrTransactionTooLarge, limits.MaxBatchBytes, tableName,
					durable.ErrBatchTooLarge,
				)
			}
			prospectiveBytes += len(key) + len(document)
			peakBytes = max(peakBytes, prospectiveBytes)
			if peakBytes > limits.MaxBatchBytes {
				t.conn.pointRaw = scratch
				return fmt.Errorf(
					"%w: UPDATE would stage %d key/document bytes for table %q, limit %d: %w",
					ErrTransactionTooLarge, peakBytes, tableName,
					limits.MaxBatchBytes, durable.ErrBatchTooLarge,
				)
			}
			m.staged = append(m.staged, stagedTxMutation{
				key: key, document: document,
			})
		}
		t.conn.pointRaw = scratch
		return nil
	}
	document, err := operandDocument(
		statement, statement.Tree().Update.Doc, args)
	if err != nil {
		return err
	}
	if state.incarnation != nil && state.incarnation.meta != nil {
		if t.conn.db != nil {
			document, err = applyGeneratedColumnsWithRuntime(document, state.incarnation.meta, limits.MaxDocumentBytes, false, t.conn.db.extensions, t.conn.db.wasmFuncs)
		} else {
			document, err = applyGeneratedColumns(document, state.incarnation.meta, limits.MaxDocumentBytes, false)
		}
		if err != nil {
			return err
		}
	}
	if len(document) > limits.MaxDocumentBytes {
		return durable.ErrDocumentTooLarge
	}
	if err := t.conn.routeUpdate(statement, args, document); err != nil {
		return err
	}
	keys, err := t.conn.matchingKeysTransaction(
		ctx, t, statement, args, state, len(document))
	if err != nil {
		return err
	}
	if err := t.consumePrimaryMutationGuard(tableName, keys); err != nil {
		return err
	}
	if actionMeta != nil {
		for _, key := range keys {
			old, err := t.conn.triggerOld(state, key)
			if err != nil {
				return err
			}
			if after {
				if err := m.prior.add(old, limits.MaxBatchBytes); err != nil {
					return err
				}
			}
			rewritten, err := rewriteTriggerImagesInto(nil, actionMeta, document, old, event, limits.MaxDocumentBytes)
			if err != nil {
				return err
			}
			if err := validateDocument(state.schema, rewritten, limits.MaxDocumentBytes, &state.validationTape); err != nil {
				return err
			}
			if err := validateAfterBeforeRow(actionMeta, rewritten, t.conn.sqlClock()); err != nil {
				return err
			}
			if err := t.conn.routeUpdate(statement, args, rewritten); err != nil {
				return err
			}
			if !isSyntheticRowID(state.primaryKey) {
				newKey, err := tableDocumentKey(state.incarnation, rewritten, limits.MaxKeyBytes)
				if err != nil {
					return err
				}
				if key != newKey {
					return ErrUpdatePrimaryKey
				}
			}
			m.staged = append(m.staged, stagedTxMutation{key: key, document: rewritten})
		}
		return nil
	}
	if len(keys) != 0 {
		if err := validateDocument(
			state.schema, document, limits.MaxDocumentBytes,
			&state.validationTape,
		); err != nil {
			return err
		}
	}
	if len(keys) > 0 && state.incarnation != nil {
		if err := validateAfterBeforeRow(state.incarnation.meta, document, t.conn.sqlClock()); err != nil {
			return err
		}
	}
	if !isSyntheticRowID(state.primaryKey) {
		var newKey string
		if state.incarnation != nil {
			newKey, err = tableDocumentKey(state.incarnation, document, limits.MaxKeyBytes)
		} else {
			newKey, err = documentKey(
				document, state.primaryKey, state.primary, limits.MaxKeyBytes,
			)
		}
		if err != nil {
			return err
		}
		for _, key := range keys {
			if key != newKey {
				return errors.New("vibedb: UPDATE cannot change a document's primary key")
			}
		}
	}
	for _, key := range keys {
		m.staged = append(m.staged, stagedTxMutation{key: key, document: document})
	}
	return nil
}

// matchingKeysTransaction evaluates a DML predicate directly over the BEGIN
// snapshot plus the bounded pending overlay. Primary-key predicates stay
// point reads; every other predicate streams the merged view once. No heap
// table proportional to the base table is built.
func (c *conn) matchingKeysTransaction(
	ctx context.Context,
	transaction *tx,
	statement *query.DMLStatement,
	args []any,
	state *txTable,
	valueBytes int,
) ([]string, error) {
	window, err := newMutationWindow(
		statement, args, state.primaryKey, state.limits.MaxBatchDocuments)
	if err != nil {
		return nil, err
	}
	if window.limited && window.limit == 0 {
		c.matchKeys = c.matchKeys[:0]
		return c.matchKeys, nil
	}
	budget := transactionMatchBudget{
		table:      statement.Table(),
		state:      state,
		valueBytes: valueBytes,
		distinct:   state.writes.count(),
		bytes:      state.stagedBytes,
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
	keys, point, err := primaryPredicateKeys(
		where, state.primaryKey, args, c.pointKeys,
		state.limits.MaxKeyBytes)
	c.pointKeys = keys
	if point || err != nil {
		if err != nil {
			return nil, err
		}
		transaction.trackSerializablePointReads(state, keys)
		present := keys[:0]
		selector := newMutationKeySelector(window, state.limits.MaxBatchDocuments)
		selector.keys = c.matchKeys[:0]
		scratch := c.pointRaw[:0]
		cancellable := ctx.Done() != nil
		for _, key := range keys {
			if cancellable {
				if err := contextCheckpoint(ctx); err != nil {
					c.pointRaw = scratch
					return nil, err
				}
			}
			var found bool
			scratch, found, err = state.appendRaw(scratch[:0], key)
			if err != nil {
				c.pointRaw = scratch
				return nil, err
			}
			if found {
				if window.limited {
					selector.add(key)
				} else {
					if err := budget.admit(key); err != nil {
						c.pointRaw = scratch
						return nil, err
					}
					present = append(present, key)
				}
			}
		}
		clear(keys[len(present):])
		c.pointRaw = scratch
		c.pointKeys = present
		if !window.limited {
			sortMutationKeys(present)
			return present, nil
		}
		if err := admitTransactionSelection(&budget, selector.keys); err != nil {
			return nil, err
		}
		c.matchKeys = selector.keys
		return c.matchKeys, nil
	}

	clear(c.matchKeys)
	keys = c.matchKeys[:0]
	selector := newMutationKeySelector(window, state.limits.MaxBatchDocuments)
	selector.keys = keys
	filter, err := statement.Filter(&c.exec, args, func(key, _ []byte) error {
		owned := string(key)
		if window.limited {
			selector.add(owned)
			return nil
		}
		if err := budget.admit(owned); err != nil {
			return err
		}
		keys = append(keys, owned)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if state.snapshot != nil && !state.truncated {
		if err := rangeTableSnapshotRaw(state.incarnation, state.snapshot, state.limits.MaxKeyBytes, func(key, document []byte) error {
			if mutation, shadowed := state.writes.get(string(key)); shadowed {
				if mutation.remove {
					return nil
				}
				return filter.Add(key, mutation.document())
			}
			return filter.Add(key, document)
		}); err != nil {
			return nil, err
		}
	}
	for wi := range state.writes.count() {
		key, mutation := state.writes.at(wi)
		if (mutation.existed && !state.truncated) || mutation.remove {
			continue
		}
		if err := filter.Add(byteview.Bytes(key), mutation.document()); err != nil {
			return nil, err
		}
	}
	if err := filter.Done(); err != nil {
		return nil, err
	}
	if window.limited {
		if err := admitTransactionSelection(&budget, selector.keys); err != nil {
			return nil, err
		}
		c.matchKeys = selector.keys
		return c.matchKeys, nil
	}
	sortMutationKeys(keys)
	c.matchKeys = keys
	return keys, nil
}

func admitTransactionSelection(
	budget *transactionMatchBudget,
	keys []string,
) error {
	for _, key := range keys {
		if err := budget.admit(key); err != nil {
			return err
		}
	}
	return nil
}

// transactionMatchBudget applies the transaction's distinct-key and byte
// admission while a filtered mutation is still streaming its isolation cut.
// Existing pending entries are replacements rather than additional keys, and
// their prior value bytes stop counting exactly as they will in execMutation's
// final admission pass.
type transactionMatchBudget struct {
	table      string
	state      *txTable
	valueBytes int
	distinct   int
	bytes      int
}

func (b *transactionMatchBudget) admit(key string) error {
	limits := b.state.limits
	nextDistinct := b.distinct
	nextBytes := b.bytes
	if previous, present := b.state.writes.get(key); present {
		nextBytes -= len(key) + len(previous.document())
	} else {
		nextDistinct++
	}
	if nextDistinct > limits.MaxBatchDocuments {
		return fmt.Errorf(
			"%w: statement would bring table %q above %d distinct transaction keys: %w",
			ErrTransactionTooLarge, b.table, limits.MaxBatchDocuments,
			durable.ErrBatchTooLarge,
		)
	}
	if len(key) > limits.MaxBatchBytes-nextBytes ||
		b.valueBytes > limits.MaxBatchBytes-nextBytes-len(key) {
		return fmt.Errorf(
			"%w: statement would exceed the %d-byte transaction batch limit for table %q: %w",
			ErrTransactionTooLarge, limits.MaxBatchBytes, b.table,
			durable.ErrBatchTooLarge,
		)
	}
	b.distinct = nextDistinct
	b.bytes = nextBytes + len(key) + b.valueBytes
	return nil
}
