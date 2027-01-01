package driver

import (
	"context"
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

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
	where := mutationWhereExpr(statement.Tree())
	keys, point, err := primaryPredicateKeys(
		where, state.rowKeyPath(), args, c.pointKeys,
		state.limits.MaxKeyBytes)
	c.pointKeys = keys
	if !point && err == nil && state.rowKeyPath() == "" &&
		state.incarnation != nil && state.incarnation.meta != nil &&
		len(state.incarnation.meta.PrimaryKeys) > 1 &&
		isCompositePKEqPredicate(where, state.incarnation.meta.PrimaryKeys) {
		if prog := compileCompositePrimaryRangeProgram(where, state.incarnation.meta.PrimaryKeys); prog != nil && prog.exactPoint {
			binding, eligible, empty, bindErr := c.bindCompositePrimaryRangeProgram(prog, args, state.limits.MaxKeyBytes)
			if bindErr != nil {
				return nil, bindErr
			}
			if empty {
				c.matchKeys = c.matchKeys[:0]
				return c.matchKeys, nil
			}
			if eligible {
				keys = append(c.pointKeys[:0], string(binding.lower))
				c.pointKeys = keys
				point = true
			}
		}
	}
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
			scratch, found, err = state.appendRawRead(scratch[:0], key)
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
		out, err := c.finishMatchKeys(window, &selector, &budget, present)
		if window.limited {
			c.matchKeys = out
		}
		return out, err
	}

	clear(c.matchKeys)
	keys = c.matchKeys[:0]
	selector := newMutationKeySelector(window, state.limits.MaxBatchDocuments)
	selector.keys = keys
	var chunk []byte
	filter, err := statement.Filter(&c.exec, args, func(key, _ []byte) error {
		if cap(chunk)-len(chunk) < len(key) {
			chunk = make([]byte, 0, max(64, 2*cap(chunk), len(key)))
		}
		start := len(chunk)
		chunk = append(chunk, key...)
		owned := byteview.String(chunk[start:])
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
	if state.livePointCut {
		if err := state.ensureMaterializedSnapshot(); err != nil {
			return nil, err
		}
	}
	if state.snapshot != nil && !state.truncated {
		if err := c.rangeMutationRows(state.incarnation, state.snapshot, where, args, state.limits.MaxKeyBytes, filter, func(key, document []byte) error {
			if state.readWriteHas(byteview.String(key)) {
				return nil // below, as an index names rows by their old values
			}
			return filter.Add(key, document)
		}); err != nil {
			return nil, err
		}
	}
	for wi := range state.readWriteCount() {
		key, mutation := state.readWriteAt(wi)
		if mutation.Remove {
			continue
		}
		if err := filter.Add(byteview.Bytes(key), mutation.Document()); err != nil {
			return nil, err
		}
	}
	if err := filter.Done(); err != nil {
		return nil, err
	}
	out, err := c.finishMatchKeys(window, &selector, &budget, keys)
	c.matchKeys = out
	return out, err
}

func (c *conn) finishMatchKeys(window mutationWindow, selector *mutationKeySelector, budget *transactionMatchBudget, keys []string) ([]string, error) {
	if window.limited {
		if err := budget.admitSelection(selector.keys); err != nil {
			return nil, err
		}
		return selector.keys, nil
	}
	sortMutationKeys(keys)
	return keys, nil
}

func (budget *transactionMatchBudget) admitSelection(keys []string) error {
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
		nextBytes -= len(key) + len(previous.Document())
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

func mutationWhereExpr(tree *sqlast.Statement) *sqlast.Expr {
	switch tree.Kind {
	case sqlast.KindUpdate:
		if tree.Update.Filter != nil {
			return tree.Update.Filter.Where
		}
	case sqlast.KindDelete:
		if tree.Delete.Filter != nil {
			return tree.Delete.Filter.Where
		}
	}
	return nil
}
