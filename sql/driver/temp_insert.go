package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func (c *conn) execInsertTemp(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (res sqldriver.Result, resultErr error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	tree := s.tree.Insert
	tbl, _, _ := c.temps.lookup(tree.Table)
	if tbl == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
	}
	limits := tempMutationLimits()
	seqProv := c.exprEnv()

	// Name resolution and conflict-action checks precede every trigger, as
	// PostgreSQL resolves them while planning.
	var arbiter compiledUniqueIndex
	target, targetErr := resolveInsertConflictTarget(s.mutation.SQL(), tree, tbl.meta)
	if targetErr != nil {
		return nil, targetErr
	}
	if target != nil {
		var err error
		arbiter, err = compileSingleUniqueIndex(target)
		if err != nil {
			return nil, err
		}
	} else if tbl.syntheticPK && (tree.ConflictTarget != nil || len(tree.ConflictTargets) > 0) {
		return nil, sqlast.NewFeatureNotSupportedError(s.mutation.SQL(), 0, "ON CONFLICT target requires a declared key")
	}
	conflictUpdate := tree.OnConflictUpdate
	if err := validateConflictAction(s.mutation, tbl.name, tbl.meta, args); err != nil {
		return nil, err
	}
	// The query reads the tables as the statement found them. Writes by a
	// BEFORE STATEMENT trigger, which runs before the scan, stay invisible
	// to it, as in PostgreSQL.
	var source query.Source
	if s.insertSource != nil {
		var err error
		if source, err = c.snapshotInsertSource(ctx, s.insertSource); err != nil {
			return nil, err
		}
	}

	c.temps.beforeWrite()
	actions := hasTriggerActions(tbl.meta)
	var triggers dmlTriggers
	if actions {
		meta := tbl.meta
		if s.transitionChild != nil {
			meta = s.transitionChild
		}
		triggers = newDMLTriggers(s, meta, sqlast.TriggerInsert, tree.OnConflictUpdate != nil)
	}
	after := triggers.afterRows
	statement := triggers.beforeStatement || triggers.afterStatement
	if actions {
		if (after || statement) && c.triggerDepth == 0 {
			tx, err := s.beginMemoryTrigger(ctx, tbl)
			if err != nil {
				return nil, err
			}
			defer func() { resultErr = c.finishMemoryTrigger(tx, resultErr) }()
		}
		if err := triggers.fireBefore(ctx); err != nil {
			return nil, err
		}
		// A BEFORE STATEMENT action may have written this table and
		// published a new version of it.
		if tbl, _, _ = c.temps.lookup(tree.Table); tbl == nil {
			return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
		}
	}

	if !actions && c.memory != nil && c.triggerDepth == 0 && returning == nil && s.insertSource == nil {
		if ok, err := s.insertColumns(ctx, tbl, args); err != nil {
			return nil, err
		} else if ok {
			if !c.inActiveTx() {
				c.temps.applyOnCommit()
			}
			return result{affected: int64(len(tree.Rows))}, nil
		}
	}
	if s.insertSource == nil && !tree.HasConflictAction() {
		affected, err := c.insertValuesMemory(ctx, s, tbl, args, &triggers, returning, returned)
		if err != nil {
			return nil, err
		}
		if !c.inActiveTx() && c.triggerDepth == 0 {
			c.temps.applyOnCommit()
		}
		return result{affected: affected}, nil
	}
	// Collect candidate documents from either INSERT ... SELECT or VALUES.
	var candidateDocs [][]byte
	if s.insertSource != nil {
		srcArgs := args
		if n := s.insertSource.statement.NumParams(); len(srcArgs) > n {
			srcArgs = srcArgs[:n]
		}
		srcCur, err := s.insertSource.statement.RunInto(&c.exec, source, srcArgs)
		if err != nil {
			return nil, err
		}

		rowIdx := 0
		for srcCur.Next() {
			var doc []byte
			if len(s.insertSource.fields) > 0 {
				doc = s.insertSource.appendRow(nil, &srcCur, limits.MaxDocumentBytes)
			} else {
				cell := srcCur.Cell(0)
				if cell.Kind() != query.TypeJSON {
					return nil, &query.InsertSelectShapeError{
						Pos: insertSelectOutputPosition(tree), Columns: 1,
						Type: cell.Kind(), Row: rowIdx,
					}
				}
				doc = append([]byte(nil), cell.Payload()...)
			}
			candidateDocs = append(candidateDocs, doc)
			rowIdx++
		}
	} else {
		var single [1][]byte
		candidateDocs = single[:0]
		if n := len(tree.Rows); n > 1 {
			if n <= maxRetainedInsertSeeds {
				c.temps.insertDocs = slices.Grow(c.temps.insertDocs[:0], n)
				candidateDocs = c.temps.insertDocs
				defer clear(candidateDocs[:n])
			} else {
				candidateDocs = make([][]byte, 0, n)
			}
		}
		c.flatInsertBuf = c.flatInsertBuf[:0]
		values := valuesInsert{
			rows:      newInsertRows(len(tree.Rows), tbl.meta, tbl.schema, tree.Overriding, seqProv, limits.MaxDocumentBytes, &c.insertTape),
			statement: s.mutation, insert: tree, args: args,
			rawValidated: c.argsRawValidated, documents: &c.flatInsertBuf,
		}
		for i := range tree.Rows {
			doc, err := values.encode(&tree.Rows[i])
			if err != nil {
				return nil, err
			}
			if cap(c.flatInsertBuf) > maxRetainedFlatInsertBuf {
				c.flatInsertBuf = nil
			}
			candidateDocs = append(candidateDocs, doc)
		}
	}

	// An append-only VALUES batch can roll back by removing its suffix.
	// All input expressions have already run. No other session can observe
	// these private rows. Cascades, updates and unique checks still stage
	// separately when an existing row might change.
	staged := tbl
	var fkKeys []string
	hasUnique := len(tbl.meta.Indexes) != 0 && tableHasUniqueIndexes(tbl.asTableWrapper())
	batch := len(candidateDocs) > 1
	stageRows := tbl.syntheticPK || hasUnique || returning != nil || batch && (conflictUpdate != nil || len(tbl.fks) != 0)
	plannedFK := len(tbl.fks) != 0 && (stageRows || conflictUpdate != nil || !tbl.directFKs()) ||
		tbl.incoming != 0 && conflictUpdate != nil
	published := false
	if plannedFK || stageRows {
		staged = tbl.cloneRows()
		// A successful staged statement replaces the live table. It may
		// fill the unused suffix, which the original never reads. Cascades
		// instead publish back into the original and need a separate tail.
		if !plannedFK {
			staged.rows.tail = tbl.rows.tail
		}
	} else if batch && tbl.rows.columns != nil {
		// The first ordinary row insert builds a separate directory and
		// leaves the column pages untouched. Restore the original layout on
		// error, including when a duplicate appears at the end of the batch.
		before := tbl.rows
		defer func() {
			if !published {
				before.unique = nil // it followed the rows being undone
				tbl.rows = before
			}
		}()
	} else if batch {
		before := tbl.rows.count
		defer func() {
			if !published {
				tbl.rows.rewind(before)
			}
		}()
	}
	var firstDoc [1][]byte
	returningDocs := firstDoc[:0]
	var firstRow [1]memoryTriggerRow
	afterRows := firstRow[:0]
	var batchSeen map[string]struct{}
	if batch && conflictUpdate != nil {
		batchSeen = make(map[string]struct{}, len(candidateDocs))
	}
	borrowInsertKey := staged == tbl && conflictUpdate == nil && len(staged.primaries) <= 1
	if borrowInsertKey {
		defer c.resetInsertKeyRaw()
	}
	affected := int64(0)
	var unique memoryUniqueProbe
	rows := newInsertRows(len(tree.Rows), staged.meta, staged.schema, tree.Overriding, seqProv, limits.MaxDocumentBytes, &c.insertTape)
	rows.image = &c.triggerScratch

	for _, rawDoc := range candidateDocs {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		doc, err := rows.rewrite(rawDoc)
		if err != nil {
			return nil, err
		}
		if err := rows.check(doc); err != nil {
			return nil, err
		}
		var key string
		if borrowInsertKey {
			// The lookup borrows the key buffer. Only a new row needs an owned key.
			var lookup string
			c.insertKeyRaw, lookup, err = appendDocumentKey(c.insertKeyRaw[:0], doc, staged.meta.PrimaryKey, staged.primary, limits.MaxKeyBytes)
			if err != nil {
				return nil, err
			}
			key = lookup
		} else {
			key, err = staged.documentKey(doc, limits.MaxKeyBytes)
		}
		if err != nil {
			return nil, err
		}
		if hasUnique {
			if err := unique.open(ctx, staged); err != nil {
				return nil, err
			}
		}
		if target != nil {
			matched, found, err := unique.lookup(arbiter.name, doc)
			if err != nil {
				return nil, err
			}
			if found {
				key = matched
			} else if staged.rows.contains(key) {
				// A secondary arbiter cannot suppress an unrelated primary violation.
				return nil, c.duplicateKey(key)
			}
		}
		if _, duplicate := batchSeen[key]; duplicate {
			return nil, ErrUpsertCardinality
		}
		if existing := staged.rows.get(key); existing != nil {
			if tree.OnConflictDoNothing {
				continue
			}
			if conflictUpdate != nil {
				updatedDoc, shouldUpdate, err := materializeConflictUpdateWithMeta(
					s.mutation, &c.exec, existing, doc, args, limits.MaxDocumentBytes, staged.meta, seqProv,
				)
				if err != nil {
					return nil, err
				}
				if !shouldUpdate {
					continue
				}
				updatedDoc, err = applyUpdateAssignmentDefaults(updatedDoc, conflictUpdate.Assignments, staged.meta, limits.MaxDocumentBytes, seqProv)
				if err != nil {
					return nil, err
				}
				if actions {
					// BEFORE UPDATE sees the existing row as OLD.
					updatedDoc, err = c.rewriteMemoryRow(staged.meta, updatedDoc, existing, sqlast.TriggerUpdate, limits.MaxDocumentBytes)
					if err != nil {
						return nil, err
					}
				}
				updatedDoc, err = applyGeneratedColumns(updatedDoc, staged.meta, limits.MaxDocumentBytes, false)
				if err != nil {
					return nil, err
				}
				if err := validateDocument(staged.schema, updatedDoc, limits.MaxDocumentBytes, &c.insertTape); err != nil {
					return nil, err
				}
				if err := validateAfterBeforeRow(staged.meta, updatedDoc, c.sqlClock()); err != nil {
					return nil, err
				}
				var old []byte
				if after {
					old = bytes.Clone(existing)
				}
				if !staged.syntheticPK {
					newKey, err := staged.documentKey(updatedDoc, limits.MaxKeyBytes)
					if err != nil {
						return nil, err
					}
					if newKey != key {
						return nil, fmt.Errorf("%w: conflict update changed key from %q to %q", ErrUpdatePrimaryKey, key, newKey)
					}
				}
				if hasUnique {
					if err := unique.add(staged.name, key, updatedDoc, existing); err != nil {
						return nil, err
					}
				}
				key, doc = staged.rows.put(key, updatedDoc)
				if batchSeen != nil {
					batchSeen[key] = struct{}{}
				}
				if plannedFK {
					fkKeys = append(fkKeys, key)
				}
				affected++
				if returning != nil {
					returningDocs = append(returningDocs, doc)
				}
				if after {
					afterRows = append(afterRows, memoryTriggerRow{doc: doc, old: old, event: sqlast.TriggerUpdate})
				}
				continue
			}
			return nil, c.duplicateKey(key)
		}

		// Secondary UNIQUE index check on ON CONFLICT DO NOTHING vs error.
		if !plannedFK && len(tbl.fks) > 0 {
			if err := c.temps.checkDirectFKs(tbl, doc); err != nil {
				return nil, err
			}
		}
		if hasUnique {
			if uqErr := unique.add(staged.name, key, doc, nil); uqErr != nil {
				if tree.OnConflictDoNothing && tree.ConflictTarget == nil && len(tree.ConflictTargets) == 0 {
					continue
				}
				return nil, uqErr
			}
		}
		key, docCopy := staged.rows.insert(key, doc)
		if plannedFK {
			fkKeys = append(fkKeys, key)
		} else if len(tbl.fks) > 0 {
			tbl.publishFKs(key)
		}
		if batchSeen != nil {
			batchSeen[key] = struct{}{}
		}
		affected++
		if returning != nil {
			returningDocs = append(returningDocs, docCopy)
		}
		if after {
			afterRows = append(afterRows, memoryTriggerRow{doc: docCopy, event: sqlast.TriggerInsert})
		}
	}

	if returning != nil {
		if returned == nil {
			return nil, errors.New("vibedb: internal RETURNING cursor is nil")
		}
		c.pointDocs.Reset()
		for _, doc := range returningDocs {
			if _, err := c.pointDocs.Append(doc); err != nil {
				return nil, err
			}
		}
		cursor, err := returning.RunInto(&c.exec, query.FromSegment(&c.pointDocs), nil)
		if err != nil {
			return nil, err
		}
		*returned = cursor
	}

	if plannedFK {
		plan := c.memoryFKPlan()
		defer plan.close()
		plan.triggerOwner = s
		var updates []fkRowUpdate
		for _, k := range fkKeys {
			old := tbl.rows.get(k)
			doc := staged.rows.get(k)
			plan.recordEdit(tbl.name, k, old, doc, false, old != nil)
			if old != nil {
				updates = append(updates, fkRowUpdate{oldDoc: old, newDoc: doc})
			}
		}
		if err := plan.stageMemoryRows(ctx, tbl, updates); err != nil {
			return nil, err
		}
		tbl.nextRowID = staged.nextRowID
	} else {
		c.temps.tables[tbl.name] = staged
	}
	published = true
	for _, row := range afterRows {
		if err := triggers.fireRow(ctx, row.doc, row.old, row.event); err != nil {
			return nil, err
		}
	}
	if actions {
		if err := triggers.fireAfter(ctx); err != nil {
			return nil, err
		}
	}
	if !c.inActiveTx() && c.triggerDepth == 0 {
		c.temps.applyOnCommit()
	}
	return result{affected: affected}, nil
}

// snapshotInsertSource captures the tables an INSERT ... SELECT reads from
// temporary tables, beside the transaction view of the durable ones. The
// returned source keeps that state while the statement's own triggers write.
func (c *conn) snapshotInsertSource(ctx context.Context, plan *insertSelectPlan) (query.Source, error) {
	deps := plan.dependencies
	if len(deps) == 0 && plan.tree != nil {
		deps = selectExecutablePhysicalDependencies(plan.tree)
	}
	if len(deps) == 0 {
		return query.Source{}, nil
	}
	tables, err := c.snapshotTables(ctx, deps, "")
	if err != nil {
		return query.Source{}, err
	}
	driving := plan.statement.Table()
	if driving == "" {
		driving = deps[0].name
	}
	return query.FromNamedSnapshots(tables, driving), nil
}

// execInsertPermFromTemp runs an INSERT into a durable table whose query
// reads temporary tables. It is the durable INSERT ... SELECT in every
// respect, conflict arbiter, conflict action, triggers and RETURNING
// included; only the query reads a snapshot taken before the statement's
// BEFORE STATEMENT triggers fire.
func (c *conn) execInsertPermFromTemp(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	if c.db == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, s.tree.Insert.Table)
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	if s.insertSource == nil {
		return nil, errors.New("vibedb: expected INSERT ... SELECT source")
	}
	if c.tx != nil {
		return c.execInsertPermFromTempTx(ctx, s, args, returning, returned)
	}
	tx, err := c.BeginTx(ctx, sqldriver.TxOptions{})
	if err != nil {
		return nil, err
	}
	res, err := c.execInsertPermFromTempTx(ctx, s, args, returning, returned)
	if err != nil {
		return nil, errors.Join(err, tx.Rollback())
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return res, nil
}

func (c *conn) execInsertPermFromTempTx(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
) (sqldriver.Result, error) {
	source, err := c.snapshotInsertSource(ctx, s.insertSource)
	if err != nil {
		return nil, err
	}
	plan := s.insertSource
	prev := plan.snapshot
	plan.snapshot = &source
	defer func() { plan.snapshot = prev }()
	res, handled, err := c.tx.tryExecExtendedMutationCore(ctx, s, args, returning, returned)
	if !handled {
		res, err = c.tx.execMutationCore(ctx, s.mutation, args, returning, returned, s)
	}
	return res, err
}
