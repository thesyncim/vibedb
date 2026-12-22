package gateway

import (
	"bytes"
	"context"
	"slices"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

func (s *DistributedTxSession) execDeleteRows(
	ctx context.Context,
	snap *Snapshot,
	parsed *sqlast.Statement,
	text string,
	args []any,
	constraints *driver.ClusterTableConstraints,
	aggregate *driver.TransitionAggregates,
) (driver.Result, [][]byte, error) {
	del := parsed.Delete
	if del == nil {
		return driver.Result{}, nil, ErrPlanParameters
	}
	table := parsed.Table()
	pkPointers, pkCols, maxDocBytes := s.tableMeta(snap, table)

	globalIndexes, err := compileTableGlobalIndexes(snap, table)
	if err != nil {
		return driver.Result{}, nil, err
	}

	var (
		affected      int64
		returningDocs [][]byte
		deletedDocs   [][]byte
		gidxWS        GlobalIndexWorkspace
		wantReturning = parsed.ReturnsRows()
		actions       = constraints.HasDeleteTriggers()
		// Deleted images are kept only for the work that needs them after
		// the last row: foreign key actions, AFTER ROW triggers, RETURNING.
		keepDeleted = actions || len(snap.referencingForeignKeys(table)) != 0
	)
	remove := func(row distributedCandidateRow) error {
		if actions {
			if _, err := constraints.BeforeImages(nil, row.doc, sqlast.TriggerDelete, maxDocBytes); err != nil {
				return err
			}
		}
		if len(globalIndexes) > 0 {
			if err := s.stageGlobalIndexDelete(ctx, table, globalIndexes, row.doc, &gidxWS); err != nil {
				return err
			}
		}
		if err := s.txn.Delete(ctx, row.groupID, row.key); err != nil {
			return wrapDistributedTxError(err)
		}
		if keepDeleted || wantReturning {
			doc := bytes.Clone(row.doc)
			if keepDeleted {
				deletedDocs = append(deletedDocs, doc)
			}
			if wantReturning {
				returningDocs = append(returningDocs, doc)
			}
		}
		affected++
		return nil
	}
	deleteAll := func(matched []distributedCandidateRow, given bool) error {
		if len(globalIndexes) == 0 || len(matched) <= 1 {
			return applyInKeyOrder(matched, given, remove)
		}
		if !given {
			slices.SortFunc(matched, func(a, b distributedCandidateRow) int { return bytes.Compare(a.key, b.key) })
		}
		if actions {
			for i := range matched {
				if _, err := constraints.BeforeImages(nil, matched[i].doc, sqlast.TriggerDelete, maxDocBytes); err != nil {
					return err
				}
			}
		}
		if err := s.stageGlobalIndexDeletesBatch(ctx, table, globalIndexes, matched, &gidxWS); err != nil {
			return err
		}
		for i := range matched {
			row := matched[i]
			if err := s.txn.Delete(ctx, row.groupID, row.key); err != nil {
				return wrapDistributedTxError(err)
			}
			if keepDeleted || wantReturning {
				doc := bytes.Clone(row.doc)
				if keepDeleted {
					deletedDocs = append(deletedDocs, doc)
				}
				if wantReturning {
					returningDocs = append(returningDocs, doc)
				}
			}
			affected++
		}
		return nil
	}

	dml, err := query.PrepareParsedDML(text, parsed)
	if err != nil {
		return driver.Result{}, nil, err
	}
	defer dml.Release()
	if mutationNeedsSelect(dml, del.OrderBy, del.Limit) {
		matched, err := s.selectDistributedMutationCandidates(
			ctx, snap, table, pkPointers, text, del.Pos,
			del.Filter, del.OrderBy, del.Limit, args,
		)
		if err != nil {
			return driver.Result{}, nil, err
		}
		if err := deleteAll(matched, len(del.OrderBy) != 0 || del.Limit != nil); err != nil {
			return driver.Result{}, nil, err
		}
	} else {
		// Triggers, RETURNING, and batched global index deletes collect rows first.
		visit := remove
		var matched []distributedCandidateRow
		if actions || wantReturning || len(globalIndexes) > 0 {
			visit = func(row distributedCandidateRow) error {
				matched = append(matched, row.clone())
				return nil
			}
		}
		if err := s.forEachDMLTarget(ctx, snap, table, pkPointers, pkCols, del.Filter, dml, args, visit); err != nil {
			return driver.Result{}, nil, err
		}
		if err := deleteAll(matched, false); err != nil {
			return driver.Result{}, nil, err
		}
	}

	if len(deletedDocs) > 0 {
		var written tableaccess.Changes
		for _, doc := range deletedDocs {
			written.Delete(nil, doc)
		}
		if err := s.enforceForeignKeys(ctx, snap, table, &written); err != nil {
			return driver.Result{}, nil, err
		}
	}
	if actions {
		for _, doc := range deletedDocs {
			if err := s.observeAfterTriggerImages(ctx, snap, constraints, nil, doc, sqlast.TriggerDelete, aggregate); err != nil {
				return driver.Result{}, nil, err
			}
		}
	}
	return driver.Result{RowsAffected: affected}, returningDocs, nil
}
