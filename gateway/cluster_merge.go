package gateway

import (
	"bytes"
	"context"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// runMerge runs a MERGE inside the caller's savepoint. The source and the
// target are read once, before the first row is written.
func (s *DistributedTxSession) runMerge(
	ctx context.Context, snap *Snapshot, plan *preparedMergePlan, args []any, execOpts query.ExecOptions,
) (stats mergeExecStats, err error) {
	table := plan.merge.TargetTable
	constraints := snap.declaredTableConstraints(table)
	base, cascades, outer := s.batch, len(s.cascades), s.statement
	s.statement = nil
	defer func() {
		s.statement = outer
		s.dropCascades(cascades)
		for s.batch != base {
			popTransitionBatch(&s.batch)
		}
	}()
	triggers := clusterTriggers{Table: constraints}
	if constraints.HasRowActions() {
		e := s.borrowTriggerEmitter(ctx, snap)
		defer e.release()
		triggers.Engine = e
		plan.merge.Events(func(event sqlast.TriggerEvent) {
			triggers.Add(event, constraints.HasStatementTriggers(event))
		})
		// As in PostgreSQL, BEFORE STATEMENT triggers fire ahead of the
		// source's first read.
		if err := triggers.Before(ctx); err != nil {
			return stats, err
		}
		s.statement = &triggers
	}

	target, err := s.collectTableRows(ctx, snap, table)
	if err != nil {
		return stats, err
	}
	rows, err := s.mergeSourceRows(ctx, snap, plan, target, args, execOpts)
	if err != nil {
		return stats, err
	}
	pkPointers, _, maxDocBytes := tableMetaFromSnapshot(snap, table)
	keys, err := borrowRowKey(pkPointers)
	if err != nil {
		return stats, err
	}
	defer releaseRowKey(keys)
	writer, err := newClusterTable(s, snap, table)
	if err != nil {
		return stats, err
	}
	source := driver.MergeSource{
		Plan: plan.shared, Args: args, Rows: rows, Exec: execOpts, Canonical: true,
		Target: func(visit func(key, doc []byte) error) error {
			for i := range target {
				if err := visit([]byte(target[i].contractKey()), target[i].doc); err != nil {
					return err
				}
			}
			return nil
		},
		Key: func(dst, doc, _ []byte) ([]byte, error) { return keys.Append(dst, doc, math.MaxInt) },
	}
	source.Into(constraints, sqlExprEnv(ctx, s.executor.clusterIDGen()), maxDocBytes)

	var log stmt.Log
	defer func() { err = errors.Join(err, log.Close()) }()
	foreign := mergeForeignKeys{
		s: s, snap: snap, table: table,
		child: len(constraints.ForeignKeys()) != 0, parent: len(snap.referencingForeignKeys(table)) != 0,
	}
	if foreign.child || foreign.parent {
		log.Readers = append(log.Readers, &foreign)
	}
	if triggers.Engine != nil {
		log.Readers = append(log.Readers, &triggers)
	}
	var returned mergeReturned
	if plan.merge.Returning != nil {
		log.Readers = append(log.Readers, &returned)
	}
	to := stmt.Target{Writer: writer}
	if len(log.Readers) != 0 {
		to.After = []stmt.After{&log}
	}
	var write stmt.Write
	if stats.affected, err = write.Run(ctx, &source, to); err != nil {
		if errors.Is(err, tableaccess.ErrKeyExists) {
			err = driver.ErrDuplicatePrimaryKey
		}
		return mergeExecStats{}, err
	}
	if err = s.finishCascades(ctx, cascades); err != nil {
		return mergeExecStats{}, err
	}
	stats.inserted, stats.updated, stats.deleted = source.Inserted, source.Updated, source.Deleted
	stats.returningDocs = returned.docs
	return stats, nil
}

// contractKey is the row's key in the table access contract.
func (r *distributedCandidateRow) contractKey() string { return r.pk[1:] }

// mergeForeignKeys checks and carries out the foreign keys of the rows a
// MERGE wrote.
type mergeForeignKeys struct {
	s             *DistributedTxSession
	snap          *Snapshot
	table         string
	child, parent bool // the table refers to others; others refer to it

	written tableaccess.Changes
}

func (f *mergeForeignKeys) Changed(_ context.Context, c *tableaccess.Changes) error {
	for i := range c.Len() {
		switch c.Kind(i) {
		case tableaccess.Insert:
			if f.child {
				_, doc := c.New(i)
				f.written.Insert(nil, bytes.Clone(doc))
			}
		case tableaccess.Update:
			_, old := c.Old(i)
			_, doc := c.New(i)
			f.written.Update(nil, bytes.Clone(old), nil, bytes.Clone(doc))
		case tableaccess.Delete:
			if f.parent {
				_, old := c.Old(i)
				f.written.Delete(nil, bytes.Clone(old))
			}
		}
	}
	return nil
}

func (f *mergeForeignKeys) Done(ctx context.Context) error {
	return f.s.enforceForeignKeys(ctx, f.snap, f.table, &f.written)
}

// mergeReturned collects the rows RETURNING shows: the new row, or the old
// one of a DELETE.
type mergeReturned struct{ docs [][]byte }

func (r *mergeReturned) Changed(_ context.Context, c *tableaccess.Changes) error {
	for i := range c.Len() {
		_, doc := c.New(i)
		if c.Kind(i) == tableaccess.Delete {
			_, doc = c.Old(i)
		}
		r.docs = append(r.docs, bytes.Clone(doc))
	}
	return nil
}

func (r *mergeReturned) Done(context.Context) error { return nil }

// mergeSourceRows reads the source's rows.
func (s *DistributedTxSession) mergeSourceRows(
	ctx context.Context, snap *Snapshot, plan *preparedMergePlan, target []distributedCandidateRow,
	args []any, execOpts query.ExecOptions,
) ([][]byte, error) {
	m := plan.merge
	if m.SourceTable != "" && !plan.sourceIsView {
		rows := target
		if m.SourceTable != m.TargetTable {
			var err error
			if rows, err = s.collectTableRows(ctx, snap, m.SourceTable); err != nil {
				return nil, err
			}
		}
		docs := make([][]byte, len(rows))
		if len(m.SourceColumns) == 0 {
			for i := range rows {
				docs[i] = rows[i].doc
			}
			return docs, nil
		}
		var total int
		for i := range rows {
			total += len(rows[i].doc) + 32
		}
		arena := make([]byte, 0, total)
		var renameBuf []byte
		for i := range rows {
			var err error
			if renameBuf, err = driver.RenameMergeSourceInto(renameBuf, rows[i].doc, plan.sourceColumns, m.SourceColumns); err != nil {
				return nil, err
			}
			start := len(arena)
			arena = append(arena, renameBuf...)
			docs[i] = arena[start:]
		}
		return docs, nil
	}
	args = args[m.SourceParamBase : m.SourceParamBase+m.SourceParamCount]
	if plan.sourceLocal {
		exec := &query.Exec{Options: execOpts}
		defer exec.Release()
		cursor, err := plan.sourceCompiled.RunInto(exec, query.Source{}, args)
		if err != nil {
			return nil, err
		}
		return driver.MergeSourceRows(&cursor, plan.sourceCompiled.Columns(), m.SourceColumns)
	}
	cursor, release, err := s.QueryPrepared(ctx, plan.sourceCompiled, plan.sourceTree, args, execOpts)
	if err != nil {
		return nil, err
	}
	docs, err := driver.MergeSourceRows(&cursor, plan.sourceCompiled.Columns(), m.SourceColumns)
	if release != nil {
		err = errors.Join(err, release())
	}
	return docs, err
}
