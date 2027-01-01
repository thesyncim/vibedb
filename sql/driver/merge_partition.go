package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	dml "github.com/thesyncim/vibedb/pkg/stmt"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

func encodePartitionMergeKey(dst []byte, child string, key []byte) []byte {
	dst = append(dst, child...)
	dst = append(dst, 0)
	return append(dst, key...)
}

func decodePartitionMergeKey(composite []byte) (child string, key []byte, ok bool) {
	idx := bytes.IndexByte(composite, 0)
	if idx <= 0 {
		return "", nil, false
	}
	return string(composite[:idx]), composite[idx+1:], true
}

func allPartitionChildren(pm *tablePartitionMeta) []string {
	if pm == nil {
		return nil
	}
	children := make([]string, 0, len(pm.Children)+1)
	for i := range pm.Children {
		children = append(children, pm.Children[i].Name)
	}
	if pm.DefaultChild != "" {
		children = append(children, pm.DefaultChild)
	}
	return children
}

type partitionedTxMergeWriter struct {
	c *conn
	t *tx
}

func (w *partitionedTxMergeWriter) Apply(ctx context.Context, ch *tableaccess.Changes) (int, error) {
	env := w.c.exprEnv()
	for i := range ch.Len() {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return i, err
			}
		}
		rawOld, oldDoc := ch.Old(i)
		rawNew, newDoc := ch.New(i)
		switch ch.Kind(i) {
		case tableaccess.Delete:
			srcName, srcKey, ok := decodePartitionMergeKey(rawOld)
			if !ok {
				return i, errors.New("vibedb: invalid partitioned MERGE row key")
			}
			srcState, found := w.t.tables.find(srcName)
			if !found {
				return i, fmt.Errorf("%w: %q", ErrTableNotFound, srcName)
			}
			var one tableaccess.Changes
			one.Delete(srcKey, oldDoc)
			if err := w.c.applyTxMergeChanges(ctx, w.t, srcState, srcName, &one); err != nil {
				return i, err
			}
		case tableaccess.Insert:
			dstName, dstKey, ok := decodePartitionMergeKey(rawNew)
			if !ok {
				return i, errors.New("vibedb: invalid partitioned MERGE row key")
			}
			dstState, found := w.t.tables.find(dstName)
			if !found {
				return i, fmt.Errorf("%w: %q", ErrTableNotFound, dstName)
			}
			if err := validateDocument(dstState.schema, newDoc, dstState.limits.MaxDocumentBytes, &dstState.validationTape); err != nil {
				return i, err
			}
			if err := dstState.incarnation.meta.validateRowChecks(newDoc, true, env); err != nil {
				return i, err
			}
			var one tableaccess.Changes
			one.Insert(dstKey, newDoc)
			if err := w.c.applyTxMergeChanges(ctx, w.t, dstState, dstName, &one); err != nil {
				return i, err
			}
		case tableaccess.Update:
			srcName, srcKey, ok := decodePartitionMergeKey(rawOld)
			if !ok {
				return i, errors.New("vibedb: invalid partitioned MERGE row key")
			}
			dstName, dstKey, ok := decodePartitionMergeKey(rawNew)
			if !ok {
				return i, errors.New("vibedb: invalid partitioned MERGE row key")
			}
			srcState, found := w.t.tables.find(srcName)
			if !found {
				return i, fmt.Errorf("%w: %q", ErrTableNotFound, srcName)
			}
			if srcName == dstName {
				var one tableaccess.Changes
				one.Update(srcKey, oldDoc, dstKey, newDoc)
				if err := w.c.applyTxMergeChanges(ctx, w.t, srcState, srcName, &one); err != nil {
					return i, err
				}
				continue
			}
			dstState, found := w.t.tables.find(dstName)
			if !found {
				return i, fmt.Errorf("%w: %q", ErrTableNotFound, dstName)
			}
			var del tableaccess.Changes
			del.Delete(srcKey, oldDoc)
			if err := w.c.applyTxMergeChanges(ctx, w.t, srcState, srcName, &del); err != nil {
				return i, err
			}
			if err := validateDocument(dstState.schema, newDoc, dstState.limits.MaxDocumentBytes, &dstState.validationTape); err != nil {
				return i, err
			}
			if err := dstState.incarnation.meta.validateRowChecks(newDoc, true, env); err != nil {
				return i, err
			}
			var ins tableaccess.Changes
			ins.Insert(dstKey, newDoc)
			if err := w.c.applyTxMergeChanges(ctx, w.t, dstState, dstName, &ins); err != nil {
				return i, err
			}
		}
	}
	return ch.Len(), nil
}

func (w *partitionedTxMergeWriter) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error {
	return nil
}

func (c *conn) runPartitionedFileMerge(
	ctx context.Context,
	m *sqlast.MergeStmt,
	plan *MergePlan,
	parentMeta *tableMeta,
	sourceDocs [][]byte,
	args []any,
	execOpts query.ExecOptions,
	env ExprEnv,
	triggers *dmlTriggers,
	wantReturning bool,
) (int64, [][]byte, error) {
	t := c.tx
	if t.done {
		return 0, nil, errors.New("vibedb: transaction is finished")
	}
	if t.refusesWrites() {
		return 0, nil, ErrReadOnlyTransaction
	}
	pm := parentMeta.Partitioning.clone()
	children := allPartitionChildren(pm)
	if len(children) > 0 {
		deps := make([]physicalDependency, len(children))
		for i, ch := range children {
			deps[i] = physicalDependency{name: ch}
		}
		if err := t.refreshStatementCutMode(ctx, children[0], deps, nil, false, false); err != nil {
			return 0, nil, err
		}
		if t.isolation == IsolationSerializable {
			for _, ch := range children {
				t.markSerializableRead(ch)
			}
		}
	}
	var keyScratch []byte
	var rawKeyBuf []byte
	maxDocBytes := 0
	for _, ch := range children {
		if st := t.tables.get(ch); st != nil && st.limits.MaxDocumentBytes > maxDocBytes {
			maxDocBytes = st.limits.MaxDocumentBytes
		}
	}
	if maxDocBytes == 0 {
		maxDocBytes = 1 << 20
	}
	source := MergeSource{
		Plan: plan, Args: args, Rows: sourceDocs, Exec: execOpts,
		Target: func(visit func(key, doc []byte) error) error {
			for _, ch := range children {
				st, ok := t.tables.find(ch)
				if !ok {
					continue
				}
				if err := t.rangeVisible(ctx, st, func(key, doc []byte) error {
					rawKeyBuf = encodePartitionMergeKey(rawKeyBuf[:0], ch, key)
					return visit(rawKeyBuf, doc)
				}); err != nil {
					return err
				}
			}
			return nil
		},
		Key: func(dst, doc, old []byte) ([]byte, error) {
			kNum, kStr, kIsNum, pkErr := extractDocPartitionKey(doc, pm, &keyScratch)
			if pkErr != nil {
				return nil, newPartitionError("23514", ErrCheckViolation, "vibedb: %s", pkErr.Error())
			}
			dstName, _, covered := pm.findForKey(kNum, kStr, kIsNum)
			if !covered {
				return nil, newPartitionError("23514", ErrCheckViolation,
					"vibedb: new row for relation %q violates partition constraint: no partition covers key %q",
					m.TargetTable, kStr)
			}
			dstState, ok := t.tables.find(dstName)
			if !ok {
				return nil, fmt.Errorf("%w: %q", ErrTableNotFound, dstName)
			}
			if old != nil && isSyntheticRowID(dstState.primaryKey) {
				if srcName, srcKey, decOK := decodePartitionMergeKey(old); decOK && srcName == dstName {
					return encodePartitionMergeKey(dst, dstName, srcKey), nil
				}
			}
			var key string
			var err error
			if dstState.incarnation != nil && len(dstState.incarnation.primaries) > 1 {
				key, err = dstState.incarnation.documentKey(doc, dstState.limits.MaxKeyBytes)
			} else {
				key, err = documentKey(doc, dstState.primaryKey, dstState.primary, dstState.limits.MaxKeyBytes)
			}
			if err != nil {
				return nil, err
			}
			return encodePartitionMergeKey(dst, dstName, []byte(key)), nil
		},
	}
	var parentSchema *store.Schema
	if parentMeta.Schema != nil {
		var serr error
		if parentSchema, serr = parentMeta.Schema.compile(); serr != nil {
			return 0, nil, serr
		}
	}
	source.into(parentMeta, parentSchema, env, maxDocBytes)
	if triggers != nil && triggers.beforeDynamic {
		source.triggerPlan, _ = triggers.Engine.(*localTriggerPlan)
	}
	w := partitionedTxMergeWriter{c: c, t: t}
	target := dml.Target{Writer: &w}
	var log dml.Log
	defer func() { _ = log.Close() }()
	var trigReader mergeTriggerReader
	if triggers != nil && (triggers.afterRows || triggers.afterStatement) {
		trigReader = mergeTriggerReader{dmlTriggers: *triggers}
		log.Readers = append(log.Readers, &trigReader)
	}
	var ret mergeImageCollector
	if wantReturning {
		log.Readers = append(log.Readers, &ret)
	}
	var after [1]dml.After
	if len(log.Readers) == 1 {
		after[0] = log.Readers[0]
		target.After = after[:]
	} else if len(log.Readers) > 1 {
		after[0] = &log
		target.After = after[:]
	}
	var write dml.Write
	affected, err := write.Run(ctx, &source, target)
	if err != nil {
		return 0, nil, err
	}
	return affected, ret.images, nil
}
