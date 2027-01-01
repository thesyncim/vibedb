package driver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
)

type rowLockTarget struct {
	sourceIdx int
	tableName string
	alias     string
}

func resolveRowLockTargets(sel *sqlast.SelectStmt) ([]rowLockTarget, error) {
	ofTables := sel.LockTables()
	matchesOf := func(name, alias string) bool {
		if len(ofTables) == 0 {
			return true
		}
		for _, want := range ofTables {
			if strings.EqualFold(name, want) || (alias != "" && strings.EqualFold(alias, want)) {
				return true
			}
		}
		return false
	}
	var targets []rowLockTarget
	for i, ref := range sel.From {
		if ref.Kind != sqlast.RelationTable || ref.Name == "" || ref.Query != nil || ref.Lateral != nil {
			continue
		}
		if matchesOf(ref.Name, ref.Alias) {
			targets = append(targets, rowLockTarget{sourceIdx: i, tableName: ref.Name, alias: ref.Alias})
		}
	}
	if len(ofTables) > 0 && len(targets) == 0 {
		return nil, fmt.Errorf("vibedb: FOR UPDATE/SHARE OF clause does not match any table in FROM")
	}
	return targets, nil
}

func sortAndDedupRowLockKeys(keys []rowLockKey) []rowLockKey {
	if len(keys) <= 1 {
		return keys
	}
	slices.SortFunc(keys, func(a, b rowLockKey) int {
		if a.table < b.table {
			return -1
		}
		if a.table > b.table {
			return 1
		}
		if a.pk < b.pk {
			return -1
		}
		if a.pk > b.pk {
			return 1
		}
		return 0
	})
	return slices.Compact(keys)
}

func (s *stmt) isPartitionedParentTable(name string) (*tablePartitionMeta, bool) {
	if s.conn.db == nil || name == "" {
		return nil, false
	}
	s.conn.db.mu.RLock()
	t := s.conn.db.tables.get(name)
	var pm *tablePartitionMeta
	if t != nil && t.meta != nil && t.meta.Partitioning.isParent() {
		pm = t.meta.Partitioning.clone()
	}
	s.conn.db.mu.RUnlock()
	return pm, pm != nil
}

func (s *stmt) acquireSortedRowLockKeys(
	ctx context.Context, owner *tx, lockMark int, keys []rowLockKey,
	mode rowLockMode, noWait bool,
) (anyWaited, anyTransitioned bool, err error) {
	if len(owner.rowLocks) > lockMark {
		var keep bytemap.Set
		var keyBuf [128]byte
		keep.Reserve(len(keys))
		for _, kp := range keys {
			keep.Add(appendRowLockKey(keyBuf[:0], kp.table, kp.pk))
		}
		s.conn.db.rowLocks.releaseExceptKeys(owner, lockMark, &keep)
	}
	for _, kp := range keys {
		_, waited, transitioned, acqErr := s.conn.db.rowLocks.acquire(ctx, owner, kp.table, kp.pk, mode, noWait, false)
		if acqErr != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return false, false, acqErr
		}
		if waited {
			anyWaited = true
		}
		if transitioned {
			anyTransitioned = true
		}
	}
	return anyWaited, anyTransitioned, nil
}

func (s *stmt) checkMultiRowLockConflicts(
	ctx context.Context, tables []string, keys []rowLockKey,
	snapRevs []uint64, anyWaited, anyTransitioned bool, attempt int,
) (retry bool, err error) {
	if s.conn.tx.isolation == IsolationReadCommitted {
		changed := anyWaited
		if !changed && (attempt == 0 || anyTransitioned) && len(keys) > 0 {
			s.conn.db.rlockSettledConflicts()
			for i, name := range tables {
				if st := s.conn.tx.tables.get(name); st != nil && st.incarnation != nil && st.incarnation.conflicts.changedSince(snapRevs[i]) {
					changed = true
					break
				}
			}
			s.conn.db.mu.RUnlock()
		}
		return changed, nil
	}
	if len(keys) == 0 {
		return false, nil
	}
	byTable := make(map[string][]string, len(tables))
	for _, kp := range keys {
		byTable[kp.table] = append(byTable[kp.table], kp.pk)
	}
	for tblName, pks := range byTable {
		if st := s.conn.tx.tables.get(tblName); st != nil {
			if err := s.checkRowLockSerializableConflict(st, tblName, pks); err != nil {
				return false, err
			}
		}
	}
	return false, nil
}

func rewriteSelectForChild(sel *sqlast.SelectStmt, childName string) *sqlast.SelectStmt {
	cp := *sel
	cp.LockMode = sqlast.RowLockNone
	cp.SkipLocked = false
	cp.NoWait = false
	cp.Set = nil
	if len(sel.From) > 0 {
		from := slices.Clone(sel.From)
		from[0].Name = childName
		cp.From = from
	}
	return &cp
}

func collectSetBranchLockPKs(
	s *stmt, expr *sqlast.SetExpr, tableName, childName string,
	pkPaths []string, maxKeyBytes int, source query.Source, args []any, dst *[]rowLockKey,
) error {
	if expr == nil {
		return nil
	}
	switch expr.Kind {
	case sqlast.SetSelectExpr:
		if expr.Select == nil {
			return nil
		}
		if expr.Select.Set != nil {
			return collectSetBranchLockPKs(s, expr.Select.Set.Root, tableName, childName, pkPaths, maxKeyBytes, source, args, dst)
		}
		if len(expr.Select.From) != 1 || expr.Select.From[0].Name != tableName {
			return nil
		}
		leaf := rewriteSelectForChild(expr.Select, childName)
		pks, err := s.collectCandidateRowLockPKs(leaf, pkPaths, maxKeyBytes, source, args)
		if err != nil {
			return err
		}
		for _, pk := range pks {
			*dst = append(*dst, rowLockKey{table: childName, pk: pk})
		}
	case sqlast.SetBinaryExpr:
		if err := collectSetBranchLockPKs(s, expr.Left, tableName, childName, pkPaths, maxKeyBytes, source, args, dst); err != nil {
			return err
		}
		return collectSetBranchLockPKs(s, expr.Right, tableName, childName, pkPaths, maxKeyBytes, source, args, dst)
	case sqlast.SetGroupExpr:
		return collectSetBranchLockPKs(s, expr.Child, tableName, childName, pkPaths, maxKeyBytes, source, args, dst)
	case sqlast.SetTableExpr:
		if expr.Table == nil || expr.Table.Ref.Name != tableName {
			return nil
		}
		tblSel := &sqlast.SelectStmt{
			Columns: []sqlast.ResultColumn{{Path: &sqlast.PathExpr{Source: 0}}},
			From:    []sqlast.TableRef{{Kind: sqlast.RelationTable, Name: childName}},
		}
		pks, err := s.collectCandidateRowLockPKs(tblSel, pkPaths, maxKeyBytes, source, args)
		if err != nil {
			return err
		}
		for _, pk := range pks {
			*dst = append(*dst, rowLockKey{table: childName, pk: pk})
		}
	}
	return nil
}

func (s *stmt) queryLockedPartitionedRows(
	ctx context.Context, args []any, sel *sqlast.SelectStmt, mode rowLockMode,
	tableName string, pm *tablePartitionMeta, owner *tx, autocommit bool,
	lockMark int, hasLimit bool, limitVal, offsetVal int64,
) (*rows, error) {
	matched, _, _ := prunePartitionSelect(sel, tableName, pm, args)
	if len(matched) == 0 {
		return s.runEmptyRowLockQuery(args)
	}
	limitCap := offsetVal + limitVal
	for attempt := 0; attempt < maxRowLockReadCommittedRetries; attempt++ {
		if err := contextCheckpoint(ctx); err != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, err
		}
		var (
			res   *rows
			retry bool
			err   error
		)
		if !autocommit {
			res, retry, err = s.queryLockedPartitionedTxAttempt(ctx, args, sel, mode, tableName, matched, owner, lockMark, attempt, hasLimit, limitCap)
		} else {
			res, retry, err = s.queryLockedPartitionedAutocommitAttempt(ctx, args, sel, mode, tableName, matched, owner, lockMark, hasLimit, limitCap)
		}
		if err != nil {
			return nil, err
		}
		if !retry {
			return res, nil
		}
	}
	s.conn.db.rowLocks.releaseFrom(owner, lockMark)
	return nil, errors.New("vibedb: partitioned SELECT FOR UPDATE exceeded Read Committed re-evaluation limit")
}

func (s *stmt) queryLockedPartitionedTxAttempt(
	ctx context.Context, args []any, sel *sqlast.SelectStmt, mode rowLockMode,
	tableName string, matched []string, owner *tx, lockMark, attempt int,
	hasLimit bool, limitCap int64,
) (*rows, bool, error) {
	snapRevs := make([]uint64, len(matched))
	if s.conn.tx.isolation == IsolationReadCommitted {
		for i, ch := range matched {
			snapRevs[i] = s.conn.db.observeTableConflict(ch)
		}
	}
	deps := make([]physicalDependency, len(matched))
	for i, ch := range matched {
		deps[i] = physicalDependency{name: ch}
	}
	var views []viewDependency
	if s.views != nil {
		views = s.views.dependencies
	}
	if err := s.conn.tx.refreshStatementCutMode(ctx, matched[0], deps, views, false, false); err != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, err
	}
	var candidates []rowLockKey
	for _, ch := range matched {
		st, ok := s.conn.tx.tables.find(ch)
		if !ok {
			continue
		}
		src, err := s.conn.tx.querySource(ch)
		if err != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, false, err
		}
		pkPaths := st.incarnation.meta.primaryKeyPointers()
		if sel.Set != nil {
			if err := collectSetBranchLockPKs(s, sel.Set.Root, tableName, ch, pkPaths, st.limits.MaxKeyBytes, src, args, &candidates); err != nil {
				s.conn.db.rowLocks.releaseFrom(owner, lockMark)
				return nil, false, err
			}
			continue
		}
		pks, err := s.collectCandidateRowLockPKs(rewriteSelectForChild(sel, ch), pkPaths, st.limits.MaxKeyBytes, src, args)
		if err != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, false, err
		}
		for _, pk := range pks {
			candidates = append(candidates, rowLockKey{table: ch, pk: pk})
		}
	}
	candidates = sortAndDedupRowLockKeys(candidates)
	if sel.SkipLocked {
		locked := make([]rowLockKey, 0, len(candidates))
		for _, kp := range candidates {
			acq, _, _, acqErr := s.conn.db.rowLocks.acquire(ctx, owner, kp.table, kp.pk, mode, false, true)
			if acqErr != nil {
				s.conn.db.rowLocks.releaseFrom(owner, lockMark)
				return nil, false, acqErr
			}
			if !acq {
				continue
			}
			locked = append(locked, kp)
			if hasLimit && int64(len(locked)) >= limitCap {
				break
			}
		}
		if len(locked) == 0 {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			res, err := s.runEmptyRowLockQuery(args)
			return res, false, err
		}
		if retry, err := s.checkMultiRowLockConflicts(ctx, matched, locked, snapRevs, false, false, attempt); err != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, false, err
		} else if retry {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, true, nil
		}
		src, err := s.conn.materializeLockedPartitionTxSource(locked)
		if err != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, false, err
		}
		cur, runErr := s.query.RunInto(&s.conn.exec, src, args)
		if runErr != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, false, runErr
		}
		s.conn.open = true
		return s.conn.resetRows(s, cur, nil), false, nil
	}
	anyWaited, anyTransitioned, acqErr := s.acquireSortedRowLockKeys(ctx, owner, lockMark, candidates, mode, sel.NoWait)
	if acqErr != nil {
		return nil, false, acqErr
	}
	retry, cerr := s.checkMultiRowLockConflicts(ctx, matched, candidates, snapRevs, anyWaited, anyTransitioned, attempt)
	if cerr != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, cerr
	}
	if retry {
		return nil, true, nil
	}
	handled, src, err := s.conn.buildPartitionedTxSourceSelect(ctx, tableName, sel, nil, args, views)
	if err != nil || !handled {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, err
	}
	cur, runErr := s.query.RunInto(&s.conn.exec, src, args)
	if runErr != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, runErr
	}
	s.conn.open = true
	return s.conn.resetRows(s, cur, nil), false, nil
}

func (s *stmt) queryLockedPartitionedAutocommitAttempt(
	ctx context.Context, args []any, sel *sqlast.SelectStmt, mode rowLockMode,
	tableName string, matched []string, owner *tx, lockMark int,
	hasLimit bool, limitCap int64,
) (*rows, bool, error) {
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return nil, false, err
	}
	pinned := make([]partitionOverlayPart, 0, len(matched))
	pkPaths := make([][]string, 0, len(matched))
	maxKeys := make([]int, 0, len(matched))
	names := make([]string, 0, len(matched))
	hasColumnar := false
	releaseAll := func() {
		for i := range pinned {
			_ = pinned[i].snap.Close()
		}
	}
	for _, chName := range matched {
		ch := s.conn.db.tables.get(chName)
		if ch == nil || ch.collection == nil {
			continue
		}
		snap, err := ch.collection.Snapshot()
		if err != nil {
			s.conn.db.mu.RUnlock()
			releaseAll()
			return nil, false, err
		}
		if ch.isColumnar() {
			hasColumnar = true
		}
		pinned = append(pinned, partitionOverlayPart{tbl: ch, snap: snap})
		pkPaths = append(pkPaths, ch.meta.primaryKeyPointers())
		maxKeys = append(maxKeys, ch.collection.MaxKeyBytes())
		names = append(names, chName)
	}
	s.conn.db.mu.RUnlock()
	defer releaseAll()

	var candidates []rowLockKey
	for i, part := range pinned {
		var src query.Source
		if part.tbl.isColumnar() {
			src = query.FromFileColumnar(part.snap, part.tbl.columnarSchema)
		} else {
			src = query.FromFile(part.snap)
		}
		if sel.Set != nil {
			if err := collectSetBranchLockPKs(s, sel.Set.Root, tableName, names[i], pkPaths[i], maxKeys[i], src, args, &candidates); err != nil {
				return nil, false, err
			}
			continue
		}
		pks, err := s.collectCandidateRowLockPKs(rewriteSelectForChild(sel, names[i]), pkPaths[i], maxKeys[i], src, args)
		if err != nil {
			return nil, false, err
		}
		for _, pk := range pks {
			candidates = append(candidates, rowLockKey{table: names[i], pk: pk})
		}
	}
	candidates = sortAndDedupRowLockKeys(candidates)
	if sel.SkipLocked {
		locked := make([]rowLockKey, 0, len(candidates))
		for _, kp := range candidates {
			acq, _, _, acqErr := s.conn.db.rowLocks.acquire(ctx, owner, kp.table, kp.pk, mode, false, true)
			if acqErr != nil {
				return nil, false, acqErr
			}
			if !acq {
				continue
			}
			locked = append(locked, kp)
			if hasLimit && int64(len(locked)) >= limitCap {
				break
			}
		}
		var finalSrc query.Source
		if len(locked) == 0 {
			finalSrc = query.FromSnapshot(store.Snapshot{})
		} else {
			s.conn.pointDocs.Reset()
			var buf []byte
			idxByName := make(map[string]int, len(names))
			for i, name := range names {
				idxByName[name] = i
			}
			for _, kp := range locked {
				pi := idxByName[kp.table]
				var found bool
				var err error
				buf, found, err = pinned[pi].tbl.snapshotAppendRaw(pinned[pi].snap, buf[:0], []byte(kp.pk))
				if err != nil {
					return nil, false, err
				}
				if found {
					if _, err := s.conn.pointDocs.Append(buf); err != nil {
						return nil, false, err
					}
				}
			}
			finalSrc = query.FromSegment(&s.conn.pointDocs)
		}
		cur, runErr := s.query.RunInto(&s.conn.exec, finalSrc, args)
		if runErr != nil {
			return nil, false, runErr
		}
		s.conn.open = true
		return s.conn.resetRows(s, cur, nil), false, nil
	}
	anyWaited, _, acqErr := s.acquireSortedRowLockKeys(ctx, owner, lockMark, candidates, mode, sel.NoWait)
	if acqErr != nil {
		return nil, false, acqErr
	}
	if anyWaited {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, true, nil
	}
	cur, runErr := s.query.RunInto(&s.conn.exec, buildPartitionQuerySource(pinned, hasColumnar), args)
	if runErr != nil {
		return nil, false, runErr
	}
	s.conn.open = true
	return s.conn.resetRows(s, cur, nil), false, nil
}

func (c *conn) materializeLockedPartitionTxSource(locked []rowLockKey) (query.Source, error) {
	c.pointDocs.Reset()
	var buf []byte
	for _, kp := range locked {
		st, ok := c.tx.tables.find(kp.table)
		if !ok {
			continue
		}
		var found bool
		var err error
		buf, found, err = st.appendRaw(buf[:0], kp.pk)
		if err != nil {
			return query.Source{}, err
		}
		if found {
			if _, err := c.pointDocs.Append(buf); err != nil {
				return query.Source{}, err
			}
		}
	}
	return query.FromSegment(&c.pointDocs), nil
}

type joinLockSpec struct {
	target      rowLockTarget
	pkPaths     []string
	maxKeyBytes int
	colStart    int
}

func (s *stmt) collectJoinLockRows(
	sel *sqlast.SelectStmt, specs []joinLockSpec, source query.Source, args []any,
) ([][]rowLockKey, error) {
	keySel := *sel
	keySel.LockMode = sqlast.RowLockNone
	keySel.SkipLocked = false
	keySel.NoWait = false
	if sel.SkipLocked {
		keySel.Limit = nil
		keySel.Offset = nil
	}
	cols := make([]sqlast.ResultColumn, len(sel.Columns))
	copy(cols, sel.Columns)
	for si := range specs {
		specs[si].colStart = len(cols)
		for ki, ptr := range specs[si].pkPaths {
			cols = append(cols, sqlast.ResultColumn{
				Path:  &sqlast.PathExpr{Source: specs[si].target.sourceIdx, Segments: parsePrimaryPointerSegments(ptr)},
				Alias: "__vibedb_jlk_" + strconv.Itoa(si) + "_" + strconv.Itoa(ki),
			})
		}
	}
	keySel.Columns = cols
	keyStmt, err := query.PrepareParsedStatement(s.text, &keySel)
	if err != nil {
		return nil, err
	}
	defer keyStmt.Release()
	cursor, err := keyStmt.RunInto(&s.conn.exec, source, args)
	if err != nil {
		return nil, err
	}
	var (
		rowsKeys [][]rowLockKey
		buf      [128]byte
	)
	for cursor.Next() {
		var rowKeys []rowLockKey
		for si := range specs {
			sp := &specs[si]
			keyBytes := buf[:0]
			ok := true
			for ki := range sp.pkPaths {
				cell := cursor.Cell(sp.colStart + ki)
				var matchable bool
				keyBytes, matchable, err = appendCellPrimaryKey(keyBytes, cell, sp.maxKeyBytes-len(keyBytes))
				if err != nil {
					return nil, err
				}
				if !matchable {
					ok = false
					break
				}
			}
			if ok {
				rowKeys = append(rowKeys, rowLockKey{table: sp.target.tableName, pk: string(keyBytes)})
			}
		}
		rowsKeys = append(rowsKeys, rowKeys)
	}
	return rowsKeys, nil
}

func (s *stmt) queryLockedJoinRows(
	ctx context.Context, args []any, sel *sqlast.SelectStmt, mode rowLockMode,
	drivingTable string, targets []rowLockTarget, owner *tx, autocommit bool,
	lockMark int, hasLimit bool, limitVal, offsetVal int64,
) (*rows, error) {
	limitCap := offsetVal + limitVal
	targetNames := make([]string, len(targets))
	for i, tg := range targets {
		targetNames[i] = tg.tableName
	}
	for attempt := 0; attempt < maxRowLockReadCommittedRetries; attempt++ {
		if err := contextCheckpoint(ctx); err != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, err
		}
		var (
			res   *rows
			retry bool
			err   error
		)
		if !autocommit {
			res, retry, err = s.queryLockedJoinTxAttempt(ctx, args, sel, mode, drivingTable, targets, targetNames, owner, lockMark, attempt, hasLimit, limitCap)
		} else {
			res, retry, err = s.queryLockedJoinAutocommitAttempt(ctx, args, sel, mode, drivingTable, targets, owner, lockMark, hasLimit, limitCap)
		}
		if err != nil {
			return nil, err
		}
		if !retry {
			return res, nil
		}
	}
	s.conn.db.rowLocks.releaseFrom(owner, lockMark)
	return nil, errors.New("vibedb: JOIN SELECT FOR UPDATE exceeded Read Committed re-evaluation limit")
}

func (s *stmt) queryLockedJoinTxAttempt(
	ctx context.Context, args []any, sel *sqlast.SelectStmt, mode rowLockMode,
	drivingTable string, targets []rowLockTarget, targetNames []string,
	owner *tx, lockMark, attempt int, hasLimit bool, limitCap int64,
) (*rows, bool, error) {
	snapRevs := make([]uint64, len(targetNames))
	if s.conn.tx.isolation == IsolationReadCommitted {
		for i, name := range targetNames {
			snapRevs[i] = s.conn.db.observeTableConflict(name)
		}
	}
	if err := s.conn.tx.beginQueryStatement(ctx, s); err != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, err
	}
	if err := s.validateTransactionViewDependencies(); err != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, err
	}
	specs := make([]joinLockSpec, len(targets))
	for i, tg := range targets {
		st, ok := s.conn.tx.tables.find(tg.tableName)
		if !ok {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, false, s.missingDependency(tg.tableName, true)
		}
		specs[i] = joinLockSpec{target: tg, pkPaths: st.incarnation.meta.primaryKeyPointers(), maxKeyBytes: st.limits.MaxKeyBytes}
	}
	joinSource, err := s.conn.materializeTransactionJoinSource(ctx, s.conn.tx, drivingTable, s.dependencies)
	if err != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, err
	}
	rowKeys, err := s.collectJoinLockRows(sel, specs, joinSource, args)
	if err != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, err
	}
	if sel.SkipLocked {
		allowed, locked, accepted, acqErr := s.acquireJoinSkipLocked(ctx, owner, rowKeys, mode, hasLimit, limitCap)
		if acqErr != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, false, acqErr
		}
		if accepted == 0 {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			res, rerr := s.runEmptyRowLockQuery(args)
			return res, false, rerr
		}
		if retry, cerr := s.checkMultiRowLockConflicts(ctx, targetNames, locked, snapRevs, false, false, attempt); cerr != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, false, cerr
		} else if retry {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, true, nil
		}
		finalSrc, srcErr := s.conn.materializeTransactionLockedMultiJoinSource(ctx, s.conn.tx, drivingTable, allowed, s.dependencies)
		if srcErr != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, false, srcErr
		}
		cur, runErr := s.query.RunInto(&s.conn.exec, finalSrc, args)
		if runErr != nil {
			s.conn.db.rowLocks.releaseFrom(owner, lockMark)
			return nil, false, runErr
		}
		s.conn.open = true
		return s.conn.resetRows(s, cur, nil), false, nil
	}
	var allKeys []rowLockKey
	for _, rk := range rowKeys {
		allKeys = append(allKeys, rk...)
	}
	allKeys = sortAndDedupRowLockKeys(allKeys)
	anyWaited, anyTransitioned, acqErr := s.acquireSortedRowLockKeys(ctx, owner, lockMark, allKeys, mode, sel.NoWait)
	if acqErr != nil {
		return nil, false, acqErr
	}
	retry, cerr := s.checkMultiRowLockConflicts(ctx, targetNames, allKeys, snapRevs, anyWaited, anyTransitioned, attempt)
	if cerr != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, cerr
	}
	if retry {
		return nil, true, nil
	}
	cur, runErr := s.query.RunInto(&s.conn.exec, joinSource, args)
	if runErr != nil {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, false, runErr
	}
	s.conn.open = true
	return s.conn.resetRows(s, cur, nil), false, nil
}

func (s *stmt) queryLockedJoinAutocommitAttempt(
	ctx context.Context, args []any, sel *sqlast.SelectStmt, mode rowLockMode,
	drivingTable string, targets []rowLockTarget, owner *tx, lockMark int,
	hasLimit bool, limitCap int64,
) (*rows, bool, error) {
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return nil, false, err
	}
	if err := s.validateViewDependenciesLocked(); err != nil {
		s.conn.db.mu.RUnlock()
		return nil, false, err
	}
	specs := make([]joinLockSpec, len(targets))
	for i, tg := range targets {
		t, ok := s.conn.db.tables.find(tg.tableName)
		if !ok {
			s.conn.db.mu.RUnlock()
			return nil, false, s.missingDependency(tg.tableName, false)
		}
		specs[i] = joinLockSpec{target: tg, pkPaths: t.meta.primaryKeyPointers(), maxKeyBytes: t.collection.MaxKeyBytes()}
	}
	s.conn.db.mu.RUnlock()
	joinSource, err := s.conn.materializeAutocommitLockedJoinSource(ctx, drivingTable, "", nil, s.dependencies)
	if err != nil {
		return nil, false, err
	}
	rowKeys, err := s.collectJoinLockRows(sel, specs, joinSource, args)
	if err != nil {
		return nil, false, err
	}
	if sel.SkipLocked {
		allowed, _, accepted, acqErr := s.acquireJoinSkipLocked(ctx, owner, rowKeys, mode, hasLimit, limitCap)
		if acqErr != nil {
			return nil, false, acqErr
		}
		var finalSrc query.Source
		if accepted == 0 {
			finalSrc, err = s.emptyRowLockSource()
		} else {
			finalSrc, err = s.conn.materializeAutocommitLockedMultiJoinSource(ctx, drivingTable, allowed, s.dependencies)
		}
		if err != nil {
			return nil, false, err
		}
		cur, runErr := s.query.RunInto(&s.conn.exec, finalSrc, args)
		if runErr != nil {
			return nil, false, runErr
		}
		s.conn.open = true
		return s.conn.resetRows(s, cur, nil), false, nil
	}
	var allKeys []rowLockKey
	for _, rk := range rowKeys {
		allKeys = append(allKeys, rk...)
	}
	allKeys = sortAndDedupRowLockKeys(allKeys)
	anyWaited, _, acqErr := s.acquireSortedRowLockKeys(ctx, owner, lockMark, allKeys, mode, sel.NoWait)
	if acqErr != nil {
		return nil, false, acqErr
	}
	if anyWaited {
		s.conn.db.rowLocks.releaseFrom(owner, lockMark)
		return nil, true, nil
	}
	cur, runErr := s.query.RunInto(&s.conn.exec, joinSource, args)
	if runErr != nil {
		return nil, false, runErr
	}
	s.conn.open = true
	return s.conn.resetRows(s, cur, nil), false, nil
}

func (s *stmt) acquireJoinSkipLocked(
	ctx context.Context, owner *tx, rowKeys [][]rowLockKey, mode rowLockMode,
	hasLimit bool, limitCap int64,
) (map[string]*bytemap.Set, []rowLockKey, int64, error) {
	allowed := make(map[string]*bytemap.Set)
	var locked []rowLockKey
	var accepted int64
	for _, rk := range rowKeys {
		rowMark := len(owner.rowLocks)
		ok := true
		for _, kp := range rk {
			acq, _, _, err := s.conn.db.rowLocks.acquire(ctx, owner, kp.table, kp.pk, mode, false, true)
			if err != nil {
				return nil, nil, 0, err
			}
			if !acq {
				ok = false
				break
			}
		}
		if !ok {
			s.conn.db.rowLocks.releaseFrom(owner, rowMark)
			continue
		}
		for _, kp := range rk {
			set := allowed[kp.table]
			if set == nil {
				set = bytemap.NewSet(4)
				allowed[kp.table] = set
			}
			set.AddString(kp.pk)
			locked = append(locked, kp)
		}
		accepted++
		if hasLimit && accepted >= limitCap {
			break
		}
	}
	return allowed, locked, accepted, nil
}

func (c *conn) materializeTransactionLockedMultiJoinSource(
	ctx context.Context, transaction *tx, driving string,
	allowed map[string]*bytemap.Set, dependencies []physicalDependency,
) (query.Source, error) {
	rows := func(visit joinRowVisitor) error {
		if transaction.done {
			return fmt.Errorf("vibedb: transaction is finished")
		}
		for _, dep := range dependencies {
			st, ok := transaction.tables.find(dep.name)
			if !ok {
				return missingTableDependency(dep.name, dep.pos, true)
			}
			restrict := allowed[dep.name]
			if st.snapshot != nil {
				if err := st.incarnation.rangeSnapshotRaw(st.snapshot, st.limits.MaxKeyBytes, func(key, doc []byte) error {
					if err := ctx.Err(); err != nil {
						return err
					}
					if restrict != nil && !restrict.Has(key) {
						return nil
					}
					if st.writes.has(string(key)) || !st.Keep(key) {
						return nil
					}
					return visit(dep.name, key, doc)
				}); err != nil {
					return err
				}
			}
			for wi := range st.writes.count() {
				key, mut := st.writes.at(wi)
				if err := ctx.Err(); err != nil {
					return err
				}
				if (restrict != nil && !restrict.HasString(key)) || mut.Remove {
					continue
				}
				if err := visit(dep.name, []byte(key), mut.Document()); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return c.materializeJoinRows(dependencies, driving, rows)
}

func (c *conn) materializeAutocommitLockedMultiJoinSource(
	ctx context.Context, driving string,
	allowed map[string]*bytemap.Set, dependencies []physicalDependency,
) (query.Source, error) {
	rows := func(visit joinRowVisitor) error {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return err
		}
		snaps := make([]*durable.Snapshot, 0, len(dependencies))
		tables := make([]*table, 0, len(dependencies))
		maxKeys := make([]int, 0, len(dependencies))
		names := make([]string, 0, len(dependencies))
		for _, dep := range dependencies {
			t, ok := c.db.tables.find(dep.name)
			if !ok {
				closeDurableSnapshots(snaps)
				c.db.mu.RUnlock()
				return missingTableDependency(dep.name, dep.pos, false)
			}
			sn, err := t.collection.Snapshot()
			if err != nil {
				closeDurableSnapshots(snaps)
				c.db.mu.RUnlock()
				return err
			}
			snaps = append(snaps, sn)
			tables = append(tables, t)
			maxKeys = append(maxKeys, t.collection.MaxKeyBytes())
			names = append(names, dep.name)
		}
		c.db.mu.RUnlock()
		defer closeDurableSnapshots(snaps)
		for i, sn := range snaps {
			restrict := allowed[names[i]]
			if err := tables[i].rangeSnapshotRaw(sn, maxKeys[i], func(key, doc []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if restrict != nil && !restrict.Has(key) {
					return nil
				}
				return visit(names[i], key, doc)
			}); err != nil {
				return err
			}
		}
		return nil
	}
	return c.materializeJoinRows(dependencies, driving, rows)
}
