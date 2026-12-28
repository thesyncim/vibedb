package gateway

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strconv"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/flatmap"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/textscan"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
)

const maxReadCommittedReevals = 8

type lockedTableRef struct {
	fromIdx    int
	tableName  string
	alias      string
	pkPointers []string
	pkCols     []string
	pos        int
}

type lockedKeyRef struct {
	tableIdx int
	tablePos int
	table    string
	groupID  uint64
	pk       []byte
	key      []byte
	preDoc   []byte
}

type scannedTableRows struct {
	byPK   bytemap.Table[uint32]
	rows   []distributedCandidateRow
	locked bool
}

func (st *scannedTableRows) put(r distributedCandidateRow) {
	if idx, replaced := st.byPK.Put(r.pk, uint32(len(st.rows))); replaced {
		st.rows[idx] = r
		st.byPK.Put(r.pk, idx)
		return
	}
	st.rows = append(st.rows, r)
}

type lockedTableDocs struct {
	byPK bytemap.Table[uint32]
	pks  [][]byte
	docs [][]byte
}

func (ld *lockedTableDocs) put(pk []byte, doc []byte) {
	if idx, replaced := ld.byPK.Put(pk, uint32(len(ld.docs))); replaced {
		ld.docs[idx] = doc
		ld.byPK.Put(pk, idx)
		return
	}
	ld.pks = append(ld.pks, pk)
	ld.docs = append(ld.docs, doc)
}

type groupKeyBatch struct {
	groupID uint64
	keys    [][]byte
}

type groupKeyBatches struct {
	items []groupKeyBatch
}

func (b *groupKeyBatches) index(groupID uint64) int {
	for i := range b.items {
		if b.items[i].groupID == groupID {
			return i
		}
	}
	return -1
}

func (b *groupKeyBatches) append(groupID uint64, key []byte) bool {
	if idx := b.index(groupID); idx >= 0 {
		b.items[idx].keys = append(b.items[idx].keys, key)
		return false
	}
	b.items = append(b.items, groupKeyBatch{groupID: groupID, keys: [][]byte{key}})
	return true
}

func (b *groupKeyBatches) appendAll(groupID uint64, keys [][]byte) {
	if idx := b.index(groupID); idx >= 0 {
		b.items[idx].keys = append(b.items[idx].keys, keys...)
		return
	}
	b.items = append(b.items, groupKeyBatch{groupID: groupID, keys: append([][]byte(nil), keys...)})
}

func (b *groupKeyBatches) keys(groupID uint64) [][]byte {
	if idx := b.index(groupID); idx >= 0 {
		return b.items[idx].keys
	}
	return nil
}

// QueryPreparedLocked executes a prepared locking SELECT (... FOR UPDATE /
// FOR NO KEY UPDATE / FOR SHARE / FOR KEY SHARE [OF tables] [NOWAIT | SKIP LOCKED])
// inside the active interactive distributed transaction, always acquiring
// linearizable shard-leader locks and recording locked preimages for Raft
// failover digest-CAS protection.
func (s *DistributedTxSession) QueryPreparedLocked(
	ctx context.Context,
	compiled *query.Statement,
	tree *sqlast.SelectStmt,
	args []any,
	execOpts query.ExecOptions,
) (query.Cursor, func() error, error) {
	cursor, exec, _, err := s.queryPreparedLockedIntoExec(ctx, compiled, tree, args, execOpts)
	if err != nil {
		return query.Cursor{}, nil, err
	}
	return cursor, func() error {
		exec.Release()
		// The locks this statement took must cover the idle window that
		// starts now; renew inline if due.
		_ = s.txn.RenewRowLocksIfDue(ctx)
		return nil
	}, nil
}

func (s *DistributedTxSession) isRepeatableOrSerializable() bool {
	return s.isolation == driver.IsolationRepeatableRead ||
		s.isolation == driver.IsolationSerializable
}

func (s *DistributedTxSession) recordLockedPreimage(groupID uint64, key []byte, found bool, val []byte) {
	if s == nil || s.coord == nil || s.txn == nil {
		return
	}
	if rec, ok := s.coord.Participants().(lockedPreimageRecorder); ok {
		rec.RecordLockedPreimage(groupID, s.txn.ID(), key, found, val)
	}
}

func sqlLockModeToStrength(mode sqlast.RowLockMode) distributedtxn.RowLockStrength {
	switch mode {
	case sqlast.RowLockKeyShare:
		return distributedtxn.RowLockStrengthKeyShare
	case sqlast.RowLockShare:
		return distributedtxn.RowLockStrengthShare
	case sqlast.RowLockNoKeyUpdate:
		return distributedtxn.RowLockStrengthNoKeyUpdate
	case sqlast.RowLockUpdate:
		return distributedtxn.RowLockStrengthUpdate
	default:
		return distributedtxn.RowLockStrengthNone
	}
}

func appendLowerIdent(dst []byte, s string) []byte {
	for i := range len(s) {
		c := s[i]
		if c >= utf8.RuneSelf {
			for _, r := range s[i:] {
				dst = utf8.AppendRune(dst, unicode.ToLower(r))
			}
			return dst
		}
		dst = append(dst, textscan.Lower(c))
	}
	return dst
}

func (snap *Snapshot) resolveLockedTableRefs(tree *sqlast.SelectStmt) ([]lockedTableRef, error) {
	if tree == nil || len(tree.From) == 0 {
		return nil, sqlast.NewFeatureNotSupportedError("", 0, "FOR UPDATE/SHARE is not allowed without a FROM table")
	}
	ofTables := tree.LockTables()
	var ofSet *bytemap.Set
	var buf [128]byte
	if len(ofTables) > 0 {
		ofSet = bytemap.NewSet(len(ofTables))
		for _, name := range ofTables {
			ofSet.Add(appendLowerIdent(buf[:0], name))
		}
	}
	var refs []lockedTableRef
	var matchedOF bytemap.Set
	var nameBuf [128]byte
	var aliasBuf [128]byte
	for i := range tree.From {
		ref := &tree.From[i]
		nameLower := appendLowerIdent(nameBuf[:0], ref.Name)
		aliasLower := appendLowerIdent(aliasBuf[:0], ref.Alias)
		inOF := false
		if ofSet != nil && ofSet.Len() > 0 {
			if len(aliasLower) != 0 && ofSet.Has(aliasLower) {
				inOF = true
				matchedOF.Add(aliasLower)
			} else if len(nameLower) != 0 && ofSet.Has(nameLower) {
				inOF = true
				matchedOF.Add(nameLower)
			}
			if !inOF {
				continue
			}
		}
		if ref.Kind != sqlast.RelationTable {
			if inOF {
				return nil, sqlast.NewFeatureNotSupportedError(
					"",
					ref.Pos,
					fmt.Sprintf("FOR UPDATE/SHARE cannot be applied to non-table relation %q", ref.Alias),
				)
			}
			continue
		}
		pkPointers, pkCols, _ := snap.tableMeta(ref.Name)
		refs = append(refs, lockedTableRef{
			fromIdx:    i,
			tableName:  ref.Name,
			alias:      ref.Alias,
			pkPointers: pkPointers,
			pkCols:     pkCols,
			pos:        ref.Pos,
		})
	}
	if ofSet != nil && ofSet.Len() > 0 && matchedOF.Len() < ofSet.Len() {
		return nil, sqlast.NewFeatureNotSupportedError("", 0, "FOR UPDATE/SHARE OF target table not found in FROM clause")
	}
	if len(refs) == 0 {
		return nil, sqlast.NewFeatureNotSupportedError("", 0, "FOR UPDATE/SHARE has no lockable base table in FROM clause")
	}
	return refs, nil
}

func evalLimitOffsetOperand(op *sqlast.Operand, args []any) (int64, bool, error) {
	if op == nil {
		return 0, false, nil
	}
	switch op.Kind {
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(op.Text, 10, 64)
		if err != nil {
			return 0, false, err
		}
		if v < 0 {
			return 0, true, nil
		}
		return v, true, nil
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return 0, false, fmt.Errorf("missing parameter $%d for LIMIT/OFFSET", op.Ordinal+1)
		}
		switch v := args[op.Ordinal].(type) {
		case nil:
			return 0, false, nil
		case int:
			if v < 0 {
				return 0, true, nil
			}
			return int64(v), true, nil
		case int32:
			if v < 0 {
				return 0, true, nil
			}
			return int64(v), true, nil
		case int64:
			if v < 0 {
				return 0, true, nil
			}
			return v, true, nil
		case uint64:
			if v > 1<<62 {
				return 1 << 62, true, nil
			}
			return int64(v), true, nil
		case string:
			parsed, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return 0, false, err
			}
			if parsed < 0 {
				return 0, true, nil
			}
			return parsed, true, nil
		default:
			return 0, false, fmt.Errorf("unsupported LIMIT/OFFSET parameter type %T", v)
		}
	default:
		return 0, false, nil
	}
}

func (s *DistributedTxSession) queryPreparedLockedIntoExec(
	ctx context.Context,
	compiled *query.Statement,
	tree *sqlast.SelectStmt,
	args []any,
	execOpts query.ExecOptions,
) (query.Cursor, *query.Exec, distributedTxQueryStats, error) {
	if execOpts.Clock == (query.Clock{}) {
		execOpts.Clock = sqlClockFrom(ctx)
	}
	if s == nil || s.txn == nil {
		return query.Cursor{}, nil, distributedTxQueryStats{}, driver.ErrNoTransaction
	}
	if err := ctx.Err(); err != nil {
		return query.Cursor{}, nil, distributedTxQueryStats{}, err
	}
	snap := s.executor.catalog.Current()
	if snap == nil {
		return query.Cursor{}, nil, distributedTxQueryStats{}, ErrNoCatalog
	}

	strength := sqlLockModeToStrength(tree.LockMode)
	if strength == distributedtxn.RowLockStrengthNone {
		return s.queryPreparedIntoExec(ctx, compiled, tree, args, execOpts)
	}
	if s.readOnly && strength.IsExclusive() {
		return query.Cursor{}, nil, distributedTxQueryStats{}, driver.ErrReadOnlyTransaction
	}

	waitMode := distributedtxn.RowLockWaitBlock
	if tree.NoWait {
		waitMode = distributedtxn.RowLockWaitNoWait
	} else if tree.SkipLocked {
		waitMode = distributedtxn.RowLockWaitSkipLocked
	}

	lockedRefs, err := snap.resolveLockedTableRefs(tree)
	if err != nil {
		return query.Cursor{}, nil, distributedTxQueryStats{}, err
	}
	var lockedTableSet bytemap.Set
	lockedTableSet.Reserve(len(lockedRefs))
	for _, lr := range lockedRefs {
		lockedTableSet.AddString(lr.tableName)
	}

	limitVal, hasLimit, err := evalLimitOffsetOperand(tree.Limit, args)
	if err != nil {
		return query.Cursor{}, nil, distributedTxQueryStats{}, err
	}
	offsetVal, hasOffset, err := evalLimitOffsetOperand(tree.Offset, args)
	if err != nil {
		return query.Cursor{}, nil, distributedTxQueryStats{}, err
	}
	needRows := -1
	if hasLimit {
		need64 := limitVal
		if hasOffset {
			need64 += offsetVal
		}
		if need64 < 0 {
			need64 = 0
		}
		if need64 > 1<<30 {
			need64 = 1 << 30
		}
		needRows = int(need64)
	}

	// Load candidate tables into an initial in-memory store.Database.
	tables := collectSelectPhysicalTables(tree)
	var initDB store.Database
	primaryTable := ""
	var touchedGroups flatmap.SmallSet[uint64]
	pointLookup := false
	var tableIdx bytemap.Table[uint32]
	if len(tables) > 0 {
		tableIdx.Reserve(len(tables))
	}
	scannedRows := make([]scannedTableRows, len(tables))

	for i, table := range tables {
		if i == 0 {
			primaryTable = table
		}
		col, colErr := initDB.CreateTable(table, store.Options{})
		if colErr != nil {
			return query.Cursor{}, nil, distributedTxQueryStats{}, colErr
		}
		tableIdx.PutString(table, uint32(i))
		rowStore := &scannedRows[i]
		rowStore.locked = lockedTableSet.HasString(table)

		pkPointers, pkCols, _ := snap.tableMeta(table)
		if len(tables) == 1 && tree.With == nil && tree.Set == nil &&
			len(tree.From) == 1 && tree.From[0].Kind == sqlast.RelationTable &&
			!dmlExprHasSubquery(tree.Where) && snap.tableShardedByPrimaryKey(table, pkPointers) {
			if orderedKey, ok := exactPrimaryKeyFromExpr(tree.Where, pkCols, args); ok {
				groupID, _, routeErr := snap.routeTableKey(table, orderedKey)
				if routeErr != nil {
					return query.Cursor{}, nil, distributedTxQueryStats{}, routeErr
				}
				touchedGroups.Add(groupID)
				pointLookup = true
				key, _, keyErr := encodeTableDistributedKey(table, orderedKey)
				if keyErr != nil {
					return query.Cursor{}, nil, distributedTxQueryStats{}, keyErr
				}
				doc, found, readErr := s.txn.Read(ctx, groupID, key)
				if readErr != nil {
					return query.Cursor{}, nil, distributedTxQueryStats{}, wrapDistributedTxError(readErr)
				}
				if found {
					r := distributedCandidateRow{groupID: groupID, key: key, pk: key[len(table)+1:], doc: doc}
					rowStore.put(r)
					if _, putErr := col.Put(r.pk, r.doc); putErr != nil {
						return query.Cursor{}, nil, distributedTxQueryStats{}, putErr
					}
				}
				continue
			}
		}

		shards, shardErr := snap.tableShardsInto(table, nil)
		if shardErr != nil {
			return query.Cursor{}, nil, distributedTxQueryStats{}, shardErr
		}
		for _, sh := range shards {
			touchedGroups.Add(sh.groupID)
		}
		scanErr := s.forEachTableRow(ctx, snap, table, func(r distributedCandidateRow) error {
			r = r.clone()
			rowStore.put(r)
			_, putErr := col.Put(r.pk, r.doc)
			return putErr
		})
		if scanErr != nil {
			return query.Cursor{}, nil, distributedTxQueryStats{}, scanErr
		}
	}

	// Build a candidate probe SELECT without LIMIT/OFFSET or LockMode that retains
	// original columns (preserving ORDER BY output ordinals and parameter slots)
	// and appends the full document of each locked From relation.
	probeStmt := *tree
	probeStmt.LockMode = sqlast.RowLockNone
	probeStmt.NoWait = false
	probeStmt.SkipLocked = false
	probeStmt.Limit = nil
	probeStmt.Offset = nil
	origCols := len(tree.Columns)
	probeCols := make([]sqlast.ResultColumn, origCols+len(lockedRefs))
	copy(probeCols, tree.Columns)
	for i, lr := range lockedRefs {
		probeCols[origCols+i] = sqlast.ResultColumn{
			Path: &sqlast.PathExpr{Source: lr.fromIdx, Pos: lr.pos},
			Pos:  lr.pos,
		}
	}
	probeStmt.Columns = probeCols
	probeStmt.Params = len(args)

	probeCompiled, prepErr := query.PrepareParsedStatement("", &probeStmt)
	if prepErr != nil {
		return query.Cursor{}, nil, distributedTxQueryStats{}, prepErr
	}
	defer probeCompiled.Release()

	extractCandidates := func(db *store.Database) ([][]lockedKeyRef, error) {
		pExec := &query.Exec{Options: execOpts}
		defer pExec.Release()
		var pSrc query.Source
		if primaryTable != "" {
			pSrc = query.FromDatabase(db.Snapshot(), primaryTable)
		}
		pCur, runErr := probeCompiled.RunInto(pExec, pSrc, args)
		if runErr != nil {
			return nil, runErr
		}
		var out [][]lockedKeyRef
		for {
			hasNext, nextErr := pCur.NextWithCancel(execOpts.Cancel)
			if nextErr != nil {
				return nil, nextErr
			}
			if !hasNext {
				break
			}
			tuple := make([]lockedKeyRef, 0, len(lockedRefs))
			for i, lr := range lockedRefs {
				cell := pCur.Cell(origCols + i)
				doc := cell.Payload()
				if len(doc) == 0 {
					// NULL-padded side of an OUTER JOIN has no base row to lock.
					continue
				}
				orderedKey, pkKey, pkErr := extractDistributedPrimaryKey(doc, lr.pkPointers)
				if pkErr != nil {
					return nil, pkErr
				}
				tablePos := -1
				var row distributedCandidateRow
				var hasRow bool
				if tIdx, ok := tableIdx.GetString(lr.tableName); ok {
					tablePos = int(tIdx)
					if rIdx, rok := scannedRows[tIdx].byPK.GetString(pkKey); rok {
						row = scannedRows[tIdx].rows[rIdx]
						hasRow = true
					}
				}
				var groupID uint64
				var key []byte
				var pk []byte
				var preDoc []byte
				if hasRow {
					groupID = row.groupID
					key = row.key
					pk = row.pk
					preDoc = row.doc
				} else {
					var routeErr error
					groupID, _, routeErr = snap.routeTableKey(lr.tableName, orderedKey)
					if routeErr != nil {
						return nil, routeErr
					}
					var keyErr error
					key, _, keyErr = encodeTableDistributedKey(lr.tableName, orderedKey)
					if keyErr != nil {
						return nil, keyErr
					}
					pk = key[len(lr.tableName)+1:]
					preDoc = bytes.Clone(doc)
				}
				tuple = append(tuple, lockedKeyRef{
					tableIdx: i,
					tablePos: tablePos,
					table:    lr.tableName,
					groupID:  groupID,
					pk:       pk,
					key:      key,
					preDoc:   preDoc,
				})
			}
			out = append(out, tuple)
		}
		return out, nil
	}

	candidates, candErr := extractCandidates(&initDB)
	if candErr != nil {
		return query.Cursor{}, nil, distributedTxQueryStats{}, candErr
	}

	lockCheckpoint := s.txn.LockLogLen()
	// Track final surviving locked rows per locked table.
	finalLockedDocs := make([]lockedTableDocs, len(tables))
	// Track all newly acquired keys across groups in this statement for clean rollback on error.
	var stmtAcquiredByGroup groupKeyBatches
	rollbackStmtLocks := func() {
		for _, item := range stmtAcquiredByGroup.items {
			_ = s.txn.ReleaseRowLocksSince(context.WithoutCancel(ctx), lockCheckpoint, item.groupID, item.keys)
		}
	}

	// Re-evaluate a single candidate tuple whose fresh post-lock document(s) changed under READ COMMITTED.
	reevalCandidate := func(tuple []lockedKeyRef, freshByKey *bytemap.Table[[]byte]) (bool, error) {
		var evalDB store.Database
		for ti, table := range tables {
			col, colErr := evalDB.CreateTable(table, store.Options{})
			if colErr != nil {
				return false, colErr
			}
			if !scannedRows[ti].locked {
				for ri := range scannedRows[ti].rows {
					r := &scannedRows[ti].rows[ri]
					if _, putErr := col.Put(r.pk, r.doc); putErr != nil {
						return false, putErr
					}
				}
				continue
			}
			for _, ref := range tuple {
				if ref.tablePos != ti {
					continue
				}
				doc, ok := freshByKey.Get(ref.key)
				if !ok || len(doc) == 0 {
					return false, nil
				}
				if _, putErr := col.Put(ref.pk, doc); putErr != nil {
					return false, putErr
				}
			}
		}
		matched, mErr := extractCandidates(&evalDB)
		if mErr != nil {
			return false, mErr
		}
		return len(matched) > 0, nil
	}

	// Verify post-lock linearizable freshness for a set of locked keys.
	// Returns freshDocs[key] (nil/absent if deleted), changed flag, and max fresh version TS.
	refreshLockedKeys := func(refs []lockedKeyRef) (*bytemap.Table[[]byte], *bytemap.Table[bool], bool, hlc.Timestamp, error) {
		freshDocs := bytemap.NewTable[[]byte](len(refs))
		freshFound := bytemap.NewTable[bool](len(refs))
		changed := false
		var maxTS hlc.Timestamp
		readTS := s.txn.ReadCut().ReadTS
		for _, ref := range refs {
			if freshFound.Has(ref.key) {
				continue
			}
			val, found, verTS, readErr := s.txn.ReadLatest(ctx, ref.groupID, ref.key)
			if readErr != nil {
				return nil, nil, false, hlc.Timestamp{}, wrapDistributedTxError(readErr)
			}
			freshFound.Put(ref.key, found)
			if found {
				freshDocs.Put(ref.key, val)
			}
			if maxTS.Less(verTS) {
				maxTS = verTS
			}
			if !found || !bytes.Equal(val, ref.preDoc) || (!verTS.IsEmpty() && readTS.Less(verTS)) {
				changed = true
			}
		}
		return freshDocs, freshFound, changed, maxTS, nil
	}

	if len(candidates) > 0 && needRows != 0 {
		switch waitMode {
		case distributedtxn.RowLockWaitSkipLocked:
			survivingCount := 0
			var keptKeySet bytemap.Set
			chunkSize := len(candidates)
			if needRows > 0 {
				chunkSize = min(max(needRows*2, 16), 256)
			}
			for start := 0; start < len(candidates); start += chunkSize {
				if needRows > 0 && survivingCount >= needRows {
					break
				}
				end := min(start+chunkSize, len(candidates))
				chunk := candidates[start:end]

				// Group unique candidate keys in this chunk by shard groupID.
				type grpBatch struct {
					groupID uint64
					keys    [][]byte
					seen    bytemap.Set
				}
				var grpBatches []grpBatch
				var groupIDs []uint64
				findBatch := func(gid uint64) *grpBatch {
					for i := range grpBatches {
						if grpBatches[i].groupID == gid {
							return &grpBatches[i]
						}
					}
					grpBatches = append(grpBatches, grpBatch{groupID: gid})
					groupIDs = append(groupIDs, gid)
					return &grpBatches[len(grpBatches)-1]
				}
				for _, tuple := range chunk {
					for _, ref := range tuple {
						gb := findBatch(ref.groupID)
						if gb.seen.Add(ref.key) {
							gb.keys = append(gb.keys, ref.key)
						}
					}
				}
				slices.Sort(groupIDs)

				var acquiredSet bytemap.Set
				for _, gid := range groupIDs {
					gb := findBatch(gid)
					res, acqErr := s.txn.AcquireRowLocks(ctx, gid, gb.keys, strength, distributedtxn.RowLockWaitSkipLocked, 0)
					if acqErr != nil {
						rollbackStmtLocks()
						return query.Cursor{}, nil, distributedTxQueryStats{}, wrapDistributedTxError(acqErr)
					}
					for idx, k := range gb.keys {
						if res.Acquired(idx) {
							acquiredSet.Add(k)
							stmtAcquiredByGroup.append(gid, k)
						}
					}
				}

				// Walk chunk candidates in ORDER BY order; keep surviving acquired rows up to needRows,
				// releasing any partially-acquired or surplus over-fetched locks!
				var surplusByGroup groupKeyBatches
				addSurplus := func(gid uint64, k []byte) {
					surplusByGroup.append(gid, k)
				}

				for _, tuple := range chunk {
					if needRows > 0 && survivingCount >= needRows {
						for _, ref := range tuple {
							if acquiredSet.Has(ref.key) {
								addSurplus(ref.groupID, ref.key)
							}
						}
						continue
					}
					allAcquired := true
					for _, ref := range tuple {
						if !acquiredSet.Has(ref.key) {
							allAcquired = false
							break
						}
					}
					if !allAcquired {
						for _, ref := range tuple {
							if acquiredSet.Has(ref.key) {
								addSurplus(ref.groupID, ref.key)
							}
						}
						continue
					}

					freshDocs, freshFound, changed, maxTS, refErr := refreshLockedKeys(tuple)
					if refErr != nil {
						rollbackStmtLocks()
						return query.Cursor{}, nil, distributedTxQueryStats{}, refErr
					}
					if changed {
						if s.isRepeatableOrSerializable() {
							rollbackStmtLocks()
							return query.Cursor{}, nil, distributedTxQueryStats{},
								fmt.Errorf("%w: could not serialize access due to concurrent update", driver.ErrTransactionConflict)
						}
						s.txn.AdvanceReadCut(maxTS)
						ok, reevalErr := reevalCandidate(tuple, freshDocs)
						if reevalErr != nil {
							rollbackStmtLocks()
							return query.Cursor{}, nil, distributedTxQueryStats{}, reevalErr
						}
						if !ok {
							for _, ref := range tuple {
								addSurplus(ref.groupID, ref.key)
							}
							continue
						}
					}

					survivingCount++
					for _, ref := range tuple {
						keptKeySet.Add(ref.key)
						doc, _ := freshDocs.Get(ref.key)
						found, _ := freshFound.Get(ref.key)
						if found && ref.tablePos >= 0 {
							finalLockedDocs[ref.tablePos].put(ref.pk, doc)
						}
						s.recordLockedPreimage(ref.groupID, ref.key, found, doc)
					}
				}

				// Release any surplus or predicate-rejected locks that aren't held by a surviving row.
				for _, item := range surplusByGroup.items {
					var toRelease [][]byte
					for _, k := range item.keys {
						if !keptKeySet.Has(k) {
							toRelease = append(toRelease, k)
						}
					}
					if len(toRelease) > 0 {
						_ = s.txn.ReleaseRowLocksSince(ctx, lockCheckpoint, item.groupID, toRelease)
					}
				}
			}

		default: // RowLockWaitBlock or RowLockWaitNoWait
			candPos := 0
			survivingCount := 0
			for round := 0; round < maxReadCommittedReevals && candPos < len(candidates); round++ {
				if needRows > 0 && survivingCount >= needRows {
					break
				}
				batchEnd := len(candidates)
				if needRows > 0 {
					rem := needRows - survivingCount
					if candPos+rem < batchEnd {
						batchEnd = candPos + rem
					}
				}
				batch := candidates[candPos:batchEnd]
				candPos = batchEnd

				// Group unique keys by shard groupID in canonical ascending order to avoid deadlocks.
				var grpKeys groupKeyBatches
				var seenKey bytemap.Set
				var groupIDs []uint64
				var batchRefs []lockedKeyRef
				for _, tuple := range batch {
					for _, ref := range tuple {
						if !seenKey.Add(ref.key) {
							continue
						}
						batchRefs = append(batchRefs, ref)
						if grpKeys.append(ref.groupID, ref.key) {
							groupIDs = append(groupIDs, ref.groupID)
						}
					}
				}
				slices.Sort(groupIDs)

				for _, gid := range groupIDs {
					keys := grpKeys.keys(gid)
					slices.SortFunc(keys, bytes.Compare)
					if _, acqErr := s.txn.AcquireRowLocks(ctx, gid, keys, strength, waitMode, s.lockTimeout); acqErr != nil {
						rollbackStmtLocks()
						return query.Cursor{}, nil, distributedTxQueryStats{}, wrapDistributedTxError(acqErr)
					}
					stmtAcquiredByGroup.appendAll(gid, keys)
				}

				freshDocs, freshFound, changed, maxTS, refErr := refreshLockedKeys(batchRefs)
				if refErr != nil {
					rollbackStmtLocks()
					return query.Cursor{}, nil, distributedTxQueryStats{}, refErr
				}
				if changed {
					if s.isRepeatableOrSerializable() {
						rollbackStmtLocks()
						return query.Cursor{}, nil, distributedTxQueryStats{},
							fmt.Errorf("%w: could not serialize access due to concurrent update", driver.ErrTransactionConflict)
					}
					s.txn.AdvanceReadCut(maxTS)
				}

				var keptInRound bytemap.Set
				var rejectedByGroup groupKeyBatches
				for _, tuple := range batch {
					if changed {
						ok, reevalErr := reevalCandidate(tuple, freshDocs)
						if reevalErr != nil {
							rollbackStmtLocks()
							return query.Cursor{}, nil, distributedTxQueryStats{}, reevalErr
						}
						if !ok {
							for _, ref := range tuple {
								rejectedByGroup.append(ref.groupID, ref.key)
							}
							continue
						}
					}
					survivingCount++
					for _, ref := range tuple {
						keptInRound.Add(ref.key)
						doc, _ := freshDocs.Get(ref.key)
						found, _ := freshFound.Get(ref.key)
						if found && ref.tablePos >= 0 {
							finalLockedDocs[ref.tablePos].put(ref.pk, doc)
						}
						s.recordLockedPreimage(ref.groupID, ref.key, found, doc)
					}
				}
				for _, item := range rejectedByGroup.items {
					var toRelease [][]byte
					for _, k := range item.keys {
						if !keptInRound.Has(k) {
							toRelease = append(toRelease, k)
						}
					}
					if len(toRelease) > 0 {
						_ = s.txn.ReleaseRowLocksSince(ctx, lockCheckpoint, item.groupID, toRelease)
					}
				}
				if needRows <= 0 {
					break
				}
			}
		}
	}

	// Build final store.Database containing ONLY surviving locked rows (with fresh
	// post-lock documents) for locked tables + all scanned rows for non-locked tables.
	var finalDB store.Database
	for ti, table := range tables {
		col, colErr := finalDB.CreateTable(table, store.Options{})
		if colErr != nil {
			return query.Cursor{}, nil, distributedTxQueryStats{}, colErr
		}
		if scannedRows[ti].locked {
			ld := &finalLockedDocs[ti]
			for i := range ld.pks {
				if _, putErr := col.Put(ld.pks[i], ld.docs[i]); putErr != nil {
					return query.Cursor{}, nil, distributedTxQueryStats{}, putErr
				}
			}
			continue
		}
		for ri := range scannedRows[ti].rows {
			r := &scannedRows[ti].rows[ri]
			if _, putErr := col.Put(r.pk, r.doc); putErr != nil {
				return query.Cursor{}, nil, distributedTxQueryStats{}, putErr
			}
		}
	}

	exec := &query.Exec{Options: execOpts}
	var src query.Source
	if primaryTable != "" {
		src = query.FromDatabase(finalDB.Snapshot(), primaryTable)
	}
	cursor, runErr := compiled.RunInto(exec, src, args)
	if runErr != nil {
		exec.Release()
		return query.Cursor{}, nil, distributedTxQueryStats{}, runErr
	}
	return cursor, exec, distributedTxQueryStats{
		shardsFanned: touchedGroups.Len(),
		pointLookup:  pointLookup,
	}, nil
}
