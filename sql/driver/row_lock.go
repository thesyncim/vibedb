package driver

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/rowlock"
)

type rowLockKey struct {
	table string
	pk    string
}

type rowLockUpgrade struct {
	key      rowLockKey
	prevMode rowLockMode
}

// rowLockMode is a PostgreSQL row-level lock strength, ordered so that a
// stronger mode conflicts with a superset of what a weaker one conflicts
// with. A transaction that locks the same row twice holds the stronger mode.
type rowLockMode = rowlock.Strength

const (
	rowLockKeyShare    = rowlock.KeyShare
	rowLockShare       = rowlock.Share
	rowLockNoKeyUpdate = rowlock.NoKeyUpdate
	rowLockUpdate      = rowlock.Update
)

func rowLockModeOf(mode sqlast.RowLockMode) rowLockMode {
	switch mode {
	case sqlast.RowLockKeyShare:
		return rowLockKeyShare
	case sqlast.RowLockShare:
		return rowLockShare
	case sqlast.RowLockNoKeyUpdate:
		return rowLockNoKeyUpdate
	default:
		return rowLockUpdate
	}
}

// rowLockConflicts delegates to the shared PostgreSQL row-level lock matrix.
func rowLockConflicts(held, requested rowLockMode) bool {
	return held.ConflictsWith(requested)
}

type rowLockHolder struct {
	owner *tx
	mode  rowLockMode
}

type rowLockEntry struct {
	holders []rowLockHolder
	waitCh  chan struct{}
}

func (e *rowLockEntry) holderIndex(owner *tx) int {
	for i := range e.holders {
		if e.holders[i].owner == owner {
			return i
		}
	}
	return -1
}

// removeHolder drops owner's lock and reports whether it held one.
func (e *rowLockEntry) removeHolder(owner *tx) bool {
	idx := e.holderIndex(owner)
	if idx < 0 {
		return false
	}
	last := len(e.holders) - 1
	e.holders[idx] = e.holders[last]
	e.holders[last] = rowLockHolder{}
	e.holders = e.holders[:last]
	return true
}

type rowLockWaiter struct {
	owner    *tx
	blockers []*tx
}

// rowLockTable coordinates PostgreSQL SELECT ... FOR UPDATE / NO KEY UPDATE /
// SHARE / KEY SHARE row locks across concurrent transactions. Its mutex is
// never held while waiting on a conflicting lock, and every transaction
// releases its held locks in tx.finish() (both COMMIT and ROLLBACK).
type rowLockTable struct {
	mu          sync.Mutex
	activeCount atomic.Int64
	index       *bytemap.Table[uint32]
	slots       []rowLockEntry
	free        []uint32
	waiters     []rowLockWaiter // lazily populated only when a transaction blocks
	waiterPos   map[*tx]int     // lazily initialized under mu; maps waiting tx -> index in waiters
}

func (rl *rowLockTable) hasActive() bool {
	return rl.activeCount.Load() > 0
}

func (rl *rowLockTable) setWaiterLocked(owner *tx, blockers []*tx) {
	if idx, ok := rl.waiterPos[owner]; ok {
		rl.waiters[idx].blockers = blockers
		return
	}
	if rl.waiterPos == nil {
		rl.waiterPos = make(map[*tx]int, 4)
	}
	idx := len(rl.waiters)
	rl.waiters = append(rl.waiters, rowLockWaiter{owner: owner, blockers: blockers})
	rl.waiterPos[owner] = idx
}

func (rl *rowLockTable) removeWaiterLocked(owner *tx) {
	idx, ok := rl.waiterPos[owner]
	if !ok {
		return
	}
	last := len(rl.waiters) - 1
	if idx != last {
		moved := rl.waiters[last]
		rl.waiters[idx] = moved
		rl.waiterPos[moved.owner] = idx
	}
	rl.waiters[last] = rowLockWaiter{}
	rl.waiters = rl.waiters[:last]
	delete(rl.waiterPos, owner)
}

// hasWaitCycleLocked reports whether adding an edge from owner to each tx in
// blockers creates a cycle in the wait-for graph. Caller holds rl.mu.
func (rl *rowLockTable) hasWaitCycleLocked(owner *tx, blockers []*tx) bool {
	if len(rl.waiters) == 0 {
		return false
	}
	var stackBuf [8]*tx
	stack := append(stackBuf[:0], blockers...)
	var visitedBuf [16]bool
	var visited []bool
	if len(rl.waiters) <= len(visitedBuf) {
		visited = visitedBuf[:len(rl.waiters)]
	} else {
		visited = make([]bool, len(rl.waiters))
	}

	for len(stack) > 0 {
		curr := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if curr == owner {
			return true
		}
		wi, ok := rl.waiterPos[curr]
		if !ok || visited[wi] {
			continue
		}
		visited[wi] = true
		if nexts := rl.waiters[wi].blockers; len(nexts) > 0 {
			stack = append(stack, nexts...)
		}
	}
	return false
}

func appendRowLockKey(dst []byte, table, pk string) []byte {
	dst = append(dst[:0], table...)
	dst = append(dst, 0)
	return append(dst, pk...)
}

func (rl *rowLockTable) getOrCreateSlotLocked(keyBytes []byte) (uint32, *rowLockEntry) {
	if rl.index == nil {
		rl.index = bytemap.NewTable[uint32](0)
	}
	if slot, ok := rl.index.Get(keyBytes); ok {
		return slot, &rl.slots[slot]
	}
	var slot uint32
	if n := len(rl.free); n > 0 {
		slot = rl.free[n-1]
		rl.free = rl.free[:n-1]
	} else {
		slot = uint32(len(rl.slots))
		rl.slots = append(rl.slots, rowLockEntry{})
	}
	rl.index.Put(keyBytes, slot)
	return slot, &rl.slots[slot]
}

func (rl *rowLockTable) reclaimSlotLocked(keyBytes []byte, slot uint32) {
	rl.index.Delete(keyBytes)
	e := &rl.slots[slot]
	clear(e.holders)
	e.holders = e.holders[:0]
	e.waitCh = nil
	rl.free = append(rl.free, slot)
}

// acquire takes mode on (table, pk) for owner. transitioned reports that the
// call newly granted or strengthened owner's lock.
func (rl *rowLockTable) acquire(
	ctx context.Context,
	owner *tx,
	table string,
	pk string,
	mode rowLockMode,
	noWait bool,
	skipLocked bool,
) (acquired bool, waited bool, transitioned bool, err error) {
	key := rowLockKey{table: table, pk: pk}
	var keyBuf [128]byte
	keyBytes := appendRowLockKey(keyBuf[:0], table, pk)
	waiting := false
	for {
		rl.mu.Lock()
		if waiting {
			rl.removeWaiterLocked(owner)
			waiting = false
		}
		if err := ctx.Err(); err != nil {
			rl.mu.Unlock()
			return false, waited, false, err
		}
		slot, entry := rl.getOrCreateSlotLocked(keyBytes)
		own := entry.holderIndex(owner)
		if own >= 0 && entry.holders[own].mode >= mode {
			rl.mu.Unlock()
			return true, waited, false, nil
		}
		conflict := false
		for i := range entry.holders {
			if i != own && rowLockConflicts(entry.holders[i].mode, mode) {
				conflict = true
				break
			}
		}
		if !conflict {
			if own >= 0 {
				prevMode := entry.holders[own].mode
				entry.holders[own].mode = mode
				if len(owner.savepoints) > 0 {
					owner.rowLockUpgrades = append(owner.rowLockUpgrades, rowLockUpgrade{
						key:      key,
						prevMode: prevMode,
					})
				}
			} else {
				entry.holders = append(entry.holders, rowLockHolder{owner: owner, mode: mode})
				owner.rowLocks = append(owner.rowLocks, key)
				rl.activeCount.Add(1)
			}
			rl.mu.Unlock()
			return true, waited, true, nil
		}
		if own < 0 && len(entry.holders) == 0 {
			rl.reclaimSlotLocked(keyBytes, slot)
		}

		// Lock conflict with another active transaction.
		if noWait {
			rl.mu.Unlock()
			return false, waited, false, &LockNotAvailableError{Table: table}
		}
		if skipLocked {
			rl.mu.Unlock()
			return false, waited, false, nil
		}
		// Collect conflicting holders and check wait-for graph for deadlocks.
		var blockers []*tx
		for i := range entry.holders {
			if i != own && rowLockConflicts(entry.holders[i].mode, mode) {
				blockers = append(blockers, entry.holders[i].owner)
			}
		}
		if rl.hasWaitCycleLocked(owner, blockers) {
			rl.mu.Unlock()
			return false, waited, false, &DeadlockDetectedError{
				Detail: fmt.Sprintf("table %q key %q", table, pk),
			}
		}
		rl.setWaiterLocked(owner, blockers)
		waiting = true
		if entry.waitCh == nil {
			entry.waitCh = make(chan struct{})
		}
		ch := entry.waitCh
		rl.mu.Unlock()

		select {
		case <-ch:
			waited = true
		case <-ctx.Done():
			rl.mu.Lock()
			rl.removeWaiterLocked(owner)
			rl.mu.Unlock()
			return false, waited, false, ctx.Err()
		}
	}
}

func (rl *rowLockTable) releaseOwner(owner *tx) {
	if owner == nil {
		return
	}
	rl.releaseFrom(owner, 0)
}

func (rl *rowLockTable) releaseHolderLocked(owner *tx, keyBuf []byte, key rowLockKey) {
	if rl.index == nil {
		return
	}
	keyBytes := appendRowLockKey(keyBuf[:0], key.table, key.pk)
	slot, ok := rl.index.Get(keyBytes)
	if !ok {
		return
	}
	entry := &rl.slots[slot]
	if entry.removeHolder(owner) {
		rl.activeCount.Add(-1)
		if entry.waitCh != nil {
			close(entry.waitCh)
			entry.waitCh = nil
		}
		if len(entry.holders) == 0 {
			rl.reclaimSlotLocked(keyBytes, slot)
		}
	}
}

func (rl *rowLockTable) releaseFrom(owner *tx, startIdx int) {
	if owner == nil {
		return
	}
	if startIdx == 0 && len(owner.rowLockUpgrades) > 0 {
		clear(owner.rowLockUpgrades)
		owner.rowLockUpgrades = owner.rowLockUpgrades[:0]
	}
	if startIdx >= len(owner.rowLocks) {
		return
	}
	var keyBuf [128]byte
	rl.mu.Lock()
	if startIdx == 0 {
		rl.removeWaiterLocked(owner)
	}
	for i := startIdx; i < len(owner.rowLocks); i++ {
		rl.releaseHolderLocked(owner, keyBuf[:], owner.rowLocks[i])
	}
	clear(owner.rowLocks[startIdx:])
	owner.rowLocks = owner.rowLocks[:startIdx]
	rl.mu.Unlock()
}

// downgradeUpgradesFrom reverts lock-mode upgrades recorded from startIdx
// onward in LIFO order and wakes any waiters blocked by the stronger mode.
func (rl *rowLockTable) downgradeUpgradesFrom(owner *tx, startIdx int) {
	if owner == nil || startIdx >= len(owner.rowLockUpgrades) {
		return
	}
	var keyBuf [128]byte
	rl.mu.Lock()
	for i := len(owner.rowLockUpgrades) - 1; i >= startIdx; i-- {
		up := owner.rowLockUpgrades[i]
		if rl.index == nil {
			continue
		}
		keyBytes := appendRowLockKey(keyBuf[:0], up.key.table, up.key.pk)
		slot, ok := rl.index.Get(keyBytes)
		if !ok {
			continue
		}
		entry := &rl.slots[slot]
		own := entry.holderIndex(owner)
		if own >= 0 && entry.holders[own].mode > up.prevMode {
			entry.holders[own].mode = up.prevMode
			if entry.waitCh != nil {
				close(entry.waitCh)
				entry.waitCh = nil
			}
		}
	}
	clear(owner.rowLockUpgrades[startIdx:])
	owner.rowLockUpgrades = owner.rowLockUpgrades[:startIdx]
	rl.mu.Unlock()
}

// releaseExceptKeys releases every lock in owner.rowLocks[startIdx:] whose
// encoded (table, pk) key is not present in keep.
func (rl *rowLockTable) releaseExceptKeys(
	owner *tx,
	startIdx int,
	keep *bytemap.Set,
) {
	if owner == nil || startIdx >= len(owner.rowLocks) {
		return
	}
	var keyBuf [128]byte
	rl.mu.Lock()
	writeIdx := startIdx
	for i := startIdx; i < len(owner.rowLocks); i++ {
		key := owner.rowLocks[i]
		keyBytes := appendRowLockKey(keyBuf[:0], key.table, key.pk)
		if keep != nil && keep.Has(keyBytes) {
			owner.rowLocks[writeIdx] = key
			writeIdx++
			continue
		}
		rl.releaseHolderLocked(owner, keyBuf[:], key)
	}
	clear(owner.rowLocks[writeIdx:])
	owner.rowLocks = owner.rowLocks[:writeIdx]
	rl.mu.Unlock()
}

// releaseExcept releases every lock in owner.rowLocks[startIdx:] on table whose
// primary key is not present in keep, preserving locks acquired earlier in the
// transaction (before startIdx) and locks still needed by the statement.
func (rl *rowLockTable) releaseExcept(
	owner *tx,
	startIdx int,
	table string,
	keep *bytemap.Set,
) {
	if owner == nil || startIdx >= len(owner.rowLocks) {
		return
	}
	var keyBuf [128]byte
	rl.mu.Lock()
	writeIdx := startIdx
	for i := startIdx; i < len(owner.rowLocks); i++ {
		key := owner.rowLocks[i]
		if key.table == table && keep != nil && keep.HasString(key.pk) {
			owner.rowLocks[writeIdx] = key
			writeIdx++
			continue
		}
		rl.releaseHolderLocked(owner, keyBuf[:], key)
	}
	clear(owner.rowLocks[writeIdx:])
	owner.rowLocks = owner.rowLocks[:writeIdx]
	rl.mu.Unlock()
}

func (s *stmt) emptyRowLockSource() (query.Source, error) {
	if !s.query.RequiresCatalog() {
		return query.FromSnapshot(store.Snapshot{}), nil
	}
	var db store.Database
	var seen bytemap.Set
	seen.Reserve(len(s.dependencies) + 1)
	if col := s.query.Table(); col != "" {
		seen.AddString(col)
		if _, err := db.CreateTable(col, store.Options{}); err != nil {
			return query.Source{}, err
		}
	}
	for _, dep := range s.dependencies {
		if !seen.AddString(dep.name) {
			continue
		}
		if _, err := db.CreateTable(dep.name, store.Options{}); err != nil {
			return query.Source{}, err
		}
	}
	return query.FromDatabase(db.Snapshot(), s.query.Table()), nil
}

func (c *conn) materializeTransactionLockedJoinSource(
	ctx context.Context,
	transaction *tx,
	driving string,
	lockTable string,
	lockedPKs []string,
	dependencies []physicalDependency,
) (query.Source, error) {
	var allowed bytemap.Set
	allowed.Reserve(len(lockedPKs))
	for _, pk := range lockedPKs {
		allowed.AddString(pk)
	}
	rows := func(visit joinRowVisitor) error {
		if transaction.done {
			return fmt.Errorf("vibedb: transaction is finished")
		}
		for _, dependency := range dependencies {
			state, ok := transaction.tables.find(dependency.name)
			if !ok {
				return missingTableDependency(dependency.name, dependency.pos, true)
			}
			restrict := dependency.name == lockTable
			if state.snapshot != nil {
				if err := state.incarnation.rangeSnapshotRaw(state.snapshot, state.limits.MaxKeyBytes, func(key, document []byte) error {
					if err := ctx.Err(); err != nil {
						return err
					}
					if restrict && !allowed.Has(key) {
						return nil
					}
					if shadowed := state.writes.has(string(key)); shadowed {
						return nil
					}
					if !state.Keep(key) {
						return nil
					}
					return visit(dependency.name, key, document)
				}); err != nil {
					return err
				}
			}
			for wi := range state.writes.count() {
				key, mutation := state.writes.at(wi)
				if err := ctx.Err(); err != nil {
					return err
				}
				if restrict && !allowed.HasString(key) {
					continue
				}
				if mutation.Remove {
					continue
				}
				if err := visit(dependency.name, []byte(key), mutation.Document()); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return c.materializeJoinRows(dependencies, driving, rows)
}

func (c *conn) materializeAutocommitLockedJoinSource(
	ctx context.Context,
	driving string,
	lockTable string,
	lockedPKs []string,
	dependencies []physicalDependency,
) (query.Source, error) {
	var allowed *bytemap.Set
	if lockedPKs != nil {
		allowed = bytemap.NewSet(len(lockedPKs))
		for _, pk := range lockedPKs {
			allowed.AddString(pk)
		}
	}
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
				for _, s := range snaps {
					_ = s.Close()
				}
				c.db.mu.RUnlock()
				return missingTableDependency(dep.name, dep.pos, false)
			}
			snap, err := t.collection.Snapshot()
			if err != nil {
				for _, s := range snaps {
					_ = s.Close()
				}
				c.db.mu.RUnlock()
				return err
			}
			snaps = append(snaps, snap)
			tables = append(tables, t)
			maxKeys = append(maxKeys, t.collection.MaxKeyBytes())
			names = append(names, dep.name)
		}
		c.db.mu.RUnlock()

		defer func() {
			for _, s := range snaps {
				_ = s.Close()
			}
		}()

		for i, snap := range snaps {
			name := names[i]
			restrict := allowed != nil && name == lockTable
			if err := tables[i].rangeSnapshotRaw(snap, maxKeys[i], func(key, document []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if restrict && !allowed.Has(key) {
					return nil
				}
				return visit(name, key, document)
			}); err != nil {
				return err
			}
		}
		return nil
	}
	return c.materializeJoinRows(dependencies, driving, rows)
}

// bindTransactionFullTextOverlay lets the next execution's search over rows
// re-read by primary key see the transaction's staged text. A transaction
// with nothing staged parses against its snapshot alone.
func (s *stmt) bindTransactionFullTextOverlay(state *txTable) {
	if state.snapshot == nil || !s.query.UsesFullText() {
		return
	}
	if state.truncated || state.writes.count() != 0 ||
		(state.readCut != nil && !state.readCut.FullOwnership()) {
		s.conn.exec.BindPointFullTextOverlay(state)
	}
}

func (c *conn) pointSnapshotSource(
	ctx context.Context,
	t *table,
	snap *durable.Snapshot,
	keys []string,
) (query.Source, error) {
	c.pointDocs.Reset()
	document := c.pointRaw[:0]
	for _, key := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		var found bool
		var err error
		document, found, err = t.snapshotAppendRaw(snap, document[:0], []byte(key))
		if err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		if found {
			if _, err := c.pointDocs.Append(document); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				return query.Source{}, err
			}
		}
	}
	c.pointRaw = document
	return query.FromSegment(&c.pointDocs), nil
}

func (s *stmt) collectCandidateRowLockPKs(
	sel *sqlast.SelectStmt,
	pkPaths []string,
	maxKeyBytes int,
	source query.Source,
	args []any,
) ([]string, error) {
	keySel := *sel
	keySel.LockMode = sqlast.RowLockNone
	keySel.SkipLocked = false
	keySel.NoWait = false
	if sel.SkipLocked {
		keySel.Limit = nil
		keySel.Offset = nil
	}
	origColCount := len(sel.Columns)
	cols := make([]sqlast.ResultColumn, origColCount+len(pkPaths))
	copy(cols, sel.Columns)
	for i, ptr := range pkPaths {
		segs := parsePrimaryPointerSegments(ptr)
		cols[origColCount+i] = sqlast.ResultColumn{
			Path: &sqlast.PathExpr{
				Source:   0,
				Segments: segs,
			},
			Alias: "__vibedb_lock_pk_" + strconv.Itoa(i),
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
		pks []string
		buf [128]byte
	)
	for cursor.Next() {
		keyBytes := buf[:0]
		ok := true
		for i := range pkPaths {
			cell := cursor.Cell(origColCount + i)
			var matchable bool
			keyBytes, matchable, err = appendCellPrimaryKey(keyBytes, cell, maxKeyBytes-len(keyBytes))
			if err != nil {
				return nil, err
			}
			if !matchable {
				ok = false
				break
			}
		}
		if ok {
			pks = append(pks, string(keyBytes))
		}
	}
	return pks, nil
}

func parsePrimaryPointerSegments(ptr string) []sqlast.Segment {
	trimmed := strings.TrimPrefix(ptr, "/")
	if trimmed == "" {
		return nil
	}
	parts := strings.Split(trimmed, "/")
	segs := make([]sqlast.Segment, len(parts))
	for i, part := range parts {
		unescaped := strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
		segs[i] = sqlast.Segment{Key: unescaped}
	}
	return segs
}

func appendCellPrimaryKey(dst []byte, cell query.Cell, maxKeyBytes int) ([]byte, bool, error) {
	switch cell.Kind() {
	case query.TypeString:
		// TextBytes is the decoded string; Cell.String is the JSON
		// spelling, quotes included, which encodes a different key.
		text, _ := cell.TextBytes()
		return appendBoundedPrimaryScalarKey(dst, text, maxKeyBytes)
	case query.TypeNumber:
		if n, ok := cell.Int64(); ok {
			return appendBoundedPrimaryScalarKey(dst, n, maxKeyBytes)
		}
		if f, ok := cell.Float64(); ok {
			return appendBoundedPrimaryScalarKey(dst, f, maxKeyBytes)
		}
		return dst, false, nil
	case query.TypeBool:
		b, ok := cell.Bool()
		if !ok {
			return dst, false, nil
		}
		return appendBoundedPrimaryScalarKey(dst, b, maxKeyBytes)
	default:
		return dst, false, nil
	}
}

func evalRowLockBound(op *sqlast.Operand, args []any) (int64, bool, error) {
	if op == nil {
		return 0, false, nil
	}
	switch op.Kind {
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(op.Text, 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf("vibedb: invalid LIMIT/OFFSET %q: %w", op.Text, err)
		}
		return v, true, nil
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return 0, false, fmt.Errorf("vibedb: LIMIT/OFFSET parameter %d out of range", op.Ordinal+1)
		}
		switch v := args[op.Ordinal].(type) {
		case int64:
			return v, true, nil
		case int:
			return int64(v), true, nil
		case int32:
			return int64(v), true, nil
		case float64:
			return int64(v), true, nil
		case nil:
			return 0, false, nil
		default:
			return 0, false, fmt.Errorf("vibedb: invalid LIMIT/OFFSET parameter type %T", v)
		}
	default:
		return 0, false, nil
	}
}
