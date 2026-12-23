package distributedtxn

import (
	"bytes"
	"context"
	"sync"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/settings"
)

type stagedWrite struct {
	op     WriteOp
	active bool
	// timed says the row's hlc.StatementTimes follow value in its arena. The
	// span covers the row alone, so readers of value never see them.
	timed bool
	key   arenaSpan
	value arenaSpan
	// seq is the write-log position that staged this version. The log entry
	// there holds the version it replaced, so a scan fenced at log position
	// f finds the version it must see by following prev while seq >= f.
	seq int
}

func (w stagedWrite) byteSize() int64 {
	if w.op == WriteOpDelete {
		return int64(w.key.length)
	}
	size := int64(w.key.length) + int64(w.value.length)
	if w.timed {
		size += hlc.StatementTimesBytes
	}
	return size
}

// statementTimes borrows w's times from the workspace.
func (ws *txnWorkspace) statementTimes(w stagedWrite) *hlc.StatementTimes {
	if !w.timed {
		return nil
	}
	span := w.value
	span.length += hlc.StatementTimesBytes
	return (*hlc.StatementTimes)(ws.slice(span)[w.value.length:])
}

type writeLogEntry struct {
	groupIdx int
	writeIdx int
	existed  bool
	prev     stagedWrite
}

type readLogEntry struct {
	groupIdx int
}

type savepointEntry struct {
	name        string
	writeLogLen int
	readLogLen  int
	lockLogLen  int
	checks      int
}

const txnGroupLinearThreshold = 16

type txnGroupState struct {
	fenceIndex   int // one-based offset into txnWorkspace.fences
	groupID      uint64
	writes       spillVec[stagedWrite]
	activeWrites int
	writeMap     keyIndex
	reads        spillVec[arenaSpan]
	readMap      keyIndex
	// spans holds the merged scanned ranges; spanTail is the span the last
	// page extended, so a scan's next page merges without a search.
	spans       spillVec[readSpanRec]
	spanTail    int
	locks       []stagedRowLock
	activeLocks int
	lockMap     map[string]int
}

func (g *txnGroupState) reset() {
	g.groupID = 0
	g.fenceIndex = 0
	g.writes.reset(512)
	g.activeWrites = 0
	g.writeMap.reset()
	g.reads.reset(256)
	g.readMap.reset()
	g.spans.reset(16)
	g.spanTail = 0
	g.locks = g.locks[:0]
	g.activeLocks = 0
	if g.lockMap != nil {
		clear(g.lockMap)
		g.lockMap = nil
	}
}

// CommitCheck is a condition a transaction verifies at commit, after every one
// of its writes is staged. A transaction it conflicts with must stage its own
// writes before it reads this one's, so that at least one of the two sees the
// other. staged reports whether txn writes key in group. A
// SerializationFailureError that names a conflicting transaction is settled
// like a read conflict and the check runs again; a check that cannot decide
// must return an error.
type CommitCheck func(ctx context.Context, txn uint64, staged func(group uint64, key []byte) bool) error

type txnWorkspace struct {
	checks     []CommitCheck
	fences     []ScanFence
	wide       *wideDirectory
	prefix     *writePrefix
	spareSpill *wsSpill
	arena      []byte
	groups     []txnGroupState
	groupIndex map[uint64]int
	writeLog   spillVec[writeLogEntry]
	readLog    spillVec[readLogEntry]
	lockLog    []lockLogEntry
	savepoints []savepointEntry
	// logBase counts write-log entries dropped when the outermost savepoint
	// was released, so logBase+i is entry i's position for the whole
	// transaction. Staged versions and scan fences use these positions.
	logBase int
	// logCuts lists, in order, the positions rollbacks cut the log back to.
	// A scan compares the cuts made since it last looked against its fence,
	// which a cut followed by new writes would otherwise reuse.
	logCuts         []int
	intentsBuf      []WriteIntent
	readKeysBuf     [][]byte
	participantsBuf []uint64
	// sp holds whatever outgrew the heap; scratchDir is where it lives.
	sp         *wsSpill
	scratchDir string
	// timed joins a row and its times for one arena append.
	timed []byte
}

func (ws *txnWorkspace) reset() {
	ws.closeSpill()
	clear(ws.checks)
	ws.checks = ws.checks[:0]
	if cap(ws.fences) > 64 {
		ws.fences = nil
	} else {
		ws.fences = ws.fences[:0]
	}
	if ws.prefix != nil {
		ws.releaseWritePrefix()
	}
	if cap(ws.arena) > 256<<10 {
		ws.arena = nil
	} else {
		ws.arena = ws.arena[:0]
	}
	for i := range ws.groups {
		ws.groups[i].reset()
	}
	if ws.wide != nil {
		ws.releaseDirectory()
	}
	// Retain a modest fanout only when each group has little scratch.
	// A wide transaction must not pin hundreds of full key indexes.
	if cap(ws.groups) > 384 {
		ws.groupIndex = nil
		ws.groups = nil
	} else {
		if len(ws.groups) > 32 {
			for i := range ws.groups {
				g := &ws.groups[i]
				if cap(g.writes.heap) > 1 || cap(g.reads.heap) > 1 || cap(g.locks) > 1 || cap(g.writeMap.slots) > 0 || cap(g.readMap.slots) > 0 {
					*g = txnGroupState{}
				}
			}
		}
		clear(ws.groupIndex)
		ws.groups = ws.groups[:0]
	}
	if cap(ws.timed) > 64<<10 {
		ws.timed = nil
	}
	ws.writeLog.reset(512)
	ws.readLog.reset(256)
	if cap(ws.lockLog) > 256 {
		ws.lockLog = nil
	} else {
		ws.lockLog = ws.lockLog[:0]
	}
	ws.logBase = 0
	if cap(ws.logCuts) > 32 {
		ws.logCuts = nil
	} else {
		ws.logCuts = ws.logCuts[:0]
	}
	clear(ws.savepoints)
	if cap(ws.savepoints) > 32 {
		ws.savepoints = nil
	} else {
		ws.savepoints = ws.savepoints[:0]
	}
	clear(ws.intentsBuf)
	if cap(ws.intentsBuf) > 256 {
		ws.intentsBuf = nil
	} else {
		ws.intentsBuf = ws.intentsBuf[:0]
	}
	clear(ws.readKeysBuf)
	if cap(ws.readKeysBuf) > 256 {
		ws.readKeysBuf = nil
	} else {
		ws.readKeysBuf = ws.readKeysBuf[:0]
	}
	if cap(ws.participantsBuf) > 32 {
		ws.participantsBuf = nil
	} else {
		ws.participantsBuf = ws.participantsBuf[:0]
	}
}

// overKeyLimitLocked reports an operator-configured key limit reached.
func (t *InteractiveTxn) overKeyLimitLocked() bool {
	limit := t.coord.cfg.MaxKeys
	return limit > 0 && t.writeKeys+t.readKeys >= limit
}

func (ws *txnWorkspace) findGroup(groupID uint64) int {
	if ws.groupIndex != nil {
		if i, ok := ws.groupIndex[groupID]; ok {
			return i
		}
		return -1
	}
	for i := range ws.groups {
		if ws.groups[i].groupID == groupID {
			return i
		}
	}
	return -1
}

func (ws *txnWorkspace) getOrCreateGroup(groupID uint64) int {
	if idx := ws.findGroup(groupID); idx >= 0 {
		return idx
	}
	idx := len(ws.groups)
	if idx == smallDirectory {
		ws.growDirectory()
	}
	if idx < cap(ws.groups) {
		ws.groups = ws.groups[:idx+1]
		ws.groups[idx].reset()
		ws.groups[idx].groupID = groupID
	} else {
		ws.groups = append(ws.groups, txnGroupState{groupID: groupID})
	}
	if ws.groupIndex != nil {
		ws.groupIndex[groupID] = idx
	} else if idx == txnGroupLinearThreshold {
		ws.groupIndex = make(map[uint64]int, len(ws.groups))
		for i := range ws.groups {
			ws.groupIndex[ws.groups[i].groupID] = i
		}
	}
	return idx
}

func (ws *txnWorkspace) findWrite(g *txnGroupState, key []byte) int {
	if g.writeMap.active() {
		if idx, ok := g.writeMap.find(key, func(i int) []byte { return ws.slice(g.writes.At(i).key) }); ok {
			return idx
		}
		return -1
	}
	for i := 0; i < g.writes.Len(); i++ {
		if w := g.writes.At(i); w.active && bytes.Equal(ws.slice(w.key), key) {
			return i
		}
	}
	return -1
}

func (ws *txnWorkspace) findRead(g *txnGroupState, key []byte) int {
	if g.readMap.active() {
		if idx, ok := g.readMap.find(key, func(i int) []byte { return ws.slice(g.reads.At(i)) }); ok {
			return idx
		}
		return -1
	}
	for i := 0; i < g.reads.Len(); i++ {
		if bytes.Equal(ws.slice(g.reads.At(i)), key) {
			return i
		}
	}
	return -1
}

// hasUncoveredReads reports whether g recorded any read key that is not an
// active write in g. StageIntents checks and intent-locks every active write
// key, so a group whose reads are all covered needs no ValidateReads round.
func (ws *txnWorkspace) hasUncoveredReads(g *txnGroupState) bool {
	if g.reads.Len() == 0 {
		return false
	}
	if g.activeWrites == 0 || g.reads.Len() > g.activeWrites {
		return true
	}
	for i := 0; i < g.reads.Len(); i++ {
		rk := ws.slice(g.reads.At(i))
		if i < g.writes.Len() {
			if w := g.writes.At(i); w.active && bytes.Equal(ws.slice(w.key), rk) {
				continue
			}
		}
		idx := ws.findWrite(g, rk)
		if idx < 0 || !g.writes.At(idx).active {
			return true
		}
	}
	return false
}

var txnWorkspacePool = sync.Pool{
	New: func() any {
		return &txnWorkspace{}
	},
}

// InteractiveTxn is an active multi-statement distributed transaction spanning
// independent shard/Raft groups.

func (ws *txnWorkspace) indexRead(g *txnGroupState, key []byte, ridx int) error {
	if g.readMap.active() {
		return g.readMap.insert(ws, key, ridx)
	}
	if g.reads.Len() <= txnGroupLinearThreshold {
		return nil
	}
	for i := 0; i < g.reads.Len(); i++ {
		if err := g.readMap.insert(ws, ws.slice(g.reads.At(i)), i); err != nil {
			return err
		}
	}
	return nil
}

func (ws *txnWorkspace) indexWrite(g *txnGroupState, key []byte, widx int) error {
	if g.writeMap.active() {
		return g.writeMap.insert(ws, key, widx)
	}
	if g.writes.Len() <= txnGroupLinearThreshold {
		return nil
	}
	for i := 0; i < g.writes.Len(); i++ {
		if w := g.writes.At(i); w.active {
			if err := g.writeMap.insert(ws, ws.slice(w.key), i); err != nil {
				return err
			}
		}
	}
	return nil
}

// Read reads key from groupID under the transaction's global MVCC ReadCut.
// Own staged writes are observed first (read-your-writes). When a storage read

// Put stages a key-value write on groupID within the active transaction.
func (t *InteractiveTxn) Put(ctx context.Context, groupID uint64, key, value []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return t.stageLocalWrite(ctx, groupID, WriteOpPut, key, value, nil)
}

// PutTimed is Put for a row whose table has a rule that reads the clock. The
// row carries times to every replica that judges it.
func (t *InteractiveTxn) PutTimed(ctx context.Context, groupID uint64, key, value []byte, times hlc.StatementTimes) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return t.stageLocalWrite(ctx, groupID, WriteOpPut, key, value, &times)
}

// Delete stages a key deletion (tombstone) on groupID within the active transaction.
func (t *InteractiveTxn) Delete(ctx context.Context, groupID uint64, key []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return t.stageLocalWrite(ctx, groupID, WriteOpDelete, key, nil, nil)
}

func (t *InteractiveTxn) stageLocalWrite(ctx context.Context, groupID uint64, op WriteOp, key, value []byte, times *hlc.StatementTimes) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActiveLocked(ctx); err != nil {
		return err
	}
	if t.readOnly {
		return ErrTxnReadOnly
	}
	t.touchActivityLocked()

	var (
		prev    stagedWrite
		existed bool
		gidx    = -1
		widx    = -1
	)
	if t.ws != nil {
		gidx = t.ws.findGroup(groupID)
		if gidx >= 0 {
			widx = t.ws.findWrite(&t.ws.groups[gidx], key)
			if widx >= 0 {
				prev = t.ws.groups[gidx].writes.At(widx)
				existed = true
			}
		}
	}

	nextSize := int64(len(key))
	if op == WriteOpPut {
		nextSize += int64(len(value))
		if times != nil {
			nextSize += hlc.StatementTimesBytes
		}
	}

	var oldBytes int64
	if existed {
		oldBytes = prev.byteSize()
	} else {
		if limit := t.coord.cfg.MaxGroups; limit > 0 && !t.hasGroupLocked(groupID) && t.groupCountLocked() >= limit {
			return ErrTxnLimitExceeded
		}
		if t.overKeyLimitLocked() {
			return ErrTxnLimitExceeded
		}
		if t.maxWriteKeys > 0 && int64(t.writeKeys) >= t.maxWriteKeys {
			return writeLimitError(settings.MaxTransactionWriteKeys, "transaction write key count", t.maxWriteKeys)
		}
	}

	newBytes := t.writeBytes - oldBytes + nextSize
	if limit := t.coord.cfg.MaxBytes; limit > 0 && newBytes > limit {
		return ErrTxnLimitExceeded
	}
	if t.maxWriteBytes > 0 && newBytes > t.maxWriteBytes {
		return writeLimitError(settings.MaxTransactionWriteBytes, "transaction write size", t.maxWriteBytes)
	}
	ws := t.ensureWorkspaceLocked()
	if gidx < 0 {
		gidx = ws.getOrCreateGroup(groupID)
	}
	g := &ws.groups[gidx]
	if gidx == 0 && !existed && g.writes.Len() == prefixThreshold && ws.prefix == nil {
		ws.growWritePrefix(g)
	}
	next := stagedWrite{
		op:     op,
		active: true,
		seq:    ws.logPos(),
	}
	var err error
	if existed {
		next.key = prev.key
	} else if next.key, err = ws.appendBytes(key); err != nil {
		return err
	}
	if op == WriteOpPut {
		if times == nil {
			next.value, err = ws.appendBytes(value)
		} else {
			ws.timed = append(append(ws.timed[:0], value...), times[:]...)
			next.value, err = ws.appendBytes(ws.timed)
			next.value.length -= min(next.value.length, hlc.StatementTimesBytes)
			next.timed = true
		}
		if err != nil {
			return err
		}
	}
	if existed {
		if err := g.writes.Set(widx, next); err != nil {
			return err
		}
	} else {
		widx = g.writes.Len()
		if err := g.writes.Append(ws, next); err != nil {
			return err
		}
		g.activeWrites++
		t.writeKeys++
		if err := ws.indexWrite(g, key, widx); err != nil {
			return err
		}
	}
	t.writeBytes = newBytes
	// Full rollback discards the workspace. Only savepoints replay undo.
	if len(ws.savepoints) == 0 {
		// The log is empty outside savepoints. Count the write as a
		// dropped entry so every staged version keeps a distinct position.
		ws.logBase++
		return nil
	}
	return ws.writeLog.Append(ws, writeLogEntry{
		groupIdx: gidx,
		writeIdx: widx,
		existed:  existed,
		prev:     prev,
	})
}

// Savepoint creates a named savepoint over the transaction's multi-shard staged

// now: it validates reads and writes to no other group.
func (t *InteractiveTxn) ValidatesReadsWithWrites(group uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.isolation != IsolationSerializable || t.ws == nil || len(t.ws.checks) != 0 {
		return false
	}
	written := false
	for i := range t.ws.groups {
		if g := &t.ws.groups[i]; g.activeWrites > 0 {
			if g.groupID != group {
				return false
			}
			written = true
		}
	}
	return written
}

// StagedWrites calls fn with the transaction's pending write of each key in
// group that has prefix; a delete has a nil value. fn must not use the
// transaction, and its arguments are borrowed until it returns.
func (t *InteractiveTxn) StagedWrites(group uint64, prefix []byte, fn func(key, value []byte) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ws == nil {
		return nil
	}
	g := t.ws.group(group)
	if g == nil || g.activeWrites == 0 {
		return nil
	}
	return groupWriteSet{ws: t.ws, g: g}.Range(func(w WriteIntent) error {
		if !bytes.HasPrefix(w.Key, prefix) {
			return nil
		}
		if w.Op == WriteOpDelete {
			return fn(w.Key, nil)
		}
		return fn(w.Key, w.Value)
	})
}

// RollbackTo rolls back all staged writes and reads performed after the most
// recent savepoint with the given name. The named savepoint itself remains active

// groupWriteSet and groupKeySet view one workspace group in place.
type groupWriteSet struct {
	ws *txnWorkspace
	g  *txnGroupState
}

func (v groupWriteSet) Len() int { return v.g.activeWrites }

func (v groupWriteSet) Range(fn func(WriteIntent) error) error {
	for i := 0; i < v.g.writes.Len(); i++ {
		w := v.g.writes.At(i)
		if !w.active {
			continue
		}
		if err := fn(WriteIntent{Op: w.op, Key: v.ws.slice(w.key), Value: v.ws.slice(w.value), Times: v.ws.statementTimes(w)}); err != nil {
			return err
		}
	}
	return nil
}

func (v groupWriteSet) Has(key []byte) bool {
	idx := v.ws.findWrite(v.g, key)
	return idx >= 0 && v.g.writes.At(idx).active
}

type groupKeySet struct {
	ws *txnWorkspace
	g  *txnGroupState
}

func (v groupKeySet) Len() int { return v.g.reads.Len() }

// Range skips keys the group also writes: a participant checks those with
// the write itself.
func (v groupKeySet) Range(fn func([]byte) error) error {
	for i := 0; i < v.g.reads.Len(); i++ {
		key := v.ws.slice(v.g.reads.At(i))
		if idx := v.ws.findWrite(v.g, key); idx >= 0 && v.g.writes.At(idx).active {
			continue
		}
		if err := fn(key); err != nil {
			return err
		}
	}
	return nil
}

func (ws *txnWorkspace) group(groupID uint64) *txnGroupState {
	if idx := ws.findGroup(groupID); idx >= 0 {
		return &ws.groups[idx]
	}
	return nil
}

func (t *InteractiveTxn) collectGroupIntentsLocked(groupID uint64, dst []WriteIntent) []WriteIntent {
	if t.ws == nil {
		return dst
	}
	gidx := t.ws.findGroup(groupID)
	if gidx < 0 {
		return dst
	}
	g := &t.ws.groups[gidx]
	for i := 0; i < g.writes.Len(); i++ {
		w := g.writes.At(i)
		if !w.active {
			continue
		}
		dst = append(dst, WriteIntent{
			Op:    w.op,
			Key:   t.ws.slice(w.key),
			Value: t.ws.slice(w.value),
			Times: t.ws.statementTimes(w),
		})
	}
	return dst
}

func (t *InteractiveTxn) collectGroupReadKeysLocked(groupID uint64, dst [][]byte) [][]byte {
	if t.ws == nil {
		return dst
	}
	gidx := t.ws.findGroup(groupID)
	if gidx < 0 {
		return dst
	}
	g := &t.ws.groups[gidx]
	for i := 0; i < g.reads.Len(); i++ {
		dst = append(dst, t.ws.slice(g.reads.At(i)))
	}
	return dst
}

// operator limit.
func writeLimitError(name, what string, limit int64) error {
	def, _ := settings.Lookup(name)
	return def.Exceeded(what, limit)
}
