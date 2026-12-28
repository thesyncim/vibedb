package distributedtxn

import (
	"bytes"
	"context"
	"slices"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func (t *InteractiveTxn) recordReadLocked(groupID uint64, key []byte) error {
	if t.readOnly {
		// Nothing validates the reads of a transaction that cannot
		// write. The count still blocks a later uncertainty restart from
		// moving the read timestamp under rows already returned.
		t.readKeys++
		return nil
	}
	if t.ws != nil {
		if gidx := t.ws.findGroup(groupID); gidx >= 0 {
			if t.ws.findRead(&t.ws.groups[gidx], key) >= 0 {
				return nil
			}
		}
	}
	if limit := t.coord.cfg.MaxGroups; limit > 0 && !t.hasGroupLocked(groupID) && t.groupCountLocked() >= limit {
		return ErrTxnLimitExceeded
	}
	if t.overKeyLimitLocked() {
		return ErrTxnLimitExceeded
	}
	ws := t.ensureWorkspaceLocked()
	gidx := ws.getOrCreateGroup(groupID)
	g := &ws.groups[gidx]
	span, err := ws.appendBytes(key)
	if err != nil {
		return err
	}
	ridx := g.reads.Len()
	if err := g.reads.Append(ws, span); err != nil {
		return err
	}
	if err := ws.indexRead(g, key, ridx); err != nil {
		return err
	}
	t.readKeys++
	if len(ws.savepoints) == 0 {
		return nil
	}
	return ws.readLog.Append(ws, readLogEntry{groupIdx: gidx})
}

// indexRead and indexWrite build a group's key index once it outgrows a
// linear scan, then keep it current.

// encounters ReadUncertainRestart, ReadTS is bumped in-place if no prior reads
// or writes have occurred; otherwise ErrTxnRestartRequired is returned.
func (t *InteractiveTxn) Read(ctx context.Context, groupID uint64, key []byte) ([]byte, bool, error) {
	return t.ReadInto(ctx, groupID, key, nil)
}

func detachReadImage(dst, value []byte) []byte {
	// Preserve Read's distinction between nil and empty payloads.
	if dst == nil || value == nil {
		return bytes.Clone(value)
	}
	return append(dst[:0], value...)
}

// ReadInto returns the same detached image as Read, reusing dst for the
// returned bytes. The buffer must not overlap key or other active reads.
func (t *InteractiveTxn) ReadInto(ctx context.Context, groupID uint64, key, dst []byte) ([]byte, bool, error) {
	return t.readInto(ctx, groupID, key, dst, false, noFence)
}

// readInto reads one key. A covered key lies inside a read span recorded
// by the page that returned it, so it needs no per-key read record. A
// fence other than noFence hides staged versions written at or after it.
func (t *InteractiveTxn) readInto(ctx context.Context, groupID uint64, key, dst []byte, covered bool, fence int) ([]byte, bool, error) {
	defer t.exitOp(t.enterOp())
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := t.RenewRowLocksIfDue(ctx); err != nil {
		return nil, false, err
	}

	t.mu.Lock()
	if err := t.checkActiveLocked(ctx); err != nil {
		t.mu.Unlock()
		return nil, false, err
	}
	t.touchActivityLocked()

	// 1. Read-your-writes: check local staged buffer first.
	if t.ws != nil {
		if gidx := t.ws.findGroup(groupID); gidx >= 0 {
			if staged, ok := t.ws.stagedVersion(&t.ws.groups[gidx], key, fence); ok {
				if staged.op == WriteOpDelete {
					t.mu.Unlock()
					return nil, false, nil
				}
				out := detachReadImage(dst, t.ws.slice(staged.value))
				t.mu.Unlock()
				return out, true, nil
			}
		}
	}
	cut := t.readCut
	txnID := t.id
	t.mu.Unlock()

	// 2. Read shard MVCC state at cut without holding t.mu, so concurrent
	// single-key reads across shards run in parallel.
	uncertaintyRestarts := 0
	intentRetries := 0

	for {
		res, err := t.coord.cfg.Participants.ReadMVCC(ctx, groupID, key, cut, txnID)
		if err != nil {
			return nil, false, err
		}

		if res.IntentConflict {
			if intentRetries < t.coord.cfg.IntentConflictRetries {
				resolved, resolveErr := t.coord.resolveConflictingIntent(ctx, groupID, res.ConflictTxnID, res.VersionTS, 0, true)
				if resolveErr != nil {
					return nil, false, resolveErr
				}
				if resolved {
					intentRetries++
					continue
				}
			}
			t.mu.Lock()
			t.bumpConflictTSLocked(res.VersionTS)
			t.mu.Unlock()
			return nil, false, &WriteConflictError{
				GroupID:       groupID,
				Key:           bytes.Clone(key),
				ConflictTxnID: res.ConflictTxnID,
				ConflictTS:    res.VersionTS,
			}
		}

		t.mu.Lock()
		if err := t.checkActiveLocked(ctx); err != nil {
			t.mu.Unlock()
			return nil, false, err
		}
		t.touchActivityLocked()
		if !t.readCut.ReadTS.Equal(cut.ReadTS) {
			// Another concurrent reader restarted the cut; re-read at the new cut.
			cut = t.readCut
			t.mu.Unlock()
			continue
		}

		if res.Decision == hlc.ReadUncertainRestart {
			// Best-effort HLC causal update so future transactions advance past observedTS.
			_, _ = t.coord.cfg.Clock.Update(res.VersionTS)
			t.bumpConflictTSLocked(res.VersionTS)

			// Only safe to bump ReadTS in-place if this transaction has not yet
			// observed any prior storage reads or staged any writes.
			if t.readKeys == 0 && t.writeKeys == 0 && uncertaintyRestarts < t.coord.cfg.MaxUncertaintyRestarts {
				nextCut := t.readCut.Restart(res.VersionTS)
				if !nextCut.ReadTS.Equal(t.readCut.ReadTS) {
					t.readCut = nextCut
					t.coord.updateActiveReadTS(t.id, t.readCut.ReadTS)
					cut = nextCut
					uncertaintyRestarts++
					t.mu.Unlock()
					continue
				}
			}
			t.mu.Unlock()
			return nil, false, &RestartRequiredError{
				GroupID:    groupID,
				ObservedTS: res.VersionTS,
			}
		}

		// ReadVisible: record key in readSet for serializable commit validation.
		if !covered {
			if err := t.recordReadLocked(groupID, key); err != nil {
				t.mu.Unlock()
				return nil, false, err
			}
		}
		t.touchActivityLocked()
		t.mu.Unlock()
		if !res.Found {
			return nil, false, nil
		}
		return detachReadImage(dst, res.Value), true, nil
	}
}

// resolveConflictingIntent resolves a conflicting intent on groupID owned by
// conflictTxnID:
//   - If already COMMITTED or ABORTED in DecisionStore, resolves the intent on groupID.
//   - If PENDING and past PendingTxnTTL, pushes/aborts via RecoverTransaction.
//   - If PENDING, live, and allowWait is true, applies Wait-Die (readers or
//     pre-stage writers with selfTxnID==0, or older writers with selfTxnID < conflictTxnID)
//     to wait boundedly for the local in-flight commit to finish.
func (c *InteractiveCoordinator) resolveConflictingIntent(
	ctx context.Context,
	groupID uint64,
	conflictTxnID uint64,
	intentTS hlc.Timestamp,
	selfTxnID uint64,
	allowWait bool,
) (bool, error) {
	if conflictTxnID == 0 {
		return false, nil
	}
	if c.settleIdleExpiredOwner(ctx, conflictTxnID) {
		// The owner was a local transaction abandoned past its idle
		// timeout; settling it released what blocked us.
		return true, nil
	}
	rec, found, err := c.cfg.Decisions.GetDecision(ctx, conflictTxnID)
	if err != nil {
		return false, err
	}
	if !found {
		return false, nil
	}
	if rec.Status == TxnDecisionCommitted || rec.Status == TxnDecisionAborted {
		commit := rec.Status == TxnDecisionCommitted
		ts := c.releaseTimestamp(rec)
		if rec.CommitTS.IsEmpty() {
			ts = intentTS
		}
		if err := c.cfg.Participants.ResolveIntent(ctx, groupID, conflictTxnID, ts, commit); err != nil {
			return false, err
		}
		if commit && !ts.IsEmpty() {
			c.cfg.Clock.Absorb(ts)
		}
		return true, nil
	}
	if rec.Status == TxnDecisionPending {
		if c.isPendingDecisionExpired(rec) {
			status, err := c.recoverTransaction(ctx, conflictTxnID, &observedIntent{group: groupID, ts: intentTS})
			return status != TxnDecisionUnknown && err == nil, err
		}
		if allowWait && c.cfg.ContentionWaitTimeout > 0 && (selfTxnID == 0 || selfTxnID < conflictTxnID) {
			if c.waitForInFlightCommit(ctx, conflictTxnID, c.cfg.ContentionWaitTimeout) {
				return true, nil
			}
		}
	}
	return false, nil
}

func (t *InteractiveTxn) bumpConflictTSLocked(ts hlc.Timestamp) {
	if t.maxConflictTS.Less(ts) {
		t.maxConflictTS = ts
	}
}

// ReadBatch reads keys from groupID under the transaction's global MVCC
// ReadCut, using ParticipantBatchReader when supported to avoid N+1 point RPCs.
// Any key hitting an intent conflict or uncertainty restart falls back to Read.
func (t *InteractiveTxn) ReadBatch(ctx context.Context, groupID uint64, keys [][]byte) ([][]byte, []bool, error) {
	return t.ReadBatchInto(ctx, groupID, keys, nil)
}

// ScanScratch belongs to one scan. Pages borrow detached values until the
// next ReadBatchInto call. Key storage lasts until the next ScanPrefixPage.
// No pointers into the transaction or remote responses are retained.
type ScanScratch struct {
	token                [16]byte
	keys, values         [][]byte
	found                []bool
	keyArena, valueArena []byte
	// paged reports that keys is the latest page of pageGroup, scanned at
	// write-log fence. covered additionally reports that the page lies inside
	// a recorded read span, so reading its keys needs no per-key record.
	paged     bool
	covered   bool
	pageGroup uint64
	fence     int
	// remoteIdx and remoteKeys hold a batched read's keys that missed the
	// write set, reused so a warmed batched read does not allocate them.
	remoteIdx  []int
	remoteKeys [][]byte
	batchRes   []ParticipantReadResult
}

// pageOf reports whether keys is (a prefix of) the scratch's current page.
func (s *ScanScratch) pageOf(groupID uint64, keys [][]byte) bool {
	return s != nil && s.paged && s.pageGroup == groupID && len(keys) > 0 &&
		len(keys) <= len(s.keys) && &keys[0] == &s.keys[0]
}

// Reset drops oversized backing stores and all borrowed key references.
func (s *ScanScratch) Reset() {
	if cap(s.keys) > 1024 || cap(s.values) > 256 || cap(s.batchRes) > 256 || cap(s.keyArena)+cap(s.valueArena) > 64<<10 {
		*s = ScanScratch{}
		return
	}
	clear(s.keys)
	clear(s.values)
	clear(s.remoteKeys)
	clear(s.batchRes)
	s.paged, s.covered = false, false
	s.keys = s.keys[:0]
	s.values = s.values[:0]
	s.remoteKeys = s.remoteKeys[:0]
	s.remoteIdx = s.remoteIdx[:0]
	s.batchRes = s.batchRes[:0]
	s.keyArena = s.keyArena[:0]
	s.valueArena = s.valueArena[:0]
}

// ResetBounded drops individual oversized backing slices exceeding maxBytes
// while retaining warm buffers within bounds and clearing all borrowed key and
// value references.
func (s *ScanScratch) ResetBounded(maxBytes int) {
	clear(s.keys)
	clear(s.values)
	clear(s.remoteKeys)
	clear(s.batchRes)
	s.paged, s.covered = false, false
	s.pageGroup, s.fence = 0, 0
	if maxBytes <= 0 {
		*s = ScanScratch{}
		return
	}
	sliceLimit := maxBytes / 24
	if cap(s.keys) > sliceLimit {
		s.keys = nil
	} else {
		s.keys = s.keys[:0]
	}
	if cap(s.values) > sliceLimit {
		s.values = nil
	} else {
		s.values = s.values[:0]
	}
	if cap(s.remoteKeys) > sliceLimit {
		s.remoteKeys = nil
	} else {
		s.remoteKeys = s.remoteKeys[:0]
	}
	if cap(s.batchRes) > maxBytes/64 {
		s.batchRes = nil
	} else {
		s.batchRes = s.batchRes[:0]
	}
	if cap(s.remoteIdx) > maxBytes/8 {
		s.remoteIdx = nil
	} else {
		s.remoteIdx = s.remoteIdx[:0]
	}
	if cap(s.found) > maxBytes {
		s.found = nil
	} else {
		s.found = s.found[:0]
	}
	arenaLimit := maxBytes / 2
	if cap(s.keyArena) > arenaLimit {
		s.keyArena = nil
	} else {
		s.keyArena = s.keyArena[:0]
	}
	if cap(s.valueArena) > arenaLimit {
		s.valueArena = nil
	} else {
		s.valueArena = s.valueArena[:0]
	}
}

// Clear drops every borrowed key reference and keeps all capacity, for a
// scratch its owner reuses scan after scan.
func (s *ScanScratch) Clear() {
	clear(s.keys)
	clear(s.values)
	clear(s.remoteKeys)
	clear(s.batchRes)
	s.paged, s.covered = false, false
	s.keys, s.values, s.remoteKeys = s.keys[:0], s.values[:0], s.remoteKeys[:0]
	s.remoteIdx = s.remoteIdx[:0]
	s.batchRes = s.batchRes[:0]
	s.keyArena, s.valueArena = s.keyArena[:0], s.valueArena[:0]
}

// AllocBatchResults returns a cleared slice of length n backed by s.batchRes,
// growing only when capacity is insufficient.
func (s *ScanScratch) AllocBatchResults(n int) []ParticipantReadResult {
	clear(s.batchRes)
	s.batchRes = slices.Grow(s.batchRes[:0], n)[:n]
	return s.batchRes
}

// AppendValue copies v into s.valueArena and returns the exact subslice
// [start:end:end]. If s is nil or len(v) == 0, it falls back to bytes.Clone.
func (s *ScanScratch) AppendValue(v []byte) []byte {
	if s == nil || len(v) == 0 {
		return bytes.Clone(v)
	}
	start := len(s.valueArena)
	s.valueArena = append(s.valueArena, v...)
	end := len(s.valueArena)
	return s.valueArena[start:end:end]
}

// ValueArenaMark returns the current write offset of s.valueArena.
func (s *ScanScratch) ValueArenaMark() int {
	if s == nil {
		return 0
	}
	return len(s.valueArena)
}

// RewindValueArena truncates s.valueArena back to mark, preserving bytes
// appended prior to mark.
func (s *ScanScratch) RewindValueArena(mark int) {
	if s == nil || mark < 0 || mark > len(s.valueArena) {
		return
	}
	s.valueArena = s.valueArena[:mark]
}

func (s *ScanScratch) copyValue(value []byte) []byte {
	return s.AppendValue(value)
}

// ReadBatchInto shares the snapshot, conflict and intent checks of ReadBatch.
// A nil scratch returns independent, caller-owned results.
func (t *InteractiveTxn) ReadBatchInto(ctx context.Context, groupID uint64, keys [][]byte, scratch *ScanScratch) ([][]byte, []bool, error) {
	if len(keys) == 1 {
		return t.readOneInto(ctx, groupID, keys, scratch)
	}
	defer t.exitOp(t.enterOp())
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if err := t.RenewRowLocksIfDue(ctx); err != nil {
		return nil, nil, err
	}
	if len(keys) == 0 {
		return nil, nil, nil
	}
	// A page is read as its scan's fence saw the write set: staged versions
	// written after the fence are invisible, so a statement that rewrites
	// the rows it scans never reads its own output.
	fence, covered := noFence, false
	if scratch.pageOf(groupID, keys) {
		fence, covered = scratch.fence, scratch.covered
	}
	var vals [][]byte
	var founds []bool
	if scratch == nil {
		vals = make([][]byte, len(keys))
		founds = make([]bool, len(keys))
	} else {
		clear(scratch.values)
		scratch.valueArena = scratch.valueArena[:0]
		scratch.values = slices.Grow(scratch.values[:0], len(keys))[:len(keys)]
		scratch.found = slices.Grow(scratch.found[:0], len(keys))[:len(keys)]
		vals, founds = scratch.values, scratch.found
		clear(founds)
	}

	t.mu.Lock()
	if err := t.checkActiveLocked(ctx); err != nil {
		t.mu.Unlock()
		return nil, nil, err
	}
	t.touchActivityLocked()
	var remoteIdx []int
	var remoteKeys [][]byte
	if scratch != nil {
		clear(scratch.remoteKeys)
		remoteIdx, remoteKeys = scratch.remoteIdx[:0], scratch.remoteKeys[:0]
		defer func() {
			clear(remoteKeys)
			clear(scratch.batchRes)
			scratch.remoteIdx, scratch.remoteKeys = remoteIdx[:0], remoteKeys[:0]
			scratch.batchRes = scratch.batchRes[:0]
		}()
	}
	var g *txnGroupState
	if t.ws != nil {
		if gidx := t.ws.findGroup(groupID); gidx >= 0 {
			g = &t.ws.groups[gidx]
		}
	}
	for i, key := range keys {
		if g != nil {
			if staged, ok := t.ws.stagedVersion(g, key, fence); ok {
				if staged.op != WriteOpDelete {
					vals[i] = scratch.copyValue(t.ws.slice(staged.value))
					founds[i] = true
				}
				continue
			}
		}
		remoteIdx = append(remoteIdx, i)
		remoteKeys = append(remoteKeys, key)
	}
	batchReader := t.coord.batchReader
	batchScratchReader := t.coord.batchScratchReader
	cut := t.readCut
	txnID := t.id
	t.mu.Unlock()

	if len(remoteKeys) == 0 {
		return vals, founds, nil
	}
	if (batchScratchReader == nil && batchReader == nil) || len(remoteKeys) == 1 {
		for j, idx := range remoteIdx {
			val, found, err := t.readInto(ctx, groupID, remoteKeys[j], nil, covered, fence)
			if err != nil {
				return nil, nil, err
			}
			vals[idx] = val
			founds[idx] = found
		}
		return vals, founds, nil
	}

	useScratch := scratch != nil && batchScratchReader != nil
	remoteArenaMark := scratch.ValueArenaMark()
	uncertaintyRestarts := 0
	for {
		var (
			batchRes []ParticipantReadResult
			err      error
		)
		if useScratch {
			batchRes, err = batchScratchReader.ReadMVCCBatchInto(ctx, groupID, remoteKeys, cut, txnID, scratch)
		} else {
			batchRes, err = batchReader.ReadMVCCBatch(ctx, groupID, remoteKeys, cut, txnID)
		}
		if err != nil || len(batchRes) != len(remoteKeys) {
			if err != nil {
				return nil, nil, err
			}
			return nil, nil, ErrTxnClosed
		}
		var fallback []int
		t.mu.Lock()
		if err := t.checkActiveLocked(ctx); err != nil {
			t.mu.Unlock()
			return nil, nil, err
		}
		t.touchActivityLocked()
		if !t.readCut.ReadTS.Equal(cut.ReadTS) {
			// ReadCut changed concurrently; fall back to Read so all keys observe the current cut.
			t.mu.Unlock()
			for j, idx := range remoteIdx {
				val, found, rerr := t.readInto(ctx, groupID, remoteKeys[j], nil, covered, fence)
				if rerr != nil {
					return nil, nil, rerr
				}
				vals[idx] = val
				founds[idx] = found
			}
			return vals, founds, nil
		}
		// If clean and any key in this batch hit ReadUncertainRestart without
		// an intent conflict, advance ReadCut past the maximum uncertain TS and
		// re-read the entire batch so keys in the batch never mix snapshots.
		if t.readKeys == 0 && t.writeKeys == 0 && uncertaintyRestarts < t.coord.cfg.MaxUncertaintyRestarts {
			var maxUncertain hlc.Timestamp
			for _, res := range batchRes {
				if !res.IntentConflict && res.Decision == hlc.ReadUncertainRestart && maxUncertain.Less(res.VersionTS) {
					maxUncertain = res.VersionTS
				}
			}
			if !maxUncertain.IsEmpty() {
				_, _ = t.coord.cfg.Clock.Update(maxUncertain)
				t.bumpConflictTSLocked(maxUncertain)
				nextCut := t.readCut.Restart(maxUncertain)
				if !nextCut.ReadTS.Equal(t.readCut.ReadTS) {
					t.readCut = nextCut
					t.coord.updateActiveReadTS(t.id, t.readCut.ReadTS)
					cut = nextCut
					uncertaintyRestarts++
					if useScratch {
						scratch.RewindValueArena(remoteArenaMark)
					}
					t.mu.Unlock()
					continue
				}
			}
		}
		for j, res := range batchRes {
			if res.IntentConflict || res.Decision != hlc.ReadVisible {
				fallback = append(fallback, j)
				continue
			}
			idx := remoteIdx[j]
			if !covered {
				if err := t.recordReadLocked(groupID, remoteKeys[j]); err != nil {
					t.mu.Unlock()
					return nil, nil, err
				}
			}
			if res.Found {
				if useScratch {
					vals[idx] = res.Value
				} else {
					vals[idx] = scratch.copyValue(res.Value)
				}
				founds[idx] = true
			}
		}
		t.mu.Unlock()

		for _, j := range fallback {
			idx := remoteIdx[j]
			val, found, err := t.readInto(ctx, groupID, remoteKeys[j], nil, covered, fence)
			if err != nil {
				return nil, nil, err
			}
			vals[idx] = val
			founds[idx] = found
		}
		return vals, founds, nil
	}
}

// readOneInto is ReadBatchInto for one key. readInto does the operation and
// lease accounting, so it runs once.
func (t *InteractiveTxn) readOneInto(ctx context.Context, groupID uint64, keys [][]byte, scratch *ScanScratch) ([][]byte, []bool, error) {
	if scratch == nil {
		val, found, err := t.Read(ctx, groupID, keys[0])
		if err != nil {
			return nil, nil, err
		}
		return [][]byte{val}, []bool{found}, nil
	}
	fence, covered := noFence, false
	if scratch.pageOf(groupID, keys) {
		fence, covered = scratch.fence, scratch.covered
	}
	clear(scratch.values)
	val, found, err := t.readInto(ctx, groupID, keys[0], scratch.valueArena[:0], covered, fence)
	if err != nil {
		return nil, nil, err
	}
	if val != nil {
		scratch.valueArena = val
	}
	scratch.values = append(scratch.values[:0], val)
	scratch.found = append(scratch.found[:0], found)
	return scratch.values, scratch.found, nil
}
