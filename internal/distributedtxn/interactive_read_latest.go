package distributedtxn

import (
	"bytes"
	"context"
	"slices"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func (t *InteractiveTxn) resolveReadConflict(ctx context.Context, groupID uint64, key []byte, res ParticipantReadResult, intentRetries int, bumpConflictTS bool) (bool, error) {
	if intentRetries < t.coord.cfg.IntentConflictRetries {
		resolved, resolveErr := t.coord.resolveConflictingIntent(ctx, groupID, res.ConflictTxnID, res.VersionTS, 0, true)
		if resolveErr != nil {
			return false, resolveErr
		}
		if resolved {
			return true, nil
		}
	}
	if bumpConflictTS {
		t.mu.Lock()
		t.bumpConflictTSLocked(res.VersionTS)
		t.mu.Unlock()
	}
	return false, &WriteConflictError{
		GroupID:       groupID,
		Key:           bytes.Clone(key),
		ConflictTxnID: res.ConflictTxnID,
		ConflictTS:    res.VersionTS,
	}
}

// ReadLatest reads the latest committed value of key on groupID (checking own
// staged writes first) using a fresh coordinator ReadCut. Used after acquiring
// pessimistic row locks to implement READ COMMITTED re-evaluation and
// REPEATABLE READ/SERIALIZABLE concurrent-update detection.
func (t *InteractiveTxn) ReadLatest(ctx context.Context, groupID uint64, key []byte) (value []byte, found bool, versionTS hlc.Timestamp, err error) {
	defer t.exitOp(t.enterOp())
	if err := ctx.Err(); err != nil {
		return nil, false, hlc.Timestamp{}, err
	}
	if err := t.RenewRowLocksIfDue(ctx); err != nil {
		return nil, false, hlc.Timestamp{}, err
	}
	t.mu.Lock()
	if err := t.checkActiveLocked(ctx); err != nil {
		t.mu.Unlock()
		return nil, false, hlc.Timestamp{}, err
	}
	t.touchActivityLocked()
	// Own staged writes always win (read-your-writes).
	if t.ws != nil {
		if gidx := t.ws.findGroup(groupID); gidx >= 0 {
			g := &t.ws.groups[gidx]
			if widx := t.ws.findWrite(g, key); widx >= 0 {
				staged := g.writes.At(widx)
				if staged.op == WriteOpDelete {
					t.mu.Unlock()
					return nil, false, hlc.Timestamp{}, nil
				}
				val := bytes.Clone(t.ws.slice(staged.value))
				t.mu.Unlock()
				return val, true, hlc.Timestamp{}, nil
			}
		}
	}
	txnID := t.id
	t.mu.Unlock()

	intentRetries := 0
	for {
		nowTS := t.coord.cfg.Clock.Now()
		freshCut := hlc.ReadCut{ReadTS: nowTS, MaxTS: nowTS}
		res, readErr := t.coord.cfg.Participants.ReadMVCC(ctx, groupID, key, freshCut, txnID)
		if readErr != nil {
			return nil, false, hlc.Timestamp{}, readErr
		}
		if res.IntentConflict {
			resolved, err := t.resolveReadConflict(ctx, groupID, key, res, intentRetries, false)
			if err != nil {
				return nil, false, res.VersionTS, err
			}
			if resolved {
				intentRetries++
				continue
			}
		}
		if !res.VersionTS.IsEmpty() {
			t.coord.cfg.Clock.Absorb(res.VersionTS)
		}
		if !res.Found {
			return nil, false, res.VersionTS, nil
		}
		return bytes.Clone(res.Value), true, res.VersionTS, nil
	}
}

// ReadLatestBatchInto reports which of keys exist at the current latest visible
// state (reading own staged writes first, then one ReadMVCCBatch RPC), reusing
// scratch so a warmed call allocates nothing. Keys hitting an active intent
// conflict fall back to ReadLatest.
func (t *InteractiveTxn) ReadLatestBatchInto(ctx context.Context, groupID uint64, keys [][]byte, scratch *ScanScratch) ([]bool, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if len(keys) == 1 {
		_, found, _, err := t.ReadLatest(ctx, groupID, keys[0])
		if err != nil {
			return nil, err
		}
		if scratch == nil {
			return []bool{found}, nil
		}
		scratch.found = append(scratch.found[:0], found)
		return scratch.found, nil
	}
	defer t.exitOp(t.enterOp())
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := t.RenewRowLocksIfDue(ctx); err != nil {
		return nil, err
	}
	var founds []bool
	if scratch == nil {
		founds = make([]bool, len(keys))
	} else {
		scratch.found = slices.Grow(scratch.found[:0], len(keys))[:len(keys)]
		founds = scratch.found
		clear(founds)
	}
	t.mu.Lock()
	if err := t.checkActiveLocked(ctx); err != nil {
		t.mu.Unlock()
		return nil, err
	}
	t.touchActivityLocked()
	var g *txnGroupState
	if t.ws != nil {
		if gidx := t.ws.findGroup(groupID); gidx >= 0 {
			g = &t.ws.groups[gidx]
		}
	}
	var remoteIdx []int
	var remoteKeys [][]byte
	if scratch != nil {
		clear(scratch.remoteKeys)
		remoteIdx, remoteKeys = scratch.remoteIdx[:0], scratch.remoteKeys[:0]
		defer func() {
			clear(remoteKeys)
			scratch.remoteIdx, scratch.remoteKeys = remoteIdx[:0], remoteKeys[:0]
		}()
	}
	for i, key := range keys {
		if g != nil {
			if widx := t.ws.findWrite(g, key); widx >= 0 {
				founds[i] = g.writes.At(widx).op != WriteOpDelete
				continue
			}
		}
		remoteIdx = append(remoteIdx, i)
		remoteKeys = append(remoteKeys, key)
	}
	batchReader := t.coord.batchReader
	txnID := t.id
	t.mu.Unlock()

	if len(remoteKeys) == 0 {
		return founds, nil
	}
	if batchReader == nil || len(remoteKeys) == 1 {
		for j, idx := range remoteIdx {
			_, found, _, err := t.ReadLatest(ctx, groupID, remoteKeys[j])
			if err != nil {
				return nil, err
			}
			founds[idx] = found
		}
		return founds, nil
	}
	nowTS := t.coord.cfg.Clock.Now()
	freshCut := hlc.ReadCut{ReadTS: nowTS, MaxTS: nowTS}
	batchRes, err := batchReader.ReadMVCCBatch(ctx, groupID, remoteKeys, freshCut, txnID)
	if err != nil || len(batchRes) != len(remoteKeys) {
		if err != nil {
			return nil, err
		}
		return nil, ErrTxnClosed
	}
	var fallback []int
	for j, res := range batchRes {
		if res.IntentConflict {
			fallback = append(fallback, j)
			continue
		}
		if !res.VersionTS.IsEmpty() {
			t.coord.cfg.Clock.Absorb(res.VersionTS)
		}
		founds[remoteIdx[j]] = res.Found
	}
	for _, j := range fallback {
		_, found, _, err := t.ReadLatest(ctx, groupID, remoteKeys[j])
		if err != nil {
			return nil, err
		}
		founds[remoteIdx[j]] = found
	}
	return founds, nil
}

// AdvanceReadCut advances the transaction's ReadCut to at least minTS (or a fresh
// coordinator clock cut). Used in READ COMMITTED mode after waking from a row lock
// so subsequent writes against the newly observed committed row do not hit stale-snapshot
// write-write conflicts.
func (t *InteractiveTxn) AdvanceReadCut(minTS hlc.Timestamp) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if txnLifecycleState(t.state.Load()) != txnActive {
		return
	}
	if !minTS.IsEmpty() {
		t.coord.cfg.Clock.Absorb(minTS)
	}
	nextCut := t.coord.cfg.Clock.NewReadCut()
	if !minTS.IsEmpty() && nextCut.ReadTS.Less(minTS) {
		nextCut.ReadTS = minTS
		if nextCut.MaxTS.Less(minTS) {
			nextCut.MaxTS = minTS
		}
	}
	if t.readCut.ReadTS.Less(nextCut.ReadTS) {
		t.readCut = nextCut
		t.coord.updateActiveReadTS(t.id, t.readCut.ReadTS)
	}
}
