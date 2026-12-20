package distributedtxn

import (
	"context"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// ScanFence identifies one participant's linearizable cut before a scan.
// Unlike ReadSpanValidator, a fence supplements point validation. It only
// detects changes to the candidate set, including an initially empty page.
type ScanFence struct {
	Authority [32]byte
	Applied   uint64
}

// ScanFenceValidator checks group-wide scan stability after all writes are
// prepared and before point validation can issue additional commands.
type ScanFenceValidator interface {
	CaptureScanFence(context.Context, uint64) (ScanFence, error)
	ValidateScanFence(context.Context, uint64, uint64, hlc.Timestamp, ScanFence) error
}

func (t *InteractiveTxn) needsScanFenceLocked(group uint64) bool {
	if t.coord.scanValidator == nil || t.readOnly || t.isolation != IsolationSerializable {
		return false
	}
	if t.ws != nil {
		if g := t.ws.group(group); g != nil && g.fenceIndex != 0 {
			return false
		}
	}
	return true
}

func (t *InteractiveTxn) recordFenceLocked(group uint64, fence ScanFence) error {
	if fence.Applied == 0 {
		return ErrSerializationFailure
	}
	if limit := t.coord.cfg.MaxGroups; limit > 0 && !t.hasGroupLocked(group) && t.groupCountLocked() >= limit {
		return ErrTxnLimitExceeded
	}
	ws := t.ensureWorkspaceLocked()
	i := ws.getOrCreateGroup(group)
	g := &ws.groups[i]
	if g.fenceIndex != 0 {
		// Concurrent pages cannot replace the original cut with a later one.
		if ws.fences[g.fenceIndex-1] == fence {
			return nil
		}
		return ErrSerializationFailure
	}
	if t.overKeyLimitLocked() {
		return ErrTxnLimitExceeded
	}
	t.readKeys++
	ws.fences = append(ws.fences, fence)
	g.fenceIndex = len(ws.fences)
	return nil
}
