package distributedtxn

import "context"

// WroteSince reports whether the transaction staged the version of key it
// now holds after it established the named savepoint. It reads nothing.
func (t *InteractiveTxn) WroteSince(ctx context.Context, name string, groupID uint64, key []byte) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.checkActiveLocked(ctx); err != nil {
		return false, err
	}
	ws := t.ws
	if ws == nil {
		return false, ErrSavepointNotFound
	}
	for i := len(ws.savepoints) - 1; i >= 0; i-- {
		if ws.savepoints[i].name != name {
			continue
		}
		at := ws.findGroup(groupID)
		if at < 0 {
			return false, nil
		}
		w, ok := ws.stagedVersion(&ws.groups[at], key, noFence)
		return ok && w.seq >= ws.logBase+ws.savepoints[i].writeLogLen, nil
	}
	return false, ErrSavepointNotFound
}
