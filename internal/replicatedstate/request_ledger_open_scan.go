package replicatedstate

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/requestledger"
)

// MaxOpenRequestScanRows is the hard per-call page cap for an open-request
// scan. A full page of fixed-width entries fits one native read response well
// inside the response value bound.
const MaxOpenRequestScanRows = 256

// OpenRequestScanResult is one index-ordered page of open request heads.
// Next is the last returned RequestKey when at least one more open request
// follows it, and zero when the page ends the scan; an empty page always has
// a zero Next.
type OpenRequestScanResult struct {
	Fence    SnapshotFence
	Requests []requestledger.OpenRequest
	Next     requestledger.RequestKey
}

var errStopOpenRequestScan = errors.New("replicatedstate: stop open-request scan")

// ScanOpenRequestHeads returns the next bounded page of request heads in an
// open phase (Planning, Expired, Sealed, Prepared: not yet Terminal) on this
// ledger range, strictly after the cursor in index order (LedgerHome, then
// canonical RequestKey). A zero cursor starts the scan. It seeks the open-request index directly to
// the cursor, so the work per call is at most limit head reads and limit+1
// index rows regardless of cursor position. Every row is checked against its
// head. The caller supplies a ReadIndex-derived applied floor, as for
// RequestLedgerReadInto. Planning-lease expiry is not filtered: an open head
// whose lease has lapsed is returned with its expiry index.
func (m *Machine) ScanOpenRequestHeads(
	rangeIdentity requestledger.Digest,
	after requestledger.RequestKey,
	limit int,
	minimumApplied uint64,
) (OpenRequestScanResult, error) {
	if m == nil || rangeIdentity == (requestledger.Digest{}) || minimumApplied == 0 ||
		limit <= 0 || limit > MaxOpenRequestScanRows ||
		after != (requestledger.RequestKey{}) && !after.Valid() {
		return OpenRequestScanResult{}, ErrRequestLedgerRead
	}
	var lower [requestledger.OpenRequestKeyBytes]byte
	lowerKey := []byte{requestledger.OpenRequestStoragePrefix}
	if after != (requestledger.RequestKey{}) {
		if _, err := requestledger.AppendOpenRequestKey(lower[:0], after); err != nil {
			return OpenRequestScanResult{}, ErrRequestLedgerRead
		}
		lowerKey = lower[:]
	}
	upper := [1]byte{requestledger.OpenRequestStoragePrefix + 1}

	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return OpenRequestScanResult{}, err
	}
	if !m.initialized || !m.options.RequestLedgerRange.enabled() || m.ledgerFrozen() {
		return OpenRequestScanResult{}, ErrWrongBinding
	}
	if rangeIdentity != m.options.RequestLedgerRange.Identity {
		return OpenRequestScanResult{}, ErrRequestLedgerRead
	}
	if m.publication.Applied < minimumApplied {
		return OpenRequestScanResult{}, ErrReadBehind
	}
	snapshot, err := m.executionPinReadCutLocked()
	if err != nil {
		return OpenRequestScanResult{}, m.fail(err)
	}
	point := pointSnapshot{value: snapshot}
	result := OpenRequestScanResult{Requests: make([]requestledger.OpenRequest, 0, min(limit, 16))}
	var headKey [requestledger.FixedStorageKeyBytes]byte
	err = snapshot.RangeBoundsRaw(lowerKey, upper[:], after != (requestledger.RequestKey{}),
		func(key, value []byte) error {
			home, requestKey, keyErr := requestledger.OpenOpenRequestKey(key)
			if keyErr != nil || !requestledger.ValidOpenRequestValue(value) ||
				!m.options.RequestLedgerRange.contains(home) {
				return errors.Join(keyErr, ErrStateCorrupt)
			}
			if len(result.Requests) == limit {
				result.Next = result.Requests[limit-1].Key
				return errStopOpenRequestScan
			}
			keyDigest, digestErr := requestledger.KeyDigest(requestKey)
			if digestErr != nil {
				return errors.Join(digestErr, ErrStateCorrupt)
			}
			raw, found, readErr := point.appendRaw(nil,
				requestledger.AppendHeadKey(headKey[:0], home, keyDigest))
			if readErr != nil || !found {
				return errors.Join(readErr, ErrStateCorrupt)
			}
			head, openErr := requestledger.OpenHead(raw)
			if openErr != nil || head.Key != requestKey || head.KeyDigest != keyDigest {
				return errors.Join(openErr, ErrStateCorrupt)
			}
			entry, entryErr := requestledger.NewOpenRequest(head)
			if entryErr != nil {
				return errors.Join(entryErr, ErrStateCorrupt)
			}
			result.Requests = append(result.Requests, entry)
			return nil
		})
	if errors.Is(err, errStopOpenRequestScan) {
		err = nil
	}
	closeErr := m.applyCut.Close()
	if err != nil || closeErr != nil {
		return OpenRequestScanResult{}, m.fail(errors.Join(err, closeErr))
	}
	result.Fence = m.transactionRecoveryFenceLocked()
	return result, nil
}

// ValidOpenRequestScanPage checks one page against the request that produced
// it: at most limit valid open entries in strictly increasing index order
// above after, and a Next that is either zero or the last key of a full page.
// Servers and clients apply the same check. Range membership is the serving
// group's authority and is not visible here.
func ValidOpenRequestScanPage(
	after requestledger.RequestKey,
	limit int,
	requests []requestledger.OpenRequest,
	next requestledger.RequestKey,
) bool {
	if limit <= 0 || limit > MaxOpenRequestScanRows || len(requests) > limit ||
		after != (requestledger.RequestKey{}) && !after.Valid() {
		return false
	}
	prior, havePrior := after, after != (requestledger.RequestKey{})
	for index := range requests {
		if !requests[index].Valid() {
			return false
		}
		if havePrior {
			order, err := requestledger.CompareOpenRequestKeys(prior, requests[index].Key)
			if err != nil || order >= 0 {
				return false
			}
		}
		prior, havePrior = requests[index].Key, true
	}
	return next == (requestledger.RequestKey{}) ||
		len(requests) == limit && next == requests[len(requests)-1].Key
}
