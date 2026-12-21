package gateway

import (
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// requestBeginClock is the last begin wall this process stamped into an
// issuer-lane request ID. Begins are strictly increasing within the process
// and never below a reclaim floor a group has refused us with, so a request
// reissued after a reclaimed refusal always clears the floor that refused it.
var requestBeginClock atomic.Int64

// NextRequestBegin returns a fresh begin wall for an issuer-lane request
// that is being issued for the first time: the wall clock, or one past the
// previous stamp or the highest observed reclaim floor, whichever is larger.
// Callers stamp it into the request ID once and reuse that ID for every
// retry of the request.
func NextRequestBegin() int64 {
	now := time.Now().UnixNano()
	for {
		last := requestBeginClock.Load()
		next := max(now, last+1)
		if requestBeginClock.CompareAndSwap(last, next) {
			return next
		}
	}
}

// StampNewRequestID stamps a fresh begin into the first bytes of id, keeping
// its entropy bytes.
func StampNewRequestID(id *requestledger.RequestID) {
	requestledger.StampRequestIDBegin(id, NextRequestBegin())
}

// observeRequestReclaimFloor ratchets the begin clock to a group's reclaim
// floor, so the next request this process issues begins at or above it.
func observeRequestReclaimFloor(floor int64) {
	for {
		last := requestBeginClock.Load()
		if floor <= last || requestBeginClock.CompareAndSwap(last, floor-1) {
			return
		}
	}
}

// ValidIssuedRequestBegin reports whether a caller-stamped request begin may
// be admitted: positive and no later than now plus the maximum clock offset.
// The bound keeps a caller with a fast clock from raising a group's reclaim
// floor into the future, which would refuse every honest creation there. It
// holds again on every replay of the same identity, since time only advances.
func ValidIssuedRequestBegin(begin int64, now time.Time) bool {
	return begin > 0 && begin <= now.UnixNano()+int64(hlc.DefaultMaxOffset)
}
