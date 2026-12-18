package vibedb

import (
	"sync/atomic"

	"github.com/thesyncim/vibedb/query"
)

// Lease small, fixed buffers on first use. Larger backing arrays stay local to
// the session and are never pooled. Clear both pointers and wire bytes before
// returning a lease so a subsequent connection cannot inherit client data.
type remoteReadScratch struct {
	data    [512]byte
	decoded [128]byte
	cells   [4]query.Cell
	columns [4]query.ResultColumn
}

type remotePortalScratch struct {
	portals [8]string
	names   [4]string
	schema  [4]query.OutputColumn
	data    [128]byte
	next    remotePlan
}

// Keep one zero-initialized first lease and one idle dynamic fallback.
// Acquisition never waits for another connection.
type remoteLease[T any] struct {
	first T
	busy  atomic.Bool
	spare atomic.Pointer[T]
}

func (l *remoteLease[T]) acquire() *T {
	if l.busy.CompareAndSwap(false, true) {
		return &l.first
	}
	if b := l.spare.Swap(nil); b != nil {
		return b
	}
	return new(T)
}
func (l *remoteLease[T]) release(b *T) {
	var zero T
	*b = zero
	if b == &l.first {
		l.busy.Store(false)
	} else {
		l.spare.CompareAndSwap(nil, b)
	}
}

var readLease remoteLease[remoteReadScratch]
var portalLease remoteLease[remotePortalScratch]

func (r *Remote) initReadScratch() {
	b := readLease.acquire()
	r.readScratch = b
	r.data, r.decoded = b.data[:0], b.decoded[:0]
	r.cells, r.result.Columns = b.cells[:0], b.columns[:0]
}

func (r *Remote) initPortalScratch() {
	b := portalLease.acquire()
	r.portalScratch = b
	r.portals, r.portalData = b.portals[:0], b.data[:0]
	b.next.owner = r
	b.next.Names, b.next.Schema = b.names[:0], b.schema[:0]
}

func (r *Remote) releaseScratch() {
	if b := r.portalScratch; b != nil {
		r.portalScratch = nil
		portalLease.release(b)
	}
	if b := r.readScratch; b != nil {
		r.readScratch = nil
		readLease.release(b)
	}
}
