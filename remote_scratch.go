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

// At most one idle lease of each kind survives connection close.
var remoteReads atomic.Pointer[remoteReadScratch]
var remotePortals atomic.Pointer[remotePortalScratch]

func (r *Remote) initReadScratch() {
	b := remoteReads.Swap(nil)
	if b == nil {
		b = new(remoteReadScratch)
	}
	r.readScratch = b
	r.data, r.decoded = b.data[:0], b.decoded[:0]
	r.cells, r.result.Columns = b.cells[:0], b.columns[:0]
}

func (r *Remote) initPortalScratch() {
	b := remotePortals.Swap(nil)
	if b == nil {
		b = new(remotePortalScratch)
	}
	r.portalScratch = b
	r.portals, r.portalData = b.portals[:0], b.data[:0]
	b.next.owner = r
	b.next.Names, b.next.Schema = b.names[:0], b.schema[:0]
}

func (r *Remote) releaseScratch() {
	if b := r.portalScratch; b != nil {
		r.portalScratch = nil
		*b = remotePortalScratch{}
		remotePortals.CompareAndSwap(nil, b)
	}
	if b := r.readScratch; b != nil {
		r.readScratch = nil
		*b = remoteReadScratch{}
		remoteReads.CompareAndSwap(nil, b)
	}
}
