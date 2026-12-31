package vibedb

import (
	"github.com/thesyncim/vibedb/internal/scratchlease"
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

var readLease scratchlease.WithFirst[remoteReadScratch]
var portalLease scratchlease.WithFirst[remotePortalScratch]

func (r *Remote) initReadScratch() {
	b := readLease.Acquire()
	r.readScratch = b
	r.data, r.decoded = b.data[:0], b.decoded[:0]
	r.cells, r.result.Columns = b.cells[:0], b.columns[:0]
}

func (r *Remote) initPortalScratch() {
	b := portalLease.Acquire()
	r.portalScratch = b
	r.portals, r.portalData = b.portals[:0], b.data[:0]
	b.next.owner = r
	b.next.Names, b.next.Schema = b.names[:0], b.schema[:0]
}

// Call only after retiring the active cursor. Detach every frame view before
// releasing either lease to a potentially concurrent session.
func (r *Remote) releaseScratch() {
	r.result = query.Result{}
	r.data, r.cells, r.decoded = nil, nil, nil
	r.portalData, r.portals, r.previewData = nil, nil, nil
	if b := r.portalScratch; b != nil {
		r.portalScratch = nil
		portalLease.Release(b)
	}
	if b := r.readScratch; b != nil {
		r.readScratch = nil
		readLease.Release(b)
	}
}
