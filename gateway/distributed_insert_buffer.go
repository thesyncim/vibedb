package gateway

import (
	"sync"

	"github.com/thesyncim/vibedb/query"
)

// Put copies both slices into the transaction arena. Keep scratch until
// AFTER actions return. Each nested action borrows its own buffer.
type distributedInsertBuffer struct {
	layout   query.InsertFlatLayout
	doc, key []byte
}

var insertBuffers = sync.Pool{New: func() any { return new(distributedInsertBuffer) }}

func (b *distributedInsertBuffer) release() {
	if cap(b.doc)+cap(b.key) <= 64<<10 {
		insertBuffers.Put(b)
	}
}
