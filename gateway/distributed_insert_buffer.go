package gateway

import (
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/query"
	vibejson "github.com/thesyncim/vibejson"
)

// Put copies both slices into the transaction arena. Keep scratch until
// AFTER actions return. Each nested action borrows its own buffer.
type distributedInsertBuffer struct {
	entries  [64]vibejson.IndexEntry
	layout   query.InsertFlatLayout
	doc, key []byte
	path     string
	pointer  vibejson.CompiledPointer
}

var insertBuffers = sync.Pool{New: func() any { return new(distributedInsertBuffer) }}

func (b *distributedInsertBuffer) release() {
	if cap(b.doc)+cap(b.key) <= 64<<10 && len(b.path) <= 4096 {
		insertBuffers.Put(b)
	}
}

func (b *distributedInsertBuffer) bind(path string) error {
	if b.path == path && path != "" {
		return nil
	}
	owned := strings.Clone(path)
	ptr, err := vibejson.CompilePointer(owned)
	if err != nil {
		return err
	}
	b.path, b.pointer = owned, ptr
	return nil
}
