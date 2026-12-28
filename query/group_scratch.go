package query

import (
	"sync/atomic"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/scratchlease"
)

// Each query can hold both passes at once. Keep their buffers separate,
// but let small readers share the idle byte budget across all phases.
var groupBatches [3]scratchlease.Elastic[groupBatch]
var groupWorkspaces scratchlease.Elastic[pageGroups]
var idleGroupBytes atomic.Int64

const maxIdleGroupBytes = 16 << 20

func retainGroup[T any](pool *scratchlease.Elastic[T], v *T, n int64) bool {
	if idleGroupBytes.Add(n) > maxIdleGroupBytes || !pool.Put(v) {
		idleGroupBytes.Add(-n)
		return false
	}
	return true
}

func takeGroupBatch(phase int) *groupBatch {
	b := groupBatches[phase].Get()
	if b != nil {
		idleGroupBytes.Add(-b.idleBytes)
	}
	return b
}
func putGroupBatch(phase int, b *groupBatch) { retainGroup(&groupBatches[phase], b, b.idleBytes) }
func takePageGroups() *pageGroups {
	g := groupWorkspaces.Get()
	if g != nil {
		idleGroupBytes.Add(-int64(g.retainedBytes()))
	}
	return g
}
func (g *pageGroups) release() {
	if !retainGroup(&groupWorkspaces, g, int64(g.retainedBytes())) {
		g.slab.release()
	}
}

func decodedBytes(g fileGroup, buf []byte) int64 {
	return int64(cap(buf)) + int64(cap(g.scalars))*int64(unsafe.Sizeof(scalar{})) + int64(cap(g.accs))*int64(unsafe.Sizeof(aggAcc{}))
}
