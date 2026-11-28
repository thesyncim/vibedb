//go:build !(amd64 || arm64 || loong64 || mips64 || mips64le || ppc64 || ppc64le || riscv64 || s390x || wasm)

package shardservice

import (
	"runtime"
	"sync"
	"weak"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// On 32-bit targets, 4-byte alignment leaves only 3B after Kind, 0B after
// RowBatch, and 3B after ErrorKind. observedSlotA uses 1 byte of the 3-byte
// padding after Kind as a zero-overhead presence flag, while observedSlotB and
// observedSlotC are zero-sized so ShardResponse keeps the exact legacy size and
// field offsets on 32-bit architectures as well.
type (
	observedSlotA bool
	observedSlotB struct{}
	observedSlotC struct{}
)

var (
	observed32Mu    sync.RWMutex
	observed32Table = make(map[weak.Pointer[ShardResponse]]hlc.Timestamp)
)

func cleanupObserved32(wp weak.Pointer[ShardResponse]) {
	observed32Mu.Lock()
	delete(observed32Table, wp)
	observed32Mu.Unlock()
}

// ObservedTimestamp returns the serving shard's HLC timestamp carried on r,
// or the zero Timestamp when absent.
func (r *ShardResponse) ObservedTimestamp() hlc.Timestamp {
	if r == nil || !bool(r.observedA) {
		return hlc.Timestamp{}
	}
	wp := weak.Make(r)
	observed32Mu.RLock()
	ts := observed32Table[wp]
	observed32Mu.RUnlock()
	return ts
}

// SetObservedTimestamp records the serving shard's HLC timestamp on r so the
// gateway can advance its clock causally without enlarging ShardResponse.
func (r *ShardResponse) SetObservedTimestamp(ts hlc.Timestamp) {
	if r == nil {
		return
	}
	if ts.IsEmpty() {
		if !bool(r.observedA) {
			return
		}
		wp := weak.Make(r)
		observed32Mu.Lock()
		delete(observed32Table, wp)
		observed32Mu.Unlock()
		r.observedA = false
		return
	}
	wp := weak.Make(r)
	observed32Mu.Lock()
	_, existed := observed32Table[wp]
	observed32Table[wp] = ts
	observed32Mu.Unlock()
	if !existed {
		runtime.AddCleanup(r, cleanupObserved32, wp)
	}
	r.observedA = true
}
