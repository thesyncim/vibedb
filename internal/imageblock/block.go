// Package imageblock lends bounded scratch to snapshot and journal transfers.
package imageblock

import (
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/scratchlease"
)

const Size = 64 << 10

// Block is the fixed scratch shared by image copies, checksum verification
// and transfer. An oversized page must use its own temporary storage.
type Block [Size]byte

// One pointer-free block covers serial transfers without a first-use
// allocation. Retain at most eight additional blocks across collections.
var first Block
var busy atomic.Bool
var spare scratchlease.Pool[Block]

// Borrow returns uninitialized scratch. Only use bytes filled by the
// current operation and release it after the last synchronous consumer.
func Borrow() *Block {
	if busy.CompareAndSwap(false, true) {
		return &first
	}
	if b := spare.Get(); b != nil {
		return b
	}
	return new(Block)
}

func (b *Block) Release() {
	if b == &first {
		busy.Store(false)
		return
	}
	spare.Put(b)
}
