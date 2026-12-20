// Package imageblock lends bounded scratch to snapshot and journal transfers.
package imageblock

import "sync"

const Size = 64 << 10

// Block is the fixed scratch shared by image copies, checksum verification
// and transfer. An oversized page must use its own temporary storage.
type Block [Size]byte

var blocks = sync.Pool{New: func() any { return new(Block) }}

// Borrow returns uninitialized scratch. Only use bytes filled by the
// current operation and release it after the last synchronous consumer.
func Borrow() *Block { return blocks.Get().(*Block) }

func (b *Block) Release() { blocks.Put(b) }
