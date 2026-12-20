package dbimage

import "sync"

const BlockSize = 64 << 10

// Block is the fixed scratch shared by image copies, checksum verification
// and transfer. An oversized page must use its own temporary storage.
type Block [BlockSize]byte

var blocks = sync.Pool{New: func() any { return new(Block) }}

// BorrowBlock returns uninitialized scratch. Only use bytes filled by the
// current operation and release it after the last synchronous consumer.
func BorrowBlock() *Block { return blocks.Get().(*Block) }

func (b *Block) Release() { blocks.Put(b) }
