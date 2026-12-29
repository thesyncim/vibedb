// Package storemem re-exports github.com/thesyncim/vibemem/storemem.
package storemem

import vmsm "github.com/thesyncim/vibemem/storemem"

// Block is a fixed-size byte region backed by anonymous off-heap memory on Unix.
type Block = vmsm.Block

// MappedBytes returns live bytes mapped outside the Go heap.
func MappedBytes() uint64 { return vmsm.MappedBytes() }

// Allocate returns a zeroed block of size bytes.
func Allocate(size int) (*Block, error) { return vmsm.Allocate(size) }
