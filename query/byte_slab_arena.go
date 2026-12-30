package query

import "github.com/thesyncim/vibedb-ext/slab"

const (
	// byteSlabMinBytes is the initial dynamic slab size for byteSlabArena.
	byteSlabMinBytes = 4 << 10
	// byteSlabMaxBytes caps standard bump-allocated slabs so tail slack stays
	// bounded while avoiding per-cell allocations.
	byteSlabMaxBytes = 256 << 10
)

// byteSlabArena delegates immutable slab bump allocation to vibedb-ext/slab.
type byteSlabArena struct {
	slab.ByteSlabArena
}

func (a *byteSlabArena) enableOffHeap()        { a.EnableOffHeap() }
func (a *byteSlabArena) len() int              { return a.Len() }
func (a *byteSlabArena) cap() int              { return a.Cap() }
func (a *byteSlabArena) largeSlabsLen() int    { return a.LargeSlabsLen() }
func (a *byteSlabArena) reset()                { a.Reset() }
func (a *byteSlabArena) scrubAndReset()        { a.ScrubAndReset() }
func (a *byteSlabArena) release()              { a.Release() }
func (a *byteSlabArena) resetExact(need int)   { a.ResetExact(need) }
func (a *byteSlabArena) alloc(need int) []byte { return a.Alloc(need) }
func (a *byteSlabArena) appendBytes(s []byte) []byte {
	return a.AppendBytes(s)
}
func (a *byteSlabArena) appendString(s string) string {
	return a.AppendString(s)
}
func (a *byteSlabArena) appendJSONString(s string) []byte {
	return a.AppendJSONString(s)
}
