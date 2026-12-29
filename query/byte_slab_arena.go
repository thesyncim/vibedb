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

// jsonStringEncodedLen returns the exact byte length produced by appendJSONString(dst, s).
func jsonStringEncodedLen(s string) int64 {
	var extra int64 = 2 // opening and closing quotes
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		switch c {
		case '"', '\\', '\n', '\r', '\t':
			extra++
		default:
			extra += 5 // \u00XX is 6 bytes vs 1 original byte
		}
	}
	return saturatedBytes(int64(len(s)), extra)
}
