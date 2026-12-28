package corpusio

import "github.com/thesyncim/vibedb/internal/flatmap"

// U32Set is a zero-pointer open-addressed set of uint32 keys backed by flatmap.Set.
type U32Set = flatmap.Set[uint32]

// U64Set is a zero-pointer open-addressed set of uint64 keys backed by flatmap.Set.
type U64Set = flatmap.Set[uint64]

// U64Table is an open-addressed table mapping uint64 keys to values of type V.
// When V contains no pointers, the backing slices contain zero GC pointers.
type U64Table[V any] struct {
	tbl flatmap.Table[uint64, V]
}

func (t *U64Table[V]) Len() int                      { return t.tbl.Len() }
func (t *U64Table[V]) Reset()                        { t.tbl.Reset() }
func (t *U64Table[V]) Reserve(n int)                 { t.tbl.Reserve(n) }
func (t *U64Table[V]) Get(k uint64) (V, bool)        { return t.tbl.Get(k) }
func (t *U64Table[V]) Put(k uint64, v V) (V, bool)   { return t.tbl.Put(k, v) }
func (t *U64Table[V]) Delete(k uint64) (V, bool)     { return t.tbl.DeleteGet(k) }
func (t *U64Table[V]) Range(fn func(uint64, V) bool) { t.tbl.Range(fn) }

// U32Table is an open-addressed table mapping uint32 keys to values of type V.
type U32Table[V any] struct {
	tbl flatmap.Table[uint32, V]
}

func (t *U32Table[V]) Len() int                    { return t.tbl.Len() }
func (t *U32Table[V]) Reserve(n int)               { t.tbl.Reserve(n) }
func (t *U32Table[V]) Get(k uint32) (V, bool)      { return t.tbl.Get(k) }
func (t *U32Table[V]) Put(k uint32, v V) (V, bool) { return t.tbl.Put(k, v) }
