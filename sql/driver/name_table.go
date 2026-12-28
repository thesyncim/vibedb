package driver

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// nameTable keeps catalog and transaction entries dense. Small catalogs need
// only the slice. A pointer-free index accelerates lookups in wider tables.
// Entries retain the original immutable strings so names returned by a scan
// remain valid after a delete, reset, or catalog rollback.
type nameTable[V any] struct {
	entries []namedMetaEntry[V]
	index   *bytemap.Table[uint32]
}

type namedMetaEntry[V any] struct {
	name string
	val  V
}

const linearNameLimit = 8

func newNameTable[V any](hint int) *nameTable[V] {
	t := &nameTable[V]{}
	if hint > 0 {
		t.entries = make([]namedMetaEntry[V], 0, hint)
	}
	return t
}

func (t *nameTable[V]) len() int {
	if t == nil {
		return 0
	}
	return len(t.entries)
}

func (t *nameTable[V]) slot(name string) int {
	if t == nil {
		return -1
	}
	if t.index != nil {
		if i, ok := t.index.GetString(name); ok {
			return int(i)
		}
	} else {
		for i := range t.entries {
			if t.entries[i].name == name {
				return i
			}
		}
	}
	for i := range t.entries {
		if eqFoldASCII(t.entries[i].name, name) {
			return i
		}
	}
	return -1
}

func (t *nameTable[V]) find(name string) (val V, ok bool) {
	if i := t.slot(name); i >= 0 {
		return t.entries[i].val, true
	}
	return val, false
}

func (t *nameTable[V]) get(name string) V {
	v, _ := t.find(name)
	return v
}

func (t *nameTable[V]) set(name string, val V) {
	if t.index != nil {
		if i, inserted := t.index.GetOrPut([]byte(name), uint32(len(t.entries))); !inserted {
			t.entries[i].val = val
			return
		}
	} else if i := t.slot(name); i >= 0 {
		t.entries[i].val = val
		return
	}
	t.entries = append(t.entries, namedMetaEntry[V]{name, val})
	if t.index == nil && len(t.entries) > linearNameLimit {
		t.buildIndex()
	}
}

func (t *nameTable[V]) buildIndex() {
	t.index = bytemap.NewTable[uint32](cap(t.entries))
	for i := range t.entries {
		t.index.PutString(t.entries[i].name, uint32(i))
	}
}

func (t *nameTable[V]) remove(name string) {
	i := t.slot(name)
	if i < 0 {
		return
	}
	last := len(t.entries) - 1
	if t.index != nil {
		t.index.DeleteString(t.entries[i].name)
		if i != last {
			t.index.PutString(t.entries[last].name, uint32(i))
		}
	}
	t.entries[i] = t.entries[last]
	t.entries[last] = namedMetaEntry[V]{}
	t.entries = t.entries[:last]
}

func (t *nameTable[V]) reset() {
	if t == nil {
		return
	}
	clear(t.entries)
	t.entries = t.entries[:0]
	if t.index != nil {
		t.index.Reset()
	}
}

// Visit backwards so removing the current entry moves an already visited
// entry into its slot. Callers must not remove other entries during a scan.
func (t *nameTable[V]) all(yield func(string, V) bool) {
	for i := t.len() - 1; i >= 0; i-- {
		e := t.entries[i]
		if !yield(e.name, e.val) {
			return
		}
	}
}

// sortedNames uses caller storage for the common small catalog.
func (t *nameTable[V]) sortedNames(dst []string) []string {
	n := t.len()
	if n > cap(dst) {
		dst = make([]string, n)
	} else {
		dst = dst[:n]
	}
	for i := range dst {
		dst[i] = t.entries[i].name
	}
	slices.Sort(dst)
	return dst
}

func (t *nameTable[V]) clone() *nameTable[V] {
	if t == nil {
		return nil
	}
	dst := &nameTable[V]{entries: slices.Clone(t.entries)}
	if len(dst.entries) > linearNameLimit {
		dst.buildIndex()
	}
	return dst
}

func (t *nameTable[V]) snapshot() []namedMetaEntry[V] {
	if t.len() == 0 {
		return nil
	}
	return slices.Clone(t.entries)
}

// Only temporary catalogs reuse a table on restore. Transaction views may
// still refer to the immutable layout epoch.
func (dst *nameTable[V]) restore(src []namedMetaEntry[V], makeIfEmpty bool) *nameTable[V] {
	if dst != nil {
		dst.reset()
	} else if len(src) != 0 || makeIfEmpty {
		dst = newNameTable[V](len(src))
	}
	for _, e := range src {
		dst.set(e.name, e.val)
	}
	return dst
}
