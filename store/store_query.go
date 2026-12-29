package store

import (
	"math/bits"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Snapshot posting probes expose the online index without exposing mutable
// Segment internals. Every probe remains exact while an index is building or
// being reclaimed: indexed chunks use postings and uncovered chunks use the
// existing scan fallback. Results are ordered by stable chunk/slot position.

type storeProbeKind uint8

const (
	storeProbeExists storeProbeKind = iota + 1
	storeProbeContains
)

// AppendWhereExistsKeys returns the keys whose root object contains path,
// appending to dst. path is a decoded top-level member name, matching
// [Segment.WhereExists]. Given sufficient capacity, it performs no heap
// allocation on either the posting or scan path.
func (s Snapshot) AppendWhereExistsKeys(dst []string, path string) []string {
	return s.appendWhereKeys(dst, storeProbeExists, path, vibejson.Index{})
}

// AppendWhereContainsKeys returns the keys whose top-level value at path
// contains needle according to [Node.Contains], appending to dst. Invalid JSON
// returns an error and leaves dst unchanged. Repeated hot paths should build
// the needle once and call AppendWhereContainsIndexKeys.
func (s Snapshot) AppendWhereContainsKeys(dst []string, path string, needle []byte) ([]string, error) {
	index, err := vibejson.ContainsIndex(needle)
	if err != nil {
		return dst, err
	}
	return s.AppendWhereContainsIndexKeys(dst, path, index), nil
}

// AppendWhereContainsIndexKeys returns the keys whose top-level value at path
// contains needle according to [Node.Contains], appending to dst. With
// sufficient dst capacity it allocates nothing. Build needle once with
// caller-owned IndexEntry storage when the complete operation must be
// allocation-free.
func (s Snapshot) AppendWhereContainsIndexKeys(dst []string, path string, needle vibejson.Index) []string {
	return s.appendWhereKeys(dst, storeProbeContains, path, needle)
}

func (s Snapshot) appendWhereKeys(dst []string, kind storeProbeKind, path string, needle vibejson.Index) []string {
	if s.state == nil {
		return dst
	}
	s.state.Chunks.Each(func(_ uint32, chunk *Chunk) bool {
		var storage [MaxChunkDocuments]int
		var rows []int
		switch kind {
		case storeProbeExists:
			rows = chunk.Docs.AppendWhereExists(storage[:0], path)
		case storeProbeContains:
			rows = chunk.Docs.AppendWhereContainsIndex(storage[:0], path, needle)
		}
		if len(rows) == 0 {
			return true
		}
		// A rebuilt Segment is dense while table slots are stable and may be
		// sparse. Invert the at-most-64 ordinal map on the stack.
		var slots [MaxChunkDocuments]uint8
		for live := chunk.Live; live != 0; live &= live - 1 {
			slot := bits.TrailingZeros64(live)
			slots[chunk.Ord[slot]] = uint8(slot)
		}
		for _, row := range rows {
			dst = append(dst, byteview.String(chunk.KeyBytes(int(slots[row]))))
		}
		return true
	})
	return dst
}

// AppendWhereExistsKeys probes the current snapshot. See the Snapshot method.
func (c *Table) AppendWhereExistsKeys(dst []string, path string) []string {
	s, _ := c.Snapshot()
	return s.AppendWhereExistsKeys(dst, path)
}

// AppendWhereContainsKeys probes the current snapshot. See the Snapshot method.
func (c *Table) AppendWhereContainsKeys(dst []string, path string, needle []byte) ([]string, error) {
	s, _ := c.Snapshot()
	return s.AppendWhereContainsKeys(dst, path, needle)
}

// AppendWhereContainsIndexKeys probes the current snapshot. See the Snapshot method.
func (c *Table) AppendWhereContainsIndexKeys(dst []string, path string, needle vibejson.Index) []string {
	s, _ := c.Snapshot()
	return s.AppendWhereContainsIndexKeys(dst, path, needle)
}
