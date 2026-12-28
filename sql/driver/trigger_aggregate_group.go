package driver

import (
	"bytes"
	"hash/maphash"
	"slices"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

// transitionGroups holds only distinct identities and projected key columns.
// All buffers growing with the number of groups are pointer free. The hash
// index is a flat open-addressed table of 1-based entry indices (0 = empty).
// Flat accumulator runs preserve first-seen order.
type transitionGroups struct {
	width               int
	seeded              bool
	seed                maphash.Seed
	buckets             []uint32 // power-of-2; 0 = empty, else 1-based index into entries
	entries             []transitionGroupEntry
	arena, scratch, raw []byte
	encoder             query.JSONGroupKeyEncoder
	values              []transitionValue
	keys                []transitionKey
	slots               []triggerSlot
}

type transitionGroupEntry struct {
	hash       uint64
	start, end uint32
}

type transitionKey struct {
	integer    int64
	start, end uint32
	kind       query.ValueType
	flag       bool
}

func (a *TransitionAggregates) resetGroups() {
	a.groupBytes = 0
	if cap(a.groups) > 64 {
		a.groups = nil
		return
	}
	bytes, slots, entries := 0, 0, 0
	for i := range a.groups {
		g := &a.groups[i]
		if !g.seeded {
			continue
		}
		bytes += cap(g.arena) + cap(g.scratch) + cap(g.raw)
		slots += cap(g.values) + cap(g.keys) + cap(g.slots)
		entries += cap(g.entries)
		if bytes > 65536 || slots > 1024 || entries > 256 || cap(g.buckets) > 512 {
			a.groups = nil
			return
		}
		clear(g.buckets)
		clear(g.slots)
		g.encoder = query.JSONGroupKeyEncoder{}
		g.width = 0
		g.entries = g.entries[:0]
		g.keys = g.keys[:0]
		g.values = g.values[:0]
		g.arena = g.arena[:0]
	}
}

func (a *TransitionAggregates) groupSet(start int) *transitionGroups {
	if start >= len(a.groups) {
		a.groups = append(a.groups, make([]transitionGroups, start+1-len(a.groups))...)
	}
	g := &a.groups[start]
	if !g.seeded {
		g.seed = maphash.MakeSeed()
		g.seeded = true
	}
	return g
}

func (g *transitionGroups) growBuckets() {
	newCap := len(g.buckets) * 2
	if newCap < 16 {
		newCap = 16
	}
	if cap(g.buckets) >= newCap {
		g.buckets = g.buckets[:newCap]
		clear(g.buckets)
	} else {
		g.buckets = make([]uint32, newCap)
	}
	mask := uint64(newCap - 1)
	for i := range g.entries {
		slot := g.entries[i].hash & mask
		for g.buckets[slot] != 0 {
			slot = (slot + 1) & mask
		}
		g.buckets[slot] = uint32(i + 1)
	}
}

func (g *transitionGroups) observe(cur *query.Cursor, fn *sqlfunc.Trigger, used *int64) ([]transitionValue, error) {
	g.scratch = g.scratch[:0]
	for _, col := range fn.GroupBy {
		cell := cur.Cell(col)
		raw := cell.Payload()
		if len(raw) == 0 {
			g.raw = cell.AppendJSON(g.raw[:0])
			raw = g.raw
		}
		var ok bool
		if g.scratch, ok = g.encoder.Append(g.scratch, raw); !ok {
			return nil, errTriggerShape
		}
	}
	hash := maphash.Bytes(g.seed, g.scratch)
	var slot uint64
	if len(g.buckets) > 0 {
		mask := uint64(len(g.buckets) - 1)
		slot = hash & mask
		for {
			idx := g.buckets[slot]
			if idx == 0 {
				break
			}
			entry := g.entries[idx-1]
			if entry.hash == hash && bytes.Equal(g.scratch, g.arena[entry.start:entry.end]) {
				off := int(idx-1) * g.width
				return g.values[off : off+g.width], nil
			}
			slot = (slot + 1) & mask
		}
	}
	if g.width == 0 {
		for _, spec := range fn.Aggregates {
			if spec.Name != "" {
				g.width++
			}
		}
		if g.width == 0 {
			return nil, errTriggerShape
		}
		if cap(g.slots) < len(fn.Aggregates) {
			g.slots = make([]triggerSlot, len(fn.Aggregates))
		}
		g.slots = g.slots[:len(fn.Aggregates)]
	}
	// Account for key bytes, index and offsets, accumulators and projected
	// fields across all grouped bindings belonging to this statement.
	*used += int64(len(g.scratch)) + 40 + 40*int64(g.width) + 24*int64(len(fn.Aggregates)-g.width)
	if *used > query.DefaultIntermediateBytes {
		return nil, errGroupBudget
	}
	entry := transitionGroupEntry{hash: hash, start: uint32(len(g.arena))}
	g.arena = append(g.arena, g.scratch...)
	entry.end = uint32(len(g.arena))
	for _, spec := range fn.Aggregates {
		if spec.Name != "" {
			continue
		}
		cell := cur.Cell(spec.Input)
		key := transitionKey{kind: cell.Kind(), start: uint32(len(g.arena))}
		switch cell.Kind() {
		case query.TypeNumber:
			if integer, ok := cell.Int64(); ok {
				key.integer = integer
			} else {
				g.arena = cell.AppendJSON(g.arena)
			}
		case query.TypeBool:
			key.flag, _ = cell.Bool()
		case query.TypeString:
			text, _ := cell.TextBytes()
			g.arena = append(g.arena, text...)
		case query.TypeNull:
		default:
			return nil, &wasmFuncError{"0A000", "transition GROUP BY projection requires scalar fields"}
		}
		*used += int64(len(g.arena)) - int64(key.start)
		if *used > query.DefaultIntermediateBytes {
			return nil, errGroupBudget
		}
		key.end = uint32(len(g.arena))
		g.keys = append(g.keys, key)
	}
	g.entries = append(g.entries, entry)
	// Maintain <= 75% load factor so probes stay O(1).
	if len(g.buckets) == 0 || (len(g.entries)*4 > len(g.buckets)*3) {
		g.growBuckets()
	} else {
		g.buckets[slot] = uint32(len(g.entries))
	}
	base := len(g.values)
	g.values = slices.Grow(g.values, g.width)[:base+g.width]
	clear(g.values[base:])
	return g.values[base:], nil
}

var errGroupBudget = &wasmFuncError{"54000", "transition GROUP BY exceeds intermediate memory limit"}

func (k *transitionKey) argument(slot *triggerSlot, arena []byte) any {
	switch k.kind {
	case query.TypeNumber:
		if k.start != k.end {
			slot.number = query.Number(byteview.String(arena[k.start:k.end]))
			return &slot.number
		}
		slot.integer = k.integer
		return &slot.integer
	case query.TypeBool:
		return k.flag
	case query.TypeString:
		slot.text = byteview.String(arena[k.start:k.end])
		return &slot.text
	default:
		return nil
	}
}
