package query

import (
	"bytes"
	"encoding/binary"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
)

// vcsdStrPrint computes a deterministic 32-bit fingerprint for a string value.
// Stored densely at 4 bytes/row alongside cached 16-byte StringView16 values,
// it rejects non-matching rows in a single integer compare before touching
// view lengths, prefixes, or out-of-line arena bytes.
func vcsdStrPrint(b []byte) uint32 {
	const (
		prime32 = uint32(0x9e3779b1)
		seed32  = uint32(0x85ebca77)
		prime64 = uint64(0x9e3779b97f4a7c15)
	)
	n := len(b)
	h := uint64(uint32(n)*prime32 ^ seed32)
	for len(b) >= 8 {
		h ^= binary.LittleEndian.Uint64(b) * prime64
		h = (h << 31) | (h >> 33)
		h *= 0xbf58476d1ce4e5b9
		b = b[8:]
	}
	if len(b) >= 4 {
		h ^= uint64(binary.LittleEndian.Uint32(b)) * prime64
		b = b[4:]
	}
	for _, c := range b {
		h = (h ^ uint64(c)) * 0x100000001b3
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return uint32(h ^ (h >> 32))
}

func vcsdStrViewEquals(sv exprjit.StringView16, arena, target []byte) bool {
	n := len(target)
	if int(sv.Len) != n {
		return false
	}
	if n == 0 {
		return true
	}
	if n <= exprjit.StringView16MaxInline {
		var buf [exprjit.StringView16MaxInline]byte
		binary.BigEndian.PutUint32(buf[0:4], sv.Prefix)
		binary.BigEndian.PutUint64(buf[4:12], sv.Tail)
		return bytes.Equal(buf[:n], target)
	}
	if sv.Prefix != binary.BigEndian.Uint32(target[0:4]) {
		return false
	}
	off := sv.Tail
	arenaLen := uint64(len(arena))
	if off > arenaLen || uint64(n) > arenaLen-off {
		return false
	}
	return bytes.Equal(arena[off:off+uint64(n)], target)
}

func evalVCSDStrEqCount(c *vcsdCachedCol, target []byte) uint64 {
	prints := c.strPrints
	n := len(prints)
	if n == 0 || len(c.strViews) != n {
		return 0
	}
	want := vcsdStrPrint(target)
	views := c.strViews
	arena := c.strArena
	var count uint64
	if !c.hasNulls {
		for r, p := range prints {
			if p != want {
				continue
			}
			if vcsdStrViewEquals(views[r], arena, target) {
				count++
			}
		}
		return count
	}
	nulls := c.nulls
	for r, p := range prints {
		if p != want {
			continue
		}
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			continue
		}
		if vcsdStrViewEquals(views[r], arena, target) {
			count++
		}
	}
	return count
}

func evalVCSDStrEqIndices(c *vcsdCachedCol, target []byte, out []uint32, limit int) int {
	prints := c.strPrints
	n := len(prints)
	if n == 0 || len(c.strViews) != n || limit == 0 {
		return 0
	}
	want := vcsdStrPrint(target)
	views := c.strViews
	arena := c.strArena
	matched := 0
	if !c.hasNulls {
		for r, p := range prints {
			if p != want {
				continue
			}
			if !vcsdStrViewEquals(views[r], arena, target) {
				continue
			}
			out[matched] = uint32(r)
			matched++
			if limit >= 0 && matched >= limit {
				return matched
			}
		}
		return matched
	}
	nulls := c.nulls
	for r, p := range prints {
		if p != want {
			continue
		}
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			continue
		}
		if !vcsdStrViewEquals(views[r], arena, target) {
			continue
		}
		out[matched] = uint32(r)
		matched++
		if limit >= 0 && matched >= limit {
			return matched
		}
	}
	return matched
}

func tryEvalVCSDCachedStrEqIndices(
	p *plan, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, limit int,
) (int, bool) {
	w := p.where
	if w == nil || w.sem != semanticDefault || len(w.kids) != 0 ||
		w.kind != predCmp || w.op != Eq || w.lit.kind != kindString || w.insensitive {
		return 0, false
	}
	if w.col < 0 || w.col >= len(sc.valToBatch) {
		return 0, false
	}
	fSlot := sc.valToBatch[w.col]
	if fSlot < 0 || fSlot >= len(projCols) {
		return 0, false
	}
	phys := projCols[fSlot]
	if sc.sidecarAt(phys) != ColumnarSidecarNone {
		return 0, false
	}
	fCol, _, _, _, hit := lookupVCSDCachedCols(snapshot, phys, -1)
	if !hit {
		return 0, false
	}
	defer fCol.release()
	n := len(fCol.strViews)
	if fCol.colType != columnbatch.TypeBytes || n == 0 || len(fCol.strPrints) != n {
		return 0, false
	}
	sc.strSelIdx = growKeepCap(sc.strSelIdx, n)
	return evalVCSDStrEqIndices(fCol, byteview.Bytes(w.lit.sval), sc.strSelIdx[:n], limit), true
}
