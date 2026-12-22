package distributedtxn

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"

	"github.com/thesyncim/vibedb/internal/spill"
)

// A transaction workspace keeps its first entries on the heap and moves
// the rest to an unlinked scratch file, so its heap is bounded however many
// keys the transaction reads or writes. The thresholds below only choose
// the representation; nothing is refused for size.
const (
	// wsSpillEntries is how many entries one workspace vector or index keeps
	// on the heap.
	wsSpillEntries = 1 << 15
	// wsSpillArenaBytes is how many key and value bytes stay on the heap.
	wsSpillArenaBytes = 16 << 20
)

var wsHashSeed = maphash.MakeSeed()

func wsKeyHash(key []byte) uint64 {
	h := maphash.Bytes(wsHashSeed, key)
	if h == 0 {
		h = 1
	}
	return h
}

// wsSpill is a workspace's scratch file.
type wsSpill struct {
	file spill.File
	log  spill.Log
}

func (ws *txnWorkspace) spillFile() (*wsSpill, error) {
	if ws.sp != nil {
		return ws.sp, ws.sp.file.Err()
	}
	if ws.spareSpill == nil {
		ws.spareSpill = new(wsSpill)
	}
	if err := ws.spareSpill.file.Create(ws.scratchDir); err != nil {
		return nil, err
	}
	ws.sp = ws.spareSpill
	ws.sp.log.Reset(&ws.sp.file)
	return ws.sp, nil
}

// spillErr reports a scratch-file failure; a nil workspace has none.
func (ws *txnWorkspace) spillErr() error {
	if ws == nil || ws.sp == nil {
		return nil
	}
	return ws.sp.file.Err()
}

func (ws *txnWorkspace) closeSpill() {
	if ws.sp != nil {
		_ = ws.sp.file.Close()
		ws.sp.log.Reset(nil)
		ws.sp = nil
	}
}

// arenaSpan names key or value bytes: region 0 is the heap arena, region
// r > 0 is region r-1 of the scratch log.
type arenaSpan struct {
	off    uint64
	length uint32
	region uint32
}

func (ws *txnWorkspace) appendBytes(b []byte) (arenaSpan, error) {
	if len(b) == 0 {
		return arenaSpan{}, nil
	}
	if len(b) <= wsSpillArenaBytes-len(ws.arena) {
		// Metadata may spill before the byte arena. Keep using its remaining
		// allowance, avoiding two small file writes for every short key/value.
		if need := len(ws.arena) + len(b); need > cap(ws.arena) && need > 4096 {
			next := make([]byte, len(ws.arena), min(wsSpillArenaBytes, max(need, 2*cap(ws.arena))))
			copy(next, ws.arena)
			ws.arena = next
		}
		off := uint64(len(ws.arena))
		ws.arena = append(ws.arena, b...)
		return arenaSpan{off: off, length: uint32(len(b))}, nil
	}
	sp, err := ws.spillFile()
	if err != nil {
		return arenaSpan{}, err
	}
	if uint64(len(b)) > spill.MaxRecordBytes {
		return arenaSpan{}, ErrTxnLimitExceeded
	}
	ref, err := sp.log.Append(b)
	if err != nil {
		return arenaSpan{}, err
	}
	return arenaSpan{off: ref.Off, length: ref.Len, region: ref.Region + 1}, nil
}

func (ws *txnWorkspace) slice(s arenaSpan) []byte {
	if s.length == 0 {
		return nil
	}
	if s.region == 0 {
		end := s.off + uint64(s.length)
		return ws.arena[s.off:end:end]
	}
	return ws.sp.log.Get(spill.Ref{Region: s.region - 1, Len: s.length, Off: s.off})
}

// spillRecord is a fixed-width workspace entry.
type spillRecord[T any] interface {
	recordWidth() int
	encodeRecord(dst []byte)
	decodeRecord(src []byte) T
}

// spillVec is a vector whose first entries live on the heap and the rest
// in the scratch file. Once it spills, its heap prefix length is frozen.
type spillVec[T spillRecord[T]] struct {
	heap  []T
	h     int
	arr   *spill.Array
	spare *spill.Array
	buf   []byte
}

func (v *spillVec[T]) Len() int {
	if v.arr == nil {
		return len(v.heap)
	}
	return v.h + int(v.arr.Len())
}

func (v *spillVec[T]) At(i int) T {
	if v.arr == nil || i < v.h {
		return v.heap[i]
	}
	var zero T
	return zero.decodeRecord(v.arr.Get(uint64(i - v.h)))
}

func (v *spillVec[T]) Set(i int, x T) error {
	if v.arr == nil || i < v.h {
		v.heap[i] = x
		return nil
	}
	v.buf = v.encode(x)
	return v.arr.Set(uint64(i-v.h), v.buf)
}

func (v *spillVec[T]) encode(x T) []byte {
	w := x.recordWidth()
	if cap(v.buf) < w {
		v.buf = make([]byte, w)
	}
	buf := v.buf[:w]
	clear(buf)
	x.encodeRecord(buf)
	return buf
}

func (v *spillVec[T]) Append(ws *txnWorkspace, x T) error {
	if v.arr == nil && len(v.heap) < wsSpillEntries {
		if n := len(v.heap); n == cap(v.heap) && n >= 256 {
			next := make([]T, n, min(wsSpillEntries, n*2))
			copy(next, v.heap)
			v.heap = next
		}
		v.heap = append(v.heap, x)
		return nil
	}
	if v.arr == nil {
		sp, err := ws.spillFile()
		if err != nil {
			return err
		}
		v.h = len(v.heap)
		if v.spare == nil {
			v.spare = new(spill.Array)
		}
		v.arr = v.spare
		v.arr.Reset(&sp.file, x.recordWidth())
	}
	_, err := v.arr.Append(v.encode(x))
	return err
}

func (v *spillVec[T]) Truncate(n int) {
	if n >= v.Len() {
		return
	}
	if v.arr == nil {
		clear(v.heap[n:])
		v.heap = v.heap[:n]
		return
	}
	if n <= v.h {
		v.arr.Truncate(0)
		clear(v.heap[n:])
		v.heap = v.heap[:n]
		v.h = n
		return
	}
	v.arr.Truncate(uint64(n - v.h))
}

// reset empties v, keeping a small heap buffer for reuse.
func (v *spillVec[T]) reset(keep int) {
	clear(v.heap)
	if cap(v.heap) > keep {
		v.heap = nil
	} else {
		v.heap = v.heap[:0]
	}
	if v.arr != nil {
		var zero T
		v.arr.Reset(nil, zero.recordWidth())
	}
	v.h, v.arr = 0, nil
}

// Key bytes already live in the workspace arena. Keep only the nonzero
// hash and ordinal in the heap prefix, comparing the original bytes on
// every hash match. Only the overflow goes to disk, avoiding a rewrite of the heap prefix.
type keySlot struct {
	hash uint64
	ord  int
}

type keyIndex struct {
	slots []keySlot
	used  int
	idx   *spill.Index
	spare *spill.Index
}

func (x *keyIndex) active() bool { return x.used != 0 || x.idx != nil }

func (x *keyIndex) find(key []byte, keyOf func(int) []byte) (int, bool) {
	h := wsKeyHash(key)
	if x.used != 0 {
		mask := len(x.slots) - 1
		for i := int(h) & mask; x.slots[i].hash != 0; i = (i + 1) & mask {
			slot := x.slots[i]
			if slot.hash == h && bytes.Equal(keyOf(slot.ord), key) {
				return slot.ord, true
			}
		}
	}
	if x.idx == nil {
		return 0, false
	}
	ord, ok := x.idx.Find(h, func(ord uint64) bool {
		return bytes.Equal(keyOf(int(ord)), key)
	})
	return int(ord), ok
}

func (x *keyIndex) place(slot keySlot) {
	mask := len(x.slots) - 1
	i := int(slot.hash) & mask
	for x.slots[i].hash != 0 {
		i = (i + 1) & mask
	}
	x.slots[i] = slot
}

func (x *keyIndex) insert(ws *txnWorkspace, key []byte, ord int) error {
	h := wsKeyHash(key)
	if x.idx != nil {
		return x.idx.Insert(h, uint64(ord))
	}
	if x.used < wsSpillEntries {
		if (x.used+1)*4 > len(x.slots)*3 {
			prev := x.slots
			x.slots = make([]keySlot, max(32, 2*len(prev)))
			for _, slot := range prev {
				if slot.hash != 0 {
					x.place(slot)
				}
			}
		}
		x.place(keySlot{h, ord})
		x.used++
		return nil
	}
	sp, err := ws.spillFile()
	if err != nil {
		return err
	}
	if x.spare == nil {
		x.spare = new(spill.Index)
	}
	x.idx = x.spare
	x.idx.Reset(&sp.file)
	return x.idx.Insert(h, uint64(ord))
}

func (x *keyIndex) remove(key []byte, ord int) error {
	h := wsKeyHash(key)
	if !x.removeHeap(h, ord) && x.idx != nil {
		return x.idx.Delete(h, uint64(ord))
	}
	return nil
}

func (x *keyIndex) removeHeap(h uint64, ord int) bool {
	if x.used == 0 {
		return false
	}
	mask := len(x.slots) - 1
	hole := int(h) & mask
	for x.slots[hole] != (keySlot{h, ord}) {
		if x.slots[hole].hash == 0 {
			return false
		}
		hole = (hole + 1) & mask
	}
	// Move entries whose probe crossed the hole back across it. This
	// preserves lookup termination even after repeated savepoint rewinds.
	for i := (hole + 1) & mask; x.slots[i].hash != 0; i = (i + 1) & mask {
		home := int(x.slots[i].hash) & mask
		if (hole-home)&mask < (i-home)&mask {
			x.slots[hole] = x.slots[i]
			hole = i
		}
	}
	x.slots[hole] = keySlot{}
	x.used--
	return true
}

func (x *keyIndex) reset() {
	if len(x.slots) > 512 {
		x.slots = nil
	} else if x.used > 0 {
		clear(x.slots)
	}
	if x.idx != nil {
		x.idx.Reset(nil)
	}
	x.used, x.idx = 0, nil
}

// Record codecs.

func putSpan(dst []byte, s arenaSpan) {
	binary.LittleEndian.PutUint64(dst[0:8], s.off)
	binary.LittleEndian.PutUint32(dst[8:12], s.length)
	binary.LittleEndian.PutUint32(dst[12:16], s.region)
}

func getSpan(src []byte) arenaSpan {
	return arenaSpan{
		off:    binary.LittleEndian.Uint64(src[0:8]),
		length: binary.LittleEndian.Uint32(src[8:12]),
		region: binary.LittleEndian.Uint32(src[12:16]),
	}
}

func (arenaSpan) recordWidth() int                  { return 16 }
func (s arenaSpan) encodeRecord(dst []byte)         { putSpan(dst, s) }
func (arenaSpan) decodeRecord(src []byte) arenaSpan { return getSpan(src) }

func (stagedWrite) recordWidth() int { return 42 }

func (w stagedWrite) encodeRecord(dst []byte) {
	dst[0] = byte(w.op)
	dst[1] = 0
	if w.active {
		dst[1] = 1
	}
	if w.timed {
		dst[1] |= 2
	}
	putSpan(dst[2:18], w.key)
	putSpan(dst[18:34], w.value)
	binary.LittleEndian.PutUint64(dst[34:42], uint64(w.seq))
}

func (stagedWrite) decodeRecord(src []byte) stagedWrite {
	return stagedWrite{
		op: WriteOp(src[0]), active: src[1]&1 != 0, timed: src[1]&2 != 0,
		key: getSpan(src[2:18]), value: getSpan(src[18:34]),
		seq: int(binary.LittleEndian.Uint64(src[34:42])),
	}
}

func (writeLogEntry) recordWidth() int { return 8 + 8 + 1 + 42 }

func (e writeLogEntry) encodeRecord(dst []byte) {
	binary.LittleEndian.PutUint64(dst[0:8], uint64(e.groupIdx))
	binary.LittleEndian.PutUint64(dst[8:16], uint64(e.writeIdx))
	if e.existed {
		dst[16] = 1
	}
	e.prev.encodeRecord(dst[17:59])
}

func (writeLogEntry) decodeRecord(src []byte) writeLogEntry {
	return writeLogEntry{
		groupIdx: int(binary.LittleEndian.Uint64(src[0:8])),
		writeIdx: int(binary.LittleEndian.Uint64(src[8:16])),
		existed:  src[16] != 0,
		prev:     stagedWrite{}.decodeRecord(src[17:59]),
	}
}

func (readLogEntry) recordWidth() int { return 8 }

func (e readLogEntry) encodeRecord(dst []byte) {
	binary.LittleEndian.PutUint64(dst, uint64(e.groupIdx))
}

func (readLogEntry) decodeRecord(src []byte) readLogEntry {
	return readLogEntry{groupIdx: int(binary.LittleEndian.Uint64(src))}
}
