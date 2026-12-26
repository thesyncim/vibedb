// Package bytemap provides pointer-free, 8-way carry-free SWAR hash tables,
// sets, and ordered byte slabs keyed directly by []byte to avoid string([]byte)
// allocations and Go GC pointer scanning on hot paths.
package bytemap

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"reflect"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	groupWidth = 8

	ctrlEmpty    uint8  = 0x80
	ctrlDeleted  uint8  = 0xFE
	ctrlAllEmpty uint64 = 0x8080808080808080

	loBits uint64 = 0x0101010101010101
	hiBits uint64 = 0x8080808080808080

	// Load factor ceiling: 7/8 = 87.5%.
	loadNum = 7
	loadDen = 8

	hashSeed0 uint64 = 0xa0761d6478bd642f
	hashSeed1 uint64 = 0xe7037ed1a0b428db
	hashSeed2 uint64 = 0x8ebc6af09c88c6e3
	hashSeed3 uint64 = 0x589965cc75374cc3
	hashSeed4 uint64 = 0x1d8e4e27c47d124f

	minCompactDeadBytes = 4096
)

// ErrArenaOverflow is raised when total stored key bytes would exceed the
// uint32 offset range (4 GiB - 1).
var ErrArenaOverflow = errors.New("bytemap: arena exceeds uint32 offset limit")

// entry omits the 8-byte cached hash: the 7-bit H2 tag already rejects
// 127/128 mismatches per group, cutting Table[uint64]/Table[*T] entries from
// 24B to 16B and Set entries from 16B to 8B.
type entry[V any] struct {
	off uint32
	len uint32
	val V
}

// group co-locates the 8-byte SWAR control word with its 8 compact entries so
// probing a group hits a single allocation and avoids separate ctrl/entry cache
// misses and bounds checks.
type group[V any] struct {
	ctrl    uint64
	entries [groupWidth]entry[V]
}

// Table is an open-addressed hash table keyed directly by []byte.
// Keys are stored contiguously in a flat byte arena referenced by uint32
// offsets and lengths, so Go's GC scans zero key pointers regardless of entry
// count. Slices returned by Get/KeyAt/Iterate are valid until the next mutating
// call that compacts, grows, resets, or closes the table. Not safe for
// concurrent use.
type Table[V any] struct {
	groups     []group[V]
	arena      []byte
	arenaReg   *memlife.Region
	backend    memlife.Backend
	len        int
	growthLeft int
	deadBytes  int
	groupMask  uint64
	hasPtr     bool
}

func typeHasPointers(t reflect.Type) bool {
	if t == nil {
		return false
	}
	switch t.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128:
		return false
	case reflect.Array:
		return t.Len() > 0 && typeHasPointers(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if typeHasPointers(t.Field(i).Type) {
				return true
			}
		}
		return false
	default:
		return true
	}
}

func valueHasPointers[V any]() bool {
	return typeHasPointers(reflect.TypeFor[V]())
}

// NewTable returns a Table pre-sized for hint entries (0 allocates lazily on
// first Put).
func NewTable[V any](hint int) *Table[V] {
	t := &Table[V]{hasPtr: valueHasPointers[V]()}
	if hint > 0 {
		t.init(groupsForHint(hint), arenaCapForHint(hint))
	}
	return t
}

// NewTableWithBackend returns a Table whose key byte arena is allocated through
// backend (charged to memlife.TagByteMap) and released deterministically by Close.
func NewTableWithBackend[V any](hint int, b memlife.Backend) *Table[V] {
	t := &Table[V]{backend: b, hasPtr: valueHasPointers[V]()}
	if hint > 0 {
		t.init(groupsForHint(hint), arenaCapForHint(hint))
	}
	return t
}

func allocArenaSlice(b memlife.Backend, size int) ([]byte, *memlife.Region) {
	if size <= 0 {
		return nil, nil
	}
	if b != nil {
		if reg, err := b.Alloc(size, memlife.TagByteMap); err == nil {
			if buf, berr := reg.Bytes(); berr == nil {
				return buf[:0], reg
			}
			_ = reg.Close()
		}
	}
	return make([]byte, 0, size), nil
}

func growArenaSlice(b memlife.Backend, cur []byte, curReg *memlife.Region, add int) ([]byte, *memlife.Region) {
	if b == nil {
		return cur, curReg
	}
	need := len(cur) + add
	newCap := cap(cur) * 2
	if newCap < need {
		newCap = need
	}
	if newCap < 64 {
		newCap = 64
	}
	reg, err := b.Alloc(newCap, memlife.TagByteMap)
	if err != nil {
		return cur, curReg
	}
	buf, berr := reg.Bytes()
	if berr != nil {
		_ = reg.Close()
		return cur, curReg
	}
	buf = buf[:len(cur)]
	copy(buf, cur)
	if curReg != nil {
		_ = curReg.Close()
	}
	return buf, reg
}

func groupsForHint(hint int) int {
	if hint <= 0 {
		return 1
	}
	const maxHint = math.MaxInt / loadDen
	if hint > maxHint {
		panic("bytemap: hint overflows table capacity")
	}
	// Minimum capacity C such that C*7/8 >= hint and C is a multiple of 8 power of two.
	need := (uint64(hint)*loadDen + loadNum - 1) / loadNum
	if need < groupWidth {
		need = groupWidth
	}
	capPow2 := uint64(1) << bits.Len64(need-1)
	if capPow2 < groupWidth {
		capPow2 = groupWidth
	}
	return int(capPow2 / groupWidth)
}

func arenaCapForHint(hint int) int {
	if hint <= 0 {
		return 0
	}
	const maxArenaHint = math.MaxUint32 / 16
	if hint > maxArenaHint {
		return math.MaxUint32
	}
	return hint * 16
}

func maxLoad(capacity int) int {
	return (capacity >> 3) * loadNum
}

func (t *Table[V]) init(numGroups, arenaCap int) {
	if t.arenaReg != nil {
		_ = t.arenaReg.Close()
		t.arenaReg = nil
	}
	capacity := numGroups * groupWidth
	t.groups = make([]group[V], numGroups)
	fillEmptyGroups(t.groups)
	if arenaCap > 0 {
		t.arena, t.arenaReg = allocArenaSlice(t.backend, arenaCap)
	} else {
		t.arena = nil
	}
	t.len = 0
	t.deadBytes = 0
	t.growthLeft = maxLoad(capacity)
	t.groupMask = uint64(numGroups - 1)
	t.hasPtr = valueHasPointers[V]()
}

func fillEmptyGroups[V any](groups []group[V]) {
	for i := range groups {
		groups[i].ctrl = ctrlAllEmpty
	}
}

func setCtrlShift(ctrl *uint64, shift uint, tag uint8) {
	*ctrl = (*ctrl &^ (uint64(0xFF) << shift)) | (uint64(tag) << shift)
}

func wymix(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

// hashBytes hashes b in pure Go without unsafe or allocations using a single
// 64x64->128 multiply for keys up to 16 bytes, parallel multi-lane ILP
// multiplies for 17..64 bytes, and a 4-lane 64-byte-stride loop (wyhash/rapidhash
// style) for longer keys so independent multiplies overlap on superscalar CPUs.
func hashBytes(b []byte) uint64 {
	n := len(b)
	if n >= 16 {
		if n == 16 {
			_ = b[15]
			return wymix(binary.LittleEndian.Uint64(b)^hashSeed0, binary.LittleEndian.Uint64(b[8:])^(hashSeed1^16))
		}
		if n <= 32 {
			_ = b[15]
			s0 := wymix(binary.LittleEndian.Uint64(b)^hashSeed0, binary.LittleEndian.Uint64(b[8:])^(hashSeed1^uint64(n)))
			s1 := wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed2, binary.LittleEndian.Uint64(b[n-8:])^hashSeed3)
			return s0 ^ s1
		}
		if n <= 48 {
			_ = b[31]
			s0 := wymix(binary.LittleEndian.Uint64(b)^hashSeed0, binary.LittleEndian.Uint64(b[8:])^(hashSeed1^uint64(n)))
			s1 := wymix(binary.LittleEndian.Uint64(b[16:])^hashSeed2, binary.LittleEndian.Uint64(b[24:])^hashSeed3)
			s2 := wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed4, binary.LittleEndian.Uint64(b[n-8:])^hashSeed0)
			return s0 ^ s1 ^ s2
		}
		if n <= 64 {
			_ = b[47]
			s0 := wymix(binary.LittleEndian.Uint64(b)^hashSeed0, binary.LittleEndian.Uint64(b[8:])^(hashSeed1^uint64(n)))
			s1 := wymix(binary.LittleEndian.Uint64(b[16:])^hashSeed2, binary.LittleEndian.Uint64(b[24:])^hashSeed3)
			s2 := wymix(binary.LittleEndian.Uint64(b[32:])^hashSeed4, binary.LittleEndian.Uint64(b[40:])^hashSeed0)
			s3 := wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed1, binary.LittleEndian.Uint64(b[n-8:])^hashSeed2)
			return (s0 ^ s1) ^ (s2 ^ s3)
		}
		s0 := hashSeed0 ^ uint64(n)
		s1 := hashSeed1 ^ uint64(n)
		s2 := hashSeed2 ^ uint64(n)
		s3 := hashSeed3 ^ uint64(n)
		p := b
		for len(p) >= 64 {
			_ = p[63]
			s0 = wymix(binary.LittleEndian.Uint64(p[0:])^hashSeed0, binary.LittleEndian.Uint64(p[8:])^s0)
			s1 = wymix(binary.LittleEndian.Uint64(p[16:])^hashSeed1, binary.LittleEndian.Uint64(p[24:])^s1)
			s2 = wymix(binary.LittleEndian.Uint64(p[32:])^hashSeed2, binary.LittleEndian.Uint64(p[40:])^s2)
			s3 = wymix(binary.LittleEndian.Uint64(p[48:])^hashSeed3, binary.LittleEndian.Uint64(p[56:])^s3)
			p = p[64:]
		}
		if len(p) > 48 {
			_ = p[47]
			s0 = wymix(binary.LittleEndian.Uint64(p[0:])^hashSeed0, binary.LittleEndian.Uint64(p[8:])^s0)
			s1 = wymix(binary.LittleEndian.Uint64(p[16:])^hashSeed1, binary.LittleEndian.Uint64(p[24:])^s1)
			s2 = wymix(binary.LittleEndian.Uint64(p[32:])^hashSeed2, binary.LittleEndian.Uint64(p[40:])^s2)
			s3 = wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed3, binary.LittleEndian.Uint64(b[n-8:])^s3)
		} else if len(p) > 32 {
			_ = p[31]
			s0 = wymix(binary.LittleEndian.Uint64(p[0:])^hashSeed0, binary.LittleEndian.Uint64(p[8:])^s0)
			s1 = wymix(binary.LittleEndian.Uint64(p[16:])^hashSeed1, binary.LittleEndian.Uint64(p[24:])^s1)
			s2 = wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed2, binary.LittleEndian.Uint64(b[n-8:])^s2)
		} else if len(p) > 16 {
			_ = p[15]
			s0 = wymix(binary.LittleEndian.Uint64(p[0:])^hashSeed0, binary.LittleEndian.Uint64(p[8:])^s0)
			s1 = wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed1, binary.LittleEndian.Uint64(b[n-8:])^s1)
		} else if len(p) > 0 {
			s0 = wymix(binary.LittleEndian.Uint64(b[n-16:])^hashSeed0, binary.LittleEndian.Uint64(b[n-8:])^s0)
		}
		return wymix(s0^s2, s1^s3^hashSeed4)
	}
	if n >= 8 {
		return wymix(binary.LittleEndian.Uint64(b)^hashSeed0, binary.LittleEndian.Uint64(b[n-8:])^(hashSeed1^uint64(n)))
	}
	if n >= 4 {
		return wymix(uint64(binary.LittleEndian.Uint32(b))^hashSeed0, uint64(binary.LittleEndian.Uint32(b[n-4:]))^(hashSeed1^uint64(n)))
	}
	if n == 0 {
		return hashSeed2
	}
	return wymix((uint64(b[0])<<16|uint64(b[n>>1])<<8|uint64(b[n-1]))^hashSeed0, hashSeed1^uint64(n))
}

func leUint64StringAt(s string, off int) uint64 {
	w := s[off : off+8]
	return uint64(w[0]) | uint64(w[1])<<8 | uint64(w[2])<<16 | uint64(w[3])<<24 |
		uint64(w[4])<<32 | uint64(w[5])<<40 | uint64(w[6])<<48 | uint64(w[7])<<56
}

func leUint32StringAt(s string, off int) uint32 {
	w := s[off : off+4]
	return uint32(w[0]) | uint32(w[1])<<8 | uint32(w[2])<<16 | uint32(w[3])<<24
}

// hashString computes the exact same hash as hashBytes([]byte(s)) with zero
// allocation and zero unsafe usage.
func hashString(s string) uint64 {
	n := len(s)
	if n >= 16 {
		if n == 16 {
			_ = s[15]
			return wymix(leUint64StringAt(s, 0)^hashSeed0, leUint64StringAt(s, 8)^(hashSeed1^16))
		}
		if n <= 32 {
			_ = s[15]
			s0 := wymix(leUint64StringAt(s, 0)^hashSeed0, leUint64StringAt(s, 8)^(hashSeed1^uint64(n)))
			s1 := wymix(leUint64StringAt(s, n-16)^hashSeed2, leUint64StringAt(s, n-8)^hashSeed3)
			return s0 ^ s1
		}
		if n <= 48 {
			_ = s[31]
			s0 := wymix(leUint64StringAt(s, 0)^hashSeed0, leUint64StringAt(s, 8)^(hashSeed1^uint64(n)))
			s1 := wymix(leUint64StringAt(s, 16)^hashSeed2, leUint64StringAt(s, 24)^hashSeed3)
			s2 := wymix(leUint64StringAt(s, n-16)^hashSeed4, leUint64StringAt(s, n-8)^hashSeed0)
			return s0 ^ s1 ^ s2
		}
		if n <= 64 {
			_ = s[47]
			s0 := wymix(leUint64StringAt(s, 0)^hashSeed0, leUint64StringAt(s, 8)^(hashSeed1^uint64(n)))
			s1 := wymix(leUint64StringAt(s, 16)^hashSeed2, leUint64StringAt(s, 24)^hashSeed3)
			s2 := wymix(leUint64StringAt(s, 32)^hashSeed4, leUint64StringAt(s, 40)^hashSeed0)
			s3 := wymix(leUint64StringAt(s, n-16)^hashSeed1, leUint64StringAt(s, n-8)^hashSeed2)
			return (s0 ^ s1) ^ (s2 ^ s3)
		}
		s0 := hashSeed0 ^ uint64(n)
		s1 := hashSeed1 ^ uint64(n)
		s2 := hashSeed2 ^ uint64(n)
		s3 := hashSeed3 ^ uint64(n)
		i := 0
		for i+64 <= n {
			p := s[i : i+64]
			s0 = wymix(leUint64StringAt(p, 0)^hashSeed0, leUint64StringAt(p, 8)^s0)
			s1 = wymix(leUint64StringAt(p, 16)^hashSeed1, leUint64StringAt(p, 24)^s1)
			s2 = wymix(leUint64StringAt(p, 32)^hashSeed2, leUint64StringAt(p, 40)^s2)
			s3 = wymix(leUint64StringAt(p, 48)^hashSeed3, leUint64StringAt(p, 56)^s3)
			i += 64
		}
		rem := n - i
		if rem > 48 {
			p := s[i : i+48]
			s0 = wymix(leUint64StringAt(p, 0)^hashSeed0, leUint64StringAt(p, 8)^s0)
			s1 = wymix(leUint64StringAt(p, 16)^hashSeed1, leUint64StringAt(p, 24)^s1)
			s2 = wymix(leUint64StringAt(p, 32)^hashSeed2, leUint64StringAt(p, 40)^s2)
			s3 = wymix(leUint64StringAt(s, n-16)^hashSeed3, leUint64StringAt(s, n-8)^s3)
		} else if rem > 32 {
			p := s[i : i+32]
			s0 = wymix(leUint64StringAt(p, 0)^hashSeed0, leUint64StringAt(p, 8)^s0)
			s1 = wymix(leUint64StringAt(p, 16)^hashSeed1, leUint64StringAt(p, 24)^s1)
			s2 = wymix(leUint64StringAt(s, n-16)^hashSeed2, leUint64StringAt(s, n-8)^s2)
		} else if rem > 16 {
			p := s[i : i+16]
			s0 = wymix(leUint64StringAt(p, 0)^hashSeed0, leUint64StringAt(p, 8)^s0)
			s1 = wymix(leUint64StringAt(s, n-16)^hashSeed1, leUint64StringAt(s, n-8)^s1)
		} else if rem > 0 {
			s0 = wymix(leUint64StringAt(s, n-16)^hashSeed0, leUint64StringAt(s, n-8)^s0)
		}
		return wymix(s0^s2, s1^s3^hashSeed4)
	}
	if n >= 8 {
		return wymix(leUint64StringAt(s, 0)^hashSeed0, leUint64StringAt(s, n-8)^(hashSeed1^uint64(n)))
	}
	if n >= 4 {
		return wymix(uint64(leUint32StringAt(s, 0))^hashSeed0, uint64(leUint32StringAt(s, n-4))^(hashSeed1^uint64(n)))
	}
	if n == 0 {
		return hashSeed2
	}
	return wymix((uint64(s[0])<<16|uint64(s[n>>1])<<8|uint64(s[n-1]))^hashSeed0, hashSeed1^uint64(n))
}

// eqArenaBytes compares arena[off:off+len(key)] against key using inline word
// comparisons for short keys (<=24B) to avoid calling runtime.memequal.
// Callers must verify int(e.len) == len(key) first.
func eqArenaBytes(arena []byte, off, _ uint32, key []byte) bool {
	klen := len(key)
	a := arena[int(off) : int(off)+klen]
	if klen <= 16 {
		if klen >= 8 {
			return binary.LittleEndian.Uint64(a) == binary.LittleEndian.Uint64(key) &&
				binary.LittleEndian.Uint64(a[klen-8:]) == binary.LittleEndian.Uint64(key[klen-8:])
		}
		if klen >= 4 {
			return binary.LittleEndian.Uint32(a) == binary.LittleEndian.Uint32(key) &&
				binary.LittleEndian.Uint32(a[klen-4:]) == binary.LittleEndian.Uint32(key[klen-4:])
		}
		return klen == 0 || (a[0] == key[0] && a[klen>>1] == key[klen>>1] && a[klen-1] == key[klen-1])
	}
	if klen <= 24 {
		return binary.LittleEndian.Uint64(a) == binary.LittleEndian.Uint64(key) &&
			binary.LittleEndian.Uint64(a[8:]) == binary.LittleEndian.Uint64(key[8:]) &&
			binary.LittleEndian.Uint64(a[klen-8:]) == binary.LittleEndian.Uint64(key[klen-8:])
	}
	return string(a) == string(key)
}

// eqArenaString compares arena[off:off+len(key)] against string key using inline
// word comparisons for short keys (<=24B) to avoid calling runtime.memequal.
// Callers must verify int(e.len) == len(key) first.
func eqArenaString(arena []byte, off, _ uint32, key string) bool {
	klen := len(key)
	a := arena[int(off) : int(off)+klen]
	if klen <= 16 {
		if klen >= 8 {
			return binary.LittleEndian.Uint64(a) == leUint64StringAt(key, 0) &&
				binary.LittleEndian.Uint64(a[klen-8:]) == leUint64StringAt(key, klen-8)
		}
		if klen >= 4 {
			return binary.LittleEndian.Uint32(a) == leUint32StringAt(key, 0) &&
				binary.LittleEndian.Uint32(a[klen-4:]) == leUint32StringAt(key, klen-4)
		}
		return klen == 0 || (a[0] == key[0] && a[klen>>1] == key[klen>>1] && a[klen-1] == key[klen-1])
	}
	if klen <= 24 {
		return binary.LittleEndian.Uint64(a) == leUint64StringAt(key, 0) &&
			binary.LittleEndian.Uint64(a[8:]) == leUint64StringAt(key, 8) &&
			binary.LittleEndian.Uint64(a[klen-8:]) == leUint64StringAt(key, klen-8)
	}
	return string(a) == key
}

func h2Tag(h uint64) uint8 {
	return uint8(h >> 57) // 0x00..0x7F
}

// matchH2 returns a word with bit 7 set in every byte lane equal to tag.
// Setting bit 7 via (x | hiBits) before subtracting loBits prevents any
// inter-byte borrow, keeping the check exact for all 2^64 inputs while reusing
// the hiBits constant register shared by matchEmpty and matchEmptyOrDeleted.
func matchH2(g uint64, tag uint8) uint64 {
	x := g ^ (uint64(tag) * loBits)
	return ^(((x | hiBits) - loBits) | x) & hiBits
}

// matchEmpty returns a word with bit 7 set in every lane equal to ctrlEmpty (0x80).
func matchEmpty(g uint64) uint64 {
	return g & ^(g << 1) & hiBits
}

// matchEmptyOrDeleted returns a word with bit 7 set in every empty or deleted lane.
func matchEmptyOrDeleted(g uint64) uint64 {
	return g & hiBits
}

// Len returns the number of live entries in the table.
func (t *Table[V]) Len() int { return t.len }

// Reset clears all entries while retaining groups and arena backing arrays so
// subsequent warm puts perform zero allocations. When V is pointer-free,
// clearing entries is skipped entirely.
func (t *Table[V]) Reset() {
	if len(t.groups) == 0 {
		return
	}
	capacity := len(t.groups) * groupWidth
	if t.len > 0 || t.deadBytes > 0 || t.growthLeft != maxLoad(capacity) {
		if t.hasPtr {
			for i := range t.groups {
				t.groups[i].ctrl = ctrlAllEmpty
				clear(t.groups[i].entries[:])
			}
		} else {
			fillEmptyGroups(t.groups)
		}
		t.len = 0
		t.deadBytes = 0
		t.growthLeft = maxLoad(capacity)
	}
	t.arena = t.arena[:0]
}

// Close releases any backend-managed arena region and detaches all backing
// slices immediately. Safe to call multiple times.
func (t *Table[V]) Close() error {
	var err error
	if t.arenaReg != nil {
		err = t.arenaReg.Close()
		t.arenaReg = nil
	}
	if t.hasPtr {
		clear(t.groups)
	}
	t.groups = nil
	t.arena = nil
	t.len = 0
	t.growthLeft = 0
	t.deadBytes = 0
	t.groupMask = 0
	return err
}

// Reserve ensures the table can hold at least n entries without rehashing.
func (t *Table[V]) Reserve(n int) {
	if n <= 0 {
		return
	}
	if len(t.groups) == 0 {
		t.init(groupsForHint(n), arenaCapForHint(n))
		return
	}
	wantGroups := groupsForHint(n)
	if wantGroups > len(t.groups) {
		t.rehash(wantGroups, t.deadBytes > 0)
	}
}

// Put inserts or replaces key with val. It returns the previous value and true
// if key was already present. Key bytes are copied into the internal arena on
// insert; overwrites update the value in place without growing the arena.
func (t *Table[V]) Put(key []byte, val V) (prev V, replaced bool) {
	if len(t.groups) == 0 {
		t.init(1, max(len(key), 64))
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	groups := t.groups
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)

	// Home-group fast path: handles updates and single-group inserts without
	// probe-state tracking.
	grp := &groups[gIdx]
	g := grp.ctrl
	for m := matchH2(g, tag); m != 0; m &= m - 1 {
		e := &grp.entries[bits.TrailingZeros64(m)>>3]
		if int(e.len) == klen && eqArenaBytes(arena, e.off, e.len, key) {
			prev = e.val
			e.val = val
			return prev, true
		}
	}
	if matchEmpty(g) != 0 {
		avail := matchEmptyOrDeleted(g)
		shift := uint(bits.TrailingZeros64(avail)) &^ 7
		fromEmpty := uint8(g>>shift) == ctrlEmpty
		if fromEmpty && t.growthLeft == 0 {
			t.growOrCompact()
			return t.insertUnique(h, tag, key, val), false
		}
		off, kLen := t.appendKey(key)
		setCtrlShift(&grp.ctrl, shift, tag)
		grp.entries[shift>>3] = entry[V]{off: off, len: kLen, val: val}
		t.len++
		if fromEmpty {
			t.growthLeft--
		}
		return prev, false
	}

	insertGroup := -1
	insertShift := uint(0)
	insertFromEmpty := false
	if avail := matchEmptyOrDeleted(g); avail != 0 {
		insertGroup = int(gIdx)
		insertShift = uint(bits.TrailingZeros64(avail)) &^ 7
		insertFromEmpty = false
	}
	step := uint64(1)
	for {
		gIdx = (gIdx + step) & mask
		grp = &groups[gIdx]
		g = grp.ctrl

		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaBytes(arena, e.off, e.len, key) {
				prev = e.val
				e.val = val
				return prev, true
			}
		}

		if insertGroup < 0 {
			if avail := matchEmptyOrDeleted(g); avail != 0 {
				insertGroup = int(gIdx)
				insertShift = uint(bits.TrailingZeros64(avail)) &^ 7
				insertFromEmpty = uint8(g>>insertShift) == ctrlEmpty
			}
		}

		if matchEmpty(g) != 0 {
			break
		}
		step++
	}

	if (insertFromEmpty && t.growthLeft == 0) || insertGroup < 0 {
		t.growOrCompact()
		return t.insertUnique(h, tag, key, val), false
	}

	off, kLen := t.appendKey(key)
	grp = &groups[insertGroup]
	setCtrlShift(&grp.ctrl, insertShift, tag)
	grp.entries[insertShift>>3] = entry[V]{
		off: off,
		len: kLen,
		val: val,
	}
	t.len++
	if insertFromEmpty {
		t.growthLeft--
	}
	return prev, false
}

// GetOrPut returns the existing value for key (with inserted=false) if present,
// otherwise inserts val and returns (val, true) in a single probe pass.
func (t *Table[V]) GetOrPut(key []byte, val V) (out V, inserted bool) {
	if len(t.groups) == 0 {
		t.init(1, max(len(key), 64))
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	gIdx := h & t.groupMask
	step := uint64(0)
	insertGroup := -1
	insertShift := uint(0)
	insertFromEmpty := false
	arena := t.arena
	klen := len(key)

	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl

		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaBytes(arena, e.off, e.len, key) {
				return e.val, false
			}
		}

		if insertGroup < 0 {
			if avail := matchEmptyOrDeleted(g); avail != 0 {
				insertGroup = int(gIdx)
				insertShift = uint(bits.TrailingZeros64(avail)) &^ 7
				insertFromEmpty = uint8(g>>insertShift) == ctrlEmpty
			}
		}

		if matchEmpty(g) != 0 {
			break
		}
		step++
		gIdx = (gIdx + step) & t.groupMask
	}

	if (insertFromEmpty && t.growthLeft == 0) || insertGroup < 0 {
		t.growOrCompact()
		t.insertUnique(h, tag, key, val)
		return val, true
	}

	off, kLen := t.appendKey(key)
	grp := &t.groups[insertGroup]
	setCtrlShift(&grp.ctrl, insertShift, tag)
	grp.entries[insertShift>>3] = entry[V]{
		off: off,
		len: kLen,
		val: val,
	}
	t.len++
	if insertFromEmpty {
		t.growthLeft--
	}
	return val, true
}

func (t *Table[V]) insertUnique(h uint64, tag uint8, key []byte, val V) (zero V) {
	if t.growthLeft == 0 {
		t.growOrCompact()
	}
	gIdx := h & t.groupMask
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		if avail := matchEmptyOrDeleted(g); avail != 0 {
			shift := uint(bits.TrailingZeros64(avail)) &^ 7
			fromEmpty := uint8(g>>shift) == ctrlEmpty
			off, klen := t.appendKey(key)
			setCtrlShift(&grp.ctrl, shift, tag)
			grp.entries[shift>>3] = entry[V]{off: off, len: klen, val: val}
			t.len++
			if fromEmpty {
				t.growthLeft--
			}
			return zero
		}
		step++
		gIdx = (gIdx + step) & t.groupMask
	}
}

// PutString inserts or replaces string key with val without allocating a
// []byte(key) copy. Key bytes are copied directly into the internal arena on
// insert; overwrites update the value in place without growing the arena.
func (t *Table[V]) PutString(key string, val V) (prev V, replaced bool) {
	if len(t.groups) == 0 {
		t.init(1, max(len(key), 64))
	}
	h := hashString(key)
	tag := h2Tag(h)
	groups := t.groups
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)

	// Home-group fast path: handles updates and single-group inserts without
	// probe-state tracking.
	grp := &groups[gIdx]
	g := grp.ctrl
	for m := matchH2(g, tag); m != 0; m &= m - 1 {
		e := &grp.entries[bits.TrailingZeros64(m)>>3]
		if int(e.len) == klen && eqArenaString(arena, e.off, e.len, key) {
			prev = e.val
			e.val = val
			return prev, true
		}
	}
	if matchEmpty(g) != 0 {
		avail := matchEmptyOrDeleted(g)
		shift := uint(bits.TrailingZeros64(avail)) &^ 7
		fromEmpty := uint8(g>>shift) == ctrlEmpty
		if fromEmpty && t.growthLeft == 0 {
			t.growOrCompact()
			return t.insertUniqueString(h, tag, key, val), false
		}
		off, kLen := t.appendKeyString(key)
		setCtrlShift(&grp.ctrl, shift, tag)
		grp.entries[shift>>3] = entry[V]{off: off, len: kLen, val: val}
		t.len++
		if fromEmpty {
			t.growthLeft--
		}
		return prev, false
	}

	insertGroup := -1
	insertShift := uint(0)
	insertFromEmpty := false
	if avail := matchEmptyOrDeleted(g); avail != 0 {
		insertGroup = int(gIdx)
		insertShift = uint(bits.TrailingZeros64(avail)) &^ 7
		insertFromEmpty = false
	}
	step := uint64(1)
	for {
		gIdx = (gIdx + step) & mask
		grp = &groups[gIdx]
		g = grp.ctrl

		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaString(arena, e.off, e.len, key) {
				prev = e.val
				e.val = val
				return prev, true
			}
		}

		if insertGroup < 0 {
			if avail := matchEmptyOrDeleted(g); avail != 0 {
				insertGroup = int(gIdx)
				insertShift = uint(bits.TrailingZeros64(avail)) &^ 7
				insertFromEmpty = uint8(g>>insertShift) == ctrlEmpty
			}
		}

		if matchEmpty(g) != 0 {
			break
		}
		step++
	}

	if (insertFromEmpty && t.growthLeft == 0) || insertGroup < 0 {
		t.growOrCompact()
		return t.insertUniqueString(h, tag, key, val), false
	}

	off, kLen := t.appendKeyString(key)
	grp = &groups[insertGroup]
	setCtrlShift(&grp.ctrl, insertShift, tag)
	grp.entries[insertShift>>3] = entry[V]{
		off: off,
		len: kLen,
		val: val,
	}
	t.len++
	if insertFromEmpty {
		t.growthLeft--
	}
	return prev, false
}

func (t *Table[V]) insertUniqueString(h uint64, tag uint8, key string, val V) (zero V) {
	if t.growthLeft == 0 {
		t.growOrCompact()
	}
	gIdx := h & t.groupMask
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		if avail := matchEmptyOrDeleted(g); avail != 0 {
			shift := uint(bits.TrailingZeros64(avail)) &^ 7
			fromEmpty := uint8(g>>shift) == ctrlEmpty
			off, klen := t.appendKeyString(key)
			setCtrlShift(&grp.ctrl, shift, tag)
			grp.entries[shift>>3] = entry[V]{off: off, len: klen, val: val}
			t.len++
			if fromEmpty {
				t.growthLeft--
			}
			return zero
		}
		step++
		gIdx = (gIdx + step) & t.groupMask
	}
}

func (t *Table[V]) prepareArena(itemLen int) (uint32, uint32) {
	if uint64(len(t.arena))+uint64(itemLen) > math.MaxUint32 {
		if t.deadBytes > 0 {
			t.compactArena()
		}
		if uint64(len(t.arena))+uint64(itemLen) > math.MaxUint32 {
			panic(ErrArenaOverflow)
		}
	} else if len(t.arena)+itemLen > cap(t.arena) && t.deadBytes > len(t.arena)/2 && t.deadBytes >= minCompactDeadBytes {
		t.compactArena()
	}
	if t.backend != nil && len(t.arena)+itemLen > cap(t.arena) {
		t.arena, t.arenaReg = growArenaSlice(t.backend, t.arena, t.arenaReg, itemLen)
	}
	return uint32(len(t.arena)), uint32(itemLen)
}

func (t *Table[V]) appendKeyString(key string) (uint32, uint32) {
	off, klen := t.prepareArena(len(key))
	t.arena = append(t.arena, key...)
	return off, klen
}

func (t *Table[V]) appendKey(key []byte) (uint32, uint32) {
	off, klen := t.prepareArena(len(key))
	t.arena = append(t.arena, key...)
	return off, klen
}

func (t *Table[V]) compactArena() {
	liveBytes := max(len(t.arena)-t.deadBytes, 0)
	newArena, newReg := allocArenaSlice(t.backend, liveBytes)
	for gi := range t.groups {
		grp := &t.groups[gi]
		for m := ^grp.ctrl & hiBits; m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			newOff := uint32(len(newArena))
			newArena = append(newArena, t.arena[e.off:e.off+e.len]...)
			e.off = newOff
		}
	}
	if t.arenaReg != nil {
		_ = t.arenaReg.Close()
	}
	t.arena = newArena
	t.arenaReg = newReg
	t.deadBytes = 0
}

func (t *Table[V]) growOrCompact() {
	numGroups := len(t.groups)
	compactArena := t.deadBytes > len(t.arena)/2 && t.deadBytes >= minCompactDeadBytes
	// If live occupancy is <= 50%, tombstones exhausted growthLeft; rehash in
	// place at the same capacity to reclaim tombstones without growing.
	if t.len*2 <= numGroups*groupWidth {
		t.rehash(numGroups, compactArena || t.deadBytes > 0)
		return
	}
	t.rehash(numGroups*2, compactArena)
}

func (t *Table[V]) rehash(newGroups int, compactArena bool) {
	oldGroups := t.groups
	oldArena := t.arena

	newCap := newGroups * groupWidth
	dst := make([]group[V], newGroups)
	fillEmptyGroups(dst)
	newMask := uint64(newGroups - 1)

	newArena, newReg := oldArena, t.arenaReg
	if compactArena {
		liveBytes := max(len(oldArena)-t.deadBytes, 0)
		newArena, newReg = allocArenaSlice(t.backend, liveBytes)
	}

	for gi := range oldGroups {
		og := &oldGroups[gi]
		for m := ^og.ctrl & hiBits; m != 0; m &= m - 1 {
			e := og.entries[bits.TrailingZeros64(m)>>3]
			key := oldArena[e.off : e.off+e.len]
			h := hashBytes(key)
			if compactArena {
				newOff := uint32(len(newArena))
				newArena = append(newArena, key...)
				e.off = newOff
			}
			tag := h2Tag(h)
			gIdx := h & newMask
			step := uint64(0)
			for {
				ng := &dst[gIdx]
				if emp := matchEmpty(ng.ctrl); emp != 0 {
					shift := uint(bits.TrailingZeros64(emp)) &^ 7
					setCtrlShift(&ng.ctrl, shift, tag)
					ng.entries[shift>>3] = e
					break
				}
				step++
				gIdx = (gIdx + step) & newMask
			}
		}
	}

	if compactArena && t.arenaReg != nil {
		_ = t.arenaReg.Close()
	}
	t.groups = dst
	t.arena = newArena
	t.arenaReg = newReg
	t.growthLeft = maxLoad(newCap) - t.len
	t.groupMask = newMask
	if compactArena {
		t.deadBytes = 0
	}
}

// Get returns the value associated with key and true if present.
func (t *Table[V]) Get(key []byte) (val V, ok bool) {
	if t.len == 0 {
		return val, false
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	groups := t.groups
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaBytes(arena, e.off, e.len, key) {
				return e.val, true
			}
		}
		if matchEmpty(g) != 0 {
			return val, false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// GetPtr returns a pointer to the stored value for in-place updates.
// The pointer is invalidated by any Put that grows/rehashes, Delete of key, or Reset.
func (t *Table[V]) GetPtr(key []byte) (*V, bool) {
	if t.len == 0 {
		return nil, false
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaBytes(arena, e.off, e.len, key) {
				return &e.val, true
			}
		}
		if matchEmpty(g) != 0 {
			return nil, false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// Has reports whether key is present in the table.
func (t *Table[V]) Has(key []byte) bool {
	if t.len == 0 {
		return false
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	groups := t.groups
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaBytes(arena, e.off, e.len, key) {
				return true
			}
		}
		if matchEmpty(g) != 0 {
			return false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// Delete removes key from the table, returning its previous value and true if
// it existed.
func (t *Table[V]) Delete(key []byte) (prev V, deleted bool) {
	if t.len == 0 {
		return prev, false
	}
	h := hashBytes(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			shift := uint(bits.TrailingZeros64(m)) &^ 7
			e := &grp.entries[shift>>3]
			if int(e.len) == klen && eqArenaBytes(arena, e.off, e.len, key) {
				prev = e.val
				t.deadBytes += int(e.len)
				if t.hasPtr {
					var zero V
					e.val = zero
				}
				if matchEmpty(g) != 0 {
					setCtrlShift(&grp.ctrl, shift, ctrlEmpty)
					t.growthLeft++
				} else {
					setCtrlShift(&grp.ctrl, shift, ctrlDeleted)
				}
				t.len--
				if t.len == 0 {
					fillEmptyGroups(t.groups)
					t.arena = t.arena[:0]
					t.deadBytes = 0
					t.growthLeft = maxLoad(len(t.groups) * groupWidth)
				}
				return prev, true
			}
		}
		if matchEmpty(g) != 0 {
			return prev, false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// GetString returns the value associated with string key and true if present,
// without allocating a []byte(key) copy.
func (t *Table[V]) GetString(key string) (val V, ok bool) {
	if t.len == 0 {
		return val, false
	}
	h := hashString(key)
	tag := h2Tag(h)
	groups := t.groups
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaString(arena, e.off, e.len, key) {
				return e.val, true
			}
		}
		if matchEmpty(g) != 0 {
			return val, false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// GetPtrString returns a pointer to the stored value for string key for
// in-place updates, without allocating a []byte(key) copy.
// The pointer is invalidated by any Put that grows/rehashes, Delete of key, or Reset.
func (t *Table[V]) GetPtrString(key string) (*V, bool) {
	if t.len == 0 {
		return nil, false
	}
	h := hashString(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaString(arena, e.off, e.len, key) {
				return &e.val, true
			}
		}
		if matchEmpty(g) != 0 {
			return nil, false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// HasString reports whether string key is present in the table, without
// allocating a []byte(key) copy.
func (t *Table[V]) HasString(key string) bool {
	if t.len == 0 {
		return false
	}
	h := hashString(key)
	tag := h2Tag(h)
	groups := t.groups
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if int(e.len) == klen && eqArenaString(arena, e.off, e.len, key) {
				return true
			}
		}
		if matchEmpty(g) != 0 {
			return false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// DeleteString removes string key from the table without allocating a
// []byte(key) copy, returning its previous value and true if it existed.
func (t *Table[V]) DeleteString(key string) (prev V, deleted bool) {
	if t.len == 0 {
		return prev, false
	}
	h := hashString(key)
	tag := h2Tag(h)
	mask := t.groupMask
	gIdx := h & mask
	arena := t.arena
	klen := len(key)
	step := uint64(0)
	for {
		grp := &t.groups[gIdx]
		g := grp.ctrl
		for m := matchH2(g, tag); m != 0; m &= m - 1 {
			shift := uint(bits.TrailingZeros64(m)) &^ 7
			e := &grp.entries[shift>>3]
			if int(e.len) == klen && eqArenaString(arena, e.off, e.len, key) {
				prev = e.val
				t.deadBytes += int(e.len)
				if t.hasPtr {
					var zero V
					e.val = zero
				}
				if matchEmpty(g) != 0 {
					setCtrlShift(&grp.ctrl, shift, ctrlEmpty)
					t.growthLeft++
				} else {
					setCtrlShift(&grp.ctrl, shift, ctrlDeleted)
				}
				t.len--
				if t.len == 0 {
					fillEmptyGroups(t.groups)
					t.arena = t.arena[:0]
					t.deadBytes = 0
					t.growthLeft = maxLoad(len(t.groups) * groupWidth)
				}
				return prev, true
			}
		}
		if matchEmpty(g) != 0 {
			return prev, false
		}
		step++
		gIdx = (gIdx + step) & mask
	}
}

// Iterate calls fn for each live key/value pair in unspecified order until fn
// returns false. The key slice aliases the internal arena and must not be
// retained across mutating calls.
func (t *Table[V]) Iterate(fn func(key []byte, val V) bool) {
	if t.len == 0 {
		return
	}
	for gi := range t.groups {
		grp := &t.groups[gi]
		for m := ^grp.ctrl & hiBits; m != 0; m &= m - 1 {
			e := &grp.entries[bits.TrailingZeros64(m)>>3]
			if !fn(t.arena[e.off:e.off+e.len:e.off+e.len], e.val) {
				return
			}
		}
	}
}

// KeyAt returns the key stored at raw slot idx if occupied, or nil otherwise.
// The returned slice aliases the internal arena.
func (t *Table[V]) KeyAt(idx int) []byte {
	if idx < 0 || idx >= len(t.groups)*groupWidth {
		return nil
	}
	grp := &t.groups[idx>>3]
	lane := idx & 7
	if uint8(grp.ctrl>>(uint(lane)<<3)) >= ctrlEmpty {
		return nil
	}
	e := &grp.entries[lane]
	return t.arena[e.off : e.off+e.len : e.off+e.len]
}

// ArenaBytes returns the current length of the contiguous key arena in bytes.
func (t *Table[V]) ArenaBytes() int { return len(t.arena) }

// SlotCount returns the number of backing slots in the table.
func (t *Table[V]) SlotCount() int { return len(t.groups) * groupWidth }
