package query

import (
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"math"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb-ext/filterterm"
	"github.com/thesyncim/vibedb/store"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
)

// The fan-out build side.
//
// A semi-join asks whether a driving row has a partner, and this package
// answers that without ever producing one: a collected set searched per row, or
// a keyed probe behind a Bloom filter. An inner join asks which partners, and
// that question has no answer that avoids materializing them — the result
// carries one row per matching pair, so the pairs have to exist.
//
// So a fan-out clause abandons the strategy choice entirely and builds the one
// structure that can answer it: every surviving joined row, addressed by its
// join value. It is a hash multimap rather than a sorted set because the same
// structure has to serve two questions — "is there a partner" for the filter
// phase and "which partners" for the expansion — and a chain walk answers both
// from one lookup.
//
// # Why the entries are not deduplicated
//
// The semi-join's set is deduplicated, and it has to be: two joined documents
// with one key must not select the driving row twice. Here the opposite is
// required. Two joined documents with one key are two output rows, and that is
// the whole difference between the two operators. The build therefore keeps one
// entry per surviving joined row, and the dedup that makes a membership cheap
// is exactly what would make this wrong.
//
// # Ordering
//
// Pairs are produced in driving-ordinal order, and within one driving row in
// ascending joined-row address order. Both halves are structural rather than
// incidental. The outer half is the expansion walking the selection, which the
// filter phase already produced in ascending scan order — including across
// workers, whose ranges are concatenated in range order. The inner half is
// bucket chains built back to front (see index), so walking a chain forward
// yields the entries in the order the inner scan appended them, which is the
// joined table's own stable chunk and slot order.
//
// That rule is what makes a fan-out result reproducible, and what lets the
// exhaustive differential compare it against a naive nested loop that simply
// walks both tables in order.

// joinBuildEmpty marks the end of a bucket chain and an empty bucket. It is
// -1 rather than 0 because 0 is a valid entry index, and a sentinel that
// collides with a real one would silently truncate the first entry's chain.
const joinBuildEmpty = int32(-1)

// A joinBuild is one fan-out clause's materialized joined side: every row that
// survived the clause's own filter, in the joined table's scan order,
// indexed by join value.
//
// Its storage lives in the executing [Workspace] and is reused across
// executions like every other buffer here. That reuse is what keeps a fan-out
// join allocation-free in the steady state, which matters more here than
// anywhere else in this package: a fan-out produces more rows than the driving
// table has, so anything allocated per pair would scale with the output.
// joinBuildInt64Entry packs an all-int64 join entry into 16 pointer-free bytes
// (noscan: 4 entries per 64-byte line, 8 per 128-byte Apple Silicon line) so a
// bucket probe reads key, chain link, and packed store.Location from one cache
// line instead of striding through []scalar and []store.Location separately.
// When packedLocs is true, buildLoc holds (Chunk<<8)|uint32(Slot).
type joinBuildInt64Entry struct {
	key      int64
	next     int32
	buildLoc uint32
}

// joinCompositeKey identifies a composite (int64, string/UUID) join key.
type joinCompositeKey struct {
	id  int64
	tag string
}

type joinCompositeEntry struct {
	id   int64
	tag  string
	next int32
	row  store.Location
}

type joinNativeKeyKind uint8

const (
	joinNativeNone joinNativeKeyKind = iota
	joinNativeInt64
	joinNativeString
	joinNativeComposite
)

type joinBuildAux struct {
	bloomHashes     []uint64
	nativeOnce      sync.Once
	nativeReady     atomic.Bool
	nativeKind      joinNativeKeyKind
	nativeKeys      []int64
	nativeOcc       []uint64
	nativeBloom     []uint32
	nativeBloomMask uint32
	// Composite (int64, string/UUID) exact storage and bucket directory.
	compEntries []joinCompositeEntry
	compBuckets []int32
	compMask    uint32
	compText    []byte
	compActive  bool
}

type joinBuild struct {
	// values, rows, and next are parallel per-entry arrays. Keeping them
	// separate rather than as one slice of structs is what lets the probe walk
	// a chain through next and touch values only for the entries it reaches,
	// instead of straddling a cache line per hop over fields it does not read.
	values []scalar
	rows   []store.Location
	next   []int32
	// int64Keys and int64Entries hold pointer-free flat representations when
	// allInt64 is true, avoiding GC-scanned []scalar striding during probe.
	int64Keys    []int64
	int64Entries []joinBuildInt64Entry
	// buckets is the open hash directory: a power-of-two table of chain heads.
	buckets []int32
	mask    uint32
	// text owns every byte values views, copied out of the joined side's
	// extraction because that extraction's buffers are refilled batch to batch.
	text []byte
	// seed keys client-controlled join values before they reach the bucket
	// directory. It is minted once per retained Workspace and survives reset,
	// so a warmed join pays neither randomness nor allocation while collision
	// construction remains impractical.
	seed   maphash.Seed
	seeded bool
	// active reports whether this clause built a side at all. A clause that
	// only filters never does, and reading a build that was never filled must
	// fail closed rather than report no matches for a reason it cannot name.
	active bool
	// allInt64 reports that every entry added to values is a canonical int64
	// (kindNumber && isInt), letting index/probe bypass compareScalar and
	// hashJoinValue kind switches. Uses existing tail padding (0 bytes added).
	allInt64 bool
	// sem selects PostgreSQL semantic equality/hashing for INTERVAL, JSONB, TIMETZ.
	sem semanticOrder
	// packedLocs reports that every row's Chunk fits in 24 bits so
	// int64Entries[i].buildLoc encodes the complete store.Location inline.
	packedLocs bool
	// bloomDisabled suppresses automatic Bloom construction in index (used by
	// tests and benchmarks comparing Bloom-pushed vs direct probes).
	bloomDisabled bool
	// allString reports that every entry added to values is a string scalar.
	// isComposite reports that this build stores (int64, string/UUID) keys in aux.
	// Both occupy the existing 2-byte tail padding (0 bytes added).
	allString   bool
	isComposite bool
	// bloom is a read-only blocked SIMD Bloom filter populated in index using
	// the exact canonical hashes stored in the bucket directory. It is
	// pointer-free (noscan) and safe for concurrent reads during parallel probe.
	bloom joinBloom
	// aux lazily stores bloomHashes and the read-only open-addressed hash table
	// + blocked Bloom filter matching vibeexpr OpBloomProbe / OpHashProbeSlotExists.
	// Keeping these behind a single pointer shrinks joinBinding (-16 B on 64-bit,
	// -8 B on 32-bit).
	aux *joinBuildAux
}

// joinBuildBloomMinEntries is the minimum build cardinality for which index
// populates the blocked SIMD Bloom filter. Below this threshold the bucket
// directory is small enough to stay hot in L1 without a pre-filter.
const joinBuildBloomMinEntries = 256

// reset empties b for a new execution while keeping its storage. The scalars
// are cleared rather than truncated because they view the previous execution's
// joined table, and leaving them reachable through the retained capacity
// would pin it for the Workspace's lifetime.
func (b *joinBuild) reset() {
	clear(b.values)
	b.values = b.values[:0]
	b.rows = b.rows[:0]
	b.next = b.next[:0]
	b.int64Keys = b.int64Keys[:0]
	b.int64Entries = b.int64Entries[:0]
	b.text = b.text[:0]
	b.active = false
	b.allInt64 = true
	b.allString = true
	b.isComposite = false
	b.packedLocs = true
	b.bloom.disable()
	if b.aux != nil {
		b.aux.bloomHashes = b.aux.bloomHashes[:0]
		b.aux.nativeOnce = sync.Once{}
		b.aux.nativeReady.Store(false)
		b.aux.nativeKind = joinNativeNone
		b.aux.nativeKeys = b.aux.nativeKeys[:0]
		b.aux.nativeOcc = b.aux.nativeOcc[:0]
		b.aux.nativeBloom = b.aux.nativeBloom[:0]
		b.aux.nativeBloomMask = 0
		clear(b.aux.compEntries)
		b.aux.compEntries = b.aux.compEntries[:0]
		b.aux.compBuckets = b.aux.compBuckets[:0]
		b.aux.compMask = 0
		b.aux.compText = b.aux.compText[:0]
		b.aux.compActive = false
	}
}

func (b *joinBuild) ensureAux() *joinBuildAux {
	if b.aux == nil {
		b.aux = &joinBuildAux{}
	}
	return b.aux
}

func (b *joinBuild) nativeSemiReady() bool {
	return b.aux != nil && b.aux.nativeReady.Load()
}

func (b *joinBuild) nativeSemiExact() bool {
	return b.aux != nil && b.aux.nativeReady.Load() && b.aux.nativeKind == joinNativeInt64
}

func hashStringJoinDigest(seed maphash.Seed, s string) int64 {
	return int64(maphash.String(seed, s))
}

func hashCompositeJoinKey(seed maphash.Seed, id int64, tag string) uint64 {
	// maphash.String keys tag with the random build seed; mixing id with it
	// avoids a second maphash.Comparable call while remaining seed-keyed.
	h2 := maphash.String(seed, tag)
	return exprjit.HashMix64(uint64(id) ^ exprjit.HashMix64(h2+0x9e3779b97f4a7c15))
}

func (aux *joinBuildAux) initNativeBuffers(n int) (slotMask uint64, bloomMask uint32) {
	capSz := 16
	for capSz < n*2 {
		capSz <<= 1
	}
	occWords := (capSz + 63) >> 6
	aux.nativeKeys = resize(aux.nativeKeys, capSz)
	aux.nativeOcc = resize(aux.nativeOcc, occWords)
	clear(aux.nativeOcc)
	slotMask = uint64(capSz - 1)

	wantBits := n * 16
	wantBlocks := max((wantBits+255)/256, 1)
	numBlocks := 1
	for numBlocks < wantBlocks {
		numBlocks <<= 1
	}
	aux.nativeBloom = resize(aux.nativeBloom, numBlocks*8)
	clear(aux.nativeBloom)
	bloomMask = uint32(numBlocks - 1)
	return slotMask, bloomMask
}

func (aux *joinBuildAux) insertNativeKey(k int64, slotMask uint64, bloomMask uint32) {
	h := exprjit.HashMix64(uint64(k))
	s := h & slotMask
	keys, occ := aux.nativeKeys, aux.nativeOcc
	for (occ[s>>6]>>(s&63))&1 != 0 {
		if keys[s] == k {
			// Duplicate key: its Bloom bits were already set on first insert.
			return
		}
		s = (s + 1) & slotMask
	}
	keys[s] = k
	occ[s>>6] |= uint64(1) << (s & 63)
	base := uint64(uint32(h)&bloomMask) << 3
	h2 := uint32(h >> 32)
	bloom := aux.nativeBloom[base : base+8 : base+8]
	for p := range uint(4) {
		w := (h2 >> (p * 3)) & 7
		bit := (h2 >> (12 + p*5)) & 31
		bloom[w] |= uint32(1) << bit
	}
}

// ensureNativeSemiTables lazily builds pointer-free, deduplicated open-addressed
// probe tables and a cache-line-blocked Bloom filter matching vibeexpr's
// OpBloomProbe and OpHashProbeSlotExists layout, reusing slice capacities.
// Supports exact int64 keys as well as 64-bit digests for string and composite
// (int64, string/UUID) join keys.
func (b *joinBuild) ensureNativeSemiTables() *joinBuildAux {
	aux := b.aux
	if aux == nil {
		return nil
	}
	aux.nativeOnce.Do(func() {
		if !b.active || b.sem != semanticDefault {
			return
		}
		switch {
		case b.allInt64 && len(b.int64Keys) > 0:
			slotMask, bloomMask := aux.initNativeBuffers(len(b.int64Keys))
			for _, k := range b.int64Keys {
				aux.insertNativeKey(k, slotMask, bloomMask)
			}
			aux.nativeBloomMask = bloomMask
			aux.nativeKind = joinNativeInt64
			aux.nativeReady.Store(true)
		case b.allString && len(b.values) > 0:
			slotMask, bloomMask := aux.initNativeBuffers(len(b.values))
			for i := range b.values {
				aux.insertNativeKey(hashStringJoinDigest(b.seed, b.values[i].sval), slotMask, bloomMask)
			}
			aux.nativeBloomMask = bloomMask
			aux.nativeKind = joinNativeString
			aux.nativeReady.Store(true)
		case b.isComposite && aux.compActive && len(aux.compEntries) > 0:
			slotMask, bloomMask := aux.initNativeBuffers(len(aux.compEntries))
			for i := range aux.compEntries {
				e := &aux.compEntries[i]
				aux.insertNativeKey(int64(hashCompositeJoinKey(b.seed, e.id, e.tag)), slotMask, bloomMask)
			}
			aux.nativeBloomMask = bloomMask
			aux.nativeKind = joinNativeComposite
			aux.nativeReady.Store(true)
		}
	})
	if !aux.nativeReady.Load() {
		return nil
	}
	return aux
}

// resetComposite empties b for a composite (int64, string/UUID) build while
// retaining allocated capacities for warm reuse.
func (b *joinBuild) resetComposite() {
	b.reset()
	b.allInt64 = false
	b.allString = false
	b.isComposite = true
	b.ensureAux()
}

// addComposite records one surviving composite (int64, string/UUID) join row,
// copying tag into the build-owned arena so caller buffers are never pinned.
func (b *joinBuild) addComposite(id int64, tag string, row store.Location) error {
	aux := b.ensureAux()
	if len(aux.compEntries) >= int64ToInt(maxJoinBuildEntries) {
		return fmt.Errorf(
			"query: composite join build exceeds %d entries addressable by its int32 chains",
			maxJoinBuildEntries,
		)
	}
	var copied string
	if len(tag) > 0 {
		oldCap := cap(aux.compText)
		if oldCap < len(aux.compText)+len(tag) {
			newCap := max(oldCap*2, 64)
			for newCap < len(aux.compText)+len(tag) {
				newCap *= 2
			}
			grown := make([]byte, len(aux.compText), newCap)
			copy(grown, aux.compText)
			aux.compText = grown
			entries := aux.compEntries
			cursor := 0
			for i := range entries {
				ln := len(entries[i].tag)
				entries[i].tag = byteview.String(grown[cursor : cursor+ln : cursor+ln])
				cursor += ln
			}
		}
		mark := len(aux.compText)
		aux.compText = append(aux.compText, tag...)
		copied = byteview.String(aux.compText[mark:len(aux.compText):len(aux.compText)])
	}
	aux.compEntries = append(aux.compEntries, joinCompositeEntry{
		id:   id,
		tag:  copied,
		next: joinBuildEmpty,
		row:  row,
	})
	return nil
}

// indexComposite builds the exact bucket chain directory and optional Bloom
// filter over the composite (int64, string/UUID) entries collected so far.
func (b *joinBuild) indexComposite() error {
	if !b.seeded {
		b.seed = maphash.MakeSeed()
		b.seeded = true
	}
	aux := b.ensureAux()
	n := len(aux.compEntries)
	buckets, err := joinBuildBuckets(n)
	if err != nil {
		return err
	}
	aux.compBuckets = resize(aux.compBuckets, buckets)
	fillSlice(aux.compBuckets, relationJoinEmpty)
	aux.compMask = uint32(buckets - 1)
	useBloom := !b.bloomDisabled && n >= joinBuildBloomMinEntries
	var bloomHashes []uint64
	if useBloom {
		aux.bloomHashes = resize(aux.bloomHashes, n)
		bloomHashes = aux.bloomHashes
	} else {
		aux.bloomHashes = aux.bloomHashes[:0]
		b.bloom.disable()
	}
	compEntries := aux.compEntries
	compBuckets := aux.compBuckets
	compMask := aux.compMask
	seed := b.seed
	for i := n - 1; i >= 0; i-- {
		e := &compEntries[i]
		h := hashCompositeJoinKey(seed, e.id, e.tag)
		if useBloom {
			bloomHashes[i] = h
		}
		slot := uint32(h) & compMask
		e.next = compBuckets[slot]
		compBuckets[slot] = int32(i)
	}
	if useBloom {
		b.bloom.reset(n)
		b.bloom.insertBatch(bloomHashes)
	}
	b.isComposite = true
	b.allInt64 = false
	b.allString = false
	aux.compActive = true
	b.active = true
	return nil
}

func (b *joinBuild) hasComposite(id int64, tag string) bool {
	if !b.active || !b.isComposite || b.aux == nil || !b.aux.compActive {
		return false
	}
	return b.hasCompositeHash(id, tag, hashCompositeJoinKey(b.seed, id, tag))
}

func (b *joinBuild) hasCompositeHash(id int64, tag string, h uint64) bool {
	aux := b.aux
	if aux == nil || !aux.compActive || len(aux.compBuckets) == 0 {
		return false
	}
	entries := aux.compEntries
	for i := aux.compBuckets[uint32(h)&aux.compMask]; i != joinBuildEmpty; {
		ent := entries[i]
		if ent.id == id && ent.tag == tag {
			return true
		}
		i = ent.next
	}
	return false
}

// add records one surviving joined row. cell is the row's join value, already
// copied into b's own storage by the caller.
func (b *joinBuild) add(cell scalar, row store.Location) error {
	if len(b.values) >= int64ToInt(maxJoinBuildEntries) {
		return fmt.Errorf(
			"query: join build exceeds %d entries addressable by its int32 chains",
			maxJoinBuildEntries,
		)
	}
	if len(b.values) == 0 {
		b.allInt64 = cell.kind == kindNumber && cell.isInt
		b.allString = cell.kind == kindString
	} else {
		if b.allInt64 && (cell.kind != kindNumber || !cell.isInt) {
			b.allInt64 = false
		}
		if b.allString && cell.kind != kindString {
			b.allString = false
		}
	}
	b.values = append(b.values, cell)
	b.rows = append(b.rows, row)
	return nil
}

// index builds the bucket directory over the entries collected so far. It is a
// separate pass rather than an insert per entry because the entry count is only
// known at the end, and sizing the directory to it is what keeps the chains
// short without either over-allocating for a small joined side or rehashing a
// large one.
//
// The entries are linked back to front. That is the ordering rule made
// structural: prepending in reverse leaves every chain holding its entries in
// ascending entry order, which is ascending joined-row address order, which is
// the order the expansion must emit them in.
func (b *joinBuild) index() error {
	if !b.seeded {
		b.seed = maphash.MakeSeed()
		b.seeded = true
	}
	buckets, err := joinBuildBuckets(len(b.values))
	if err != nil {
		return err
	}
	b.buckets = resize(b.buckets, buckets)
	fillSlice(b.buckets, relationJoinEmpty)
	b.mask = uint32(buckets - 1)
	b.next = resize(b.next, len(b.values))
	useBloom := b.sem == semanticDefault && !b.bloomDisabled && len(b.values) >= joinBuildBloomMinEntries
	var bloomHashes []uint64
	if useBloom || ((b.allInt64 || b.allString) && b.sem == semanticDefault && len(b.values) >= 64) {
		aux := b.ensureAux()
		if useBloom {
			aux.bloomHashes = resize(aux.bloomHashes, len(b.values))
			bloomHashes = aux.bloomHashes
		} else {
			aux.bloomHashes = aux.bloomHashes[:0]
			b.bloom.disable()
		}
	} else {
		b.bloom.disable()
		if b.aux != nil {
			b.aux.bloomHashes = b.aux.bloomHashes[:0]
		}
	}
	if b.allInt64 && b.sem == semanticDefault {
		n := len(b.values)
		b.int64Keys = resize(b.int64Keys, n)
		b.int64Entries = resize(b.int64Entries, n)
		values := b.values
		rows := b.rows
		next := b.next
		int64Keys := b.int64Keys
		int64Entries := b.int64Entries
		bucketDir := b.buckets
		mask := b.mask
		seed := b.seed
		packed := true
		for i := n - 1; i >= 0; i-- {
			k := values[i].ival
			int64Keys[i] = k
			h := hashExactJoinInt64(seed, k)
			if useBloom {
				bloomHashes[i] = h
			}
			slot := uint32(h) & mask
			prev := bucketDir[slot]
			next[i] = prev
			row := rows[i]
			var loc uint32
			if row.Chunk < 1<<24 {
				loc = (row.Chunk << 8) | uint32(row.Slot)
			} else {
				packed = false
			}
			int64Entries[i] = joinBuildInt64Entry{
				key:      k,
				next:     prev,
				buildLoc: loc,
			}
			bucketDir[slot] = int32(i)
		}
		b.packedLocs = packed
	} else {
		b.int64Keys = b.int64Keys[:0]
		b.int64Entries = b.int64Entries[:0]
		b.packedLocs = false
		values := b.values
		next := b.next
		bucketDir := b.buckets
		mask := b.mask
		seed := b.seed
		sem := b.sem
		for i := len(values) - 1; i >= 0; i-- {
			h := hashSemanticValue(seed, sem, values[i])
			if useBloom {
				bloomHashes[i] = h
			}
			slot := uint32(h) & mask
			next[i] = bucketDir[slot]
			bucketDir[slot] = int32(i)
		}
	}
	if useBloom {
		b.bloom.reset(len(b.values))
		b.bloom.insertBatch(bloomHashes)
	}
	b.active = true
	return nil
}

// joinBuildBuckets is the power-of-two directory size for n entries. Two
// buckets per entry keeps the average chain at half a hop for distinct values,
// which is what makes a probe's cost the exact-comparison of the matches it
// finds rather than the hops it took to reach them.
const maxJoinBuildEntries int64 = 1<<31 - 1

func joinBuildBuckets(n int) (int, error) {
	maxInt := int(^uint(0) >> 1)
	if n < 0 || int64(n) > maxJoinBuildEntries || n > maxInt/2 {
		return 0, fmt.Errorf(
			"query: join build size %d is not representable by its int32 chains",
			n,
		)
	}
	buckets := 1
	for buckets < n*2 {
		if buckets > maxInt/2 {
			return 0, fmt.Errorf(
				"query: join build bucket directory overflows int for %d entries",
				n,
			)
		}
		buckets *= 2
	}
	return buckets, nil
}

func int64ToInt(n int64) int {
	maxInt := int64(^uint(0) >> 1)
	if n > maxInt {
		return int(maxInt)
	}
	return int(n)
}

const (
	joinHashTrue  uint64 = 0x9e3779b97f4a7c15
	joinHashFalse uint64 = 0xbf58476d1ce4e5b9
)

func matchExactPrimitiveScalar(a, b scalar) (matched, decided bool) {
	if a.kind == b.kind {
		switch a.kind {
		case kindNumber:
			if a.isInt && b.isInt {
				return a.ival == b.ival, true
			}
		case kindString:
			return a.sval == b.sval, true
		case kindBool:
			return a.bval == b.bval, true
		}
	}
	return false, false
}

func matchJoinScalar(v *scalar, cell scalar) bool {
	if matched, decided := matchExactPrimitiveScalar(*v, cell); decided {
		return matched
	}
	return compareScalar(*v, cell) == 0
}

// appendMatches appends the joined rows whose join value equals cell, in
// ascending joined-row address order, and reports how many it appended.
//
// The hash only chooses a chain; membership is decided by the same
// compareScalar every other equality in this engine uses, so a fan-out join
// matches exactly the pairs a nested loop would and exactly the driving rows
// the semi-join would keep.
func (b *joinBuild) appendMatches(dst []store.Location, cell scalar, limit int) ([]store.Location, int, bool) {
	if !b.active || cell.kind == kindNull {
		return dst, 0, false
	}
	found := 0
	if b.allInt64 && b.sem == semanticDefault && cell.kind == kindNumber && cell.isInt {
		want := cell.ival
		entries := b.int64Entries
		packed := b.packedLocs
		rows := b.rows
		for i := b.buckets[uint32(hashExactJoinInt64(b.seed, want))&b.mask]; i != joinBuildEmpty; {
			ent := entries[i]
			if ent.key == want {
				if limit >= 0 && len(dst) >= limit {
					return dst, found, true
				}
				if packed {
					dst = append(dst, store.Location{Chunk: ent.buildLoc >> 8, Slot: uint8(ent.buildLoc)})
				} else {
					dst = append(dst, rows[i])
				}
				found++
			}
			i = ent.next
		}
		return dst, found, false
	}
	for i := b.buckets[uint32(hashSemanticValue(b.seed, b.sem, cell))&b.mask]; i != joinBuildEmpty; i = b.next[i] {
		matched := false
		if b.sem != semanticDefault {
			matched = compareSemantic(b.sem, b.values[i], cell) == 0
		} else {
			matched = matchJoinScalar(&b.values[i], cell)
		}
		if matched {
			if limit >= 0 && len(dst) >= limit {
				return dst, found, true
			}
			dst = append(dst, b.rows[i])
			found++
		}
	}
	return dst, found, false
}

// has reports whether cell has any partner. It is appendMatches without the
// append, for the filter phase, which asks only the existential question and
// would otherwise pay to build a list it discards.
func (b *joinBuild) has(cell scalar) bool {
	if !b.active || cell.kind == kindNull {
		return false
	}
	return b.hasHash(cell, b.canonicalHash(cell))
}

// hashJoinValue hashes a join value so that two values compareScalar reports
// equal always hash equal.
//
// Numbers canonicalize every exact int64 value (whether stored with isInt, as a
// plain JSON integer, or as a decimal/exponent spelling like 1.0 or 10e-1) to a
// single keyed int64 hash without allocating or initializing a maphash.Hash.
// Fractional and out-of-int64-range numbers fall back to hashing their
// canonical exact-decimal decomposition so adjacent integers beyond 2^53 and
// arbitrarily wide exponents still spread across buckets. Containers hash their
// source bytes, which is exactly what compareScalar orders them by.
func hashJoinValue(seed maphash.Seed, cell scalar) uint64 {
	switch cell.kind {
	case kindBool:
		if cell.bval {
			return joinHashTrue
		}
		return joinHashFalse
	case kindNumber:
		if cell.isInt {
			return hashExactJoinInt64(seed, cell.ival)
		}
		return hashExactJoinNumber(seed, cell.num)
	case kindString:
		return maphash.String(seed, cell.sval)
	default:
		return maphash.Bytes(seed, cell.raw)
	}
}

var joinPow10Uint64 = [19]uint64{
	1,
	10,
	100,
	1_000,
	10_000,
	100_000,
	1_000_000,
	10_000_000,
	100_000_000,
	1_000_000_000,
	10_000_000_000,
	100_000_000_000,
	1_000_000_000_000,
	10_000_000_000_000,
	100_000_000_000_000,
	1_000_000_000_000_000,
	10_000_000_000_000_000,
	100_000_000_000_000_000,
	1_000_000_000_000_000_000,
}

func hashExactJoinInt64(seed maphash.Seed, v int64) uint64 {
	return maphash.Comparable(seed, v)
}

// parseExactInt64JSON parses a validated plain JSON integer spelling (no '.',
// 'e', or 'E') into an exact int64. Zero spellings ("0", "-0") normalize to 0.
func parseExactInt64JSON(num []byte) (int64, bool) {
	return int64Spelling(byteview.String(num))
}

// decimalToExactInt64 converts a canonical parsed decimal into its exact int64
// value when it represents an integer in [math.MinInt64, math.MaxInt64].
func decimalToExactInt64(d *filterterm.Decimal) (int64, bool) {
	if d.Zero {
		return 0, true
	}
	var weight int64
	if !d.Weight.Wide {
		weight = d.Weight.Compact
	} else {
		if d.Weight.Neg {
			return 0, false
		}
		wlen := filterterm.WeightLen(&d.Weight)
		if wlen > 2 {
			return 0, false
		}
		for i := 0; i < wlen; i++ {
			weight = weight*10 + int64(filterterm.WeightDigit(&d.Weight, i)-'0')
		}
	}
	if weight < 0 || weight > 18 {
		return 0, false
	}
	sigLen := len(d.IntDigits) + len(d.FracDigits)
	if sigLen == 0 || int64(sigLen-1) > weight {
		return 0, false
	}
	var mag uint64
	for _, c := range d.IntDigits {
		mag = mag*10 + uint64(c-'0')
	}
	for _, c := range d.FracDigits {
		mag = mag*10 + uint64(c-'0')
	}
	mag *= joinPow10Uint64[int(weight)-(sigLen-1)]
	if d.Neg {
		if mag > 1<<63 {
			return 0, false
		}
		return int64(-mag), true
	}
	if mag > math.MaxInt64 {
		return 0, false
	}
	return int64(mag), true
}

// hashExactJoinNumber hashes any validated JSON number spelling so that all
// mathematically equal values produce the exact same hash. Every value that
// normalizes to an exact int64 (including 0, -0, 1, 1.0, 10e-1) routes through
// hashExactJoinInt64; fractional and out-of-int64-range values stream their
// canonical decimal fields directly without allocating.
func hashExactJoinNumber(seed maphash.Seed, num []byte) uint64 {
	if v, ok := parseExactInt64JSON(num); ok {
		return hashExactJoinInt64(seed, v)
	}
	d := filterterm.ParseDecimal(num)
	if v, ok := decimalToExactInt64(&d); ok {
		return hashExactJoinInt64(seed, v)
	}
	var h maphash.Hash
	h.SetSeed(seed)

	_ = h.WriteByte(1)
	if d.Neg {
		_ = h.WriteByte(1)
	} else {
		_ = h.WriteByte(0)
	}

	if !d.Weight.Wide {
		if d.Weight.Compact < 0 {
			_ = h.WriteByte(1)
		} else {
			_ = h.WriteByte(0)
		}
		if d.Weight.Compact == 0 {
			hashJoinUint(&h, 0)
		} else {
			var buf [20]byte
			u := absInt64(d.Weight.Compact)
			i := len(buf)
			for u > 0 {
				i--
				buf[i] = byte(u%10) + '0'
				u /= 10
			}
			digits := buf[i:]
			hashJoinUint(&h, uint64(len(digits)))
			_, _ = h.Write(digits)
		}
	} else {
		weight := &d.Weight
		if weight.Neg {
			_ = h.WriteByte(1)
		} else {
			_ = h.WriteByte(0)
		}
		weightLen := filterterm.WeightLen(weight)
		hashJoinUint(&h, uint64(weightLen))
		for i := 0; i < weightLen; i++ {
			_ = h.WriteByte(filterterm.WeightDigit(weight, i))
		}
	}

	hashJoinUint(&h, uint64(len(d.IntDigits)+len(d.FracDigits)))
	_, _ = h.Write(d.IntDigits)
	_, _ = h.Write(d.FracDigits)
	return h.Sum64()
}

func hashJoinUint(h *maphash.Hash, value uint64) {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], value)
	_, _ = h.Write(buf[:])
}
