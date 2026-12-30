package query

import (
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"math"
	"sync"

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

type joinBuildAux struct {
	bloomHashes     []uint64
	nativeOnce      sync.Once
	nativeReady     bool
	nativeKeys      []int64
	nativeOcc       []uint64
	nativeBloom     []uint32
	nativeBloomMask uint32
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
	b.packedLocs = true
	b.bloom.disable()
	if b.aux != nil {
		b.aux.bloomHashes = b.aux.bloomHashes[:0]
		b.aux.nativeOnce = sync.Once{}
		b.aux.nativeReady = false
		b.aux.nativeKeys = b.aux.nativeKeys[:0]
		b.aux.nativeOcc = b.aux.nativeOcc[:0]
		b.aux.nativeBloom = b.aux.nativeBloom[:0]
		b.aux.nativeBloomMask = 0
	}
}

func (b *joinBuild) ensureAux() *joinBuildAux {
	if b.aux == nil {
		b.aux = &joinBuildAux{}
	}
	return b.aux
}

func (b *joinBuild) nativeSemiReady() bool {
	return b.aux != nil && b.aux.nativeReady
}

// ensureNativeSemiTables lazily builds pointer-free, deduplicated open-addressed
// probe tables and a cache-line-blocked Bloom filter matching vibeexpr's
// OpBloomProbe and OpHashProbeSlotExists layout, reusing slice capacities.
func (b *joinBuild) ensureNativeSemiTables() *joinBuildAux {
	aux := b.aux
	if aux == nil {
		return nil
	}
	aux.nativeOnce.Do(func() {
		n := len(b.int64Keys)
		if !b.active || !b.allInt64 || b.sem != semanticDefault || n == 0 {
			return
		}
		capSz := 16
		for capSz < n*2 {
			capSz <<= 1
		}
		occWords := (capSz + 63) >> 6
		aux.nativeKeys = resize(aux.nativeKeys, capSz)
		aux.nativeOcc = resize(aux.nativeOcc, occWords)
		clear(aux.nativeOcc)
		slotMask := uint64(capSz - 1)

		wantBits := n * 16
		wantBlocks := max((wantBits+255)/256, 1)
		numBlocks := 1
		for numBlocks < wantBlocks {
			numBlocks <<= 1
		}
		aux.nativeBloom = resize(aux.nativeBloom, numBlocks*8)
		clear(aux.nativeBloom)
		bloomMask := uint32(numBlocks - 1)

		for _, k := range b.int64Keys {
			h := exprjit.HashMix64(uint64(k))
			s := h & slotMask
			dup := false
			for (aux.nativeOcc[s>>6]>>(s&63))&1 != 0 {
				if aux.nativeKeys[s] == k {
					dup = true
					break
				}
				s = (s + 1) & slotMask
			}
			if !dup {
				aux.nativeKeys[s] = k
				aux.nativeOcc[s>>6] |= uint64(1) << (s & 63)
			}
			base := uint64(uint32(h)&bloomMask) << 3
			h2 := uint32(h >> 32)
			for p := range uint(4) {
				w := uint64((h2 >> (p * 3)) & 7)
				bit := (h2 >> (12 + p*5)) & 31
				aux.nativeBloom[base+w] |= uint32(1) << bit
			}
		}
		aux.nativeBloomMask = bloomMask
		aux.nativeReady = true
	})
	if !aux.nativeReady {
		return nil
	}
	return aux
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
	} else if b.allInt64 && (cell.kind != kindNumber || !cell.isInt) {
		b.allInt64 = false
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
	if useBloom || (b.allInt64 && b.sem == semanticDefault && len(b.values) >= 64) {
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
		packed := true
		for i := n - 1; i >= 0; i-- {
			k := b.values[i].ival
			b.int64Keys[i] = k
			h := hashExactJoinInt64(b.seed, k)
			if useBloom {
				bloomHashes[i] = h
			}
			slot := uint32(h) & b.mask
			prev := b.buckets[slot]
			b.next[i] = prev
			row := b.rows[i]
			var loc uint32
			if row.Chunk < 1<<24 {
				loc = (row.Chunk << 8) | uint32(row.Slot)
			} else {
				packed = false
			}
			b.int64Entries[i] = joinBuildInt64Entry{
				key:      k,
				next:     prev,
				buildLoc: loc,
			}
			b.buckets[slot] = int32(i)
		}
		b.packedLocs = packed
	} else {
		b.int64Keys = b.int64Keys[:0]
		b.int64Entries = b.int64Entries[:0]
		b.packedLocs = false
		for i := len(b.values) - 1; i >= 0; i-- {
			h := hashSemanticValue(b.seed, b.sem, b.values[i])
			if useBloom {
				bloomHashes[i] = h
			}
			slot := uint32(h) & b.mask
			b.next[i] = b.buckets[slot]
			b.buckets[slot] = int32(i)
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
		for i := b.buckets[uint32(hashExactJoinInt64(b.seed, want))&b.mask]; i != joinBuildEmpty; {
			ent := entries[i]
			if ent.key == want {
				if limit >= 0 && len(dst) >= limit {
					return dst, found, true
				}
				dst = append(dst, b.rows[i])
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
