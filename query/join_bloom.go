package query

import (
	"hash/maphash"
	"math/bits"
)

// The semi-join reduction filter.
//
// A lookup-bound join probes the inner table once per outer row and prunes
// nothing. That is the right shape when most outer rows match, and the wrong one
// when most do not: a probe that ends in "no partner" costs a key lookup, a
// document decode, and an inner predicate evaluation, all to answer no.
//
// A Bloom filter over the inner side's surviving join keys answers that same no
// from one cache line. It is the classic Bloomjoin / semi-join reduction, and it
// is strictly additive here because it can only produce false positives: a row
// the filter admits is still decided by the exact probe behind it, so the filter
// changes how many probes run and never what any of them concludes. That
// one-sided error is what lets it be adopted without a second correctness
// argument — there is no configuration of it that returns a wrong row, only
// configurations that waste time.
//
// # Where the win actually is
//
// It is worth being precise, because the obvious intuition is wrong. An outer
// row whose key is simply absent from the inner table is already cheap to
// reject: the key lookup misses in the hash directory and returns. The filter
// saves little there. The rows it saves real work on are the ones whose key is
// PRESENT but whose inner document fails the inner filter — those pay a full
// lookup, a document decode, and a predicate evaluation before answering no.
// The filter holds only the keys that passed the inner predicate, so it rejects
// exactly that population, and that is the population a selective join is made
// of.
//
// # Cost control
//
// Building the filter scans the inner side, so it is a third strategy with its
// own cost profile. joinBinding.keepFiltering observes the inner predicate's
// selectivity after each batch and abandons construction when the remaining
// scan cannot repay its cost. A retained filter therefore targets selective
// joins; an abandoned filter falls back to exact probes after bounded work.

// joinBloomBlock is one 32-byte block: eight 32-bit words, each carrying
// exactly one of the filter's eight bits per key. Confining a key's whole
// signature to one block is the point of the design — a classic Bloom filter's
// k probes are k independent cache misses, while this stays within one block.
// Insertion uses one AVX2 vector or two NEON vectors in Go SIMD builds.
// Probes fuse bit generation with a scalar early exit: most fail in word one.
//
// Provenance: ALGO-BLOOM-BLOCKED-001.
type joinBloomBlock [8]uint32

// joinBloomSalt spreads one 32-bit hash into eight independent in-word bit
// positions. Each salt is odd, so multiplication by it is a bijection on
// uint32 and the eight derived positions stay independent for any input.
//
// Provenance: ALGO-BLOOM-BLOCKED-001.
var joinBloomSalt = [8]uint32{
	0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d,
	0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
}

// joinBloomBits is how many bits the filter allocates per expected key. Eight
// of them are set per key, so this is the classic m/n.
//
// TestJoinBloomFalsePositiveRate measures what 16 buys: 0.01% over 20,000 keys,
// an order of magnitude better than the textbook figure for this layout because
// rounding the block count up to a power of two hands back extra headroom on
// average — that case gets 26 bits per key rather than 16. The measurement is
// the number to trust; the constant is what it was produced from.
//
// A lower ratio would still work: the filter's error is one-sided, so a worse
// rate costs probes and never rows. 16 is chosen because the memory is capped
// by joinBloomMaxBytes regardless, which makes accuracy the only thing left to
// spend the budget on.
const joinBloomBits = 16

// joinBloomMaxBytes caps one binding's filter. A filter is a summary, and a
// summary that scales without bound is just a copy of what it summarizes — the
// thing the lookup strategy exists to avoid materializing. Past this size the
// false-positive rate degrades and the filter admits more rows, which costs
// probes and never correctness.
const joinBloomMaxBytes = 1 << 20

// A joinBloom is a blocked Bloom filter over one inner side's join keys. The
// zero value is an unsized, inactive filter that admits everything.
type joinBloom struct {
	blocks []joinBloomBlock
	// mask selects a block. The block count is a power of two so this is an
	// AND rather than a division on the per-row path.
	mask uint32
	// active reports whether the filter was built and may be consulted. A
	// filter that was never sized admits everything, so the probe path can read
	// this one bool instead of branching on a nil slice and a mode.
	active bool

	// inserted is evidence, not control: it is what the benchmarks and the
	// non-vacuity tests read to confirm the filter was built over the whole
	// inner side. It is written only while binding, on the calling goroutine.
	//
	// The test and admit tallies are deliberately not here. Those are written
	// once per outer row, by whichever goroutine is evaluating that row, and a
	// counter on the shared filter would be a data race rather than a slow
	// path; they live on the per-evaluator joinProbe instead.
	inserted uint64
}

// joinBloomSeed is the hash seed. It is a package value rather than a
// per-binding one because insert and test must agree within an execution and
// nothing outside one execution ever reads a filter; one seed for the process
// is the cheapest way to satisfy that, and maphash's seeded hash is already
// the fastest string hash available here.
var joinBloomSeed = maphash.MakeSeed()

// reset sizes b for keys and empties it, keeping the block storage. keys is an
// exact upper bound on the number of insertions — the inner side's candidate
// count — not an estimate, which is what lets the sizing be decided before the
// first insert instead of discovered after the last one.
func (b *joinBloom) reset(keys int) {
	blocks := joinBloomBlocks(keys)
	if cap(b.blocks) < blocks {
		b.blocks = make([]joinBloomBlock, blocks)
	} else {
		b.blocks = b.blocks[:blocks]
		clear(b.blocks)
	}
	b.mask = uint32(blocks - 1)
	b.active = true
	b.inserted = 0
}

// disable turns the filter off without freeing it, the state every join that
// did not build one leaves it in.
func (b *joinBloom) disable() {
	b.active = false
	b.inserted = 0
}

// joinBloomBlocks is the power-of-two block count for keys, floored at one
// block and capped at joinBloomMaxBytes.
func joinBloomBlocks(keys int) int {
	if keys < 1 {
		keys = 1
	}
	// Each block holds 256 bits, and the rounding up to a power of two below
	// only ever adds capacity, so this cannot under-size the filter. Divide
	// before rounding rather than multiplying keys by joinBloomBits: callers
	// may hand this MaxInt, and filter sizing must saturate at its cap instead
	// of wrapping to a one-block filter.
	const keysPerBlock = 256 / joinBloomBits
	blocks := keys / keysPerBlock
	if keys%keysPerBlock != 0 {
		blocks++
	}
	const maxBlocks = joinBloomMaxBytes / 32
	if blocks > maxBlocks {
		return maxBlocks
	}
	if blocks < 1 {
		return 1
	}
	return 1 << uint(bits.Len(uint(blocks-1)))
}

// The high hash half selects a block; the low half derives its eight bits.
// Splitting the hash preserves the blocked-filter reference layout.
// insert records one inner join key.
func (b *joinBloom) insert(hash uint64) {
	block := &b.blocks[uint32(hash>>32)&b.mask]
	joinBloomInsertBlock(block, uint32(hash))
	b.inserted++
}

// insertBatch records every hash in hashes, keeping SIMD signature constants
// resident across the loop.
func (b *joinBloom) insertBatch(hashes []uint64) {
	if len(hashes) == 0 {
		return
	}
	joinBloomInsertBatch(b.blocks, b.mask, hashes)
	b.inserted += uint64(len(hashes))
}

// admits reports whether the inner side may hold this key. False is certain;
// true is not, and the exact probe behind it is what decides.
//
// The filter itself is read-only here — several filter-phase workers test the
// same blocks concurrently — so the tallies go to the caller's own scratch.
func (b *joinBloom) admits(hash uint64, pr *joinProbe) bool {
	block := &b.blocks[uint32(hash>>32)&b.mask]
	pr.tested++
	if !joinBloomTestBlock(block, uint32(hash)) {
		return false
	}
	pr.admitted++
	return true
}

// admitsBatch probes every hash in hashes, writing each result into admitted
// (len(admitted) >= len(hashes)), returning the count of admitted keys, and
// updating pr.tested and pr.admitted once per batch.
//
// Zero allocations warm. The filter is read-only here.
func (b *joinBloom) admitsBatch(hashes []uint64, admitted []bool, pr *joinProbe) int {
	if len(hashes) == 0 {
		return 0
	}
	hits := joinBloomTestBatch(b.blocks, b.mask, hashes, admitted[:len(hashes)])
	if pr != nil {
		pr.tested += uint64(len(hashes))
		pr.admitted += uint64(hits)
	}
	return hits
}

// selectAdmitted probes every hash in hashes, writing the ascending indices of
// admitted keys into dst (cap(dst) >= len(hashes)), returning dst[:hits], and
// updating pr.tested and pr.admitted once per batch.
//
// Zero allocations warm. The filter is read-only here.
func (b *joinBloom) selectAdmitted(hashes []uint64, dst []uint32, pr *joinProbe) []uint32 {
	if len(hashes) == 0 {
		return dst[:0]
	}
	hits := joinBloomTestSelectBatch(b.blocks, b.mask, hashes, dst[:len(hashes)])
	if pr != nil {
		pr.tested += uint64(len(hashes))
		pr.admitted += uint64(hits)
	}
	return dst[:hits]
}

func joinBloomInsertBatchScalar(blocks []joinBloomBlock, mask uint32, hashes []uint64) {
	for _, hash := range hashes {
		joinBloomInsertScalar(&blocks[uint32(hash>>32)&mask], uint32(hash))
	}
}

func joinBloomTestBlockTail(block *joinBloomBlock, low uint32) bool {
	for i := 1; i < len(block); i++ {
		if block[i]&(uint32(1)<<((low*joinBloomSalt[i])>>27)) == 0 {
			return false
		}
	}
	return true
}

func joinBloomTestBatchScalar(blocks []joinBloomBlock, mask uint32, hashes []uint64, admitted []bool) int {
	hits := 0
	n := len(hashes)
	s0 := joinBloomSalt[0]
	i := 0
	for ; i+4 <= n; i += 4 {
		h0, h1, h2, h3 := hashes[i], hashes[i+1], hashes[i+2], hashes[i+3]
		p0 := &blocks[uint32(h0>>32)&mask]
		p1 := &blocks[uint32(h1>>32)&mask]
		p2 := &blocks[uint32(h2>>32)&mask]
		p3 := &blocks[uint32(h3>>32)&mask]
		l0, l1, l2, l3 := uint32(h0), uint32(h1), uint32(h2), uint32(h3)
		// Issue all four word-0 loads independently before branching so the
		// out-of-order core overlaps random cache misses while preserving the
		// word-0 early exit on selective joins.
		ok0 := p0[0]&(uint32(1)<<((l0*s0)>>27)) != 0
		ok1 := p1[0]&(uint32(1)<<((l1*s0)>>27)) != 0
		ok2 := p2[0]&(uint32(1)<<((l2*s0)>>27)) != 0
		ok3 := p3[0]&(uint32(1)<<((l3*s0)>>27)) != 0
		if ok0 {
			ok0 = joinBloomTestBlockTail(p0, l0)
		}
		if ok1 {
			ok1 = joinBloomTestBlockTail(p1, l1)
		}
		if ok2 {
			ok2 = joinBloomTestBlockTail(p2, l2)
		}
		if ok3 {
			ok3 = joinBloomTestBlockTail(p3, l3)
		}
		admitted[i] = ok0
		admitted[i+1] = ok1
		admitted[i+2] = ok2
		admitted[i+3] = ok3
		if ok0 {
			hits++
		}
		if ok1 {
			hits++
		}
		if ok2 {
			hits++
		}
		if ok3 {
			hits++
		}
	}
	for ; i < n; i++ {
		hash := hashes[i]
		ok := joinBloomTestBlock(&blocks[uint32(hash>>32)&mask], uint32(hash))
		admitted[i] = ok
		if ok {
			hits++
		}
	}
	return hits
}

func joinBloomTestSelectBatchScalar(blocks []joinBloomBlock, mask uint32, hashes []uint64, dst []uint32) int {
	hits := 0
	n := len(hashes)
	s0 := joinBloomSalt[0]
	i := 0
	for ; i+4 <= n; i += 4 {
		h0, h1, h2, h3 := hashes[i], hashes[i+1], hashes[i+2], hashes[i+3]
		p0 := &blocks[uint32(h0>>32)&mask]
		p1 := &blocks[uint32(h1>>32)&mask]
		p2 := &blocks[uint32(h2>>32)&mask]
		p3 := &blocks[uint32(h3>>32)&mask]
		l0, l1, l2, l3 := uint32(h0), uint32(h1), uint32(h2), uint32(h3)
		ok0 := p0[0]&(uint32(1)<<((l0*s0)>>27)) != 0
		ok1 := p1[0]&(uint32(1)<<((l1*s0)>>27)) != 0
		ok2 := p2[0]&(uint32(1)<<((l2*s0)>>27)) != 0
		ok3 := p3[0]&(uint32(1)<<((l3*s0)>>27)) != 0
		if ok0 && joinBloomTestBlockTail(p0, l0) {
			dst[hits] = uint32(i)
			hits++
		}
		if ok1 && joinBloomTestBlockTail(p1, l1) {
			dst[hits] = uint32(i + 1)
			hits++
		}
		if ok2 && joinBloomTestBlockTail(p2, l2) {
			dst[hits] = uint32(i + 2)
			hits++
		}
		if ok3 && joinBloomTestBlockTail(p3, l3) {
			dst[hits] = uint32(i + 3)
			hits++
		}
	}
	for ; i < n; i++ {
		hash := hashes[i]
		if joinBloomTestBlock(&blocks[uint32(hash>>32)&mask], uint32(hash)) {
			dst[hits] = uint32(i)
			hits++
		}
	}
	return hits
}

// hashJoinKey hashes a table key.
//
// The filter is built and tested over table keys only, because it exists
// solely for the lookup strategy and the lookup strategy exists solely for
// joins against a primary key. That is what keeps this one line rather than a
// case per scalar kind: extending the filter to an arbitrary join value would
// have to hash numbers by their float64 image rather than by their spelling, so
// that 1 and 1.0 — one value under compareScalar — could not land in two
// buckets and turn a real match into a rejection the exact probe never gets to
// overturn.
func hashJoinKey(key string) uint64 {
	return maphash.String(joinBloomSeed, key)
}

func joinBloomInsertScalar(block *joinBloomBlock, low uint32) {
	for i := range block {
		block[i] |= uint32(1) << ((low * joinBloomSalt[i]) >> 27)
	}
}

// Early exits beat evaluating all eight lanes for the selective joins this
// filter targets. Keep this loop inlineable even when SIMD inserts are enabled.
func joinBloomTestBlock(block *joinBloomBlock, low uint32) bool {
	for i := range block {
		if block[i]&(uint32(1)<<((low*joinBloomSalt[i])>>27)) == 0 {
			return false
		}
	}
	return true
}
