// Package filterset provides a flat, dense-ordinal uint64 bitset with O(1)
// cached popcount, O(1) word-level window probes, and zero-allocation bit
// iteration and set operations for filter pushdown across VibeDB's retrieval
// engines (HNSW, SparseVec, TIN, Hybrid, and Corpus).
package filterset

import (
	"math"
	"math/bits"
)

// FilterSet is a concrete flat bitset over dense uint32 ordinals in [0, MaxOrd()).
//
// Trailing bits in the final word beyond MaxOrd() are always maintained as zero
// so word-level scans, popcounts, and bitwise operations stay exact without
// per-probe masking.
//
// A nil *FilterSet is valid for read methods and represents an empty set
// (Popcount() == 0, Has(_) == false, NextSet(_) == (0, false)). Retrieval APIs
// treat a nil *FilterSet as unfiltered (accept all documents).
//
// A FilterSet is safe for concurrent read-only access once populated; callers
// must not mutate a FilterSet concurrently with reads.
type FilterSet struct {
	words    []uint64
	popcount int
	maxOrd   uint32
}

// WordLen returns the number of uint64 words needed to cover [0, maxOrd).
func WordLen(maxOrd uint32) int {
	return int((uint64(maxOrd) + 63) >> 6)
}

func trailingMask(maxOrd uint32) uint64 {
	rem := maxOrd & 63
	if rem == 0 {
		return ^uint64(0)
	}
	return (uint64(1) << rem) - 1
}

// New allocates an empty FilterSet covering dense ordinals [0, maxOrd).
// Panics on 32-bit platforms if maxOrd exceeds math.MaxInt.
func New(maxOrd uint32) *FilterSet {
	if uint64(maxOrd) > uint64(math.MaxInt) {
		panic("filterset: maxOrd exceeds platform int limit")
	}
	nWords := WordLen(maxOrd)
	var words []uint64
	if nWords > 0 {
		words = make([]uint64, nWords)
	}
	return &FilterSet{
		words:  words,
		maxOrd: maxOrd,
	}
}

// NewFull allocates a FilterSet with every ordinal in [0, maxOrd) set.
func NewFull(maxOrd uint32) *FilterSet {
	fs := New(maxOrd)
	fs.SetAll()
	return fs
}

// FromWords constructs a FilterSet covering [0, maxOrd) by copying words,
// masking any trailing bits beyond maxOrd, and computing the exact popcount.
func FromWords(maxOrd uint32, words []uint64) *FilterSet {
	fs := New(maxOrd)
	if len(fs.words) == 0 {
		return fs
	}
	copy(fs.words, words)
	fs.Recount()
	return fs
}

// Reset reconfigures fs to an empty set covering [0, maxOrd), reusing the
// backing word slice when capacity suffices (0 allocs/op on warm reuse).
// Panics on 32-bit platforms if maxOrd exceeds math.MaxInt.
func (fs *FilterSet) Reset(maxOrd uint32) {
	if fs == nil {
		return
	}
	if uint64(maxOrd) > uint64(math.MaxInt) {
		panic("filterset: maxOrd exceeds platform int limit")
	}
	nWords := WordLen(maxOrd)
	if cap(fs.words) < nWords {
		fs.words = make([]uint64, nWords)
	} else {
		fs.words = fs.words[:nWords]
		clear(fs.words)
	}
	fs.maxOrd = maxOrd
	fs.popcount = 0
}

// ClearAll clears every bit in fs without changing MaxOrd or reallocating.
func (fs *FilterSet) ClearAll() {
	if fs == nil {
		return
	}
	clear(fs.words)
	fs.popcount = 0
}

// SetAll sets every ordinal in [0, MaxOrd()) without reallocating.
func (fs *FilterSet) SetAll() {
	if fs == nil || fs.maxOrd == 0 {
		return
	}
	words := fs.words
	for i := range words {
		words[i] = ^uint64(0)
	}
	words[len(words)-1] &= trailingMask(fs.maxOrd)
	fs.popcount = int(fs.maxOrd)
}

// MaxOrd returns the exclusive upper bound on ordinals represented by fs.
func (fs *FilterSet) MaxOrd() uint32 {
	if fs == nil {
		return 0
	}
	return fs.maxOrd
}

// Popcount returns the cached number of set ordinals in O(1).
func (fs *FilterSet) Popcount() int {
	if fs == nil {
		return 0
	}
	return fs.popcount
}

// IsEmpty reports whether fs is nil or contains zero set ordinals.
func (fs *FilterSet) IsEmpty() bool {
	return fs == nil || fs.popcount == 0
}

// WordCount returns the number of backing uint64 words.
func (fs *FilterSet) WordCount() int {
	if fs == nil {
		return 0
	}
	return len(fs.words)
}

// Word returns the wordIdx-th 64-ordinal bitmask word, or 0 if out of bounds.
func (fs *FilterSet) Word(wordIdx int) uint64 {
	if fs == nil || uint(wordIdx) >= uint(len(fs.words)) {
		return 0
	}
	return fs.words[wordIdx]
}

// Words returns the backing uint64 slice directly. Callers that mutate the
// returned slice must call Recount before querying Popcount, NextSet, or
// window helpers.
func (fs *FilterSet) Words() []uint64 {
	if fs == nil {
		return nil
	}
	return fs.words
}

// Has reports whether ord is set in fs (one bounds check and one word load).
func (fs *FilterSet) Has(ord uint32) bool {
	if fs == nil || ord >= fs.maxOrd {
		return false
	}
	return (fs.words[ord>>6] & (uint64(1) << (ord & 63))) != 0
}

// HasUint64 reports whether ord (as uint64) is set in fs.
func (fs *FilterSet) HasUint64(ord uint64) bool {
	if fs == nil || ord >= uint64(fs.maxOrd) {
		return false
	}
	return (fs.words[ord>>6] & (uint64(1) << (ord & 63))) != 0
}

// Set sets ord in fs, returning true if ord was newly set. Out-of-range
// ordinals (>= MaxOrd()) are ignored and return false.
func (fs *FilterSet) Set(ord uint32) bool {
	if fs == nil || ord >= fs.maxOrd {
		return false
	}
	wIdx := int(ord >> 6)
	mask := uint64(1) << (ord & 63)
	if fs.words[wIdx]&mask != 0 {
		return false
	}
	fs.words[wIdx] |= mask
	fs.popcount++
	return true
}

// Clear clears ord in fs, returning true if ord was previously set.
func (fs *FilterSet) Clear(ord uint32) bool {
	if fs == nil || ord >= fs.maxOrd {
		return false
	}
	wIdx := int(ord >> 6)
	mask := uint64(1) << (ord & 63)
	if fs.words[wIdx]&mask == 0 {
		return false
	}
	fs.words[wIdx] &^= mask
	fs.popcount--
	return true
}

// SetRange sets all ordinals in [lo, hi) clamped to [0, MaxOrd()), updating
// the cached popcount in word-level steps with zero allocations.
func (fs *FilterSet) SetRange(lo, hi uint32) {
	if fs == nil || lo >= hi || lo >= fs.maxOrd {
		return
	}
	if hi > fs.maxOrd {
		hi = fs.maxOrd
	}
	words := fs.words
	startWord := int(lo >> 6)
	endWord := int((hi - 1) >> 6)
	loMask := ^uint64(0) << (lo & 63)
	hiShift := hi & 63
	hiMask := ^uint64(0)
	if hiShift != 0 {
		hiMask = (uint64(1) << hiShift) - 1
	}
	if startWord == endWord {
		m := loMask & hiMask
		before := words[startWord]
		after := before | m
		words[startWord] = after
		fs.popcount += bits.OnesCount64(after ^ before)
		return
	}
	added := 0
	before := words[startWord]
	after := before | loMask
	words[startWord] = after
	added += bits.OnesCount64(after ^ before)
	for w := startWord + 1; w < endWord; w++ {
		added += 64 - bits.OnesCount64(words[w])
		words[w] = ^uint64(0)
	}
	before = words[endWord]
	after = before | hiMask
	words[endWord] = after
	added += bits.OnesCount64(after ^ before)
	fs.popcount += added
}

// ClearRange clears all ordinals in [lo, hi) clamped to [0, MaxOrd()),
// updating the cached popcount in word-level steps with zero allocations.
func (fs *FilterSet) ClearRange(lo, hi uint32) {
	if fs == nil || lo >= hi || lo >= fs.maxOrd || fs.popcount == 0 {
		return
	}
	if hi > fs.maxOrd {
		hi = fs.maxOrd
	}
	words := fs.words
	startWord := int(lo >> 6)
	endWord := int((hi - 1) >> 6)
	loMask := ^uint64(0) << (lo & 63)
	hiShift := hi & 63
	hiMask := ^uint64(0)
	if hiShift != 0 {
		hiMask = (uint64(1) << hiShift) - 1
	}
	if startWord == endWord {
		m := loMask & hiMask
		before := words[startWord]
		after := before &^ m
		words[startWord] = after
		fs.popcount -= bits.OnesCount64(before ^ after)
		return
	}
	removed := 0
	before := words[startWord]
	after := before &^ loMask
	words[startWord] = after
	removed += bits.OnesCount64(before ^ after)
	for w := startWord + 1; w < endWord; w++ {
		removed += bits.OnesCount64(words[w])
		words[w] = 0
	}
	before = words[endWord]
	after = before &^ hiMask
	words[endWord] = after
	removed += bits.OnesCount64(before ^ after)
	fs.popcount -= removed
}

// Recount masks any trailing bits beyond MaxOrd() and recomputes the cached
// popcount via hardware POPCNT (bits.OnesCount64).
func (fs *FilterSet) Recount() int {
	if fs == nil {
		return 0
	}
	nWords := len(fs.words)
	if nWords == 0 || fs.maxOrd == 0 {
		fs.popcount = 0
		return 0
	}
	fs.words[nWords-1] &= trailingMask(fs.maxOrd)
	n := 0
	for _, w := range fs.words {
		n += bits.OnesCount64(w)
	}
	fs.popcount = n
	return n
}

// NextSet returns the smallest set ordinal >= from, or (0, false) if none exists.
// Uses bits.TrailingZeros64 with zero heap allocations.
func (fs *FilterSet) NextSet(from uint32) (uint32, bool) {
	if fs == nil || fs.popcount == 0 || from >= fs.maxOrd {
		return 0, false
	}
	words := fs.words
	nWords := len(words)
	wIdx := int(from >> 6)
	if wIdx >= nWords {
		return 0, false
	}
	w := words[wIdx] & (^uint64(0) << (from & 63))
	if w != 0 {
		ord := (uint32(wIdx) << 6) + uint32(bits.TrailingZeros64(w))
		if ord < fs.maxOrd {
			return ord, true
		}
		return 0, false
	}
	for wIdx++; wIdx < nWords; wIdx++ {
		if w = words[wIdx]; w != 0 {
			ord := (uint32(wIdx) << 6) + uint32(bits.TrailingZeros64(w))
			if ord < fs.maxOrd {
				return ord, true
			}
			return 0, false
		}
	}
	return 0, false
}

// AnyInWordRange reports whether any word in [startWord, endWord) has at least
// one set bit. Designed for 64-word (4096-doc) window probes with 0 allocs/op.
func (fs *FilterSet) AnyInWordRange(startWord, endWord int) bool {
	if fs == nil || fs.popcount == 0 {
		return false
	}
	words := fs.words
	if startWord < 0 {
		startWord = 0
	}
	if endWord > len(words) {
		endWord = len(words)
	}
	i := startWord
	for ; i+4 <= endWord; i += 4 {
		if (words[i] | words[i+1] | words[i+2] | words[i+3]) != 0 {
			return true
		}
	}
	for ; i < endWord; i++ {
		if words[i] != 0 {
			return true
		}
	}
	return false
}

// AnyInRange reports whether any ordinal in [lo, hi) is set in fs (0 allocs/op).
func (fs *FilterSet) AnyInRange(lo, hi uint32) bool {
	if fs == nil || fs.popcount == 0 || lo >= hi || lo >= fs.maxOrd {
		return false
	}
	if hi > fs.maxOrd {
		hi = fs.maxOrd
	}
	words := fs.words
	startWord := int(lo >> 6)
	endWord := int((hi - 1) >> 6)
	loMask := ^uint64(0) << (lo & 63)
	hiShift := hi & 63
	hiMask := ^uint64(0)
	if hiShift != 0 {
		hiMask = (uint64(1) << hiShift) - 1
	}
	if startWord == endWord {
		return (words[startWord] & loMask & hiMask) != 0
	}
	if (words[startWord] & loMask) != 0 {
		return true
	}
	if fs.AnyInWordRange(startWord+1, endWord) {
		return true
	}
	return (words[endWord] & hiMask) != 0
}

// Clone returns an independent deep copy of fs.
func (fs *FilterSet) Clone() *FilterSet {
	if fs == nil {
		return nil
	}
	cp := New(fs.maxOrd)
	copy(cp.words, fs.words)
	cp.popcount = fs.popcount
	return cp
}

// CopyInto copies fs into dst, reusing dst's backing slice when capacity suffices
// (0 allocs/op on warm reuse).
func (fs *FilterSet) CopyInto(dst *FilterSet) {
	if dst == nil {
		return
	}
	if fs == nil {
		dst.Reset(0)
		return
	}
	nWords := len(fs.words)
	if cap(dst.words) < nWords {
		dst.words = make([]uint64, nWords)
	} else {
		dst.words = dst.words[:nWords]
	}
	copy(dst.words, fs.words)
	dst.maxOrd = fs.maxOrd
	dst.popcount = fs.popcount
}

// AndInto writes the intersection (a & b) into dst without allocating when dst
// has sufficient capacity. Safe when dst aliases a or b.
func AndInto(dst, a, b *FilterSet) {
	if dst == nil {
		return
	}
	if a == nil || b == nil {
		dst.Reset(0)
		return
	}
	maxOrd := a.maxOrd
	if b.maxOrd < maxOrd {
		maxOrd = b.maxOrd
	}
	nWords := WordLen(maxOrd)
	if cap(dst.words) < nWords {
		dst.words = make([]uint64, nWords)
	} else {
		dst.words = dst.words[:nWords]
	}
	dst.maxOrd = maxOrd
	if nWords == 0 || a.popcount == 0 || b.popcount == 0 {
		clear(dst.words)
		dst.popcount = 0
		return
	}
	aw := a.words[:nWords]
	bw := b.words[:nWords]
	dw := dst.words[:nWords]
	pop := 0
	for i := 0; i < nWords; i++ {
		w := aw[i] & bw[i]
		dw[i] = w
		pop += bits.OnesCount64(w)
	}
	if rem := maxOrd & 63; rem != 0 {
		last := dw[nWords-1]
		masked := last & ((uint64(1) << rem) - 1)
		if masked != last {
			pop -= bits.OnesCount64(last ^ masked)
			dw[nWords-1] = masked
		}
	}
	dst.popcount = pop
}

// OrInto writes the union (a | b) into dst without allocating when dst has
// sufficient capacity. Safe when dst aliases a or b.
func OrInto(dst, a, b *FilterSet) {
	if dst == nil {
		return
	}
	if a == nil {
		b.CopyInto(dst)
		return
	}
	if b == nil {
		a.CopyInto(dst)
		return
	}
	maxOrd := a.maxOrd
	if b.maxOrd > maxOrd {
		maxOrd = b.maxOrd
	}
	nWords := WordLen(maxOrd)
	if cap(dst.words) < nWords {
		next := make([]uint64, nWords)
		// Preserve inputs before replacing dst.words in case dst aliases a or b.
		aw := a.words
		bw := b.words
		pop := orWords(next, aw, bw)
		dst.words = next
		dst.maxOrd = maxOrd
		dst.popcount = pop
		return
	}
	aw := a.words
	bw := b.words
	dst.words = dst.words[:nWords]
	pop := orWords(dst.words, aw, bw)
	dst.maxOrd = maxOrd
	dst.popcount = pop
}

func orWords(dst, a, b []uint64) int {
	na, nb := len(a), len(b)
	common := na
	if nb < common {
		common = nb
	}
	pop := 0
	for i := 0; i < common; i++ {
		w := a[i] | b[i]
		dst[i] = w
		pop += bits.OnesCount64(w)
	}
	for i := common; i < na; i++ {
		w := a[i]
		dst[i] = w
		pop += bits.OnesCount64(w)
	}
	for i := common; i < nb; i++ {
		w := b[i]
		dst[i] = w
		pop += bits.OnesCount64(w)
	}
	return pop
}

// AndNotInto writes the set difference (a &^ b) into dst without allocating
// when dst has sufficient capacity. Safe when dst aliases a or b.
func AndNotInto(dst, a, b *FilterSet) {
	if dst == nil {
		return
	}
	if a == nil {
		dst.Reset(0)
		return
	}
	if b == nil || b.popcount == 0 {
		a.CopyInto(dst)
		return
	}
	nWords := len(a.words)
	if cap(dst.words) < nWords {
		next := make([]uint64, nWords)
		pop := andNotWords(next, a.words, b.words)
		dst.words = next
		dst.maxOrd = a.maxOrd
		dst.popcount = pop
		return
	}
	aw := a.words
	bw := b.words
	dst.words = dst.words[:nWords]
	pop := andNotWords(dst.words, aw, bw)
	dst.maxOrd = a.maxOrd
	dst.popcount = pop
}

// AndNotWordsInto writes (a &^ exclude) into dst without allocating when dst
// has sufficient capacity. Intended for masking a FilterSet against a raw
// tombstone bitset in one pass. Safe when dst aliases a.
func AndNotWordsInto(dst, a *FilterSet, exclude []uint64) {
	if dst == nil {
		return
	}
	if a == nil {
		dst.Reset(0)
		return
	}
	if len(exclude) == 0 {
		a.CopyInto(dst)
		return
	}
	nWords := len(a.words)
	if cap(dst.words) < nWords {
		next := make([]uint64, nWords)
		pop := andNotWords(next, a.words, exclude)
		dst.words = next
		dst.maxOrd = a.maxOrd
		dst.popcount = pop
		return
	}
	aw := a.words
	dst.words = dst.words[:nWords]
	pop := andNotWords(dst.words, aw, exclude)
	dst.maxOrd = a.maxOrd
	dst.popcount = pop
}

func andNotWords(dst, a, ex []uint64) int {
	na := len(a)
	common := len(ex)
	if na < common {
		common = na
	}
	pop := 0
	for i := 0; i < common; i++ {
		w := a[i] &^ ex[i]
		dst[i] = w
		pop += bits.OnesCount64(w)
	}
	for i := common; i < na; i++ {
		w := a[i]
		dst[i] = w
		pop += bits.OnesCount64(w)
	}
	return pop
}

// AppendOrdinals appends all set ordinals in strictly ascending order to dst
// using bits.TrailingZeros64 with 0 allocs/op when cap(dst) suffices.
func (fs *FilterSet) AppendOrdinals(dst []uint32) []uint32 {
	if fs == nil || fs.popcount == 0 {
		return dst
	}
	for wIdx, w := range fs.words {
		base := uint32(wIdx) << 6
		for w != 0 {
			ord := base + uint32(bits.TrailingZeros64(w))
			w &= w - 1
			if ord >= fs.maxOrd {
				return dst
			}
			dst = append(dst, ord)
		}
	}
	return dst
}

// AppendLiveOrdinals appends all set ordinals < limit that are NOT set in the
// deleted tombstone bitmap in strictly ascending order, using word-level
// masking with 0 allocs/op when cap(dst) suffices.
func (fs *FilterSet) AppendLiveOrdinals(deleted []uint64, limit uint32, dst []uint32) []uint32 {
	if fs == nil || fs.popcount == 0 || limit == 0 {
		return dst
	}
	if limit > fs.maxOrd {
		limit = fs.maxOrd
	}
	nWords := WordLen(limit)
	if nWords > len(fs.words) {
		nWords = len(fs.words)
	}
	nDel := len(deleted)
	for wIdx := 0; wIdx < nWords; wIdx++ {
		w := fs.words[wIdx]
		if w == 0 {
			continue
		}
		if wIdx < nDel {
			w &^= deleted[wIdx]
		}
		if w == 0 {
			continue
		}
		base := uint32(wIdx) << 6
		for w != 0 {
			ord := base + uint32(bits.TrailingZeros64(w))
			w &= w - 1
			if ord >= limit {
				return dst
			}
			dst = append(dst, ord)
		}
	}
	return dst
}

// Equal reports whether fs and other contain the exact same set of ordinals.
func (fs *FilterSet) Equal(other *FilterSet) bool {
	if fs.Popcount() != other.Popcount() {
		return false
	}
	if fs.Popcount() == 0 {
		return true
	}
	aw, bw := fs.words, other.words
	common := len(aw)
	if len(bw) < common {
		common = len(bw)
	}
	for i := 0; i < common; i++ {
		if aw[i] != bw[i] {
			return false
		}
	}
	for i := common; i < len(aw); i++ {
		if aw[i] != 0 {
			return false
		}
	}
	for i := common; i < len(bw); i++ {
		if bw[i] != 0 {
			return false
		}
	}
	return true
}
