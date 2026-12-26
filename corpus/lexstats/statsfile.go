package lexstats

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"sync"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// OpenOption configures Open and OpenBytes validation and fault-guard behavior.
type OpenOption func(*openConfig)

type openConfig struct {
	checkBaseGen    bool
	expectedBaseGen uint64
	panicOnFault    bool
}

func defaultOpenConfig() openConfig {
	return openConfig{
		panicOnFault: true,
	}
}

// WithExpectedBaseGen requires the opened VLXS0001 sidecar to have
// Header().BaseGen == gen, failing closed with ErrBaseGenMismatch otherwise.
func WithExpectedBaseGen(gen uint64) OpenOption {
	return func(c *openConfig) {
		c.checkBaseGen = true
		c.expectedBaseGen = gen
	}
}

// WithPanicOnFault controls whether Open and VerifyIntegrity execute under a
// region-scoped debug.SetPanicOnFault guard converting in-region OS memory
// faults into ErrFault (default true).
func WithPanicOnFault(enable bool) OpenOption {
	return func(c *openConfig) {
		c.panicOnFault = enable
	}
}

// StatsFile provides concurrent, zero-allocation read-only access to a validated
// memory-mapped (or in-memory) VLXS0001 immutable lexical statistics sidecar.
//
// Concurrency and lifetime:
//   - Immutable after Open/OpenBytes; arbitrary concurrent readers are safe.
//   - Every data-reading method pins the underlying storeio.MmapRegion via a
//     lock-free atomic reference count, so concurrent Close drains in-flight
//     readers before unmapping and post-close reads fail closed safely.
//   - Wrap queries in WithFaultGuard to convert post-open OS memory faults
//     (such as SIGBUS on externally truncated mappings) into ErrFault.
type StatsFile struct {
	closeMu      sync.Mutex
	closed       bool
	region       *storeio.MmapRegion
	unmap        func() error
	raw          []byte
	header       Header
	avgDocLen    float64
	panicOnFault bool

	termCount    uint32
	denseTermIDs bool
	termStats    []byte

	hasTermDict bool
	termDict    []byte
	termBlob    []byte
}

// Open opens path read-only (rejecting symbolic links via O_NOFOLLOW on Unix),
// memory-maps the file, and strictly validates the VLXS0001 header, HeaderXXH64,
// BodyXXH64, 64 KiB section alignment, zero padding, and all section invariants.
func Open(path string, opts ...OpenOption) (*StatsFile, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: empty path", ErrInvalidConfig)
	}
	region, unmap, err := openMmapNoFollow(path)
	if err != nil {
		return nil, err
	}
	return openRegion(region, unmap, opts...)
}

// OpenBytes opens a VLXS0001 image backed by an immutable in-memory byte slice.
// The caller must keep data immutable for the lifetime of the returned StatsFile.
func OpenBytes(data []byte, opts ...OpenOption) (*StatsFile, error) {
	if uint64(len(data)) < HeaderSize {
		return nil, fmt.Errorf("%w: file size %d smaller than header size %d", ErrCorruptStats, len(data), HeaderSize)
	}
	region, err := storeio.NewReadOnlyRegionFromBytes(data)
	if err != nil {
		return nil, mapStoreIOErr(err)
	}
	return openRegion(region, nil, opts...)
}

func openRegion(region *storeio.MmapRegion, unmap func() error, opts ...OpenOption) (*StatsFile, error) {
	cleanup := func() {
		if region != nil {
			_ = region.Close()
		}
		if unmap != nil {
			_ = unmap()
		}
	}
	if region == nil || region.Closed() {
		cleanup()
		return nil, ErrClosed
	}
	if uint64(region.Size()) < HeaderSize {
		cleanup()
		return nil, fmt.Errorf("%w: file size %d smaller than header size %d", ErrCorruptStats, region.Size(), HeaderSize)
	}
	cfg := defaultOpenConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var out *StatsFile
	validate := func() error {
		data := region.Bytes()
		actualSize := uint64(len(data))
		if actualSize < HeaderSize {
			return fmt.Errorf("%w: file size %d smaller than header size %d", ErrCorruptStats, actualSize, HeaderSize)
		}

		hdr, err := decodeHeaderWithLimit(data[:HeaderSize], uint64(math.MaxInt))
		if err != nil {
			return err
		}
		if hdr.FileSize != actualSize {
			return fmt.Errorf("%w: header file_size %d != actual file size %d", ErrCorruptStats, hdr.FileSize, actualSize)
		}

		if actualSize > HeaderSize {
			if unmap != nil {
				madviseSequential(data)
			} else {
				_ = region.MadviseSequential()
			}
		}
		gotBodyHash := computeBodyXXH64(data[HeaderSize:actualSize])
		if gotBodyHash != hdr.BodyXXH64 {
			return fmt.Errorf("%w: %w: body xxh64 got 0x%016x, want 0x%016x",
				ErrCorruptStats, ErrChecksumMismatch, gotBodyHash, hdr.BodyXXH64)
		}

		// Verify header page padding [HeaderSize..SectionAlign), inter-section
		// alignment padding, and trailing alignment padding are all zero.
		if !isAllZero(data[int(HeaderSize):int(SectionAlign)]) {
			return fmt.Errorf("%w: non-zero header page padding", ErrCorruptStats)
		}
		cursor := SectionAlign
		for i := 0; i < SectionCount; i++ {
			sec := hdr.Sections[i]
			if sec.Length == 0 {
				continue
			}
			if sec.Offset > cursor {
				if !isAllZero(data[int(cursor):int(sec.Offset)]) {
					return fmt.Errorf("%w: non-zero padding before section %d", ErrCorruptStats, i)
				}
			}
			cursor = sec.Offset + sec.Length
		}
		if actualSize > cursor {
			if !isAllZero(data[int(cursor):int(actualSize)]) {
				return fmt.Errorf("%w: non-zero trailing file padding", ErrCorruptStats)
			}
		}

		if cfg.checkBaseGen && hdr.BaseGen != cfg.expectedBaseGen {
			return fmt.Errorf("%w: got %d, want %d", ErrBaseGenMismatch, hdr.BaseGen, cfg.expectedBaseGen)
		}

		sf := &StatsFile{
			region:       region,
			unmap:        unmap,
			raw:          data[:actualSize:actualSize],
			header:       hdr,
			avgDocLen:    hdr.AvgDocLen(),
			panicOnFault: cfg.panicOnFault,
		}

		if err := sf.parseSection0(sectionSlice(data, hdr.Sections[SectionTermStats])); err != nil {
			return err
		}
		if err := sf.parseSection1(sectionSlice(data, hdr.Sections[SectionTermDict])); err != nil {
			return err
		}

		out = sf
		return nil
	}

	var err error
	if cfg.panicOnFault {
		err = mapStoreIOErr(storeio.WithPanicOnFaultRegion(region, validate))
	} else {
		err = func() error {
			if !region.Pin() {
				return ErrClosed
			}
			defer region.Unpin()
			return validate()
		}()
	}
	if err != nil {
		cleanup()
		return nil, err
	}
	if out.header.FileSize > SectionAlign {
		if unmap != nil {
			madviseRandom(out.raw)
		} else {
			_ = region.MadviseRandom()
		}
	}
	return out, nil
}

func sectionSlice(data []byte, desc SectionDesc) []byte {
	if desc.Length == 0 {
		return nil
	}
	start := int(desc.Offset)
	end := int(desc.Offset + desc.Length)
	return data[start:end:end]
}

func (s *StatsFile) parseSection0(sec []byte) error {
	if len(sec) == 0 {
		return nil
	}
	if uint64(len(sec)) < termStatsSubHeaderSize {
		return fmt.Errorf("%w: section 0 length %d smaller than sub-header %d",
			ErrCorruptStats, len(sec), termStatsSubHeaderSize)
	}
	termCount := binary.LittleEndian.Uint32(sec[0:4])
	recSize := binary.LittleEndian.Uint32(sec[4:8])
	if !isAllZero(sec[8:32]) {
		return fmt.Errorf("%w: section 0 non-zero reserved sub-header bytes", ErrCorruptStats)
	}
	if uint64(termCount) != s.header.VocabSize || termCount == 0 {
		return fmt.Errorf("%w: section 0 term_count %d != header vocab_size %d",
			ErrCorruptStats, termCount, s.header.VocabSize)
	}
	if recSize != TermStatRecordSize {
		return fmt.Errorf("%w: section 0 record_size %d != %d", ErrCorruptStats, recSize, TermStatRecordSize)
	}
	wantLen, ok := checkedMulAdd64(termStatsSubHeaderSize, uint64(termCount), uint64(TermStatRecordSize))
	if !ok || wantLen != uint64(len(sec)) {
		return fmt.Errorf("%w: section 0 length %d != expected %d", ErrCorruptStats, len(sec), wantLen)
	}

	records := sec[int(termStatsSubHeaderSize):len(sec):len(sec)]
	var (
		prevID   uint32
		maxDF    uint64
		allDense = true
	)
	for i := uint32(0); i < termCount; i++ {
		off := int(i) * int(TermStatRecordSize)
		termID := binary.LittleEndian.Uint32(records[off : off+4])
		res := binary.LittleEndian.Uint32(records[off+4 : off+8])
		df := binary.LittleEndian.Uint64(records[off+8 : off+16])
		if res != 0 {
			return fmt.Errorf("%w: section 0 record[%d] non-zero reserved field 0x%x", ErrCorruptStats, i, res)
		}
		if i > 0 && termID <= prevID {
			return fmt.Errorf("%w: section 0 record[%d] term_id %d not strictly greater than %d",
				ErrCorruptStats, i, termID, prevID)
		}
		prevID = termID
		if termID != i {
			allDense = false
		}
		if df == 0 || df > s.header.LiveDocCount {
			return fmt.Errorf("%w: section 0 record[%d] df %d outside [1, %d]",
				ErrCorruptStats, i, df, s.header.LiveDocCount)
		}
		if df > maxDF {
			maxDF = df
		}
	}
	if maxDF != s.header.MaxDF {
		return fmt.Errorf("%w: section 0 observed max_df %d != header max_df %d", ErrCorruptStats, maxDF, s.header.MaxDF)
	}
	wantDense := (s.header.Flags & FlagDenseTermIDs) != 0
	if wantDense != allDense {
		return fmt.Errorf("%w: FlagDenseTermIDs (%v) inconsistent with section 0 term_ids (dense=%v)",
			ErrCorruptStats, wantDense, allDense)
	}

	s.termCount = termCount
	s.denseTermIDs = allDense
	s.termStats = records
	return nil
}

func (s *StatsFile) parseSection1(sec []byte) error {
	if len(sec) == 0 {
		return nil
	}
	if uint64(len(sec)) < termDictSubHeaderSize {
		return fmt.Errorf("%w: section 1 length %d smaller than sub-header %d",
			ErrCorruptStats, len(sec), termDictSubHeaderSize)
	}
	termCount := binary.LittleEndian.Uint32(sec[0:4])
	entrySize := binary.LittleEndian.Uint32(sec[4:8])
	termBlobLen := binary.LittleEndian.Uint64(sec[8:16])
	if !isAllZero(sec[16:32]) {
		return fmt.Errorf("%w: section 1 non-zero reserved sub-header bytes", ErrCorruptStats)
	}
	if termCount != s.termCount || termCount == 0 {
		return fmt.Errorf("%w: section 1 term_count %d != section 0 term_count %d",
			ErrCorruptStats, termCount, s.termCount)
	}
	if entrySize != termDictEntrySize {
		return fmt.Errorf("%w: section 1 entry_size %d != %d", ErrCorruptStats, entrySize, termDictEntrySize)
	}
	if termBlobLen > math.MaxUint32 {
		return fmt.Errorf("%w: section 1 term_blob_len %d exceeds uint32", ErrTooLarge, termBlobLen)
	}
	dictEnd, ok := checkedMulAdd64(termDictSubHeaderSize, uint64(termCount), uint64(termDictEntrySize))
	if !ok {
		return fmt.Errorf("%w: section 1 dict table size overflow", ErrCorruptStats)
	}
	wantLen, carry := bits.Add64(dictEnd, termBlobLen, 0)
	if carry != 0 || wantLen != uint64(len(sec)) {
		return fmt.Errorf("%w: section 1 length %d != expected %d", ErrCorruptStats, len(sec), wantLen)
	}

	dictBytes := sec[int(termDictSubHeaderSize):int(dictEnd):int(dictEnd)]
	blobBytes := sec[int(dictEnd):len(sec):len(sec)]

	seenWords := (uint64(termCount) + 63) >> 6
	if seenWords > uint64(math.MaxInt)/8 {
		return fmt.Errorf("%w: section 1 bijection bitmap exceeds platform limit", ErrTooLarge)
	}
	seenEntry := make([]uint64, int(seenWords))

	var (
		prevTerm    []byte
		expectedOff uint64
	)
	for i := uint32(0); i < termCount; i++ {
		off := int(i) * int(termDictEntrySize)
		tOff := uint64(binary.LittleEndian.Uint32(dictBytes[off : off+4]))
		tLen := uint64(binary.LittleEndian.Uint32(dictBytes[off+4 : off+8]))
		termID := binary.LittleEndian.Uint32(dictBytes[off+8 : off+12])
		entryIdx := binary.LittleEndian.Uint32(dictBytes[off+12 : off+16])

		if tLen == 0 {
			return fmt.Errorf("%w: section 1 entry[%d] has empty term", ErrCorruptStats, i)
		}
		if tOff != expectedOff {
			return fmt.Errorf("%w: section 1 entry[%d] term_off %d != canonical %d", ErrCorruptStats, i, tOff, expectedOff)
		}
		tEnd, endCarry := bits.Add64(tOff, tLen, 0)
		if endCarry != 0 || tEnd > termBlobLen {
			return fmt.Errorf("%w: section 1 entry[%d] term span [%d, +%d) exceeds blob %d",
				ErrCorruptStats, i, tOff, tLen, termBlobLen)
		}
		termBytes := blobBytes[int(tOff):int(tEnd)]
		if !utf8.Valid(termBytes) {
			return fmt.Errorf("%w: section 1 entry[%d] invalid UTF-8 term", ErrCorruptStats, i)
		}
		if i > 0 && bytes.Compare(prevTerm, termBytes) >= 0 {
			return fmt.Errorf("%w: section 1 terms not strictly lexicographically ordered at entry %d", ErrCorruptStats, i)
		}
		prevTerm = termBytes
		expectedOff = tEnd

		if entryIdx >= termCount {
			return fmt.Errorf("%w: section 1 entry[%d] entry_idx %d >= term_count %d",
				ErrCorruptStats, i, entryIdx, termCount)
		}
		wIdx := int(entryIdx >> 6)
		bit := uint64(1) << (entryIdx & 63)
		if seenEntry[wIdx]&bit != 0 {
			return fmt.Errorf("%w: section 1 duplicate entry_idx %d", ErrCorruptStats, entryIdx)
		}
		seenEntry[wIdx] |= bit

		statOff := int(entryIdx) * int(TermStatRecordSize)
		statTermID := binary.LittleEndian.Uint32(s.termStats[statOff : statOff+4])
		if termID != statTermID {
			return fmt.Errorf("%w: section 1 entry[%d] term_id %d != section 0 record[%d] term_id %d",
				ErrCorruptStats, i, termID, entryIdx, statTermID)
		}
	}
	if expectedOff != termBlobLen {
		return fmt.Errorf("%w: section 1 trailing unreferenced term bytes (%d != %d)",
			ErrCorruptStats, expectedOff, termBlobLen)
	}

	s.hasTermDict = true
	s.termDict = dictBytes
	s.termBlob = blobBytes
	return nil
}

// Close marks s closed, waits for all in-flight pinned readers to finish, and
// unmaps the backing region. Close is idempotent and concurrency-safe.
func (s *StatsFile) Close() error {
	if s == nil {
		return nil
	}
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var errs []error
	// storeio.MmapRegion.Close unconditionally sets pinClosedBit and blocks on
	// drainCh until every in-flight pinned reader calls Unpin before returning
	// (and does not call munmap on NewReadOnlyRegionFromBytes regions). Only
	// after Close drains all active readers do we invoke s.unmap.
	if s.region != nil {
		if err := s.region.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if s.unmap != nil {
		if err := s.unmap(); err != nil {
			errs = append(errs, err)
		}
		s.unmap = nil
	}
	return errors.Join(errs...)
}

// Closed reports whether s is nil or has been closed.
func (s *StatsFile) Closed() bool {
	return s == nil || s.region == nil || s.region.Closed()
}

// Header returns a copy of s's validated VLXS0001 header.
func (s *StatsFile) Header() Header {
	if s == nil {
		return Header{}
	}
	return s.header
}

// BaseGen returns the base corpus generation recorded in s. Zero allocations.
func (s *StatsFile) BaseGen() uint64 {
	if s == nil {
		return 0
	}
	return s.header.BaseGen
}

// DeltaSeq returns the highest applied delta sequence recorded in s. Zero allocations.
func (s *StatsFile) DeltaSeq() uint64 {
	if s == nil {
		return 0
	}
	return s.header.DeltaSeq
}

// LiveDocCount returns the exact live document count N. Zero allocations.
func (s *StatsFile) LiveDocCount() uint64 {
	if s == nil {
		return 0
	}
	return s.header.LiveDocCount
}

// LiveTotalDocLen returns the exact total document token length across live docs.
// Zero allocations.
func (s *StatsFile) LiveTotalDocLen() uint64 {
	if s == nil {
		return 0
	}
	return s.header.LiveTotalDocLen
}

// AvgDocLen returns the exact average document length (0 when LiveDocCount == 0).
// Zero allocations.
func (s *StatsFile) AvgDocLen() float64 {
	if s == nil {
		return 0
	}
	return s.avgDocLen
}

// VocabSize returns the exact count of live terms with DF > 0. Zero allocations.
func (s *StatsFile) VocabSize() uint64 {
	if s == nil {
		return 0
	}
	return s.header.VocabSize
}

// MaxDF returns the maximum document frequency across all live terms. Zero allocations.
func (s *StatsFile) MaxDF() uint64 {
	if s == nil {
		return 0
	}
	return s.header.MaxDF
}

// HasTermDict reports whether Section 1 (UTF-8 string term dictionary) is present.
func (s *StatsFile) HasTermDict() bool {
	return s != nil && s.hasTermDict
}

// IsDenseTermIDs reports whether Section 0 TermIDs are strictly dense [0..VocabSize).
func (s *StatsFile) IsDenseTermIDs() bool {
	return s != nil && s.denseTermIDs
}

// IsPureBase reports whether s represents an unreconciled base corpus snapshot
// (DeltaSeq == 0, ShadowedBaseDocCount == 0, LiveDeltaDocCount == 0, and
// BaseDocCount == LiveDocCount). NewOverlay requires a pure base StatsFile.
func (s *StatsFile) IsPureBase() bool {
	return s != nil &&
		s.header.DeltaSeq == 0 &&
		s.header.ShadowedBaseDocCount == 0 &&
		s.header.LiveDeltaDocCount == 0 &&
		s.header.BaseDocCount == s.header.LiveDocCount
}

// WithFaultGuard runs fn under a region-scoped debug.SetPanicOnFault guard for
// s's mapped address range, converting in-region OS memory faults (SIGBUS on an
// externally truncated file) into ErrFault while re-panicking out-of-region
// faults and ordinary Go panics untouched.
//
// Callers must not invoke Close synchronously inside fn (deadlock hazard).
func (s *StatsFile) WithFaultGuard(fn func() error) error {
	if s == nil || s.region == nil {
		return ErrClosed
	}
	if fn == nil {
		if !s.region.Pin() {
			return ErrClosed
		}
		s.region.Unpin()
		return nil
	}
	return mapStoreIOErr(storeio.WithPanicOnFaultRegion(s.region, fn))
}

// VerifyIntegrity recomputes HeaderXXH64 and BodyXXH64 over the mapped image
// under fault protection (when panicOnFault is enabled).
func (s *StatsFile) VerifyIntegrity() error {
	if s == nil || s.region == nil {
		return ErrClosed
	}
	check := func() error {
		gotHdr := computeHeaderXXH64(s.raw[:HeaderSize])
		if gotHdr != s.header.HeaderXXH64 {
			return fmt.Errorf("%w: %w: header xxh64 got 0x%016x, want 0x%016x",
				ErrCorruptStats, ErrChecksumMismatch, gotHdr, s.header.HeaderXXH64)
		}
		gotBody := computeBodyXXH64(s.raw[HeaderSize:])
		if gotBody != s.header.BodyXXH64 {
			return fmt.Errorf("%w: %w: body xxh64 got 0x%016x, want 0x%016x",
				ErrCorruptStats, ErrChecksumMismatch, gotBody, s.header.BodyXXH64)
		}
		return nil
	}
	if s.panicOnFault {
		return mapStoreIOErr(storeio.WithPanicOnFaultRegion(s.region, check))
	}
	if !s.region.Pin() {
		return ErrClosed
	}
	defer s.region.Unpin()
	return check()
}

// DF returns the exact document frequency of termID (0 if absent or closed).
// Runs in O(1) when FlagDenseTermIDs is set, or O(log VocabSize) otherwise,
// with 0 allocs/op.
func (s *StatsFile) DF(termID uint32) uint64 {
	if s == nil || s.region == nil || s.termCount == 0 {
		return 0
	}
	if !s.region.Pin() {
		return 0
	}
	defer s.region.Unpin()
	return s.dfPinned(termID)
}

func (s *StatsFile) dfPinned(termID uint32) uint64 {
	n := s.termCount
	if n == 0 {
		return 0
	}
	tbl := s.termStats
	if s.denseTermIDs {
		if termID >= n {
			return 0
		}
		off := int(termID) * int(TermStatRecordSize)
		return binary.LittleEndian.Uint64(tbl[off+8 : off+16])
	}
	lo, hi := uint32(0), n
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid) * int(TermStatRecordSize)
		id := binary.LittleEndian.Uint32(tbl[off : off+4])
		if id < termID {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n {
		return 0
	}
	off := int(lo) * int(TermStatRecordSize)
	if binary.LittleEndian.Uint32(tbl[off:off+4]) != termID {
		return 0
	}
	return binary.LittleEndian.Uint64(tbl[off+8 : off+16])
}

// IDF returns the exact smoothed Lucene/BM25 inverse document frequency of
// termID (0 if absent or closed). Runs in O(1) dense / O(log V) sparse with
// 0 allocs/op.
func (s *StatsFile) IDF(termID uint32) float64 {
	if s == nil || s.header.LiveDocCount == 0 {
		return 0
	}
	return IDF(s.DF(termID), s.header.LiveDocCount)
}

// RSJIDF returns the classic Robertson-Sparck Jones IDF of termID (0 if absent
// or closed). Zero allocations.
func (s *StatsFile) RSJIDF(termID uint32) float64 {
	if s == nil || s.header.LiveDocCount == 0 {
		return 0
	}
	return RSJIDF(s.DF(termID), s.header.LiveDocCount)
}

// BM25Score computes the exact Okapi BM25 score for (tf, docLen) on termID
// under parameters (k1, b). Zero allocations.
func (s *StatsFile) BM25Score(tf, docLen, termID uint32, k1, b float64) float64 {
	if s == nil || tf == 0 || s.header.LiveDocCount == 0 {
		return 0
	}
	return BM25(tf, docLen, s.IDF(termID), s.avgDocLen, k1, b)
}

// BM25BoostedScore computes the boost-scaled Okapi BM25 score for (tf, docLen)
// on termID matching internal/tin.bm25One bit-for-bit. Zero allocations.
func (s *StatsFile) BM25BoostedScore(tf, docLen, termID uint32, boost, k1, b float64) float64 {
	if s == nil || tf == 0 || s.header.LiveDocCount == 0 {
		return 0
	}
	return BM25Boosted(tf, docLen, s.IDF(termID), s.avgDocLen, boost, k1, b)
}

// BM25PlusScore computes the exact Lv & Zhai BM25+ score for (tf, docLen) on
// termID under parameters (k1, b, deltaParam). Zero allocations.
func (s *StatsFile) BM25PlusScore(tf, docLen, termID uint32, k1, b, deltaParam float64) float64 {
	if s == nil || tf == 0 || s.header.LiveDocCount == 0 {
		return 0
	}
	return BM25Plus(tf, docLen, s.IDF(termID), s.avgDocLen, k1, b, deltaParam)
}

// BM25ScoreBatch evaluates Okapi BM25 for parallel (tfs, docLens) slices on
// termID into dst (0 allocs/op when cap(dst) >= min(len(tfs), len(docLens))).
func (s *StatsFile) BM25ScoreBatch(tfs, docLens []uint32, termID uint32, k1, b float64, dst []float64) []float64 {
	if s == nil || s.header.LiveDocCount == 0 {
		return BM25Batch(tfs, docLens, 0, 0, k1, b, dst)
	}
	return BM25Batch(tfs, docLens, s.IDF(termID), s.avgDocLen, k1, b, dst)
}

// BM25PlusScoreBatch evaluates BM25+ for parallel (tfs, docLens) slices on
// termID into dst (0 allocs/op when cap(dst) >= min(len(tfs), len(docLens))).
func (s *StatsFile) BM25PlusScoreBatch(tfs, docLens []uint32, termID uint32, k1, b, deltaParam float64, dst []float64) []float64 {
	if s == nil || s.header.LiveDocCount == 0 {
		return BM25PlusBatch(tfs, docLens, 0, 0, k1, b, deltaParam, dst)
	}
	return BM25PlusBatch(tfs, docLens, s.IDF(termID), s.avgDocLen, k1, b, deltaParam, dst)
}

// LookupTermID resolves a UTF-8 term string to its canonical TermID using
// Section 1. Returns (0, false) if Section 1 is absent, term is not present, or
// s is closed. Runs in O(log VocabSize) with 0 allocs/op.
func (s *StatsFile) LookupTermID(term string) (uint32, bool) {
	if s == nil || s.region == nil || !s.hasTermDict || term == "" {
		return 0, false
	}
	if !s.region.Pin() {
		return 0, false
	}
	defer s.region.Unpin()
	termID, _, ok := s.lookupTermPinned(term)
	return termID, ok
}

func (s *StatsFile) lookupTermPinned(term string) (termID uint32, entryIdx uint32, ok bool) {
	n := s.termCount
	if !s.hasTermDict || n == 0 || term == "" {
		return 0, 0, false
	}
	dict := s.termDict
	blob := s.termBlob
	lo, hi := uint32(0), n
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid) * int(termDictEntrySize)
		tOff := int(binary.LittleEndian.Uint32(dict[off : off+4]))
		tLen := int(binary.LittleEndian.Uint32(dict[off+4 : off+8]))
		if compareBytesString(blob[tOff:tOff+tLen], term) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n {
		return 0, 0, false
	}
	off := int(lo) * int(termDictEntrySize)
	tOff := int(binary.LittleEndian.Uint32(dict[off : off+4]))
	tLen := int(binary.LittleEndian.Uint32(dict[off+4 : off+8]))
	if compareBytesString(blob[tOff:tOff+tLen], term) != 0 {
		return 0, 0, false
	}
	return binary.LittleEndian.Uint32(dict[off+8 : off+12]),
		binary.LittleEndian.Uint32(dict[off+12 : off+16]),
		true
}

func (s *StatsFile) lookupTermPinnedBytes(term []byte) (termID uint32, entryIdx uint32, ok bool) {
	n := s.termCount
	if !s.hasTermDict || n == 0 || len(term) == 0 {
		return 0, 0, false
	}
	dict := s.termDict
	blob := s.termBlob
	lo, hi := uint32(0), n
	for lo < hi {
		mid := lo + (hi-lo)/2
		off := int(mid) * int(termDictEntrySize)
		tOff := int(binary.LittleEndian.Uint32(dict[off : off+4]))
		tLen := int(binary.LittleEndian.Uint32(dict[off+4 : off+8]))
		if bytes.Compare(blob[tOff:tOff+tLen], term) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n {
		return 0, 0, false
	}
	off := int(lo) * int(termDictEntrySize)
	tOff := int(binary.LittleEndian.Uint32(dict[off : off+4]))
	tLen := int(binary.LittleEndian.Uint32(dict[off+4 : off+8]))
	if !bytes.Equal(blob[tOff:tOff+tLen], term) {
		return 0, 0, false
	}
	return binary.LittleEndian.Uint32(dict[off+8 : off+12]),
		binary.LittleEndian.Uint32(dict[off+12 : off+16]),
		true
}

// DFByTerm returns the exact document frequency of UTF-8 term string (0 if
// absent, no string dictionary, or closed). Runs in O(log VocabSize) with
// 0 allocs/op.
func (s *StatsFile) DFByTerm(term string) uint64 {
	if s == nil || s.region == nil || !s.hasTermDict || term == "" {
		return 0
	}
	if !s.region.Pin() {
		return 0
	}
	defer s.region.Unpin()
	_, entryIdx, ok := s.lookupTermPinned(term)
	if !ok {
		return 0
	}
	off := int(entryIdx) * int(TermStatRecordSize)
	return binary.LittleEndian.Uint64(s.termStats[off+8 : off+16])
}

// IDFByTerm returns the exact smoothed Lucene/BM25 IDF of UTF-8 term string.
// Runs in O(log VocabSize) with 0 allocs/op.
func (s *StatsFile) IDFByTerm(term string) float64 {
	if s == nil || s.header.LiveDocCount == 0 {
		return 0
	}
	return IDF(s.DFByTerm(term), s.header.LiveDocCount)
}

// BM25ScoreByTerm computes the exact Okapi BM25 score for (tf, docLen) on
// UTF-8 term string. Runs in O(log VocabSize) with 0 allocs/op.
func (s *StatsFile) BM25ScoreByTerm(tf, docLen uint32, term string, k1, b float64) float64 {
	if s == nil || tf == 0 || s.header.LiveDocCount == 0 {
		return 0
	}
	return BM25(tf, docLen, s.IDFByTerm(term), s.avgDocLen, k1, b)
}

// BM25PlusScoreByTerm computes the exact BM25+ score for (tf, docLen) on UTF-8
// term string. Runs in O(log VocabSize) with 0 allocs/op.
func (s *StatsFile) BM25PlusScoreByTerm(tf, docLen uint32, term string, k1, b, deltaParam float64) float64 {
	if s == nil || tf == 0 || s.header.LiveDocCount == 0 {
		return 0
	}
	return BM25Plus(tf, docLen, s.IDFByTerm(term), s.avgDocLen, k1, b, deltaParam)
}

// BM25ScoreBatchByTerm evaluates Okapi BM25 for parallel (tfs, docLens) slices
// on UTF-8 term string into dst (0 allocs/op when cap(dst) suffices).
func (s *StatsFile) BM25ScoreBatchByTerm(tfs, docLens []uint32, term string, k1, b float64, dst []float64) []float64 {
	if s == nil || s.header.LiveDocCount == 0 {
		return BM25Batch(tfs, docLens, 0, 0, k1, b, dst)
	}
	return BM25Batch(tfs, docLens, s.IDFByTerm(term), s.avgDocLen, k1, b, dst)
}

// TermStatAt returns the idx-th sorted (TermID, DF) entry in Section 0.
// Zero allocations.
func (s *StatsFile) TermStatAt(idx uint32) (termID uint32, df uint64, ok bool) {
	if s == nil || s.region == nil || idx >= s.termCount {
		return 0, 0, false
	}
	if !s.region.Pin() {
		return 0, 0, false
	}
	defer s.region.Unpin()
	return s.termStatAtPinned(idx)
}

func (s *StatsFile) termStatAtPinned(idx uint32) (termID uint32, df uint64, ok bool) {
	if idx >= s.termCount {
		return 0, 0, false
	}
	off := int(idx) * int(TermStatRecordSize)
	return binary.LittleEndian.Uint32(s.termStats[off : off+4]),
		binary.LittleEndian.Uint64(s.termStats[off+8 : off+16]),
		true
}

// TermAt returns the idx-th lexicographically sorted (term, termID, df) entry
// from Section 1. The returned term byte slice is a zero-copy 3-index read-only
// subslice (cap == len) valid only while s remains open. Zero allocations.
func (s *StatsFile) TermAt(idx uint32) (term []byte, termID uint32, df uint64, ok bool) {
	if s == nil || s.region == nil || !s.hasTermDict || idx >= s.termCount {
		return nil, 0, 0, false
	}
	if !s.region.Pin() {
		return nil, 0, 0, false
	}
	defer s.region.Unpin()
	off := int(idx) * int(termDictEntrySize)
	tOff := int(binary.LittleEndian.Uint32(s.termDict[off : off+4]))
	tLen := int(binary.LittleEndian.Uint32(s.termDict[off+4 : off+8]))
	termID = binary.LittleEndian.Uint32(s.termDict[off+8 : off+12])
	entryIdx := int(binary.LittleEndian.Uint32(s.termDict[off+12 : off+16]))
	statOff := entryIdx * int(TermStatRecordSize)
	df = binary.LittleEndian.Uint64(s.termStats[statOff+8 : statOff+16])
	tEnd := tOff + tLen
	return s.termBlob[tOff:tEnd:tEnd], termID, df, true
}

// ForEachTermStat iterates all Section 0 (termID, df) entries in strictly
// ascending TermID order until exhausted or fn returns false.
// Callers must not invoke Close synchronously inside fn (deadlock hazard).
// Zero allocations.
func (s *StatsFile) ForEachTermStat(fn func(termID uint32, df uint64) bool) {
	if fn == nil || s == nil || s.region == nil || s.termCount == 0 {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	s.forEachTermStatPinned(fn)
}

func (s *StatsFile) forEachTermStatPinned(fn func(termID uint32, df uint64) bool) {
	for i := uint32(0); i < s.termCount; i++ {
		off := int(i) * int(TermStatRecordSize)
		id := binary.LittleEndian.Uint32(s.termStats[off : off+4])
		df := binary.LittleEndian.Uint64(s.termStats[off+8 : off+16])
		if !fn(id, df) {
			return
		}
	}
}

// ForEachTerm iterates all Section 1 (term, termID, df) entries in strictly
// ascending lexicographic UTF-8 term order until exhausted or fn returns false.
// Callers must not retain term beyond s's open lifetime or invoke Close
// synchronously inside fn (deadlock hazard). Zero allocations.
func (s *StatsFile) ForEachTerm(fn func(term []byte, termID uint32, df uint64) bool) {
	if fn == nil || s == nil || s.region == nil || !s.hasTermDict || s.termCount == 0 {
		return
	}
	if !s.region.Pin() {
		return
	}
	defer s.region.Unpin()
	s.forEachTermPinned(fn)
}

func (s *StatsFile) forEachTermPinned(fn func(term []byte, termID uint32, df uint64) bool) {
	if !s.hasTermDict {
		return
	}
	for i := uint32(0); i < s.termCount; i++ {
		off := int(i) * int(termDictEntrySize)
		tOff := int(binary.LittleEndian.Uint32(s.termDict[off : off+4]))
		tLen := int(binary.LittleEndian.Uint32(s.termDict[off+4 : off+8]))
		termID := binary.LittleEndian.Uint32(s.termDict[off+8 : off+12])
		entryIdx := int(binary.LittleEndian.Uint32(s.termDict[off+12 : off+16]))
		statOff := entryIdx * int(TermStatRecordSize)
		df := binary.LittleEndian.Uint64(s.termStats[statOff+8 : statOff+16])
		tEnd := tOff + tLen
		if !fn(s.termBlob[tOff:tEnd:tEnd], termID, df) {
			return
		}
	}
}

func mapStoreIOErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrFault) || errors.Is(err, ErrClosed) ||
		errors.Is(err, ErrTooLarge) || errors.Is(err, ErrCorruptStats) {
		return err
	}
	switch {
	case errors.Is(err, storeio.ErrTooLarge):
		return fmt.Errorf("%w: %w", ErrTooLarge, err)
	case errors.Is(err, storeio.ErrSealedClosed):
		return fmt.Errorf("%w: %w", ErrClosed, err)
	case errors.Is(err, storeio.ErrMappedFault):
		return fmt.Errorf("%w: %w", ErrFault, err)
	case errors.Is(err, storeio.ErrSealedCorrupt):
		return fmt.Errorf("%w: %w", ErrCorruptStats, err)
	default:
		return err
	}
}
