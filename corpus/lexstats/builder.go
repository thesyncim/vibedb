package lexstats

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// TempPrefix marks temporary staging files created by Builder.WriteFile prior
// to atomic publication and swept by SweepOrphanTemps.
const TempPrefix = ".tmp-vlxs-"

// syncDirFunc defaults to syncDir and is overridden only in white-box tests to
// exercise ErrDurabilityUnknown error paths deterministically.
var syncDirFunc = syncDir

const (
	termModeUnset uint8 = iota
	termModeStringAutoID
	termModeNumericOnly
	termModeExplicitIDAndString
)

// BuilderConfig configures an immutable VLXS0001 lexical statistics sidecar.
type BuilderConfig struct {
	// BaseGen is the base corpus generation associated with these stats.
	BaseGen uint64
	// DeltaSeq is the highest applied delta sequence number (0 if base-only).
	DeltaSeq uint64
	// LiveDocCount is the exact live document count (N) in the corpus.
	LiveDocCount uint64
	// LiveTotalDocLen is the exact sum of document token lengths across live docs.
	LiveTotalDocLen uint64

	// Optional provenance counts. If all three are zero and LiveDocCount > 0,
	// Builder defaults BaseDocCount = LiveDocCount (ShadowedBaseDocCount = 0,
	// LiveDeltaDocCount = 0). If any is non-zero, Builder enforces:
	//   ShadowedBaseDocCount <= BaseDocCount
	//   (BaseDocCount - ShadowedBaseDocCount) + LiveDeltaDocCount == LiveDocCount
	BaseDocCount         uint64
	ShadowedBaseDocCount uint64
	LiveDeltaDocCount    uint64
}

// Validate checks that c defines consistent corpus-level lexical statistics.
func (c BuilderConfig) Validate() error {
	if c.LiveDocCount == 0 && c.LiveTotalDocLen != 0 {
		return fmt.Errorf("%w: non-zero live_total_doc_len %d with zero live_doc_count",
			ErrInvalidStats, c.LiveTotalDocLen)
	}
	baseDocs, shadowedBase, liveDelta := c.resolvedProvenance()
	if shadowedBase > baseDocs {
		return fmt.Errorf("%w: shadowed_base_doc_count %d exceeds base_doc_count %d",
			ErrInvalidStats, shadowedBase, baseDocs)
	}
	surviving := baseDocs - shadowedBase
	gotLive, carry := bits.Add64(surviving, liveDelta, 0)
	if carry != 0 || gotLive != c.LiveDocCount {
		return fmt.Errorf("%w: provenance (%d - %d + %d) != live_doc_count %d",
			ErrInvalidStats, baseDocs, shadowedBase, liveDelta, c.LiveDocCount)
	}
	return nil
}

func (c BuilderConfig) resolvedProvenance() (baseDocs, shadowedBase, liveDelta uint64) {
	if c.BaseDocCount == 0 && c.ShadowedBaseDocCount == 0 && c.LiveDeltaDocCount == 0 {
		return c.LiveDocCount, 0, 0
	}
	return c.BaseDocCount, c.ShadowedBaseDocCount, c.LiveDeltaDocCount
}

type builderEntry struct {
	termID uint32
	term   string
	df     uint64
}

// Builder accumulates validated per-term document frequencies for a corpus
// generation and serializes a canonical, 64 KiB-aligned, XXH64-checksummed
// VLXS0001 sidecar in memory or atomically to disk.
//
// Builder supports three mutually exclusive term-insertion modes (mixing modes
// within one Builder fails with ErrInvalidStats):
//   - AddTerm(term, df): assigns canonical dense TermIDs [0..VocabSize) in
//     lexicographic UTF-8 term order (O(1) DF/IDF lookup by TermID + O(log V)
//     lookup by string term).
//   - AddTermID(termID, df): numeric-only table without a string dictionary
//     (O(1) when dense 0..VocabSize-1, O(log V) otherwise).
//   - AddTermWithID(termID, term, df): explicit caller-assigned TermID paired
//     with UTF-8 string term.
type Builder struct {
	cfg            BuilderConfig
	mode           uint8
	entries        []builderEntry
	seenTerms      bytemap.Set
	seenIDs        map[uint32]struct{}
	totalTermBytes uint64
	maxDF          uint64
}

// NewBuilder validates cfg and returns an empty VLXS0001 Builder.
func NewBuilder(cfg BuilderConfig) (*Builder, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Builder{
		cfg:     cfg,
		seenIDs: make(map[uint32]struct{}),
	}, nil
}

// Reserve pre-sizes internal builder tables for n expected terms to avoid
// incremental slice and hash-table growth during bulk inserts.
func (b *Builder) Reserve(n int) {
	if b == nil || n <= 0 {
		return
	}
	if cap(b.entries) < n {
		grown := make([]builderEntry, len(b.entries), n)
		copy(grown, b.entries)
		b.entries = grown
	}
	b.seenTerms.Reserve(n)
}

// AddTerm records a live UTF-8 term and its exact document frequency (1 <= df <= LiveDocCount).
// Dense TermIDs [0..VocabSize) are assigned deterministically in lexicographic
// UTF-8 term order at build time.
func (b *Builder) AddTerm(term string, df uint64) error {
	if b == nil {
		return fmt.Errorf("%w: nil builder", ErrInvalidConfig)
	}
	if b.mode != termModeUnset && b.mode != termModeStringAutoID {
		return fmt.Errorf("%w: cannot mix AddTerm with numeric or explicit-ID term modes", ErrInvalidStats)
	}
	if err := b.validateTermString(term); err != nil {
		return err
	}
	if err := b.validateDF(df, term); err != nil {
		return err
	}
	if b.seenTerms.HasString(term) {
		return fmt.Errorf("%w: duplicate term %q", ErrInvalidStats, term)
	}
	if err := b.checkAddCapacity(uint64(len(term))); err != nil {
		return err
	}
	b.mode = termModeStringAutoID
	b.seenTerms.AddString(term)
	b.entries = append(b.entries, builderEntry{term: term, df: df})
	b.totalTermBytes += uint64(len(term))
	if df > b.maxDF {
		b.maxDF = df
	}
	return nil
}

// AddTermID records a numeric termID and its exact document frequency
// (1 <= df <= LiveDocCount) without a string dictionary.
func (b *Builder) AddTermID(termID uint32, df uint64) error {
	if b == nil {
		return fmt.Errorf("%w: nil builder", ErrInvalidConfig)
	}
	if b.mode != termModeUnset && b.mode != termModeNumericOnly {
		return fmt.Errorf("%w: cannot mix AddTermID with string term modes", ErrInvalidStats)
	}
	if err := b.validateDF(df, ""); err != nil {
		return err
	}
	if _, dup := b.seenIDs[termID]; dup {
		return fmt.Errorf("%w: duplicate term_id %d", ErrInvalidStats, termID)
	}
	if err := b.checkAddCapacity(0); err != nil {
		return err
	}
	b.mode = termModeNumericOnly
	b.seenIDs[termID] = struct{}{}
	b.entries = append(b.entries, builderEntry{termID: termID, df: df})
	if df > b.maxDF {
		b.maxDF = df
	}
	return nil
}

// AddTermWithID records an explicit (termID, term) pair and its exact document
// frequency (1 <= df <= LiveDocCount). Both termID and term must be unique.
func (b *Builder) AddTermWithID(termID uint32, term string, df uint64) error {
	if b == nil {
		return fmt.Errorf("%w: nil builder", ErrInvalidConfig)
	}
	if b.mode != termModeUnset && b.mode != termModeExplicitIDAndString {
		return fmt.Errorf("%w: cannot mix AddTermWithID with other term modes", ErrInvalidStats)
	}
	if err := b.validateTermString(term); err != nil {
		return err
	}
	if err := b.validateDF(df, term); err != nil {
		return err
	}
	if _, dup := b.seenIDs[termID]; dup {
		return fmt.Errorf("%w: duplicate term_id %d", ErrInvalidStats, termID)
	}
	if b.seenTerms.HasString(term) {
		return fmt.Errorf("%w: duplicate term %q", ErrInvalidStats, term)
	}
	if err := b.checkAddCapacity(uint64(len(term))); err != nil {
		return err
	}
	b.mode = termModeExplicitIDAndString
	b.seenIDs[termID] = struct{}{}
	b.seenTerms.AddString(term)
	b.entries = append(b.entries, builderEntry{termID: termID, term: term, df: df})
	b.totalTermBytes += uint64(len(term))
	if df > b.maxDF {
		b.maxDF = df
	}
	return nil
}

func (b *Builder) validateTermString(term string) error {
	if term == "" {
		return fmt.Errorf("%w: term must be non-empty", ErrInvalidStats)
	}
	if !utf8.ValidString(term) {
		return fmt.Errorf("%w: term contains invalid UTF-8", ErrInvalidStats)
	}
	return nil
}

func (b *Builder) validateDF(df uint64, term string) error {
	if df == 0 {
		if term != "" {
			return fmt.Errorf("%w: term %q df must be >= 1", ErrInvalidStats, term)
		}
		return fmt.Errorf("%w: term df must be >= 1", ErrInvalidStats)
	}
	if df > b.cfg.LiveDocCount {
		if term != "" {
			return fmt.Errorf("%w: term %q df %d exceeds live_doc_count %d",
				ErrInvalidStats, term, df, b.cfg.LiveDocCount)
		}
		return fmt.Errorf("%w: term df %d exceeds live_doc_count %d",
			ErrInvalidStats, df, b.cfg.LiveDocCount)
	}
	return nil
}

func (b *Builder) checkAddCapacity(extraTermBytes uint64) error {
	if uint64(len(b.entries)) >= math.MaxUint32 {
		return fmt.Errorf("%w: vocabulary size exceeds uint32", ErrTooLarge)
	}
	nextBytes, carry := bits.Add64(b.totalTermBytes, extraTermBytes, 0)
	if carry != 0 || nextBytes > math.MaxUint32 {
		return fmt.Errorf("%w: total term bytes %d exceeds uint32", ErrTooLarge, nextBytes)
	}
	return nil
}

// VocabSize returns the number of live terms currently accumulated in b.
func (b *Builder) VocabSize() uint64 {
	if b == nil {
		return 0
	}
	return uint64(len(b.entries))
}

// BuildBytes serializes the accumulated statistics into a canonical 64 KiB-aligned
// VLXS0001 byte image along with its manifest-compatible Summary. BuildBytes
// does not mutate b's logical state and may be called repeatedly.
func (b *Builder) BuildBytes() ([]byte, Summary, error) {
	if b == nil {
		return nil, Summary{}, fmt.Errorf("%w: nil builder", ErrInvalidConfig)
	}
	return b.encodeWithLimit(uint64(math.MaxInt))
}

// Build serializes b into a canonical VLXS0001 in-memory image and returns a
// validated, immutable, zero-allocation *StatsFile reader.
func (b *Builder) Build() (*StatsFile, error) {
	raw, _, err := b.BuildBytes()
	if err != nil {
		return nil, err
	}
	return OpenBytes(raw)
}

// WriteFile atomically publishes the canonical VLXS0001 sidecar to path using
// an exclusive temporary file (O_CREATE|O_EXCL, 0600), fsync, hard-link
// publication (os.Link, failing closed with os.ErrExist rather than clobbering
// an existing immutable sidecar), temp unlink, and parent directory fsync.
//
// Any failure prior to os.Link removes the temporary file without leaving
// partial output at path. If the trailing parent directory fsync fails after
// publication succeeds, WriteFile returns the populated Summary along with an
// error wrapping ErrDurabilityUnknown.
func (b *Builder) WriteFile(path string) (Summary, error) {
	if b == nil {
		return Summary{}, fmt.Errorf("%w: nil builder", ErrInvalidConfig)
	}
	if path == "" {
		return Summary{}, fmt.Errorf("%w: empty path", ErrInvalidConfig)
	}

	raw, summary, err := b.BuildBytes()
	if err != nil {
		return Summary{}, err
	}

	dir := filepath.Dir(path)
	tmpPath, tmp, err := createExclusiveTemp(dir)
	if err != nil {
		return Summary{}, err
	}
	tmpClosed := false
	defer func() {
		if !tmpClosed {
			_ = tmp.Close()
		}
		_ = os.Remove(tmpPath)
	}()

	if err := writeAll(tmp, raw); err != nil {
		return Summary{}, fmt.Errorf("lexstats: write temp file %q: %w", tmpPath, err)
	}
	if err := tmp.Sync(); err != nil {
		return Summary{}, fmt.Errorf("lexstats: fsync temp file %q: %w", tmpPath, err)
	}
	tmpClosed = true
	if err := tmp.Close(); err != nil {
		return Summary{}, fmt.Errorf("lexstats: close temp file %q: %w", tmpPath, err)
	}

	if err := os.Link(tmpPath, path); err != nil {
		return Summary{}, fmt.Errorf("lexstats: publish immutable sidecar %q: %w", path, err)
	}
	_ = os.Remove(tmpPath)

	if err := syncDirFunc(dir); err != nil {
		return summary, fmt.Errorf("%w: %q: %w", ErrDurabilityUnknown, path, err)
	}
	return summary, nil
}

// SweepOrphanTemps removes orphaned regular temporary staging files matching
// TempPrefix inside dir (left behind by a crash prior to publication) without
// following symlinks or touching directories, then fsyncs dir if any files
// were removed.
//
// Callers must not invoke SweepOrphanTemps concurrently with an active
// Builder.WriteFile targeting dir.
func SweepOrphanTemps(dir string) (int, error) {
	if dir == "" {
		return 0, fmt.Errorf("%w: empty directory", ErrInvalidConfig)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, fmt.Errorf("lexstats: read dir %q for orphan sweep: %w", dir, err)
	}
	removed := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, TempPrefix) {
			continue
		}
		full := filepath.Join(dir, name)
		info, lerr := os.Lstat(full)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				continue
			}
			return removed, fmt.Errorf("lexstats: lstat temp file %q: %w", full, lerr)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			continue
		}
		if err := os.Remove(full); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return removed, fmt.Errorf("lexstats: remove orphaned temp %q: %w", full, err)
		}
		removed++
	}
	if removed > 0 {
		if err := syncDirFunc(dir); err != nil {
			return removed, fmt.Errorf("lexstats: fsync dir %q after orphan sweep: %w", dir, err)
		}
	}
	return removed, nil
}

func (b *Builder) encodeWithLimit(maxBytes uint64) ([]byte, Summary, error) {
	if err := b.cfg.Validate(); err != nil {
		return nil, Summary{}, err
	}

	nTerms := len(b.entries)
	var (
		sec0Len      uint64
		sec1TableEnd uint64
		sec1Len      uint64
		denseIDs     bool
		hasDict      bool
		sortedByID   []builderEntry
	)

	if nTerms > 0 {
		sortedByID = make([]builderEntry, nTerms)
		copy(sortedByID, b.entries)

		switch b.mode {
		case termModeStringAutoID:
			slices.SortFunc(sortedByID, func(a, c builderEntry) int {
				if a.term < c.term {
					return -1
				}
				if a.term > c.term {
					return 1
				}
				return 0
			})
			for i := range sortedByID {
				sortedByID[i].termID = uint32(i)
			}
			denseIDs = true
			hasDict = true
		case termModeNumericOnly:
			slices.SortFunc(sortedByID, func(a, c builderEntry) int {
				if a.termID < c.termID {
					return -1
				}
				if a.termID > c.termID {
					return 1
				}
				return 0
			})
			denseIDs = true
			for i, e := range sortedByID {
				if e.termID != uint32(i) {
					denseIDs = false
					break
				}
			}
			hasDict = false
		case termModeExplicitIDAndString:
			slices.SortFunc(sortedByID, func(a, c builderEntry) int {
				if a.termID < c.termID {
					return -1
				}
				if a.termID > c.termID {
					return 1
				}
				return 0
			})
			denseIDs = true
			for i, e := range sortedByID {
				if e.termID != uint32(i) {
					denseIDs = false
					break
				}
			}
			hasDict = true
		}

		var ok bool
		sec0Len, ok = checkedMulAdd64(termStatsSubHeaderSize, uint64(nTerms), uint64(TermStatRecordSize))
		if !ok || sec0Len > maxBytes {
			return nil, Summary{}, fmt.Errorf("%w: section 0 size exceeds platform limit", ErrTooLarge)
		}
		if hasDict {
			sec1TableEnd, ok = checkedMulAdd64(termDictSubHeaderSize, uint64(nTerms), uint64(termDictEntrySize))
			if !ok {
				return nil, Summary{}, fmt.Errorf("%w: section 1 table size overflow", ErrTooLarge)
			}
			var carry uint64
			sec1Len, carry = bits.Add64(sec1TableEnd, b.totalTermBytes, 0)
			if carry != 0 || sec1Len > maxBytes {
				return nil, Summary{}, fmt.Errorf("%w: section 1 size exceeds platform limit", ErrTooLarge)
			}
		}
	}

	baseDocs, shadowedBase, liveDelta := b.cfg.resolvedProvenance()
	avgDocLen := AvgDocLenFrom(b.cfg.LiveTotalDocLen, b.cfg.LiveDocCount)

	var hdr Header
	hdr.Magic = magicBytes
	hdr.Version = FormatVersion
	hdr.BaseGen = b.cfg.BaseGen
	hdr.DeltaSeq = b.cfg.DeltaSeq
	hdr.LiveDocCount = b.cfg.LiveDocCount
	hdr.LiveTotalDocLen = b.cfg.LiveTotalDocLen
	hdr.VocabSize = uint64(nTerms)
	hdr.BaseDocCount = baseDocs
	hdr.ShadowedBaseDocCount = shadowedBase
	hdr.LiveDeltaDocCount = liveDelta
	hdr.AvgDocLenBits = math.Float64bits(avgDocLen)
	hdr.MaxDF = b.maxDF
	if denseIDs {
		hdr.Flags |= FlagDenseTermIDs
	}

	secLens := [SectionCount]uint64{sec0Len, sec1Len}
	cursor := SectionAlign
	for i := 0; i < SectionCount; i++ {
		if secLens[i] == 0 {
			continue
		}
		aligned, ok := align64KiB(cursor)
		if !ok {
			return nil, Summary{}, fmt.Errorf("%w: section %d alignment overflow", ErrTooLarge, i)
		}
		end, carry := bits.Add64(aligned, secLens[i], 0)
		if carry != 0 || end > maxBytes {
			return nil, Summary{}, fmt.Errorf("%w: section %d exceeds platform size limit", ErrTooLarge, i)
		}
		hdr.Sections[i] = SectionDesc{
			Offset: aligned,
			Length: secLens[i],
		}
		hdr.Flags |= uint32(1) << i
		cursor = end
	}

	totalSize, ok := align64KiB(cursor)
	if !ok || totalSize > maxBytes {
		return nil, Summary{}, fmt.Errorf("%w: total file size %d exceeds platform limit %d", ErrTooLarge, totalSize, maxBytes)
	}
	hdr.FileSize = totalSize

	// Single allocation; write Section 0 and Section 1 directly into out.
	out := make([]byte, int(totalSize))
	if sec0Len > 0 {
		sec0 := out[int(hdr.Sections[SectionTermStats].Offset) : int(hdr.Sections[SectionTermStats].Offset)+int(sec0Len)]
		binary.LittleEndian.PutUint32(sec0[0:4], uint32(nTerms))
		binary.LittleEndian.PutUint32(sec0[4:8], TermStatRecordSize)
		pos := int(termStatsSubHeaderSize)
		for _, e := range sortedByID {
			binary.LittleEndian.PutUint32(sec0[pos:pos+4], e.termID)
			binary.LittleEndian.PutUint32(sec0[pos+4:pos+8], 0)
			binary.LittleEndian.PutUint64(sec0[pos+8:pos+16], e.df)
			pos += int(TermStatRecordSize)
		}
	}
	if sec1Len > 0 {
		sec1 := out[int(hdr.Sections[SectionTermDict].Offset) : int(hdr.Sections[SectionTermDict].Offset)+int(sec1Len)]
		binary.LittleEndian.PutUint32(sec1[0:4], uint32(nTerms))
		binary.LittleEndian.PutUint32(sec1[4:8], termDictEntrySize)
		binary.LittleEndian.PutUint64(sec1[8:16], b.totalTermBytes)
		ePos := int(termDictSubHeaderSize)
		blobBase := int(sec1TableEnd)
		var termOff uint32
		if b.mode == termModeStringAutoID {
			for i, e := range sortedByID {
				tLen := uint32(len(e.term))
				binary.LittleEndian.PutUint32(sec1[ePos:ePos+4], termOff)
				binary.LittleEndian.PutUint32(sec1[ePos+4:ePos+8], tLen)
				binary.LittleEndian.PutUint32(sec1[ePos+8:ePos+12], e.termID)
				binary.LittleEndian.PutUint32(sec1[ePos+12:ePos+16], uint32(i))
				ePos += int(termDictEntrySize)
				copy(sec1[blobBase+int(termOff):blobBase+int(termOff)+int(tLen)], e.term)
				termOff += tLen
			}
		} else {
			order := make([]uint32, nTerms)
			for i := range order {
				order[i] = uint32(i)
			}
			slices.SortFunc(order, func(a, c uint32) int {
				ta, tc := sortedByID[a].term, sortedByID[c].term
				if ta < tc {
					return -1
				}
				if ta > tc {
					return 1
				}
				return 0
			})
			for _, idx := range order {
				e := sortedByID[idx]
				tLen := uint32(len(e.term))
				binary.LittleEndian.PutUint32(sec1[ePos:ePos+4], termOff)
				binary.LittleEndian.PutUint32(sec1[ePos+4:ePos+8], tLen)
				binary.LittleEndian.PutUint32(sec1[ePos+8:ePos+12], e.termID)
				binary.LittleEndian.PutUint32(sec1[ePos+12:ePos+16], idx)
				ePos += int(termDictEntrySize)
				copy(sec1[blobBase+int(termOff):blobBase+int(termOff)+int(tLen)], e.term)
				termOff += tLen
			}
		}
	}

	hdr.BodyXXH64 = computeBodyXXH64(out[HeaderSize:])
	encodeHeaderUnchecked(out[:HeaderSize], hdr)
	hdr.HeaderXXH64 = computeHeaderXXH64(out[:HeaderSize])
	binary.LittleEndian.PutUint64(out[headerHashOff:headerHashEnd], hdr.HeaderXXH64)

	sum := sha256.Sum256(out)
	var hexBuf [64]byte
	hex.Encode(hexBuf[:], sum[:])
	summary := Summary{
		BaseGen:              hdr.BaseGen,
		DeltaSeq:             hdr.DeltaSeq,
		DocCount:             hdr.LiveDocCount,
		TotalTokens:          hdr.LiveTotalDocLen,
		AvgDocLen:            avgDocLen,
		VocabSize:            hdr.VocabSize,
		BaseDocCount:         hdr.BaseDocCount,
		ShadowedBaseDocCount: hdr.ShadowedBaseDocCount,
		LiveDeltaDocCount:    hdr.LiveDeltaDocCount,
		MaxDF:                hdr.MaxDF,
		HasTermDict:          hasDict,
		DenseTermIDs:         denseIDs,
		SizeBytes:            int64(totalSize),
		SHA256:               string(hexBuf[:]),
		HeaderXXH64:          hdr.HeaderXXH64,
		BodyXXH64:            hdr.BodyXXH64,
	}
	return out, summary, nil
}

func createExclusiveTemp(dir string) (string, *os.File, error) {
	const maxAttempts = 16
	for range maxAttempts {
		var rnd [8]byte
		if _, err := rand.Read(rnd[:]); err != nil {
			return "", nil, fmt.Errorf("lexstats: generate temp suffix: %w", err)
		}
		name := TempPrefix + hex.EncodeToString(rnd[:])
		tmpPath := filepath.Join(dir, name)
		f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			return tmpPath, f, nil
		}
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return "", nil, fmt.Errorf("lexstats: create temp file %q: %w", tmpPath, err)
	}
	return "", nil, fmt.Errorf("lexstats: create temp file in %q: exhausted unique names", dir)
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if n > 0 {
			data = data[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
