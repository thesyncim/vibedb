package pgfts

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/tin"
)

// Config selects a PostgreSQL text search configuration (regconfig).
type Config uint8

const (
	// ConfigSimple folds case and Latin-1 diacritics without stopword removal
	// or stemming (matching PostgreSQL 'simple' / tin.AnalyzerDefault).
	ConfigSimple Config = iota
	// ConfigEnglish applies English stopword removal and Porter stemming.
	ConfigEnglish
	// ConfigPortuguese applies Portuguese unaccenting, stopword removal, and
	// RSLP/Snowball stemming backed directly by internal/tin.
	ConfigPortuguese
)

// Weight represents a PostgreSQL lexeme weight class ('D'=0 .. 'A'=3).
type Weight uint8

const (
	WeightD Weight = 0
	WeightC Weight = 1
	WeightB Weight = 2
	WeightA Weight = 3
)

// Byte returns the canonical uppercase PostgreSQL weight label ('D', 'C', 'B', or 'A').
func (w Weight) Byte() byte {
	switch w {
	case WeightA:
		return 'A'
	case WeightB:
		return 'B'
	case WeightC:
		return 'C'
	default:
		return 'D'
	}
}

// ParseWeight parses a PostgreSQL weight label ('A'..'D', case-insensitive).
func ParseWeight(b byte) (Weight, error) {
	switch b {
	case 'A', 'a':
		return WeightA, nil
	case 'B', 'b':
		return WeightB, nil
	case 'C', 'c':
		return WeightC, nil
	case 'D', 'd':
		return WeightD, nil
	default:
		return WeightD, fmt.Errorf("pgfts: invalid weight label %q", b)
	}
}

// Weight filter bitmasks used by TSQuery lexemes (:A, :AB, etc.).
// A zero WeightMask on a QueryNode means "match any weight" (unfiltered).
const (
	WeightMaskD   uint8 = 1 << WeightD
	WeightMaskC   uint8 = 1 << WeightC
	WeightMaskB   uint8 = 1 << WeightB
	WeightMaskA   uint8 = 1 << WeightA
	WeightMaskAll uint8 = WeightMaskD | WeightMaskC | WeightMaskB | WeightMaskA
)

// PostgreSQL FTS positional limits.
const (
	// MaxPosition is the maximum 1-based lexeme position stored in a TSVector
	// (14 bits, matching PostgreSQL MAXENTRYPOS = 16383).
	MaxPosition uint16 = 16383

	// MaxPhraseDistance is the maximum distance allowed in a <N> phrase operator
	// (matching PostgreSQL MAXENTRYPOS + 1 = 16384).
	MaxPhraseDistance uint16 = 16384
)

// DefaultWeights matches PostgreSQL's default ts_rank / ts_rank_cd weights
// ordered {D, C, B, A}.
var DefaultWeights = [4]float32{0.1, 0.2, 0.4, 1.0}

// Normalization bitmask flags for Rank (ts_rank) and RankCD (ts_rank_cd),
// matching PostgreSQL's documented bit flags.
const (
	RankNormNone      uint32 = 0
	RankNormLogLen    uint32 = 1  // divide by 1 + log(document length)
	RankNormLen       uint32 = 2  // divide by document length
	RankNormHarmonic  uint32 = 4  // divide by mean harmonic distance between extents (RankCD only)
	RankNormUniq      uint32 = 8  // divide by number of unique lexemes
	RankNormLogUniq   uint32 = 16 // divide by 1 + log(number of unique lexemes)
	RankNormRankPlus1 uint32 = 32 // divide by rank + 1
)

// PosEntry packs a 1-based lexeme position (1..16383) and 2-bit weight (D=0..A=3)
// into a single uint16: (pos << 2) | weight. Natural integer ordering sorts by
// ascending position and ascending weight (so keeping the larger value on a
// position collision preserves the higher weight).
type PosEntry uint16

// MakePosEntry constructs a packed PosEntry, clamping pos to [1, MaxPosition].
func MakePosEntry(pos uint16, w Weight) PosEntry {
	if pos == 0 {
		pos = 1
	} else if pos > MaxPosition {
		pos = MaxPosition
	}
	return PosEntry((pos << 2) | uint16(w&3))
}

// Pos returns the 1-based token position (1..16383).
func (p PosEntry) Pos() uint16 {
	return uint16(p >> 2)
}

// Weight returns the 2-bit weight class (WeightD..WeightA).
func (p PosEntry) Weight() Weight {
	return Weight(p & 3)
}

// LexemeEntry locates one sorted unique lexeme in TSVector.Arena and its
// sorted positional occurrences in TSVector.Positions.
type LexemeEntry struct {
	ArenaOff uint32
	ArenaLen uint32
	PosOff   uint32
	PosLen   uint32
}

// rawLexPos is an intermediate (lexeme span, packed pos+weight) pair staged in
// TSVector scratch before grouping and deduplication.
type rawLexPos struct {
	off    uint32
	length uint32
	pos    PosEntry // 0 means positionless (stripped)
}

// lexGroup is one distinct lexeme of a vector under construction: where its
// bytes are staged, the chain of staged tokens that carry it, and what is
// needed to order it without touching those bytes in the common case.
type lexGroup struct {
	key    uint64 // first eight lexeme bytes, big-endian, zero-padded
	off    uint32 // span of the first staged occurrence in rawArena
	length uint32
	head   uint32 // first staged token of the lexeme, index+1
	tail   uint32 // last staged token of the lexeme, index+1
	hash   uint32 // high hash bits; filters probe collisions before a byte compare
}

// TSVector is a compact, GC-noscan PostgreSQL tsvector backed by flat slices.
// Reusing a TSVector across calls to ToTSVectorInto, ParseTSVectorInto,
// SetWeightInto, ConcatInto, and StripInto executes with 0 B/op, 0 allocs/op.
// Once constructed, a TSVector is immutable during concurrent Match, Rank,
// RankCD, and FormatTSVectorAppend calls.
type TSVector struct {
	Entries   []LexemeEntry
	Positions []PosEntry
	Arena     []byte

	// Reusable build scratch (zero pointers, never mutated by readers).
	portToks     []tin.PortToken
	portWords    tin.PortWordCache // stopword and stem results, kept across documents
	rawToks      []rawLexPos
	rawArena     []byte
	lexGroups    []lexGroup // distinct lexemes of the staged tokens
	lexSlots     []uint32   // open-addressing table over lexGroups, index+1
	lexNext      []uint32   // per staged token: next token of its lexeme, index+1
	tmpEntries   []LexemeEntry
	tmpPositions []PosEntry
	tmpArena     []byte
}

// Reset clears the vector while retaining backing slice capacities for reuse.
func (v *TSVector) Reset() {
	v.Entries = v.Entries[:0]
	v.Positions = v.Positions[:0]
	v.Arena = v.Arena[:0]
}

// Len returns the number of distinct lexemes in v.
func (v *TSVector) Len() int {
	if v == nil {
		return 0
	}
	return len(v.Entries)
}

// LexemeBytes returns the byte slice of the i-th sorted lexeme in v.
func (v *TSVector) LexemeBytes(i int) []byte {
	e := v.Entries[i]
	return v.Arena[e.ArenaOff : e.ArenaOff+e.ArenaLen]
}

// LexemePositions returns the sorted positional entries of the i-th lexeme in v.
func (v *TSVector) LexemePositions(i int) []PosEntry {
	e := v.Entries[i]
	return v.Positions[e.PosOff : e.PosOff+e.PosLen]
}

// QueryOp identifies the operator kind of a QueryNode in a TSQuery AST.
type QueryOp uint8

const (
	OpLexeme QueryOp = iota + 1
	OpNot
	OpAnd
	OpOr
	OpPhrase // Left <Dist> Right (Dist == 1 for <->)
)

// NoNode marks an absent AST child or an empty TSQuery.
const NoNode int32 = -1

// QueryNode is one node in a flat, pointer-free TSQuery AST pool.
type QueryNode struct {
	Op         QueryOp
	WeightMask uint8  // 0 means any weight; otherwise bitmask of WeightMaskD..WeightMaskA
	Prefix     bool   // true for lexeme:*
	Dist       uint16 // OpPhrase exact distance (0..16384; 1 for <->)
	Left       int32  // child node index or NoNode
	Right      int32  // child node index or NoNode
	LexOff     uint32 // stemmed lexeme byte offset in TSQuery.Arena
	LexLen     uint32 // stemmed lexeme byte length
	RawOff     uint32 // folded pre-stem token byte offset in TSQuery.Arena
	RawLen     uint32 // folded pre-stem token byte length
}

// queryTok stages one analyzed token during phrase/plain/websearch construction.
type queryTok struct {
	lexOff uint32
	lexLen uint32
	rawOff uint32
	rawLen uint32
	pos    uint32
}

// TSQueryScratch holds reusable flat scratch storage embedded inside TSQuery
// so repeated warm parse calls execute with 0 B/op, 0 allocs/op.
type TSQueryScratch struct {
	portToks  []tin.PortToken
	portArena []byte
	toks      []queryTok
	wordBuf   []byte
	andNodes  []int32
	orNodes   []int32
}

// TSQuery is a flat node-pool PostgreSQL tsquery AST with caller-owned scratch.
// Reusing a TSQuery across ToTSQueryInto, ParseTSQueryInto, PlainToTSQueryInto,
// PhraseToTSQueryInto, and WebsearchToTSQueryInto executes with 0 allocs/op.
// Once built, a TSQuery is read-only and safe for concurrent Match, Rank,
// RankCD, HeadlineAppend, FormatTSQueryAppend, and CompileToTINQLInto calls.
type TSQuery struct {
	Config  Config
	Nodes   []QueryNode
	Root    int32
	Arena   []byte
	scratch TSQueryScratch
}

// Reset clears the query while preserving flat pool and scratch capacities.
func (q *TSQuery) Reset() {
	q.Nodes = q.Nodes[:0]
	q.Root = NoNode
	q.Arena = q.Arena[:0]
}

// Empty reports whether q has no query terms (matches nothing in PostgreSQL).
func (q *TSQuery) Empty() bool {
	return q == nil || q.Root == NoNode || int(q.Root) >= len(q.Nodes)
}

// LexemeBytes returns the stemmed lexeme bytes of nodeIdx.
func (q *TSQuery) LexemeBytes(nodeIdx int32) []byte {
	n := q.Nodes[nodeIdx]
	return q.Arena[n.LexOff : n.LexOff+n.LexLen]
}

// RawBytes returns the folded pre-stem token bytes of nodeIdx (falling back to
// LexemeBytes when no separate pre-stem spelling was recorded).
func (q *TSQuery) RawBytes(nodeIdx int32) []byte {
	n := q.Nodes[nodeIdx]
	if n.RawLen > 0 {
		return q.Arena[n.RawOff : n.RawOff+n.RawLen]
	}
	return q.Arena[n.LexOff : n.LexOff+n.LexLen]
}

// HeadlineOptions configures HeadlineAppend (PostgreSQL ts_headline).
type HeadlineOptions struct {
	StartSel          string // default "<b>"
	StopSel           string // default "</b>"
	MaxWords          int    // default 35
	MinWords          int    // default 15
	ShortWord         int    // default 3
	HighlightAll      bool   // default false
	MaxFragments      int    // default 0 (single best headline)
	FragmentDelimiter string // default " ... "
}

// DefaultHeadlineOptions returns PostgreSQL's default ts_headline options.
func DefaultHeadlineOptions() HeadlineOptions {
	return HeadlineOptions{
		StartSel:          "<b>",
		StopSel:           "</b>",
		MaxWords:          35,
		MinWords:          15,
		ShortWord:         3,
		HighlightAll:      false,
		MaxFragments:      0,
		FragmentDelimiter: " ... ",
	}
}
