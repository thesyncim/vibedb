package compact

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/corpus/lexstats"
)

// BaseOptions configures CompactToBase.
type BaseOptions struct {
	// NewBaseGen is the generation number of the compacted base. It must be
	// greater than the source base generation.
	NewBaseGen uint64
	// SourceTag is stored in the compacted base segment header. Empty uses the
	// delta stack's common source tag (or no tag when the stack mixes tags).
	SourceTag string
	// Identity optionally enables fail-closed ExternalID collision detection.
	Identity IdentityFunc
	// PreviousGraveyard is the graveyard carried by the source generation. Its
	// IDs survive into the new graveyard unless they are live again.
	PreviousGraveyard []uint64
}

// BaseResult is the output of CompactToBase. Every byte image is a pure
// function of the inputs.
type BaseResult struct {
	// SourceBaseGen and SourceDeltaSeq identify the compacted input.
	SourceBaseGen  uint64
	SourceDeltaSeq uint64
	// BaseGen is the generation of the compacted base.
	BaseGen uint64

	// Segment is the tombstone-free VDELTA01 base segment: documents in
	// ascending ExternalID order with global ordinals 0..N-1.
	Segment []byte
	Summary delta.DeltaSummary

	// Stats is the pure-base VLXS0001 image for the compacted base.
	Stats        []byte
	StatsSummary lexstats.Summary

	// Remap maps every live source ordinal to its compacted ordinal.
	Remap *OrdinalRemap
	// Graveyard holds, in ascending order, every ExternalID removed up to and
	// including this compaction that is not live in the compacted base.
	Graveyard []uint64

	// Digests summarizes the compacted live set.
	Digests Digests
	// PlanDigest identifies the compaction (inputs, options, code version).
	PlanDigest string
}

// fingerprinter is implemented by bases that can cheaply identify their content.
type fingerprinter interface {
	fingerprint() []byte
}

func (b *SegmentBase) fingerprint() []byte {
	hdr := b.seg.Header()
	var out [24]byte
	binary.LittleEndian.PutUint64(out[0:8], hdr.HeaderXXH64)
	binary.LittleEndian.PutUint64(out[8:16], hdr.BodyXXH64)
	binary.LittleEndian.PutUint64(out[16:24], hdr.FileSize)
	return out[:]
}

// planDigest hashes everything that determines a compaction's output.
func planDigest(kind string, v View, params ...[]byte) string {
	h := sha256.New()
	writeField := func(b []byte) {
		var n [8]byte
		binary.LittleEndian.PutUint64(n[:], uint64(len(b)))
		h.Write(n[:])
		h.Write(b)
	}
	u64 := func(x uint64) []byte {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], x)
		return b[:]
	}
	writeField([]byte(CodeVersion))
	writeField([]byte(kind))
	writeField(u64(v.Base.Gen()))
	writeField(u64(uint64(v.Base.DocCount())))
	writeField(u64(v.Base.TotalTokens()))
	if fp, ok := v.Base.(fingerprinter); ok {
		writeField(fp.fingerprint())
	} else {
		writeField(nil)
	}
	writeField(u64(uint64(v.stackLen())))
	for i := range v.stackLen() {
		seg, _ := v.Stack.Segment(i)
		hdr := seg.Header()
		writeField(u64(hdr.DeltaSeq))
		writeField(u64(hdr.HeaderXXH64))
		writeField(u64(hdr.BodyXXH64))
		writeField(u64(hdr.FileSize))
	}
	for _, p := range params {
		writeField(p)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func uint64sBytes(ids []uint64) []byte {
	out := make([]byte, 8*len(ids))
	for i, id := range ids {
		binary.LittleEndian.PutUint64(out[i*8:], id)
	}
	return out
}

func docInput(doc *Doc, ordinal uint32) delta.DeltaDocInput {
	return delta.DeltaDocInput{
		ExternalID:    doc.ExternalID,
		GlobalOrdinal: ordinal,
		Flags:         doc.Flags,
		TokenCount:    doc.TokenCount,
		Payload:       doc.Payload,
		Terms:         doc.Terms,
		Vector:        doc.Vector.Float32,
		SQ8:           doc.Vector.SQ8,
	}
}

// CompactToBase merges v.Base and v.Stack into a new base generation.
//
// The live set is every base document not shadowed by the stack plus every
// delta document not superseded or tombstoned by a newer segment. Live
// documents are written in ascending ExternalID order, so the output does not
// depend on the order in which documents arrived. Payloads, flags, token
// counts, term frequencies, and stored vector bytes are carried over
// unchanged.
//
// CompactToBase reads only its inputs and returns in-memory images; it never
// writes a file and never publishes a generation.
func CompactToBase(v View, opts BaseOptions) (*BaseResult, error) {
	if err := v.validate(); err != nil {
		return nil, err
	}
	if opts.NewBaseGen <= v.Base.Gen() {
		return nil, fmt.Errorf("%w: new base generation %d must be greater than source base generation %d",
			ErrInvalidOptions, opts.NewBaseGen, v.Base.Gen())
	}
	if !slices.IsSorted(opts.PreviousGraveyard) {
		return nil, fmt.Errorf("%w: previous graveyard must be in ascending order", ErrInvalidOptions)
	}
	ls, err := collectLive(v, opts.Identity)
	if err != nil {
		return nil, err
	}
	if uint64(len(ls.docs)) >= math.MaxUint32 || ls.ordinalEnd > math.MaxUint32 {
		return nil, fmt.Errorf("%w: %d live documents or source ordinal end %d exceed the ordinal range",
			ErrInvalidBase, len(ls.docs), ls.ordinalEnd)
	}
	sourceTag := opts.SourceTag
	if sourceTag == "" {
		sourceTag = ls.sourceTag
	}

	b, err := delta.NewBuilder(opts.NewBaseGen, 0, delta.BuilderConfig{
		SourceTag:        sourceTag,
		VectorDim:        ls.vectorDim,
		QuantKind:        ls.quant,
		ExplicitOrdinals: true,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidOptions, err)
	}
	entries := make([]RemapEntry, len(ls.docs))
	for i := range ls.docs {
		doc := &ls.docs[i]
		if err := b.AddDoc(docInput(doc, uint32(i))); err != nil {
			return nil, fmt.Errorf("compact: add external ID 0x%016x to the compacted base: %w", doc.ExternalID, err)
		}
		entries[i] = RemapEntry{Old: doc.Ordinal, New: uint32(i), ExternalID: doc.ExternalID, OldInBase: ls.fromBase[i]}
	}
	segment, summary, err := b.BuildBytes()
	if err != nil {
		return nil, err
	}
	remap, err := newOrdinalRemapOwned(v.Base.Gen(), opts.NewBaseGen, entries, uint32(ls.ordinalEnd))
	if err != nil {
		return nil, err
	}
	counts, err := countLexical(ls.docs)
	if err != nil {
		return nil, err
	}
	stats, statsSummary, err := pureBaseStats(opts.NewBaseGen, counts)
	if err != nil {
		return nil, err
	}
	var gen [8]byte
	binary.LittleEndian.PutUint64(gen[:], opts.NewBaseGen)
	return &BaseResult{
		SourceBaseGen:  v.Base.Gen(),
		SourceDeltaSeq: ls.lastDeltaSeq,
		BaseGen:        opts.NewBaseGen,
		Segment:        segment,
		Summary:        summary,
		Stats:          stats,
		StatsSummary:   statsSummary,
		Remap:          remap,
		Graveyard:      mergeGraveyard(opts.PreviousGraveyard, ls.removed, ls.docs),
		Digests:        digestDocs(ls.docs),
		PlanDigest:     planDigest("to-base", v, gen[:], []byte(sourceTag), uint64sBytes(opts.PreviousGraveyard)),
	}, nil
}
