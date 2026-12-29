package corpus

import (
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
	"github.com/thesyncim/vibegraph/graph"
	"github.com/thesyncim/vibedb/internal/colbert"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/hybrid"
	"github.com/thesyncim/vibedb/internal/rangeidx"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/tin"
)

// Builder constructs one immutable multi-signal Snapshot generation in memory.
// Once Build or Discard runs, Builder is sealed and refuses further mutations
// so built Snapshots remain strictly immutable.
type Builder struct {
	generation    uint64
	dense         *hnsw.Index
	denseDim      int
	denseCount    uint64
	sparse        *sparsevec.SparseIndex
	sparseDim     uint32
	sparseCount   uint64
	colbert       *colbert.Index
	colbertDim    int
	colbertCount  uint64
	colbertTokens uint64
	text          *tin.Index
	rangeIdx      *rangeidx.RangeIndex
	seen          corpusio.U64Set
	graph         graph.Reader
	closers       []io.Closer
	onRelease     []func() error
	built         bool
}

// NewBuilder allocates a corpus Builder configured according to opts.
// If NewBuilder returns an error, caller retains ownership of opts.Graph and
// opts.Closers (they are not closed). On success, ownership transfers to the
// Builder until Build transfers it to the Snapshot or Discard releases it.
func NewBuilder(opts BuildOptions) (*Builder, error) {
	if opts.Graph != nil && opts.Graph.Generation() != opts.Generation {
		return nil, fmt.Errorf("%w: graph generation %d != builder generation %d",
			ErrInvalidConfig, opts.Graph.Generation(), opts.Generation)
	}

	initCap := 0
	b := &Builder{
		generation: opts.Generation,
		graph:      opts.Graph,
	}
	if len(opts.Closers) > 0 {
		b.closers = append(b.closers, opts.Closers...)
	}
	if len(opts.OnRelease) > 0 {
		b.onRelease = append(b.onRelease, opts.OnRelease...)
	}

	if opts.Dense != nil {
		metric, err := opts.Dense.Metric.toInternal()
		if err != nil {
			return nil, err
		}
		quant, err := opts.Dense.Quantization.toInternal()
		if err != nil {
			return nil, err
		}
		idx, err := hnsw.New(hnsw.Config{
			Dim:             opts.Dense.Dim,
			Metric:          metric,
			Quantization:    quant,
			KeepFloat32:     opts.Dense.KeepFloat32,
			RerankFactor:    opts.Dense.RerankFactor,
			M:               opts.Dense.M,
			EfConstruction:  opts.Dense.EfConstruction,
			EfSearch:        opts.Dense.EfSearch,
			Seed:            opts.Dense.Seed,
			InitialCapacity: opts.Dense.InitialCapacity,
		})
		if err != nil {
			return nil, fmt.Errorf("%w: dense: %w", ErrInvalidConfig, err)
		}
		b.dense = idx
		b.denseDim = idx.Config().Dim
		if opts.Dense.InitialCapacity > initCap {
			initCap = opts.Dense.InitialCapacity
		}
	}

	if opts.Sparse != nil {
		quant, err := opts.Sparse.Quantization.toInternal()
		if err != nil {
			return nil, err
		}
		idx, err := sparsevec.NewIndex(sparsevec.Config{
			Dim:             opts.Sparse.Dim,
			Quantization:    quant,
			InitialCapacity: opts.Sparse.InitialCapacity,
		})
		if err != nil {
			return nil, fmt.Errorf("%w: sparse: %w", ErrInvalidConfig, err)
		}
		b.sparse = idx
		b.sparseDim = idx.Config().Dim
		if opts.Sparse.InitialCapacity > initCap {
			initCap = opts.Sparse.InitialCapacity
		}
	}

	if opts.ColBERT != nil {
		quant, err := opts.ColBERT.Quantization.toInternal()
		if err != nil {
			return nil, err
		}
		idx, err := colbert.New(colbert.Config{
			Dim:             opts.ColBERT.Dim,
			Quantization:    quant,
			AsymmetricQuery: opts.ColBERT.AsymmetricQuery,
			InitialDocs:     opts.ColBERT.InitialDocs,
			InitialTokens:   opts.ColBERT.InitialTokens,
		})
		if err != nil {
			return nil, fmt.Errorf("%w: colbert: %w", ErrInvalidConfig, err)
		}
		b.colbert = idx
		b.colbertDim = idx.Config().Dim
		if opts.ColBERT.InitialDocs > initCap {
			initCap = opts.ColBERT.InitialDocs
		}
	}

	if opts.Text != nil {
		b.text = tin.NewIndex()
	}

	if opts.Range != nil {
		b.rangeIdx = rangeidx.NewRangeIndexWithCapacity(opts.Range.InitialCapacity)
		if opts.Range.InitialCapacity > initCap {
			initCap = opts.Range.InitialCapacity
		}
	}

	b.seen.Reserve(initCap)
	return b, nil
}

// Add indexes doc across every configured sub-index for which doc provides data.
// Duplicate document IDs are rejected with ErrDuplicateDocument. Every enabled
// signal (dimensions, finiteness, sparse ordering/bounds, ColBERT token alignment,
// date-range validity, and capacity limits) is validated before ANY sub-index is
// mutated so a rejected Add never leaves partial state or orphan tombstones in
// any sidecar.
//
// Ordinal alignment for FilterSet pushdown:
//   - Dense, Sparse, and sealed v2 ColBERT sidecars assign dense uint32 ordinals
//     in insertion order. To use FilterSet bitset pushdown across multiple vector
//     sidecars, insert documents into those vector sidecars in matching order
//     (providing all enabled vector signals, or appending single-signal tail
//     documents after all shared documents).
//   - Text-only documents (Text without vector payloads) may appear in any order
//     and receive canonical tail ordinals automatically.
//   - In-memory ColBERT reranks by external DocID and does not require ordinal
//     alignment with Dense/Sparse unless sealed to v2.
//   - If attached vector sidecars have divergent ordinal spaces, unfiltered
//     queries continue to work while FilterSet creation/queries fail closed with
//     ErrInvalidConfig.
func (b *Builder) Add(doc Document) error {
	if b == nil || b.built {
		return ErrBuilderSealed
	}
	if b.seen.Has(doc.ID) {
		return fmt.Errorf("%w: docID %d", ErrDuplicateDocument, doc.ID)
	}
	if err := b.validateDoc(doc); err != nil {
		return err
	}

	var wroteDense, wroteSparse, wroteColBERT bool
	rollback := func() {
		if wroteColBERT && b.colbert != nil {
			b.colbert.Delete(doc.ID)
		}
		if wroteSparse && b.sparse != nil {
			b.sparse.Delete(doc.ID)
		}
		if wroteDense && b.dense != nil {
			b.dense.Delete(doc.ID)
		}
	}

	if b.dense != nil && len(doc.Dense) > 0 {
		if err := b.dense.Insert(doc.ID, doc.Dense); err != nil {
			rollback()
			return fmt.Errorf("%w: dense: %w", ErrInvalidDocument, err)
		}
		b.denseCount++
		wroteDense = true
	}
	if b.sparse != nil && (len(doc.Sparse.Indices) > 0 || len(doc.Sparse.Values) > 0) {
		if err := b.sparse.Insert(doc.ID, doc.Sparse.toInternal()); err != nil {
			rollback()
			return fmt.Errorf("%w: sparse: %w", ErrInvalidDocument, err)
		}
		b.sparseCount++
		wroteSparse = true
	}
	if b.colbert != nil && len(doc.ColBERTTokens) > 0 {
		if err := b.colbert.Insert(doc.ID, doc.ColBERTTokens); err != nil {
			rollback()
			return fmt.Errorf("%w: colbert: %w", ErrInvalidDocument, err)
		}
		b.colbertCount++
		b.colbertTokens += uint64(len(doc.ColBERTTokens) / b.colbertDim)
		wroteColBERT = true
	}
	if b.text != nil && doc.Text != "" {
		b.text.Add(tin.DocID(doc.ID), doc.Text)
	}
	if b.rangeIdx != nil && doc.HasDateRange {
		b.rangeIdx.Insert(doc.ID, rangeidx.DateRange{
			Lower: doc.DateRange.Lower,
			Upper: doc.DateRange.Upper,
		})
	}
	b.seen.Add(doc.ID)
	return nil
}

func (b *Builder) validateDoc(doc Document) error {
	if b.dense != nil && len(doc.Dense) > 0 {
		if len(doc.Dense) != b.denseDim {
			return fmt.Errorf("%w: dense vector len %d != %d", ErrInvalidDocument, len(doc.Dense), b.denseDim)
		}
		if b.denseCount >= uint64(math.MaxUint32-1) {
			return fmt.Errorf("%w: dense index full", ErrInvalidDocument)
		}
		for _, v := range doc.Dense {
			if !isFiniteF32(v) {
				return fmt.Errorf("%w: dense vector contains non-finite value", ErrInvalidDocument)
			}
		}
	}
	if b.sparse != nil {
		hasSparse := len(doc.Sparse.Indices) > 0 || len(doc.Sparse.Values) > 0
		if doc.Sparse.Dim != 0 && doc.Sparse.Dim != b.sparseDim {
			return fmt.Errorf("%w: sparse dim %d != %d", ErrInvalidDocument, doc.Sparse.Dim, b.sparseDim)
		}
		if hasSparse {
			if err := doc.Sparse.Validate(); err != nil {
				return fmt.Errorf("%w: %w", ErrInvalidDocument, err)
			}
			if doc.Sparse.Dim != b.sparseDim {
				return fmt.Errorf("%w: sparse dim %d != %d", ErrInvalidDocument, doc.Sparse.Dim, b.sparseDim)
			}
			if b.sparseCount >= uint64(math.MaxUint32-1) {
				return fmt.Errorf("%w: sparse index full", ErrInvalidDocument)
			}
		}
	}
	if b.colbert != nil && len(doc.ColBERTTokens) > 0 {
		if len(doc.ColBERTTokens)%b.colbertDim != 0 {
			return fmt.Errorf("%w: colbert token slice len %d not divisible by dim %d",
				ErrInvalidDocument, len(doc.ColBERTTokens), b.colbertDim)
		}
		nTok := uint64(len(doc.ColBERTTokens) / b.colbertDim)
		if b.colbertCount >= uint64(math.MaxUint32-1) || b.colbertTokens+nTok >= uint64(math.MaxUint32) {
			return fmt.Errorf("%w: colbert index full", ErrInvalidDocument)
		}
		for _, v := range doc.ColBERTTokens {
			if !isFiniteF32(v) {
				return fmt.Errorf("%w: colbert tokens contain non-finite value", ErrInvalidDocument)
			}
		}
	}
	if b.rangeIdx != nil && doc.HasDateRange {
		if doc.DateRange.Lower >= doc.DateRange.Upper ||
			doc.DateRange.Lower == PosInfDay ||
			doc.DateRange.Upper == NegInfDay {
			return fmt.Errorf("%w: %w: invalid range [%d, %d)",
				ErrInvalidDocument, ErrInvalidDateRange, doc.DateRange.Lower, doc.DateRange.Upper)
		}
	}
	return nil
}

// AddBatch validates and indexes docs in order, stopping on the first error.
func (b *Builder) AddBatch(docs []Document) error {
	if b == nil || b.built {
		return ErrBuilderSealed
	}
	for i := range docs {
		if err := b.Add(docs[i]); err != nil {
			return fmt.Errorf("doc %d (id=%d): %w", i, docs[i].ID, err)
		}
	}
	return nil
}

// Delete removes docID from every configured sub-index and clears its seen entry.
func (b *Builder) Delete(docID uint64) error {
	if b == nil || b.built {
		return ErrBuilderSealed
	}
	if b.dense != nil {
		b.dense.Delete(docID)
	}
	if b.sparse != nil {
		b.sparse.Delete(docID)
	}
	if b.colbert != nil {
		b.colbert.Delete(docID)
	}
	if b.text != nil {
		b.text.Remove(tin.DocID(docID))
	}
	if b.rangeIdx != nil {
		b.rangeIdx.Delete(docID)
	}
	b.seen.Delete(docID)
	return nil
}

// SetGraph attaches or replaces the graph.Reader pinned by the built Snapshot.
// When r is non-nil, r.Generation() must equal the builder's generation.
// If a previous distinct graph.Reader was attached, it is closed before
// replacement.
func (b *Builder) SetGraph(r graph.Reader) error {
	if b == nil || b.built {
		return ErrBuilderSealed
	}
	if r != nil && r.Generation() != b.generation {
		return fmt.Errorf("%w: graph generation %d != builder generation %d",
			ErrInvalidConfig, r.Generation(), b.generation)
	}
	prev := b.graph
	b.graph = r
	if prev != nil && prev != r {
		return prev.Close()
	}
	return nil
}

// AddCloser registers an io.Closer owned by b and closed when the built Snapshot
// releases (or when Discard is called).
func (b *Builder) AddCloser(c io.Closer) error {
	if b == nil || b.built {
		return ErrBuilderSealed
	}
	if c != nil {
		b.closers = append(b.closers, c)
	}
	return nil
}

// OnRelease registers a teardown hook invoked when the built Snapshot releases
// (or when Discard is called).
func (b *Builder) OnRelease(fn func() error) error {
	if b == nil || b.built {
		return ErrBuilderSealed
	}
	if fn != nil {
		b.onRelease = append(b.onRelease, fn)
	}
	return nil
}

// Discard abandons an unbuilt Builder, closing any owned Graph, Closers,
// sidecars, and invoking OnRelease hooks at most once. Discard is idempotent
// and seals the Builder against subsequent calls.
func (b *Builder) Discard() error {
	if b == nil || b.built {
		return nil
	}
	b.built = true

	var errs []error
	for _, c := range b.closers {
		if c != nil {
			if err := c.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	if b.graph != nil {
		if err := b.graph.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, fn := range b.onRelease {
		if fn != nil {
			if err := fn(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	for _, sc := range b.collectSidecarClosers() {
		if err := sc.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	b.clearRefs()
	return errors.Join(errs...)
}

// Build seals all sub-indexes and transfers ownership into an immutable Snapshot.
// Subsequent calls on b fail with ErrBuilderSealed.
func (b *Builder) Build() (*Snapshot, error) {
	if b == nil || b.built {
		return nil, ErrBuilderSealed
	}
	if b.graph != nil && b.graph.Generation() != b.generation {
		return nil, fmt.Errorf("%w: graph generation %d != builder generation %d",
			ErrInvalidConfig, b.graph.Generation(), b.generation)
	}
	b.built = true

	if b.sparse != nil {
		b.sparse.Seal()
	}
	if b.text != nil {
		b.text.Seal()
	}
	if b.rangeIdx != nil {
		b.rangeIdx.Compact()
	}

	eng := hybrid.NewEngine(b.dense, b.sparse, b.text, b.colbert)

	snap := newSnapshot(
		b.generation,
		eng,
		b.rangeIdx,
		b.graph,
		b.closers,
		b.onRelease,
		b.collectSidecarClosers(),
	)

	b.clearRefs()
	return snap, nil
}

func (b *Builder) collectSidecarClosers() []io.Closer {
	var out []io.Closer
	if c := maybePtrCloser(b.dense); c != nil {
		out = append(out, c)
	}
	if c := maybePtrCloser(b.sparse); c != nil {
		out = append(out, c)
	}
	if c := maybePtrCloser(b.colbert); c != nil {
		out = append(out, c)
	}
	if c := maybePtrCloser(b.text); c != nil {
		out = append(out, c)
	}
	if c := maybePtrCloser(b.rangeIdx); c != nil {
		out = append(out, c)
	}
	return out
}

func (b *Builder) clearRefs() {
	b.dense = nil
	b.sparse = nil
	b.colbert = nil
	b.text = nil
	b.rangeIdx = nil
	b.seen = corpusio.U64Set{}
	b.graph = nil
	b.closers = nil
	b.onRelease = nil
}
