package durable

import (
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

type packPendingLeaf struct {
	keyOff    uint32
	keyLen    uint32
	firstTile uint32
	piece     bool
	runCut    bool
}

// primaryExactPackBuilder fills per-index LZ4/raw packs from dirty term
// leaves. Carried leaves keep their existing pack identity; dirty leaves may
// share a pack even when they are not adjacent in catalog/term order. Member
// ordinals are pack-local; the catalog maps each leaf independently.
type primaryExactPackBuilder struct {
	sink                  storeio.PrimaryGraphBuildSink
	pageSize, maxPageSize uint32
	indexID               uint32
	encoder               *storeio.PrimaryExactPackEncoder
	pending               []packPendingLeaf
	staged                []primaryExactStagedLeaf
	keyArena              []byte
	wire                  []byte
}

func newPrimaryExactPackBuilder(
	sink storeio.PrimaryGraphBuildSink, pageSize, maxPageSize, indexID uint32,
) (*primaryExactPackBuilder, error) {
	maxLeaf := storeio.IndexTermLeafPackCutBudget(maxPageSize)
	if sink == nil || pageSize == 0 || maxPageSize < pageSize || maxLeaf < 1 {
		return nil, storeio.ErrInvalidWrite
	}
	builder := &primaryExactPackBuilder{
		sink: sink, pageSize: pageSize, maxPageSize: maxPageSize, indexID: indexID,
		wire:    make([]byte, 0, storeio.PrimaryExactPackMaxPayloadBytes),
		encoder: new(storeio.PrimaryExactPackEncoder),
	}
	if err := builder.encoder.Prepare(storeio.PrimaryExactPackMaxMembers, maxLeaf); err != nil {
		return nil, err
	}
	return builder, nil
}

func (b *primaryExactPackBuilder) AddEncoded(
	encoded, firstKey []byte, firstTile uint32, piece, runCut bool,
) error {
	if b == nil || len(encoded) == 0 || len(firstKey) == 0 {
		return storeio.ErrInvalidWrite
	}
	if err := b.encoder.Append(b.indexID, encoded); err != nil {
		if len(b.pending) == 0 {
			return err
		}
		if err := b.flush(); err != nil {
			return err
		}
		if err := b.encoder.Append(b.indexID, encoded); err != nil {
			return err
		}
	}
	off := uint32(len(b.keyArena))
	b.keyArena = append(b.keyArena, firstKey...)
	b.pending = append(b.pending, packPendingLeaf{
		keyOff: off, keyLen: uint32(len(firstKey)),
		firstTile: firstTile, piece: piece, runCut: runCut,
	})
	return nil
}

func (b *primaryExactPackBuilder) Finish() error {
	if b == nil {
		return storeio.ErrInvalidWrite
	}
	return b.flush()
}

func (b *primaryExactPackBuilder) flush() error {
	if len(b.pending) == 0 {
		return nil
	}
	ref, err := b.writePack()
	if err != nil {
		return err
	}
	for i := range b.pending {
		member := uint16(i)
		p := b.pending[i]
		end := p.keyOff + p.keyLen
		b.staged = append(b.staged, primaryExactStagedLeaf{
			ref: ref, member: member, firstKey: b.keyArena[p.keyOff:end:end],
			firstTile: p.firstTile, piece: p.piece,
			runCut: p.runCut,
		})
	}
	b.encoder.Reset()
	b.pending = b.pending[:0]
	return nil
}

func (b *primaryExactPackBuilder) drainStaged(catalog *primaryExactCatalogStream) error {
	if b == nil || catalog == nil {
		return storeio.ErrInvalidWrite
	}
	for _, staged := range b.staged {
		if err := catalog.Add(
			staged.ref, staged.member, staged.firstKey, staged.firstTile,
			staged.piece, staged.runCut,
		); err != nil {
			return err
		}
	}
	b.staged = b.staged[:0]
	if len(b.pending) == 0 {
		b.keyArena = b.keyArena[:0]
	}
	return nil
}

// Keep transaction pages as values. The general graph sink returns an
// interface, which would allocate a page wrapper on every stage.
type exactTransactionSink interface {
	storeio.PrimaryGraphBuildSink
	Allocate(kind storeio.PageKind, length uint32, logicalID uint64) (storeio.TransactionPage, error)
}

func stageExactPage(
	sink storeio.PrimaryGraphBuildSink, kind storeio.PageKind, extent uint32,
	fill func([]byte, uint64) ([]byte, error),
) (storeio.PageRef, error) {
	if tx, ok := sink.(exactTransactionSink); ok {
		page, err := tx.Allocate(kind, extent, 0)
		if err != nil {
			return storeio.PageRef{}, err
		}
		if _, err := fill(page.Bytes(), page.Ref().LogicalID); err != nil {
			return storeio.PageRef{}, err
		}
		return page.Ref(), page.Stage()
	}
	page, err := sink.AllocatePage(kind, extent, 0)
	if err != nil {
		return storeio.PageRef{}, err
	}
	if _, err := fill(page.Bytes(), page.Ref().LogicalID); err != nil {
		return storeio.PageRef{}, err
	}
	return page.Ref(), page.Stage()
}

func stagePrimaryExactRootPage(
	sink storeio.PrimaryGraphBuildSink,
	storeID [16]byte,
	generation uint64,
	pageSize uint32,
	rootEntries []storeio.PrimaryExactRootEntry,
) (storeio.PageRef, error) {
	return stageExactPage(sink, storeio.PagePrimaryExactRoot, pageSize,
		func(dst []byte, logicalID uint64) ([]byte, error) {
			return storeio.EncodePrimaryExactRootPage(
				dst, storeID, generation, logicalID, rootEntries,
			)
		})
}

func stagePrimaryExactCatalogPage(
	sink storeio.PrimaryGraphBuildSink,
	pageSize, maxPageSize uint32,
	payloadBytes int,
	fill func(dst []byte, logicalID uint64) ([]byte, error),
) (storeio.PageRef, error) {
	extent, ok := primaryExactExtent(
		payloadBytes+storeio.PageHeaderSize+storeio.PageTrailerSize,
		pageSize, maxPageSize,
	)
	if !ok {
		return storeio.PageRef{}, storeio.ErrPrimaryExactIndexCorrupt
	}
	return stageExactPage(sink, storeio.PagePrimaryExactCatalog, extent, fill)
}

func (b *primaryExactPackBuilder) writePack() (storeio.PageRef, error) {
	wire, err := b.encoder.Encode(b.wire[:0], int(b.pageSize))
	if err != nil {
		return storeio.PageRef{}, err
	}
	extent, ok := primaryExactPackExtent(len(wire), b.pageSize, b.maxPageSize)
	if !ok {
		return storeio.PageRef{}, fmt.Errorf("%w: exact pack extent", storeio.ErrPrimaryExactIndexCorrupt)
	}
	return stageExactPage(b.sink, storeio.PagePrimaryExactPack, extent,
		func(dst []byte, logicalID uint64) ([]byte, error) {
			return storeio.EncodePrimaryExactPackPage(
				dst, b.sink.StoreIdentity(), b.sink.BuildGeneration(), logicalID, wire,
			)
		})
}

// stagePackedExactLeaves preserves catalog order, including carried leaves
// between dirty members of the same pack. The resident slice itself acts as
// the pending list. Only a successful stage can assign new pack references.
func stagePackedExactLeaves(
	sink storeio.PrimaryGraphBuildSink,
	pageSize, maxPageSize, indexID uint32,
	leaves []primaryExactLeaf,
	staged []primaryExactStagedLeaf,
	reuse *storeio.PrimaryExactPackEncoder,
	wire *[]byte,
) ([]primaryExactStagedLeaf, error) {
	count, size := 0, 0
	limit := storeio.IndexTermLeafPackCutBudget(maxPageSize)
	for i := range leaves {
		if leaves[i].ref == (storeio.PageRef{}) {
			count++
			size = min(limit, size+len(leaves[i].encoded))
		}
	}
	if count != 0 {
		if sink == nil || pageSize == 0 || maxPageSize < pageSize || limit < 1 {
			return nil, storeio.ErrInvalidWrite
		}
		if reuse == nil {
			reuse = new(storeio.PrimaryExactPackEncoder)
		}
		// Round up to absorb small changes in the next fold. Both bounds
		// cover the entire dirty set or the format ceiling, whichever is less.
		members := min(storeio.PrimaryExactPackMaxMembers, max(count, 8))
		size = min(limit, (size+4095)&^4095)
		if err := reuse.Prepare(members, size); err != nil {
			return nil, err
		}
		pack := primaryExactPackBuilder{sink: sink, pageSize: pageSize, maxPageSize: maxPageSize, encoder: reuse}
		if wire != nil {
			pack.wire = *wire
		}
		need := min(storeio.PrimaryExactPackMaxPayloadBytes,
			storeio.PrimaryExactPackHeaderBytes+members*storeio.PrimaryExactPackMemberBytes+size)
		pack.wire = slices.Grow(pack.wire[:0], need)
		if wire != nil {
			*wire = pack.wire
		}
		start := -1
		flush := func(end int) error {
			ref, err := pack.writePack()
			if err != nil {
				return err
			}
			var ordinal uint16
			for i := start; i < end; i++ {
				if leaves[i].ref == (storeio.PageRef{}) {
					leaves[i].ref, leaves[i].member = ref, ordinal
					ordinal++
				}
			}
			reuse.Reset()
			return nil
		}
		for i := range leaves {
			leaf := &leaves[i]
			if leaf.ref != (storeio.PageRef{}) {
				continue
			}
			if len(leaf.firstKey) == 0 || len(leaf.encoded) == 0 {
				return nil, storeio.ErrInvalidWrite
			}
			if err := reuse.Append(indexID, leaf.encoded); err != nil {
				if start < 0 {
					return nil, err
				}
				if err := flush(i); err != nil {
					return nil, err
				}
				if err := reuse.Append(indexID, leaf.encoded); err != nil {
					return nil, err
				}
				start = i
			} else if start < 0 {
				start = i
			}
		}
		if err := flush(len(leaves)); err != nil {
			return nil, err
		}
	}
	if cap(staged) < len(leaves) {
		staged = make([]primaryExactStagedLeaf, 0, len(leaves))
	} else {
		staged = staged[:0]
	}
	for at := range leaves {
		leaf := &leaves[at]
		if leaf.ref == (storeio.PageRef{}) {
			return nil, fmt.Errorf("%w: exact pack member", storeio.ErrPrimaryExactIndexCorrupt)
		}
		staged = append(staged, primaryExactStagedLeaf{
			ref: leaf.ref, member: leaf.member, firstKey: leaf.firstKey,
			firstTile: leaf.firstTile, piece: leaf.piece, runCut: leaf.runCut,
		})
	}
	return staged, nil
}

// primaryExactPackExtent rounds a sealed pack payload up to the configured
// allocation quantum instead of the next power of two.
func primaryExactPackExtent(packPayload int, pageSize, maxPageSize uint32) (uint32, bool) {
	if packPayload < 1 || pageSize == 0 {
		return 0, false
	}
	need := uint64(packPayload) + uint64(storeio.PageHeaderSize) + uint64(storeio.PageTrailerSize)
	quantum := uint64(pageSize)
	extent := (need + quantum - 1) / quantum * quantum
	return uint32(extent), extent >= quantum &&
		extent <= uint64(maxPageSize) &&
		extent <= uint64(storeio.PrimaryExactPackMaxDecodedBytes)
}

// extendExactTail joins an appended dirty suffix to at most one preceding
// pack. Bound the total decoded size so this never adds another staging
// page beyond the existing single-pack size ceiling. Only operate on the
// private staging copy, before deciding which input packs are still live.
func extendExactTail(leaves []primaryExactLeaf, maxPage uint32) {
	end := len(leaves)
	if end < 2 || leaves[end-1].ref != (storeio.PageRef{}) {
		return
	}
	budget := min(16<<10, storeio.IndexTermLeafPackCutBudget(maxPage))
	start := end
	for start > 0 && leaves[start-1].ref == (storeio.PageRef{}) {
		start--
		budget -= len(leaves[start].encoded) + storeio.PrimaryExactPackMemberBytes
		if budget <= 0 {
			return
		}
	}
	if start == 0 {
		return
	}
	ref := leaves[start-1].ref
	if ref.Kind != storeio.PagePrimaryExactPack {
		return
	}
	i := start
	for i > 0 && leaves[i-1].ref == ref {
		i--
		if len(leaves[i].encoded) == 0 {
			return
		}
		budget -= len(leaves[i].encoded) + storeio.PrimaryExactPackMemberBytes
		if budget < 0 {
			return
		}
	}
	if leaves[i].member != 0 {
		return
	}
	for ; i < start; i++ {
		leaves[i].ref = storeio.PageRef{}
		leaves[i].member = 0
	}
}

// retainExactPacks moves survivors of sparse packs into the pending write.
// Visit in key order and spend at most one pack or the dirty byte count,
// whichever is smaller. A negative count marks an entire pack for rewrite.
func retainExactPacks(leaves []primaryExactLeaf, live map[storeio.PageRef]int) {
	budget := 0
	for i := range leaves {
		l := &leaves[i]
		n := len(l.encoded) + storeio.PrimaryExactPackMemberBytes
		if l.ref == (storeio.PageRef{}) {
			budget = min(64<<10, budget+n)
			continue
		}
		if len(l.encoded) == 0 {
			// A reference without resident bytes must be carried unchanged.
			live[l.ref] = int(l.ref.Length)
		} else {
			live[l.ref] += n
		}
	}
	if budget == 0 {
		return
	}
	rewroteAny := false
	for i := range leaves {
		ref := leaves[i].ref
		if ref.Kind != storeio.PagePrimaryExactPack {
			continue
		}
		n := live[ref]
		if n > 0 && n <= budget && n*2 < int(ref.Length) {
			budget -= n
			live[ref] = -1
			n = -1
			rewroteAny = true
		}
		if n < 0 {
			leaves[i].ref = storeio.PageRef{}
			leaves[i].member = 0
		}
	}
	if !rewroteAny {
		return
	}
	for ref, n := range live {
		if n < 0 {
			delete(live, ref)
		}
	}
}
