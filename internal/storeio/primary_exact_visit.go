package storeio

import "fmt"

// VisitPrimaryExactPackInventory validates and streams an authoritative pack
// inventory with bounded memory. Exact page and pack counts turn cycles,
// premature tails, and trailing links into corruption. Pack refs must remain
// globally sorted and nonoverlapping across inventory-page boundaries.

// VisitPrimaryExactIndexRefs authenticates and streams every page reachable
// from one exact-index root. The walk keeps at most the root and catalog depth
// leased, allowing a post-publication retirement driver to enqueue extents
// without retaining a graph-sized reference set.
func VisitPrimaryExactIndexRefs(
	cache *PageCache,
	root PageRef,
	bounds PrimaryExactIndexBounds,
	visit func(PageRef) error,
) error {
	if cache == nil || root == (PageRef{}) || visit == nil {
		return fmt.Errorf("%w: exact-index graph visitor", ErrInvalidWrite)
	}
	lease, err := cache.Acquire(root)
	if err != nil {
		return err
	}
	view, err := OpenPrimaryExactRootPage(lease.Page(), root, bounds)
	if err != nil {
		lease.Release()
		return err
	}
	if err := visit(root); err != nil {
		lease.Release()
		return err
	}
	walker := primaryExactRefWalker{
		cache: cache, bounds: bounds, visit: visit,
	}
	for index := uint32(0); index < uint32(view.Len()); index++ {
		entry, ok := view.Entry(index)
		if !ok {
			lease.Release()
			return ErrPrimaryExactIndexCorrupt
		}
		if entry.Catalog == (PageRef{}) {
			continue
		}
		seen, err := walker.catalog(entry.Catalog, index)
		if err != nil {
			lease.Release()
			return err
		}
		if seen != uint64(entry.LeafCount) {
			lease.Release()
			return primaryExactCorrupt("catalog leaf count")
		}
	}
	lease.Release()
	return nil
}

type seenPageRefSet struct {
	slots []PageRef
	used  int
}

func hashPageRef(ref PageRef) uint64 {
	h := ref.Offset ^ (ref.LogicalID * 0x9e3779b97f4a7c15) ^ (ref.Generation << 17) ^ uint64(ref.Length) ^ (uint64(ref.Kind) << 40)
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}

func (s *seenPageRefSet) add(ref PageRef) bool {
	if len(s.slots) == 0 {
		s.slots = make([]PageRef, 16)
	} else if (s.used+1)*2 > len(s.slots) {
		old := s.slots
		s.slots = make([]PageRef, len(old)*2)
		mask := uint64(len(s.slots) - 1)
		for _, prev := range old {
			if prev == (PageRef{}) {
				continue
			}
			for pos := hashPageRef(prev) & mask; ; pos = (pos + 1) & mask {
				if s.slots[pos] == (PageRef{}) {
					s.slots[pos] = prev
					break
				}
			}
		}
	}
	mask := uint64(len(s.slots) - 1)
	for pos := hashPageRef(ref) & mask; ; pos = (pos + 1) & mask {
		cur := s.slots[pos]
		if cur == ref {
			return false
		}
		if cur == (PageRef{}) {
			s.slots[pos] = ref
			s.used++
			return true
		}
	}
}

type primaryExactRefWalker struct {
	cache     *PageCache
	bounds    PrimaryExactIndexBounds
	visit     func(PageRef) error
	seenPacks seenPageRefSet
}

func (w *primaryExactRefWalker) catalog(ref PageRef, indexID uint32) (uint64, error) {
	lease, err := w.cache.Acquire(ref)
	if err != nil {
		return 0, err
	}
	view, err := OpenPrimaryExactCatalogPage(lease.Page(), ref, w.bounds)
	if err != nil {
		lease.Release()
		return 0, err
	}
	if err := w.visit(ref); err != nil {
		lease.Release()
		return 0, err
	}
	var count uint64
	if view.Level() == 1 {
		for index := uint32(0); index < uint32(view.Len()); index++ {
			child, ok := view.Child(index)
			if !ok {
				lease.Release()
				return 0, ErrPrimaryExactIndexCorrupt
			}
			childCount, err := w.catalog(child, indexID)
			if err != nil || count > ^uint64(0)-childCount {
				lease.Release()
				if err != nil {
					return 0, err
				}
				return 0, primaryExactCorrupt("catalog leaf count")
			}
			count += childCount
		}
		lease.Release()
		return count, nil
	}
	err = view.ForEachEntry(func(entry PrimaryExactCatalogEntry) error {
		leafLease, err := w.cache.Acquire(entry.Leaf)
		if err != nil {
			return err
		}
		switch entry.Leaf.Kind {
		case PagePrimaryExactPack:
			var decoder PrimaryExactPackDecoder
			if err := decoder.Prepare(PrimaryExactPackMaxPayloadBytes - PrimaryExactPackHeaderBytes); err != nil {
				leafLease.Release()
				return err
			}
			if err := OpenPrimaryExactPackPage(leafLease.Page(), entry.Leaf, w.bounds, &decoder); err != nil {
				leafLease.Release()
				return err
			}
			if _, err := decoder.Member(int(entry.Member), indexID); err != nil {
				leafLease.Release()
				return err
			}
		default:
			_, err = OpenPrimaryExactLeafPage(leafLease.Page(), entry.Leaf, w.bounds)
			if err != nil {
				leafLease.Release()
				return err
			}
		}
		leafLease.Release()
		if w.seenPacks.add(entry.Leaf) {
			if err := w.visit(entry.Leaf); err != nil {
				return err
			}
		}
		count++
		return nil
	})
	lease.Release()
	return count, err
}
