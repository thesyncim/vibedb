package durable

import "github.com/thesyncim/vibedb/internal/storeio"

// SortedReader reads the documents of ascending keys from one snapshot. It
// keeps the leaf of the last key, so the rows of a leaf share one lookup. The
// zero value is ready to use, by one goroutine at a time.
type SortedReader struct {
	snapshot *Snapshot
	cursor   storeio.PrimaryGraphCursor
	bounds   storeio.CommonPrimaryLeafBounds
	scratch  []byte
	open     bool
}

// Reset starts at the first key of another run of s, and lets go of what the
// last run kept. A nil s ends the last run.
func (r *SortedReader) Reset(s *Snapshot) {
	if r.open {
		r.scratch = r.cursor.ReleaseSpliceScratch()
		r.cursor.Close()
		r.cursor, r.open = storeio.PrimaryGraphCursor{}, false
	}
	r.snapshot = s
}

// AppendDocument is [Snapshot.AppendDocument] for a key no less than the last.
func (r *SortedReader) AppendDocument(dst, key []byte) ([]byte, bool, error) {
	s := r.snapshot
	if s == nil || s.collection == nil || s.state == nil {
		return dst, false, ErrClosed
	}
	if s.live != nil || s.collection.isColumnar() || s.state.root.PrimaryRoot == (storeio.PageRef{}) ||
		len(key) == 0 || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return s.AppendDocument(dst, key)
	}
	if !r.open {
		if err := r.seek(key); err != nil {
			return dst, false, err
		}
	}
	out, overflow, found, again, err := r.cursor.Find(dst, key)
	if again {
		r.Reset(s)
		if err := r.seek(key); err != nil {
			return dst, false, err
		}
		out, overflow, found, _, err = r.cursor.Find(dst, key)
	}
	if err != nil || !found {
		return dst, false, err
	}
	if overflow != (storeio.PageRef{}) {
		out, err = s.collection.appendPrimaryOverflowValue(dst, overflow, r.bounds)
	}
	return s.collection.decodeAppended(out, len(dst), err == nil, err)
}

func (r *SortedReader) seek(key []byte) error {
	s, root := r.snapshot, &r.snapshot.state.root
	r.bounds = storeio.CommonPrimaryLeafBounds{
		FileEnd: s.state.fileEnd, NextLogicalID: root.NextLogicalID, AllocationQuantum: root.PageSize,
	}
	if err := storeio.InitPrimaryGraphCursor(
		&r.cursor, s.collection.cache, root.PrimaryRoot, s.catalogBounds(), r.bounds, key, nil,
	); err != nil {
		return err
	}
	r.cursor.AdoptSpliceScratch(r.scratch)
	r.open = true
	return nil
}
