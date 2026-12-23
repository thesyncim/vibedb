package seglog

import (
	"errors"
	"os"
	"sync"

	pb "go.etcd.io/raft/v3/raftpb"
)

func newReaderSlots(count int) []*segmentReader {
	if count <= 0 {
		return nil
	}
	readers := make([]*segmentReader, count)
	for i := range readers {
		readers[i] = &segmentReader{}
	}
	return readers
}

func (e *Engine) ensureReaderCondLocked() {
	if e.readerCond == nil {
		e.readerCond = sync.NewCond(&e.readerMu)
	}
}

func (e *Engine) closeReaderLocked(reader *segmentReader) error {
	if reader == nil {
		return nil
	}
	reader.state = segmentReaderEmpty
	if reader.file == nil {
		reader.routes = nil
		return nil
	}
	err := reader.file.Close()
	reader.file = nil
	reader.routes = nil
	return err
}

func (e *Engine) releaseReaderLease(reader *segmentReader) {
	if reader == nil {
		return
	}
	if reader.leases.Add(^uint32(0)) != 0 {
		return
	}
	if !reader.detached.Load() && e.readerWaiters.Load() == 0 {
		return
	}
	e.readerMu.Lock()
	e.ensureReaderCondLocked()
	if reader.state == segmentReaderDetached && reader.leases.Load() == 0 {
		_ = e.closeReaderLocked(reader)
		for i, candidate := range e.detachedReaders {
			if candidate == reader {
				last := len(e.detachedReaders) - 1
				e.detachedReaders[i] = e.detachedReaders[last]
				e.detachedReaders[last] = nil
				e.detachedReaders = e.detachedReaders[:last]
				break
			}
		}
	}
	e.readerCond.Broadcast()
	e.readerMu.Unlock()
}

// Valid reports whether the lease currently pins an active segment reader.
func (lease ReadLease) Valid() bool {
	return lease.state != nil && !lease.state.released.Load() && lease.state.reader != nil
}

// Close releases the pinned reader generation. A zero or copied lease is safe
// to close repeatedly.
func (lease ReadLease) Close() {
	if lease.state == nil || lease.state.released.Swap(true) {
		return
	}
	reader := lease.state.reader
	lease.state.reader = nil
	lease.state.engine.releaseReaderLease(reader)
}

func (e *Engine) bindLease(dst *ReadLease, reader *segmentReader) {
	if dst == nil {
		if reader != nil {
			e.releaseReaderLease(reader)
		}
		return
	}
	if reader == nil {
		dst.Close()
		return
	}
	if dst.state == nil {
		dst.state = &readLeaseState{}
	}
	dst.state.reader = reader
	dst.state.engine = e
	dst.state.released.Store(false)
}

// Read reads one entry through the pinned reader generation. The caller must
// keep the lease alive until this operation returns.
func (lease ReadLease) Read(location EntryLocation, dst []byte) ([]byte, error) {
	if lease.state == nil || lease.state.released.Load() || lease.state.reader == nil {
		return nil, ErrBounds
	}
	if location.SegmentID != lease.state.reader.id || location.Bytes > uint64(len(dst)) {
		return nil, ErrBounds
	}
	result := dst[:location.Bytes]
	if _, err := lease.state.reader.file.ReadAt(result, int64(location.Offset)); err != nil {
		return nil, err
	}
	return result, nil
}

func (e *Engine) acquireReaderLocked(segmentID uint64) (*segmentReader, ReadLease, bool) {
	reader, ok := e.acquireReaderRefLocked(segmentID)
	if !ok {
		return nil, ReadLease{}, false
	}
	return reader, ReadLease{state: &readLeaseState{reader: reader, engine: e}}, true
}

func (e *Engine) acquireReaderRefLocked(segmentID uint64) (*segmentReader, bool) {
	for _, reader := range e.readers {
		if reader == nil || reader.id != segmentID || reader.file == nil || reader.state != segmentReaderAccepting {
			continue
		}
		reader.leases.Add(1)
		return reader, true
	}
	return nil, false
}

func (e *Engine) detachReaderLocked(reader *segmentReader) error {
	if reader == nil || reader.file == nil {
		return nil
	}
	reader.state = segmentReaderDetached
	reader.detached.Store(true)
	if reader.leases.Load() != 0 {
		e.detachedReaders = append(e.detachedReaders, reader)
		return nil
	}
	return e.closeReaderLocked(reader)
}

func (e *Engine) PrepareSegment(segmentID uint64) error {
	_, _, err := e.prepareAndAcquireReader(segmentID, false)
	return err
}

func (e *Engine) findUnleasedReaderSlotLocked() int {
	for i := 0; i < len(e.readers); i++ {
		idx := (e.readerNext + i) % len(e.readers)
		candidate := e.readers[idx]
		if candidate == nil || candidate.file == nil || candidate.leases.Load() == 0 {
			e.readerNext = idx + 1
			return idx
		}
	}
	return -1
}

// prepareAndAcquireReader opens and caches a sealed segment reader without
// holding metaMu or readerMu across os.Open. When acquireLease is true, the
// returned reader has its lease count incremented before releasing readerMu,
// pinning the file against eviction, reclamation, and Close until
// releaseReaderLease is called.
func (e *Engine) prepareAndAcquireReader(segmentID uint64, acquireLease bool) (*segmentReader, bool, error) {
	e.metaMu.RLock()
	if e.log == nil {
		e.metaMu.RUnlock()
		return nil, false, ErrRaftState
	}
	if err := e.log.usable(); err != nil {
		e.metaMu.RUnlock()
		return nil, false, err
	}
	if e.closing {
		e.metaMu.RUnlock()
		return nil, false, os.ErrClosed
	}
	if segmentID == e.log.state.ActiveID {
		if acquireLease {
			e.readerMu.Lock()
			ar := e.activeReader
			if ar != nil && ar.id == segmentID && ar.file != nil && ar.state == segmentReaderAccepting {
				ar.leases.Add(1)
				e.readerMu.Unlock()
				e.metaMu.RUnlock()
				return ar, true, nil
			}
			e.readerMu.Unlock()
		}
		e.metaMu.RUnlock()
		return nil, true, nil
	}
	fid, ok := e.fileIDForSegment(segmentID)
	logID := e.log.state.LogID
	dir := e.log.dir
	authKey := e.authKey
	if !ok {
		e.metaMu.RUnlock()
		return nil, false, errBoundsReclaimedSegment
	}

	e.readerMu.Lock()
	e.ensureReaderCondLocked()
	if e.closing || len(e.readers) == 0 {
		e.readerMu.Unlock()
		e.metaMu.RUnlock()
		return nil, false, errBoundsNoReaders
	}
	for _, reader := range e.readers {
		if reader != nil && reader.id == segmentID && reader.file != nil && reader.state == segmentReaderAccepting {
			if acquireLease {
				reader.leases.Add(1)
				e.readerMu.Unlock()
				e.metaMu.RUnlock()
				return reader, false, nil
			}
			e.readerMu.Unlock()
			e.metaMu.RUnlock()
			return nil, false, nil
		}
	}
	hasUnleased := false
	for _, candidate := range e.readers {
		if candidate == nil || candidate.file == nil || candidate.leases.Load() == 0 {
			hasUnleased = true
			break
		}
	}
	e.readerMu.Unlock()
	e.metaMu.RUnlock()
	if !hasUnleased {
		return nil, false, ErrBackpressure
	}

	// Open the segment file and construct its lazy route reader outside metaMu
	// and readerMu so concurrent PersistWave commits never stall behind disk I/O.
	f, err := os.Open(segmentPath(dir, fid))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			e.metaMu.RLock()
			reclaimed := false
			if e.log != nil {
				_, stillLive := e.fileIDForSegment(segmentID)
				reclaimed = !stillLive
			}
			e.metaMu.RUnlock()
			if reclaimed {
				return nil, false, errBoundsReclaimedSegment
			}
		}
		return nil, false, err
	}
	routes, err := newLazyRouteReader(f, authKey, logID, segmentID, 4, true)
	if err != nil {
		_ = f.Close()
		return nil, false, err
	}

	// Re-validate under metaMu.RLock -> readerMu.Lock before installing so a
	// segment reclaimed or closed while opening cannot enter the reader cache.
	e.metaMu.RLock()
	if e.log == nil {
		e.metaMu.RUnlock()
		_ = f.Close()
		return nil, false, ErrRaftState
	}
	if err := e.log.usable(); err != nil {
		e.metaMu.RUnlock()
		_ = f.Close()
		return nil, false, err
	}
	if e.closing {
		e.metaMu.RUnlock()
		_ = f.Close()
		return nil, false, os.ErrClosed
	}
	currentFID, stillLive := e.fileIDForSegment(segmentID)
	if !stillLive || currentFID != fid {
		e.metaMu.RUnlock()
		_ = f.Close()
		return nil, false, errBoundsReclaimedSegment
	}

	e.readerMu.Lock()
	e.ensureReaderCondLocked()
	if e.closing || len(e.readers) == 0 {
		e.readerMu.Unlock()
		e.metaMu.RUnlock()
		_ = f.Close()
		return nil, false, errBoundsNoReaders
	}
	for _, reader := range e.readers {
		if reader != nil && reader.id == segmentID && reader.file != nil && reader.state == segmentReaderAccepting {
			if acquireLease {
				reader.leases.Add(1)
			}
			e.readerMu.Unlock()
			e.metaMu.RUnlock()
			_ = f.Close()
			if acquireLease {
				return reader, false, nil
			}
			return nil, false, nil
		}
	}
	slot := e.findUnleasedReaderSlotLocked()
	if slot < 0 {
		e.readerMu.Unlock()
		e.metaMu.RUnlock()
		_ = f.Close()
		return nil, false, ErrBackpressure
	}
	var oldFile *os.File
	if old := e.readers[slot]; old != nil && old.file != nil {
		old.state = segmentReaderEmpty
		oldFile = old.file
		old.file = nil
		old.routes = nil
	}
	newReader := &segmentReader{id: segmentID, generation: segmentID, file: f, routes: routes, state: segmentReaderAccepting}
	if acquireLease {
		newReader.leases.Store(1)
	}
	e.readers[slot] = newReader
	e.readerMu.Unlock()
	e.metaMu.RUnlock()

	if oldFile != nil {
		_ = oldFile.Close()
	}
	if acquireLease {
		return newReader, false, nil
	}
	return nil, false, nil
}

// prepareSegmentRLocked requires the caller to hold metaMu (either RLock or
// Lock). It is retained for internal write-path callers that already hold
// metaMu.Lock (such as batch validation). All reader-cache mutations remain
// serialized by readerMu.
func (e *Engine) prepareSegmentRLocked(segmentID uint64) error {
	if e.log == nil {
		return ErrRaftState
	}
	if err := e.log.usable(); err != nil {
		return err
	}
	if e.closing {
		return os.ErrClosed
	}
	if segmentID == e.log.state.ActiveID {
		return nil
	}
	fileID, ok := e.fileIDForSegment(segmentID)
	logID := e.log.state.LogID
	dir := e.log.dir
	if !ok {
		return errBoundsReclaimedSegment
	}

	e.readerMu.Lock()
	defer e.readerMu.Unlock()
	e.ensureReaderCondLocked()
	if e.closing || len(e.readers) == 0 {
		return errBoundsNoReaders
	}
	for _, reader := range e.readers {
		if reader != nil && reader.id == segmentID && reader.file != nil && reader.state == segmentReaderAccepting {
			return nil
		}
	}
	slot := e.findUnleasedReaderSlotLocked()
	if slot < 0 {
		return ErrBackpressure
	}
	old := e.readers[slot]
	if old != nil && old.file != nil {
		if err := e.closeReaderLocked(old); err != nil {
			return err
		}
	}
	f, err := os.Open(segmentPath(dir, fileID))
	if err != nil {
		return err
	}
	routes, err := newLazyRouteReader(f, e.authKey, logID, segmentID, 4, true)
	if err != nil {
		_ = f.Close()
		return err
	}
	e.readers[slot] = &segmentReader{id: segmentID, generation: segmentID, file: f, routes: routes, state: segmentReaderAccepting}
	return nil
}

func (e *Engine) fileIDForSegment(segmentID uint64) (fileID, bool) {
	if segmentID <= e.log.state.AnchorID {
		return fileID{}, false
	}
	ordinal := segmentID - e.log.state.AnchorID - 1
	if ordinal >= uint64(len(e.log.state.Segments)) {
		return fileID{}, false
	}
	meta := e.log.state.Segments[ordinal]
	if meta.ID != segmentID || meta.FileID == (fileID{}) {
		return fileID{}, false
	}
	return meta.FileID, true
}

// ReadLocation reads exactly one entry value without decoding its containing
// wave. Returned bytes alias dst and remain valid until the caller reuses dst.
func (e *Engine) ReadLocation(location EntryLocation, dst []byte) ([]byte, error) {
	if location.Bytes > uint64(len(dst)) {
		return nil, ErrBounds
	}
	e.metaMu.RLock()
	if e.log == nil {
		e.metaMu.RUnlock()
		return nil, ErrRaftState
	}
	if err := e.log.usable(); err != nil {
		e.metaMu.RUnlock()
		return nil, err
	}
	if e.closing {
		e.metaMu.RUnlock()
		return nil, os.ErrClosed
	}
	if location.SegmentID == e.log.state.ActiveID {
		e.readerMu.Lock()
		ar := e.activeReader
		if ar != nil && ar.id == location.SegmentID && ar.file != nil && ar.state == segmentReaderAccepting {
			ar.leases.Add(1)
			e.readerMu.Unlock()
			e.metaMu.RUnlock()
			result := dst[:location.Bytes]
			_, err := ar.file.ReadAt(result, int64(location.Offset))
			e.releaseReaderLease(ar)
			if err != nil {
				return nil, err
			}
			return result, nil
		}
		e.readerMu.Unlock()
		result := dst[:location.Bytes]
		_, err := e.log.active.ReadAt(result, int64(location.Offset))
		e.metaMu.RUnlock()
		if err != nil {
			return nil, err
		}
		return result, nil
	}
	e.metaMu.RUnlock()
	e.readerMu.Lock()
	reader, ok := e.acquireReaderRefLocked(location.SegmentID)
	e.readerMu.Unlock()
	if !ok {
		return nil, ErrBounds
	}
	result := dst[:location.Bytes]
	_, err := reader.file.ReadAt(result, int64(location.Offset))
	e.releaseReaderLease(reader)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// Lookup returns one immutable location without cloning the group's index.
// compacted distinguishes a missing historical index from an unavailable one.
func (e *Engine) Lookup(group, index uint64) (location EntryLocation, term uint64, compacted, ok bool) {
	location, term, compacted, ok, err := e.LookupExact(group, index)
	if err != nil {
		e.metaMu.Lock()
		_ = e.log.poison(err)
		e.metaMu.Unlock()
		return EntryLocation{}, 0, false, false
	}
	return location, term, compacted, ok
}

func (e *Engine) LookupExact(group, index uint64) (location EntryLocation, term uint64, compacted, ok bool, err error) {
	location, term, compacted, ok, _, err = e.lookupExactRef(group, index, false)
	return location, term, compacted, ok, err
}

// lookupExactRef resolves an entry location without holding metaMu across
// sealed-segment opens or route-block reads. When pinReader is true and
// location.Bytes != 0, the returned *segmentReader has its lease incremented
// and must be released by the caller via releaseReaderLease.
func findEntryIndexGE(entries []EntryLocation, target uint64) int {
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if entries[mid].Index < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func findEntryIndexGT(entries []EntryLocation, target uint64) int {
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if entries[mid].Index <= target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func (e *Engine) lookupExactRef(group, index uint64, pinReader bool) (location EntryLocation, term uint64, compacted, ok bool, reader *segmentReader, err error) {
	if e == nil {
		return EntryLocation{}, 0, false, false, nil, ErrPoisoned
	}
	if !e.usableRCU() {
		return EntryLocation{}, 0, false, false, nil, ErrPoisoned
	}
	if g := e.lookupGroupRCU(group); g != nil {
		if m, mok := g.meta.loadMetadata(); mok {
			base := max(m.Checkpoint.Index, m.TruncateIndex)
			if index < base {
				return EntryLocation{}, 0, true, false, nil, nil
			}
			if index == base {
				baseTerm := m.TruncateTerm
				if m.Checkpoint.Index == base {
					baseTerm = m.Checkpoint.Term
				}
				return EntryLocation{}, baseTerm, false, true, nil, nil
			}
		}
	}
	for attempt := 0; attempt < 4; attempt++ {
		e.metaMu.RLock()
		if e.log == nil || e.log.usable() != nil {
			e.metaMu.RUnlock()
			return EntryLocation{}, 0, false, false, nil, ErrPoisoned
		}
		g, exists := e.groups[group]
		if !exists {
			e.metaMu.RUnlock()
			return EntryLocation{}, 0, false, false, nil, nil
		}
		base := max(g.Checkpoint.Index, g.TruncateIndex)
		if index < base {
			e.metaMu.RUnlock()
			return EntryLocation{}, 0, true, false, nil, nil
		}
		if index == base {
			baseTerm := g.TruncateTerm
			if g.Checkpoint.Index == base {
				baseTerm = g.Checkpoint.Term
			}
			e.metaMu.RUnlock()
			return EntryLocation{}, baseTerm, false, true, nil, nil
		}
		position := findEntryIndexGE(g.Entries, index)
		if position < len(g.Entries) && g.Entries[position].Index == index {
			loc := g.Entries[position]
			if !pinReader || loc.Bytes == 0 {
				e.metaMu.RUnlock()
				return loc, loc.Term, false, true, nil, nil
			}
			if loc.SegmentID == e.log.state.ActiveID {
				e.readerMu.Lock()
				ar := e.activeReader
				if ar != nil && ar.id == loc.SegmentID && ar.file != nil && ar.state == segmentReaderAccepting {
					ar.leases.Add(1)
					e.readerMu.Unlock()
					e.metaMu.RUnlock()
					return loc, loc.Term, false, true, ar, nil
				}
				e.readerMu.Unlock()
				e.metaMu.RUnlock()
				return loc, loc.Term, false, true, nil, nil
			}
			// loc resides in a frozen-pending segment; try fast reader pin first.
			e.readerMu.Lock()
			cached, acquired := e.acquireReaderRefLocked(loc.SegmentID)
			e.readerMu.Unlock()
			e.metaMu.RUnlock()
			if acquired {
				return loc, loc.Term, false, true, cached, nil
			}
			prepared, _, prepErr := e.prepareAndAcquireReader(loc.SegmentID, true)
			if prepErr != nil {
				if errors.Is(prepErr, errBoundsReclaimedSegment) {
					continue
				}
				return EntryLocation{}, 0, false, false, nil, prepErr
			}
			return loc, loc.Term, false, true, prepared, nil
		}
		var run sealedRunRef
		foundRun := false
		for i := len(g.sealed) - 1; i >= 0; i-- {
			candidate := g.sealed[i]
			if index >= candidate.First && index <= candidate.Last {
				run = candidate
				foundRun = true
				break
			}
		}
		if !foundRun {
			e.metaMu.RUnlock()
			return EntryLocation{}, 0, false, false, nil, nil
		}
		// Inline single-entry runs need no segment file read when no lease is requested.
		if run.DescriptorCount == 0 && !pinReader {
			e.metaMu.RUnlock()
			if run.First != run.Last || !validRouteEntry(run.Inline) {
				return EntryLocation{}, 0, false, false, nil, ErrCorrupt
			}
			route := run.Inline
			return EntryLocation{
				SegmentID:  run.SegmentID,
				Offset:     route.ExtentOffset,
				Bytes:      route.ExtentBytes,
				Index:      index,
				Term:       route.Term,
				Type:       pb.EntryType(route.Type),
				DataOffset: route.DataOffset,
				DataBytes:  route.DataBytes,
				BatchID:    route.BatchID,
				ExtentID:   route.ExtentID,
			}, route.Term, false, true, nil, nil
		}
		// Fast path: acquire already-cached reader under metaMu.RLock -> readerMu.Lock.
		e.readerMu.Lock()
		pinned, acquired := e.acquireReaderRefLocked(run.SegmentID)
		e.readerMu.Unlock()
		e.metaMu.RUnlock()

		if !acquired {
			var prepErr error
			pinned, _, prepErr = e.prepareAndAcquireReader(run.SegmentID, true)
			if prepErr != nil {
				if errors.Is(prepErr, errBoundsReclaimedSegment) {
					// Segment was reclaimed concurrently after dropping metaMu;
					// re-run lookup to observe the compacted/replaced state.
					continue
				}
				return EntryLocation{}, 0, false, false, nil, prepErr
			}
			if pinned == nil {
				continue
			}
		}
		// Route lookup executes completely outside e.metaMu while pinned keeps
		// the file descriptor alive against eviction, Reclaim, and Close.
		pinned.routesMu.Lock()
		route, routeErr := pinned.routes.Point(run, index)
		pinned.routesMu.Unlock()
		if routeErr != nil {
			e.releaseReaderLease(pinned)
			return EntryLocation{}, 0, false, false, nil, routeErr
		}
		loc := EntryLocation{
			SegmentID:  run.SegmentID,
			Offset:     route.ExtentOffset,
			Bytes:      route.ExtentBytes,
			Index:      index,
			Term:       route.Term,
			Type:       pb.EntryType(route.Type),
			DataOffset: route.DataOffset,
			DataBytes:  route.DataBytes,
			BatchID:    route.BatchID,
			ExtentID:   route.ExtentID,
		}
		if pinReader && loc.Bytes != 0 {
			return loc, route.Term, false, true, pinned, nil
		}
		e.releaseReaderLease(pinned)
		return loc, route.Term, false, true, nil, nil
	}
	return EntryLocation{}, 0, false, false, nil, ErrBounds
}

// AcquireLocation pins the cached reader for a previously returned location.
// For active-segment locations, it pins the active segment reader so a
// concurrent rotation cannot invalidate the fd before Read finishes.
func (e *Engine) AcquireLocation(location EntryLocation) (ReadLease, error) {
	if e == nil {
		return ReadLease{}, ErrRaftState
	}
	e.metaMu.RLock()
	if e.log == nil {
		e.metaMu.RUnlock()
		return ReadLease{}, ErrRaftState
	}
	if err := e.log.usable(); err != nil {
		e.metaMu.RUnlock()
		return ReadLease{}, err
	}
	if e.closing {
		e.metaMu.RUnlock()
		return ReadLease{}, os.ErrClosed
	}
	if location.SegmentID == e.log.state.ActiveID {
		e.readerMu.Lock()
		ar := e.activeReader
		if ar != nil && ar.id == location.SegmentID && ar.file != nil && ar.state == segmentReaderAccepting {
			ar.leases.Add(1)
			e.readerMu.Unlock()
			e.metaMu.RUnlock()
			return ReadLease{state: &readLeaseState{reader: ar, engine: e}}, nil
		}
		e.readerMu.Unlock()
		e.metaMu.RUnlock()
		return ReadLease{}, nil
	}
	e.metaMu.RUnlock()
	e.readerMu.Lock()
	reader, ok := e.acquireReaderRefLocked(location.SegmentID)
	e.readerMu.Unlock()
	if !ok {
		return ReadLease{}, ErrBounds
	}
	return ReadLease{state: &readLeaseState{reader: reader, engine: e}}, nil
}

// LookupExactLease resolves a location and pins its reader atomically with
// respect to reader eviction, rotation, and segment reclamation. The returned
// EntryLocation remains a plain copy; callers own the lease until Close.
func (e *Engine) LookupExactLease(group, index uint64) (location EntryLocation, term uint64, compacted, ok bool, lease ReadLease, err error) {
	location, term, compacted, ok, reader, err := e.lookupExactRef(group, index, true)
	if err != nil || !ok || compacted || location.Bytes == 0 || reader == nil {
		if reader != nil {
			e.releaseReaderLease(reader)
		}
		return location, term, compacted, ok, ReadLease{}, err
	}
	return location, term, compacted, ok, ReadLease{state: &readLeaseState{reader: reader, engine: e}}, nil
}

// LookupRangeInto resolves up to len(dst) contiguous entry locations starting
// at lo (bounded by hi and the covering segment/run) under a single metadata
// lock and binds one pinned ReadLease covering the returned segment into lease.
// The caller must call lease.Close() when done reading from the segment; reusing
// the same ReadLease across calls avoids heap allocation.
func (e *Engine) LookupRangeInto(group, lo, hi uint64, dst []EntryLocation, lease *ReadLease) (n int, compacted bool, err error) {
	if lease != nil {
		lease.Close()
	}
	if e == nil {
		return 0, false, ErrRaftState
	}
	if lo >= hi || len(dst) == 0 {
		return 0, false, nil
	}
	for attempt := 0; attempt < 4; attempt++ {
		e.metaMu.RLock()
		if e.log == nil {
			e.metaMu.RUnlock()
			return 0, false, ErrRaftState
		}
		if err := e.log.usable(); err != nil {
			e.metaMu.RUnlock()
			return 0, false, err
		}
		if e.closing {
			e.metaMu.RUnlock()
			return 0, false, os.ErrClosed
		}
		g, exists := e.groups[group]
		if !exists {
			e.metaMu.RUnlock()
			return 0, false, nil
		}
		base := max(g.Checkpoint.Index, g.TruncateIndex)
		if lo <= base {
			e.metaMu.RUnlock()
			return 0, true, nil
		}
		wantEnd := hi
		if limit := lo + uint64(len(dst)); limit > lo && limit < wantEnd {
			wantEnd = limit
		}
		position := findEntryIndexGE(g.Entries, lo)
		if position < len(g.Entries) && g.Entries[position].Index == lo {
			segID := g.Entries[position].SegmentID
			count := 0
			anyBytes := false
			for position+count < len(g.Entries) {
				entry := g.Entries[position+count]
				if entry.Index != lo+uint64(count) || entry.Index >= wantEnd || entry.SegmentID != segID {
					break
				}
				dst[count] = entry
				if entry.Bytes != 0 {
					anyBytes = true
				}
				count++
			}
			if !anyBytes {
				e.metaMu.RUnlock()
				return count, false, nil
			}
			if segID == e.log.state.ActiveID {
				e.readerMu.Lock()
				ar := e.activeReader
				if ar != nil && ar.id == segID && ar.file != nil && ar.state == segmentReaderAccepting {
					ar.leases.Add(1)
					e.readerMu.Unlock()
					e.metaMu.RUnlock()
					e.bindLease(lease, ar)
					return count, false, nil
				}
				e.readerMu.Unlock()
				e.metaMu.RUnlock()
				return count, false, nil
			}
			e.readerMu.Lock()
			cached, acquired := e.acquireReaderRefLocked(segID)
			e.readerMu.Unlock()
			e.metaMu.RUnlock()
			if acquired {
				e.bindLease(lease, cached)
				return count, false, nil
			}
			prepared, _, prepErr := e.prepareAndAcquireReader(segID, true)
			if prepErr != nil {
				if errors.Is(prepErr, errBoundsReclaimedSegment) {
					continue
				}
				return 0, false, prepErr
			}
			if prepared == nil {
				continue
			}
			e.bindLease(lease, prepared)
			return count, false, nil
		}
		var run sealedRunRef
		foundRun := false
		for i := len(g.sealed) - 1; i >= 0; i-- {
			candidate := g.sealed[i]
			if lo >= candidate.First && lo <= candidate.Last {
				run = candidate
				foundRun = true
				break
			}
		}
		if !foundRun {
			e.metaMu.RUnlock()
			return 0, false, nil
		}
		batchEnd := min(wantEnd, run.Last+1)
		count := int(batchEnd - lo)
		e.readerMu.Lock()
		pinned, acquired := e.acquireReaderRefLocked(run.SegmentID)
		e.readerMu.Unlock()
		e.metaMu.RUnlock()
		if !acquired {
			var prepErr error
			pinned, _, prepErr = e.prepareAndAcquireReader(run.SegmentID, true)
			if prepErr != nil {
				if errors.Is(prepErr, errBoundsReclaimedSegment) {
					continue
				}
				return 0, false, prepErr
			}
			if pinned == nil {
				continue
			}
		}
		pinned.routesMu.Lock()
		routeErr := pinned.routes.RangeInto(run, lo, batchEnd, dst[:count])
		pinned.routesMu.Unlock()
		if routeErr != nil {
			e.releaseReaderLease(pinned)
			return 0, false, routeErr
		}
		e.bindLease(lease, pinned)
		return count, false, nil
	}
	return 0, false, ErrBounds
}

// LookupAndRead fuses location resolution with reader acquisition for both
// active and sealed read paths without allocating a ReadLease handle.
func (e *Engine) LookupAndRead(group, index uint64, dst []byte) (location EntryLocation, data []byte, term uint64, compacted, ok bool, err error) {
	location, term, compacted, ok, reader, err := e.lookupExactRef(group, index, true)
	if err != nil || !ok || compacted || location.Bytes == 0 {
		if reader != nil {
			e.releaseReaderLease(reader)
		}
		return location, nil, term, compacted, ok, err
	}
	if reader != nil {
		defer e.releaseReaderLease(reader)
		if location.Bytes > uint64(len(dst)) {
			return location, nil, term, compacted, ok, ErrBounds
		}
		result := dst[:location.Bytes]
		if _, err = reader.file.ReadAt(result, int64(location.Offset)); err != nil {
			return location, nil, term, compacted, ok, err
		}
		return location, result, term, compacted, ok, nil
	}
	data, err = e.ReadLocation(location, dst)
	return location, data, term, compacted, ok, err
}
