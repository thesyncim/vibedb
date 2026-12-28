package raftstore

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"
)

type groupCheckpointKey struct {
	group uint64
	id    [16]byte
}

func decodeLowerHexNibble(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	default:
		return 0, false
	}
}

func decodeLowerHex(dst []byte, src string) bool {
	if len(src) != len(dst)*2 {
		return false
	}
	for i := range dst {
		hi, ok1 := decodeLowerHexNibble(src[i*2])
		lo, ok2 := decodeLowerHexNibble(src[i*2+1])
		if !ok1 || !ok2 {
			return false
		}
		dst[i] = (hi << 4) | lo
	}
	return true
}

// parseGroupCheckpointArtifact strictly parses per-group checkpoint filenames
// ("%016x-%032x.chk") and their temp files (".%016x-%032x.chk.tmp").
// Descriptor catalog files ("descriptor-catalog-*.chk") and any other files
// return ok=false and are never touched by group checkpoint GC.
func parseGroupCheckpointArtifact(name string) (group uint64, id [16]byte, isTemp bool, ok bool) {
	base := name
	if len(base) > 0 && base[0] == '.' {
		if len(base) <= 5 || base[len(base)-4:] != ".tmp" {
			return 0, [16]byte{}, false, false
		}
		isTemp = true
		base = base[1 : len(base)-4]
	}
	const suffix = ".chk"
	if len(base) != 16+1+32+len(suffix) || base[16] != '-' || base[len(base)-len(suffix):] != suffix {
		return 0, [16]byte{}, false, false
	}
	var groupBytes [8]byte
	if !decodeLowerHex(groupBytes[:], base[:16]) {
		return 0, [16]byte{}, false, false
	}
	if !decodeLowerHex(id[:], base[17:49]) {
		return 0, [16]byte{}, false, false
	}
	return binary.BigEndian.Uint64(groupBytes[:]), id, isTemp, true
}

// pinCheckpoint pins (group, id) in s.inFlightCheckpoints so concurrent GC
// never unlinks the file while a read (Snapshot / InitialState) is active.
func (s *NodeStore) pinCheckpoint(group uint64, id [16]byte) {
	if id == ([16]byte{}) {
		return
	}
	key := groupCheckpointKey{group: group, id: id}
	s.checkpointMu.Lock()
	if s.inFlightCheckpoints == nil {
		s.inFlightCheckpoints = make(map[groupCheckpointKey]int)
	}
	s.inFlightCheckpoints[key]++
	s.checkpointMu.Unlock()
}

// beginPublishCheckpoint pins (group, id) and advances checkpointPublishSeq
// before any temp or final checkpoint file is created or adopted.
func (s *NodeStore) beginPublishCheckpoint(group uint64, id [16]byte) {
	if id == ([16]byte{}) {
		return
	}
	key := groupCheckpointKey{group: group, id: id}
	s.checkpointMu.Lock()
	if s.inFlightCheckpoints == nil {
		s.inFlightCheckpoints = make(map[groupCheckpointKey]int)
	}
	s.checkpointPublishSeq++
	s.inFlightCheckpoints[key]++
	s.checkpointMu.Unlock()
}

func (s *NodeStore) unpinCheckpoint(group uint64, id [16]byte) {
	if id == ([16]byte{}) {
		return
	}
	key := groupCheckpointKey{group: group, id: id}
	s.checkpointMu.Lock()
	if refs := s.inFlightCheckpoints[key]; refs <= 1 {
		delete(s.inFlightCheckpoints, key)
	} else {
		s.inFlightCheckpoints[key] = refs - 1
	}
	s.checkpointMu.Unlock()
}

// ReclaimCheckpoints safely unlinks superseded per-group checkpoint files
// (%016x-%x.chk) and orphaned temporary files (.%016x-%x.chk.tmp) that are
// not referenced by any live group's durable metadata, published coordinate
// cut, or in-flight checkpoint publication/read. Descriptor catalog files and
// unrelated entries are never modified.
func (s *NodeStore) ReclaimCheckpoints() error {
	if s == nil {
		return ErrInvalid
	}
	s.stateMu.RLock()
	if err := s.usableReadLocked(); err != nil {
		s.stateMu.RUnlock()
		return err
	}
	s.maintenance.Add(1)
	s.stateMu.RUnlock()
	defer s.maintenance.Done()
	return s.reclaimCheckpointsOnce()
}

func (s *NodeStore) reclaimCheckpointsOnce() error {
	s.checkpointGCMu.Lock()
	defer s.checkpointGCMu.Unlock()

	dir := filepath.Join(s.dir, nodeCheckpointDir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}

	// Snapshot all active, cached, and in-flight checkpoint references AFTER
	// ReadDir so no file created after ReadDir can be observed and mistaken
	// for an orphan. Lock order: stateMu -> coordinateMu -> checkpointMu.
	protected := make(map[groupCheckpointKey]struct{})
	var seqBefore uint64

	s.stateMu.RLock()
	if err := s.usableReadLocked(); err != nil {
		s.stateMu.RUnlock()
		return err
	}
	for _, idx := range s.descriptorOrder {
		d := s.descriptors[idx]
		if isRetiredGroupDescriptor(d) {
			continue
		}
		if len(s.retiredLogKeys) != 0 {
			if _, retired := slices.BinarySearch(s.retiredLogKeys, d.LogKey); retired {
				continue
			}
		}
		if meta, ok := s.engine.Metadata(d.LogKey); ok && meta.Checkpoint.ID != ([16]byte{}) {
			protected[groupCheckpointKey{group: d.LogKey, id: meta.Checkpoint.ID}] = struct{}{}
		}
	}
	s.coordinateMu.RLock()
	for group, cut := range s.coordinates {
		if cut.checkpoint.ID != ([16]byte{}) {
			protected[groupCheckpointKey{group: group, id: cut.checkpoint.ID}] = struct{}{}
		}
	}
	s.coordinateMu.RUnlock()
	s.checkpointMu.Lock()
	for key, refs := range s.inFlightCheckpoints {
		if refs > 0 {
			protected[key] = struct{}{}
		}
	}
	seqBefore = s.checkpointPublishSeq
	s.checkpointMu.Unlock()
	s.stateMu.RUnlock()

	removed := false
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		group, id, isTemp, ok := parseGroupCheckpointArtifact(name)
		if !ok {
			continue
		}
		key := groupCheckpointKey{group: group, id: id}
		if !isTemp {
			if _, keep := protected[key]; keep {
				continue
			}
		}
		s.checkpointMu.Lock()
		if s.checkpointPublishSeq != seqBefore || s.inFlightCheckpoints[key] > 0 {
			s.checkpointMu.Unlock()
			continue
		}
		removeErr := os.Remove(filepath.Join(dir, name))
		s.checkpointMu.Unlock()
		if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			return removeErr
		}
		if removeErr == nil {
			removed = true
		}
	}
	if removed {
		return syncNodeDirectory(dir)
	}
	return nil
}

// reclaimSupersededCheckpoint performs an O(1) targeted removal of a single
// superseded or retired checkpoint file without scanning the directory. It
// runs outside s.mu after durability succeeds and preserves every live,
// cached, or in-flight checkpoint.
func (s *NodeStore) reclaimSupersededCheckpoint(group uint64, id [16]byte) {
	if s == nil || id == ([16]byte{}) {
		return
	}
	s.stateMu.RLock()
	if s.usableReadLocked() != nil || s.engine == nil {
		s.stateMu.RUnlock()
		return
	}
	s.maintenance.Add(1)
	key := groupCheckpointKey{group: group, id: id}
	if s.isActiveLogKeyLocked(group) {
		if meta, ok := s.engine.Metadata(group); ok && meta.Checkpoint.ID == id {
			s.stateMu.RUnlock()
			s.maintenance.Done()
			return
		}
	}
	s.coordinateMu.RLock()
	if cut, ok := s.coordinates[group]; ok && cut.checkpoint.ID == id {
		s.coordinateMu.RUnlock()
		s.stateMu.RUnlock()
		s.maintenance.Done()
		return
	}
	s.coordinateMu.RUnlock()
	s.checkpointMu.Lock()
	if s.inFlightCheckpoints[key] > 0 {
		s.checkpointMu.Unlock()
		s.stateMu.RUnlock()
		s.maintenance.Done()
		return
	}
	seqBefore := s.checkpointPublishSeq
	s.checkpointMu.Unlock()
	s.stateMu.RUnlock()
	defer s.maintenance.Done()

	s.checkpointMu.Lock()
	if s.checkpointPublishSeq != seqBefore || s.inFlightCheckpoints[key] > 0 {
		s.checkpointMu.Unlock()
		return
	}
	dir := filepath.Join(s.dir, nodeCheckpointDir)
	err := os.Remove(filepath.Join(dir, nodeCheckpointName(group, id)))
	s.checkpointMu.Unlock()
	if err == nil {
		_ = syncNodeDirectory(dir)
	}
}
