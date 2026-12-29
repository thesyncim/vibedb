package seglog

import (
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
)

func parseLowerHexID(src string) (fileID, bool) {
	var id fileID
	if len(src) != len(id)*2 {
		return fileID{}, false
	}
	for i := range len(src) {
		c := src[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return fileID{}, false
		}
	}
	n, err := hex.Decode(id[:], []byte(src))
	return id, err == nil && n == len(id) && id != (fileID{})
}

func parseSeglogSegmentName(name string) (fileID, bool) {
	const prefix, suffix = "segment-", ".dat"
	if len(name) != len(prefix)+32+len(suffix) || name[:len(prefix)] != prefix || name[len(name)-len(suffix):] != suffix {
		return fileID{}, false
	}
	return parseLowerHexID(name[len(prefix) : len(prefix)+32])
}

func parseSeglogCheckpointName(name string) (id fileID, isTemp bool, ok bool) {
	base := name
	if len(base) > 0 && base[0] == '.' {
		if len(base) <= 5 || base[len(base)-4:] != ".tmp" {
			return fileID{}, false, false
		}
		isTemp = true
		base = base[1 : len(base)-4]
	}
	const prefix, suffix = "catalog-checkpoint-", ".dat"
	if len(base) != len(prefix)+32+len(suffix) || base[:len(prefix)] != prefix || base[len(base)-len(suffix):] != suffix {
		return fileID{}, false, false
	}
	id, ok = parseLowerHexID(base[len(prefix) : len(prefix)+32])
	return id, isTemp, ok
}

// sweepStartupOrphans runs during cold Open after rebuild and resumeReclaim,
// before background workers start. It removes crashed temporary artifacts
// (.META.tmp, .catalog-checkpoint-*.dat.tmp) and unreferenced files whose
// cryptographic headers prove they were created by this exact LogID and authKey
// but never published into metadata (unpublished reserves and checkpoints).
// Foreign, unauthenticated, or bank-referenced files are never modified.
func (e *Engine) sweepStartupOrphans() error {
	if e == nil || e.log == nil || e.log.metadata == nil {
		return nil
	}
	dir := e.log.dir
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}

	protectedSegments := make(map[fileID]struct{}, len(e.log.state.Segments)+8)
	protectedCheckpoints := make(map[fileID]struct{}, 8)

	addSlot := func(slot metadataSlot) {
		if slot.Active.FileID != (fileID{}) {
			protectedSegments[slot.Active.FileID] = struct{}{}
		}
		if slot.HasPending && slot.Pending.FileID != (fileID{}) {
			protectedSegments[slot.Pending.FileID] = struct{}{}
		}
		for i := range slot.Reserves {
			if slot.Reserves[i].FileID != (fileID{}) {
				protectedSegments[slot.Reserves[i].FileID] = struct{}{}
			}
		}
		for i := 0; i < int(slot.RetiredCount) && i < len(slot.Retired); i++ {
			if slot.Retired[i].FileID != (fileID{}) {
				protectedSegments[slot.Retired[i].FileID] = struct{}{}
			}
		}
		if slot.CheckpointID != ([16]byte{}) {
			protectedCheckpoints[fileID(slot.CheckpointID)] = struct{}{}
		}
		if slot.PreviousCheckpointID != ([16]byte{}) {
			protectedCheckpoints[fileID(slot.PreviousCheckpointID)] = struct{}{}
		}
		for i := 0; i < int(slot.RetiredCheckpointCount) && i < len(slot.RetiredCheckpoints); i++ {
			if slot.RetiredCheckpoints[i].ID != (fileID{}) {
				protectedCheckpoints[slot.RetiredCheckpoints[i].ID] = struct{}{}
			}
		}
	}

	addSlot(e.log.metadata.slot)
	for i := range e.log.metadata.bankSlots {
		if e.log.metadata.bankUsable[i] {
			addSlot(e.log.metadata.bankSlots[i])
		}
	}
	if e.log.state.ActiveFileID != (fileID{}) {
		protectedSegments[e.log.state.ActiveFileID] = struct{}{}
	}
	for i := range e.log.state.Segments {
		if e.log.state.Segments[i].FileID != (fileID{}) {
			protectedSegments[e.log.state.Segments[i].FileID] = struct{}{}
		}
	}
	for i := range e.log.state.Reserves {
		if e.log.state.Reserves[i].FileID != (fileID{}) {
			protectedSegments[e.log.state.Reserves[i].FileID] = struct{}{}
		}
	}

	logID := e.log.state.LogID
	capacity := e.log.state.SegmentCapacity
	removed := false

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		path := filepath.Join(dir, name)
		info, lstatErr := os.Lstat(path)
		if lstatErr != nil || !info.Mode().IsRegular() {
			continue
		}

		if name == ".META.tmp" {
			didRemove, removeErr := removeOrphanFile(path, nil)
			if removeErr != nil {
				return removeErr
			}
			removed = removed || didRemove
			continue
		}

		if id, isTemp, ok := parseSeglogCheckpointName(name); ok {
			if isTemp {
				didRemove, removeErr := removeOrphanFile(path, nil)
				if removeErr != nil {
					return removeErr
				}
				removed = removed || didRemove
				continue
			}
			if _, keep := protectedCheckpoints[id]; keep {
				continue
			}
			if stat, authOK := authenticateOrphanCheckpoint(path, id, logID, e.authKey); authOK {
				didRemove, removeErr := removeOrphanFile(path, stat)
				if removeErr != nil {
					return removeErr
				}
				removed = removed || didRemove
			}
			continue
		}

		if id, ok := parseSeglogSegmentName(name); ok {
			if _, keep := protectedSegments[id]; keep {
				continue
			}
			if stat, authOK := authenticateOrphanReserve(path, id, capacity, logID, e.authKey); authOK {
				didRemove, removeErr := removeOrphanFile(path, stat)
				if removeErr != nil {
					return removeErr
				}
				removed = removed || didRemove
			}
		}
	}

	if removed {
		return syncDir(dir)
	}
	return nil
}

func removeOrphanFile(path string, expected os.FileInfo) (bool, error) {
	if expected != nil {
		check, err := os.Lstat(path)
		if err != nil || !os.SameFile(expected, check) {
			return false, nil
		}
	}
	if err := os.Remove(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func authenticateOrphanCheckpoint(path string, id fileID, logID [16]byte, key [32]byte) (os.FileInfo, bool) {
	file, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	stat, statErr := file.Stat()
	if statErr != nil || !stat.Mode().IsRegular() || stat.Size() < catalogCheckpointHeaderBytes+catalogCheckpointTrailerBytes || stat.Size() > int64(catalogCheckpointMaxBytes) {
		_ = file.Close()
		return nil, false
	}
	var trailer [catalogCheckpointTrailerBytes]byte
	readErr := readFullAt(file, trailer[:], stat.Size()-catalogCheckpointTrailerBytes)
	_ = file.Close()
	if readErr != nil {
		return nil, false
	}
	var digest [32]byte
	copy(digest[:], trailer[:32])
	authStat, authErr := authenticateCheckpointPath(path, id, logID, digest, key)
	if authErr != nil {
		return nil, false
	}
	return authStat, true
}

func authenticateOrphanReserve(path string, id fileID, capacity uint64, logID [16]byte, key [32]byte) (os.FileInfo, bool) {
	file, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	defer func() { _ = file.Close() }()
	stat, statErr := file.Stat()
	if statErr != nil || !stat.Mode().IsRegular() || stat.Size() != segmentHeaderBytes {
		return nil, false
	}
	var raw [segmentHeaderBytes]byte
	if err = readFullAt(file, raw[:], 0); err != nil {
		return nil, false
	}
	desc := reserveDescriptor{FileID: id, Capacity: capacity, Ready: true}
	if !allZero(raw[:segmentIdentityBytes]) || !validReserveCertificate(raw[segmentIdentityBytes:], desc, logID, key) {
		return nil, false
	}
	return stat, true
}
