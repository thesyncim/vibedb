package raftstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/raftstore/seglog"
	pb "go.etcd.io/raft/v3/raftpb"
)

var nodeCheckpointMagic = [8]byte{'V', 'D', 'B', 'C', 'K', 'P', 0, 0}

func checkpointAAD(logID [16]byte, group, index, term uint64, id [16]byte) [56]byte {
	var aad [56]byte
	copy(aad[:16], logID[:])
	binary.LittleEndian.PutUint64(aad[16:24], group)
	binary.LittleEndian.PutUint64(aad[24:32], index)
	binary.LittleEndian.PutUint64(aad[32:40], term)
	copy(aad[40:56], id[:])
	return aad
}

// publishCheckpointPinnedKey durably writes and syncs the group checkpoint
// file and leaves (group, cp.ID) pinned in s.inFlightCheckpoints on success.
// Callers MUST call s.unpinCheckpoint(group, cp.ID) once the referencing log
// wave has been published (or abandoned on error).
func (s *NodeStore) publishCheckpointPinnedKey(group uint64, snapshot *pb.Snapshot) (seglog.Checkpoint, error) {
	if snapshot == nil || snapshot.GetMetadata() == nil || snapshot.GetMetadata().GetConfState() == nil {
		return seglog.Checkpoint{}, ErrInvalid
	}
	plain, err := marshalSnapshot(snapshot)
	if err != nil {
		return seglog.Checkpoint{}, err
	}
	digest := sha256.Sum256(plain)
	var id [16]byte
	copy(id[:], digest[:16])
	s.beginPublishCheckpoint(group, id)
	published := false
	defer func() {
		if !published {
			s.unpinCheckpoint(group, id)
		}
	}()
	index, term := snapshot.GetMetadata().GetIndex(), snapshot.GetMetadata().GetTerm()
	aad := checkpointAAD(s.engine.LogID(), group, index, term, id)
	nonce := s.cryptoWork.deriveObjectNonce("node-checkpoint", group, digest)
	ciphertext := s.crypto.aead.Seal(nil, nonce[:], plain, aad[:])
	var header [96]byte
	copy(header[:8], nodeCheckpointMagic[:])
	binary.LittleEndian.PutUint16(header[8:10], 1)
	binary.LittleEndian.PutUint64(header[16:24], group)
	binary.LittleEndian.PutUint64(header[24:32], index)
	binary.LittleEndian.PutUint64(header[32:40], term)
	copy(header[40:72], digest[:])
	copy(header[72:84], nonce[:])
	binary.LittleEndian.PutUint32(header[84:88], uint32(len(ciphertext)))
	name := nodeCheckpointName(group, id)
	tmp := filepath.Join(s.dir, nodeCheckpointDir, "."+name+".tmp")
	final := filepath.Join(s.dir, nodeCheckpointDir, name)
	if _, statErr := os.Stat(final); statErr == nil {
		existing, loadErr := s.loadCheckpointForMember(group, 0, seglog.Checkpoint{ID: id, Index: index, Term: term})
		if loadErr == nil {
			existingPlain, marshalErr := marshalSnapshot(existing)
			if marshalErr == nil && sha256.Sum256(existingPlain) == digest && bytes.Equal(existingPlain, plain) {
				// An earlier attempt may have returned after rename but before
				// directory sync. Existence is not proof of durable publication.
				file, openErr := os.OpenFile(final, os.O_RDWR, 0)
				if openErr != nil {
					return seglog.Checkpoint{}, openErr
				}
				if syncErr := errors.Join(file.Sync(), file.Close()); syncErr != nil {
					return seglog.Checkpoint{}, syncErr
				}
				if syncErr := syncNodeDirectory(filepath.Join(s.dir, nodeCheckpointDir)); syncErr != nil {
					return seglog.Checkpoint{}, syncErr
				}
				published = true
				return seglog.Checkpoint{ID: id, Index: index, Term: term}, nil
			}
		}
		return seglog.Checkpoint{}, ErrCorrupt
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return seglog.Checkpoint{}, statErr
	}
	if orphan, readErr := os.ReadFile(tmp); readErr == nil {
		if len(orphan) == len(header)+len(ciphertext) && bytes.Equal(orphan[:len(header)], header[:]) && bytes.Equal(orphan[len(header):], ciphertext) {
			orphanFile, openErr := os.OpenFile(tmp, os.O_RDWR, 0)
			if openErr != nil {
				return seglog.Checkpoint{}, openErr
			}
			if syncErr := errors.Join(orphanFile.Sync(), orphanFile.Close()); syncErr != nil {
				return seglog.Checkpoint{}, syncErr
			}
			if renameErr := os.Rename(tmp, final); renameErr != nil {
				return seglog.Checkpoint{}, renameErr
			}
			if syncErr := syncNodeDirectory(filepath.Join(s.dir, nodeCheckpointDir)); syncErr != nil {
				return seglog.Checkpoint{}, syncErr
			}
			published = true
			return seglog.Checkpoint{ID: id, Index: index, Term: term}, nil
		}
		if removeErr := os.Remove(tmp); removeErr != nil {
			return seglog.Checkpoint{}, removeErr
		}
		if syncErr := syncNodeDirectory(filepath.Join(s.dir, nodeCheckpointDir)); syncErr != nil {
			return seglog.Checkpoint{}, syncErr
		}
	} else if !errors.Is(readErr, os.ErrNotExist) {
		return seglog.Checkpoint{}, readErr
	}
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return seglog.Checkpoint{}, errors.Join(ErrCheckpointUnwritten, err)
	}
	if _, err = f.Write(header[:]); err == nil {
		_, err = f.Write(ciphertext)
	}
	var renamed bool
	if err == nil {
		var onTempWritten, onFileSynced, onRenamed, onDirSynced func() error
		if s.checkpointHookTest != nil {
			onTempWritten = func() error { return s.checkpointHookTest(CheckpointTempWritten) }
			onFileSynced = func() error { return s.checkpointHookTest(CheckpointFileSynced) }
			onRenamed = func() error { return s.checkpointHookTest(CheckpointRenamed) }
			onDirSynced = func() error { return s.checkpointHookTest(CheckpointDirectorySynced) }
		}
		renamed, _, err = syncAndPublishTempFile(
			f, tmp, final, filepath.Join(s.dir, nodeCheckpointDir),
			onTempWritten, onFileSynced, onRenamed, onDirSynced,
		)
	}
	if err != nil {
		if renamed || s.checkpointLeaveTempTest {
			return seglog.Checkpoint{}, err
		}
		_ = f.Close()
		// A failed sync can lose pages that a later sync of the same file
		// reports as written. Only a retry that starts a new file is safe.
		if removeErr := os.Remove(tmp); removeErr != nil {
			return seglog.Checkpoint{}, errors.Join(err, removeErr)
		}
		return seglog.Checkpoint{}, errors.Join(ErrCheckpointUnwritten, err)
	}
	published = true
	return seglog.Checkpoint{ID: id, Index: index, Term: term}, nil
}

func syncAndPublishTempFile(
	file *os.File, tmp, final, dir string,
	onTempWritten, onFileSynced, onRenamed, onDirSynced func() error,
) (renamed, hookFailed bool, err error) {
	if onTempWritten != nil {
		if err = onTempWritten(); err != nil {
			return false, true, err
		}
	}
	if err = file.Sync(); err != nil {
		return false, false, err
	}
	if onFileSynced != nil {
		if err = onFileSynced(); err != nil {
			return false, true, err
		}
	}
	if err = file.Close(); err != nil {
		return false, false, err
	}
	if err = os.Rename(tmp, final); err != nil {
		return false, false, err
	}
	if onRenamed != nil {
		if err = onRenamed(); err != nil {
			return true, true, err
		}
	}
	if err = syncNodeDirectory(dir); err != nil {
		return true, false, err
	}
	if onDirSynced != nil {
		if err = onDirSynced(); err != nil {
			return true, true, err
		}
	}
	return true, false, nil
}

func syncNodeDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}

// publishGroupCheckpointSequenced durably publishes an application checkpoint
// and then references it from the shared log. It is called only by the device
// sequencer, which makes the logical prefix truncation an ordered control wave.
func (s *NodeStore) publishGroupCheckpointSequenced(group uint64, snapshot *pb.Snapshot) error {
	prevID, err := s.publishGroupCheckpointSequencedLocked(group, snapshot)
	if err != nil {
		return err
	}
	if prevID != ([16]byte{}) {
		s.reclaimSupersededCheckpoint(group, prevID)
	}
	return nil
}

func (s *NodeStore) publishGroupCheckpointSequencedLocked(group uint64, snapshot *pb.Snapshot) ([16]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.poisoned != nil {
		if s.poisoned != nil {
			return [16]byte{}, errors.Join(ErrPersistenceUnknown, s.poisoned)
		}
		return [16]byte{}, ErrClosed
	}
	if err := s.proveNamespace(); err != nil {
		s.poisonWithStateLock(err)
		return [16]byte{}, errors.Join(ErrPersistenceUnknown, err)
	}
	const op = "publish group checkpoint"
	index, term := snapshot.GetMetadata().GetIndex(), snapshot.GetMetadata().GetTerm()
	descriptor, err := s.activeGroupLocked(op, group, ErrGroupSuperseded)
	if err != nil {
		return [16]byte{}, err
	}
	if err = validateSnapshotBase(snapshot, 0); err != nil {
		return [16]byte{}, groupRefusal(op, group, err, "checkpoint %d/%d", index, term)
	}
	if conf := snapshot.GetMetadata().GetConfState(); !slices.Contains(conf.GetVoters(), descriptor.MemberID) &&
		!slices.Contains(conf.GetLearners(), descriptor.MemberID) {
		// The applied state removed this replica; its node base must keep
		// naming the local member, and the replica is awaiting retirement.
		return [16]byte{}, groupRefusal(op, group, ErrGroupSuperseded,
			"checkpoint %d/%d ConfState %v excludes local member %d", index, term, conf, descriptor.MemberID)
	}
	if flushErr := s.flushCommitHintsDecoupledLocked([]uint64{group}); flushErr != nil {
		return [16]byte{}, flushErr
	}
	metadata, ok := s.engine.Metadata(group)
	if !ok {
		return [16]byte{}, groupRefusal(op, group, ErrInvalid, "registered group has no log metadata")
	}
	if index < metadata.Checkpoint.Index {
		return [16]byte{}, groupRefusal(op, group, ErrGroupSuperseded,
			"checkpoint %d/%d is below the published base %d/%d", index, term, metadata.Checkpoint.Index, metadata.Checkpoint.Term)
	}
	if index > metadata.Hard.Commit {
		return [16]byte{}, groupRefusal(op, group, ErrInvalid,
			"checkpoint %d/%d is above the durable commit %d", index, term, metadata.Hard.Commit)
	}
	if index == metadata.Checkpoint.Index {
		if term != metadata.Checkpoint.Term {
			return [16]byte{}, ErrRetryConflict
		}
		current, err := s.loadCheckpoint(group, metadata.Checkpoint)
		if err != nil {
			return [16]byte{}, err
		}
		currentBytes, err := marshalSnapshot(current)
		if err != nil {
			return [16]byte{}, err
		}
		candidateBytes, err := marshalSnapshot(snapshot)
		if err != nil {
			return [16]byte{}, err
		}
		if !bytes.Equal(currentBytes, candidateBytes) {
			return [16]byte{}, ErrRetryConflict
		}
		return [16]byte{}, nil
	}
	_, storedTerm, compacted, found, err := s.engine.LookupExact(group, index)
	if err != nil {
		return [16]byte{}, err
	}
	if compacted || !found || storedTerm != term {
		// The index is committed and above the published base, so the log
		// must hold it at the checkpoint's term.
		return [16]byte{}, groupRefusal(op, group, ErrInvalid,
			"checkpoint %d/%d does not match the log (found=%t compacted=%t term=%d, base %d, commit %d)",
			index, term, found, compacted, storedTerm, metadata.Checkpoint.Index, metadata.Hard.Commit)
	}
	prevID := metadata.Checkpoint.ID
	checkpoint, err := s.publishCheckpointPinnedKey(group, snapshot)
	if err != nil {
		return [16]byte{}, err
	}
	defer s.unpinCheckpoint(group, checkpoint.ID)
	s.waveCheckpoint[0] = checkpoint
	s.waveBatches[0] = seglog.ReadyBatch{GroupID: group, Checkpoint: &s.waveCheckpoint[0]}
	if s.checkpointHookTest != nil {
		if err = s.checkpointHookTest(CheckpointBeforeLogReference); err != nil {
			return [16]byte{}, err
		}
	}
	wave := seglog.Wave{ID: checkpointWaveID(group, checkpoint), Batches: s.waveBatches[:1]}
	if s.persistWaveTest != nil {
		err = s.persistWaveTest(wave)
	} else {
		err = s.engine.PersistWave(wave)
	}
	if err != nil {
		return [16]byte{}, s.classifyPersistWaveError("publish group checkpoint", wave, err)
	}
	if err = s.proveNamespace(); err != nil {
		s.poisonWithStateLock(err)
		return [16]byte{}, errors.Join(ErrPersistenceUnknown, err)
	}
	s.stateMu.Lock()
	s.publishCoordinatesLocked(group, nil, nil)
	s.cacheValid = false
	s.stateMu.Unlock()
	if prevID == checkpoint.ID {
		return [16]byte{}, nil
	}
	return prevID, nil
}

func (s *NodeStore) loadCheckpoint(group uint64, cp seglog.Checkpoint) (*pb.Snapshot, error) {
	descriptor, ok := s.descriptorForLogKey(group)
	if !ok {
		return nil, ErrCorrupt
	}
	return s.loadCheckpointForMember(group, descriptor.MemberID, cp)
}

// A newly registering group is not in the authoritative descriptor index yet.
// Verify its staged checkpoint without publishing a descriptor prematurely.
func (s *NodeStore) loadCheckpointForMember(group, memberID uint64, cp seglog.Checkpoint) (*pb.Snapshot, error) {
	data, err := os.ReadFile(filepath.Join(s.dir, nodeCheckpointDir, nodeCheckpointName(group, cp.ID)))
	if err != nil {
		return nil, err
	}
	if len(data) < 96 || !bytes.Equal(data[:8], nodeCheckpointMagic[:]) || binary.LittleEndian.Uint16(data[8:10]) != 1 ||
		!allZero(data[10:16]) || binary.LittleEndian.Uint64(data[16:24]) != group ||
		binary.LittleEndian.Uint64(data[24:32]) != cp.Index || binary.LittleEndian.Uint64(data[32:40]) != cp.Term ||
		!allZero(data[88:96]) {
		return nil, ErrCorrupt
	}
	var digest [32]byte
	copy(digest[:], data[40:72])
	if !bytes.Equal(cp.ID[:], digest[:16]) {
		return nil, ErrCorrupt
	}
	var nonce [12]byte
	copy(nonce[:], data[72:84])
	length := int(binary.LittleEndian.Uint32(data[84:88]))
	if length != len(data)-96 {
		return nil, ErrCorrupt
	}
	aad := checkpointAAD(s.engine.LogID(), group, cp.Index, cp.Term, cp.ID)
	ws := s.getReadWorkspace()
	wantNonce := ws.cryptoWork.deriveObjectNonce("node-checkpoint", group, digest)
	s.putReadWorkspace(ws)
	if nonce != wantNonce {
		return nil, ErrCorrupt
	}
	plain, err := s.crypto.aead.Open(nil, nonce[:], data[96:], aad[:])
	if err != nil || sha256.Sum256(plain) != digest {
		return nil, ErrCorrupt
	}
	return unmarshalSnapshot(plain, memberID)
}
