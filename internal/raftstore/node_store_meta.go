package raftstore

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/raftstore/seglog"
	pb "go.etcd.io/raft/v3/raftpb"
)

func openNodeMeta(data []byte, expected NodeIdentity, key Key, bounds nodeStoreBounds) (NodeIdentity, [16]byte, error) {
	var zero [16]byte
	if len(data) < nodeMetaHeaderBytes+16 || !bytes.Equal(data[:8], nodeMetaMagic[:]) ||
		binary.LittleEndian.Uint16(data[8:10]) != 1 || !allZero(data[14:16]) || !allZero(data[44:48]) {
		return NodeIdentity{}, zero, ErrCorrupt
	}
	keyIDBytes := int(binary.LittleEndian.Uint16(data[10:12]))
	wrappedBytes := int(binary.LittleEndian.Uint16(data[12:14]))
	headerBytes := nodeMetaHeaderBytes + keyIDBytes + wrappedBytes
	if headerBytes > len(data)-16 || !bytes.Equal(data[nodeMetaHeaderBytes:nodeMetaHeaderBytes+keyIDBytes], []byte(key.ID)) ||
		(key.Wrapped != nil && !bytes.Equal(data[nodeMetaHeaderBytes+keyIDBytes:headerBytes], key.Wrapped)) {
		return NodeIdentity{}, zero, ErrIdentityMismatch
	}
	var logID [16]byte
	copy(logID[:], data[16:32])
	cryptoState, err := makeFileCrypto(key, logID)
	if err != nil {
		return NodeIdentity{}, zero, err
	}
	nonce := deriveNonce(cryptoState.nonceKey, "node-meta", 0)
	if !bytes.Equal(data[32:44], nonce[:]) {
		return NodeIdentity{}, zero, ErrCorrupt
	}
	plain, err := cryptoState.aead.Open(nil, nonce[:], data[headerBytes:], data[:headerBytes])
	if err != nil {
		return NodeIdentity{}, zero, ErrCorrupt
	}
	identity, storedBounds, err := unmarshalNodeIdentity(plain)
	if err != nil {
		return NodeIdentity{}, zero, err
	}
	if identity != expected || storedBounds != bounds {
		return NodeIdentity{}, zero, ErrIdentityMismatch
	}
	return identity, logID, nil
}

func (s *NodeStore) bootstrap(bootstraps []NodeBootstrap) error {
	if !slices.IsSortedFunc(bootstraps, func(a, b NodeBootstrap) int { return cmp.Compare(a.Descriptor.LogKey, b.Descriptor.LogKey) }) {
		return ErrInvalid
	}
	batches := make([]seglog.ReadyBatch, len(bootstraps)+1)
	pinned := make([]groupCheckpointKey, 0, len(bootstraps))
	defer func() {
		for _, key := range pinned {
			s.unpinCheckpoint(key.group, key.id)
		}
	}()
	for i, b := range bootstraps {
		if err := validateSnapshotBase(b.Snapshot, b.Descriptor.MemberID); err != nil {
			return err
		}
		checkpoint, err := s.publishCheckpointPinnedKey(b.Descriptor.LogKey, b.Snapshot)
		if err != nil {
			return err
		}
		pinned = append(pinned, groupCheckpointKey{group: b.Descriptor.LogKey, id: checkpoint.ID})
		h := b.HardState
		if h == nil {
			h = &pb.HardState{}
			h.Term = uint64Pointer(checkpoint.Term)
			h.Commit = uint64Pointer(checkpoint.Index)
		}
		batches[i] = seglog.ReadyBatch{GroupID: b.Descriptor.LogKey, Checkpoint: &checkpoint, Hard: &seglog.HardState{Term: h.GetTerm(), Vote: h.GetVote(), Commit: h.GetCommit()}}
	}
	s.plainArena = s.plainArena[:0]
	descriptorEntries := make([]seglog.Entry, 0, len(bootstraps))
	for i := range bootstraps {
		start := len(s.plainArena)
		var err error
		s.plainArena, err = appendGroupDescriptor(s.plainArena, bootstraps[i].Descriptor)
		if err != nil {
			return err
		}
		descriptorEntries = append(descriptorEntries, seglog.Entry{Index: uint64(i + 1), Term: 1, DataOffset: uint64(start), DataBytes: uint64(len(s.plainArena) - start)})
	}
	descriptorHard := seglog.HardState{Term: 1, Commit: uint64(len(descriptorEntries))}
	batches[len(bootstraps)] = seglog.ReadyBatch{GroupID: nodeDescriptorGroup, Entries: descriptorEntries, Hard: &descriptorHard}
	id := bootstrapWaveID(batches)
	copy(s.waveBatches[:], batches)
	if err := s.packWaveExtents(id, len(batches)); err != nil {
		return err
	}
	return s.engine.PersistWave(seglog.Wave{ID: id, Batches: s.waveBatches[:len(batches)], Blob: s.cipherArena})
}

func (s *NodeStore) bindNamespace() error {
	directory, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	meta, err := os.Open(filepath.Join(s.dir, nodeMetaName))
	if err != nil {
		_ = directory.Close()
		return err
	}
	stat, err := meta.Stat()
	if err != nil {
		_ = meta.Close()
		_ = directory.Close()
		return err
	}
	s.pinnedDir, s.metaFile, s.metaSize = directory, meta, stat.Size()
	s.dirPathNUL, s.metaNameNUL = s.dir+"\x00", nodeMetaName+"\x00"
	return s.proveNamespace()
}

func (s *NodeStore) proveNamespace() error {
	if s.namespaceProofTest != nil {
		return s.namespaceProofTest()
	}
	return provePinnedNamedFile(s.pinnedDir, s.dirPathNUL, s.metaNameNUL, s.metaFile, s.metaSize)
}

func bootstrapWaveID(batches []seglog.ReadyBatch) seglog.WaveID {
	h := sha256.New()
	var word [8]byte
	for i := range batches {
		binary.LittleEndian.PutUint64(word[:], batches[i].GroupID)
		_, _ = h.Write(word[:])
		if batches[i].Checkpoint != nil {
			_, _ = h.Write(batches[i].Checkpoint.ID[:])
		} else {
			binary.LittleEndian.PutUint64(word[:], uint64(len(batches[i].Entries)))
			_, _ = h.Write(word[:])
		}
	}
	var id seglog.WaveID
	copy(id[:], h.Sum(nil))
	return id
}

func checkpointWaveID(group uint64, checkpoint seglog.Checkpoint) seglog.WaveID {
	var canonical [48]byte
	copy(canonical[:16], []byte("node-checkpoint\x00"))
	binary.LittleEndian.PutUint64(canonical[16:24], group)
	copy(canonical[24:40], checkpoint.ID[:])
	binary.LittleEndian.PutUint64(canonical[40:48], checkpoint.Index)
	digest := sha256.Sum256(canonical[:])
	var id seglog.WaveID
	copy(id[:], digest[:])
	return id
}

// Checkpoint ciphertext authenticates the group as well as the content. Equal
// application snapshots in different groups must not share a physical object.
func nodeCheckpointName(group uint64, id [16]byte) string {
	return fmt.Sprintf("%016x-%x.chk", group, id)
}

func (s *NodeStore) rebuildDescriptors(limit int) error {
	metadata, ok := s.engine.Metadata(nodeDescriptorGroup)
	if !ok || metadata.LastIndex > uint64(limit) || metadata.Hard.Term != 1 || metadata.Hard.Vote != 0 || metadata.Hard.Commit != metadata.LastIndex {
		return ErrCorrupt
	}
	// A prepared capacity node has a durable descriptor-group hard state but
	// no descriptors until its first enrollment. Accept only that exact genesis
	// state; an absent or partially truncated descriptor catalog is corruption.
	if metadata.LastIndex == 0 && metadata != (seglog.GroupMetadata{Hard: seglog.HardState{Term: 1}, FirstIndex: 1}) {
		return ErrCorrupt
	}
	descriptors := make([]GroupDescriptor, 0, limit)
	order := make([]uint32, 0, limit)
	first := uint64(1)
	if metadata.Checkpoint != (seglog.Checkpoint{}) {
		if metadata.Checkpoint.Index != metadata.TruncateIndex || metadata.Checkpoint.Term != 1 || metadata.TruncateTerm != 1 || metadata.FirstIndex != metadata.Checkpoint.Index+1 {
			return ErrCorrupt
		}
		var err error
		descriptors, err = s.readDescriptorCatalog(metadata.Checkpoint, limit)
		if err != nil {
			return err
		}
		for index := range descriptors {
			order = append(order, uint32(index))
		}
		first = metadata.Checkpoint.Index + 1
	} else if metadata.FirstIndex != 1 || metadata.TruncateIndex != 0 {
		return ErrCorrupt
	}
	for index := first; index <= metadata.LastIndex; index++ {
		location, _, compacted, found, err := s.engine.LookupExact(nodeDescriptorGroup, index)
		if err != nil || compacted || !found {
			return ErrCorrupt
		}
		entry, err := s.readEntry(nodeDescriptorGroup, location)
		if err != nil {
			return err
		}
		descriptor, err := decodeGroupDescriptor(entry.GetData())
		if err != nil || descriptor.LogKey != index {
			return ErrCorrupt
		}
		if descriptor.LogKey != uint64(len(descriptors))+1 {
			return ErrCorrupt
		}
		descriptors = append(descriptors, descriptor)
		order = append(order, uint32(len(descriptors)-1))
	}
	// Every replica keeps its immutable log. The latest authenticated
	// descriptor for each group is the only current lookup target.
	order = order[:0]
	var retiredLogKeys []uint64
	for index, descriptor := range descriptors {
		if isRetiredGroupDescriptor(descriptor) {
			retiredKey := retiredDescriptorLogKey(descriptor)
			position, found := slices.BinarySearchFunc(order, descriptor.GroupID, func(i uint32, group [16]byte) int {
				return bytes.Compare(descriptors[i].GroupID[:], group[:])
			})
			if !found || descriptors[order[position]].LogKey != retiredKey || descriptors[order[position]].StoreID != descriptor.StoreID {
				return ErrCorrupt
			}
			order = slices.Delete(order, position, position+1)
			retiredLogKeys = append(retiredLogKeys, retiredKey)
			continue
		}
		position, found := slices.BinarySearchFunc(order, descriptor.GroupID, func(i uint32, group [16]byte) int {
			return bytes.Compare(descriptors[i].GroupID[:], group[:])
		})
		if found {
			if !replacementDescriptor(descriptors[order[position]], descriptor) {
				return ErrCorrupt
			}
			for _, prior := range descriptors[:index] {
				if isRetiredGroupDescriptor(prior) {
					continue
				}
				if prior.GroupID == descriptor.GroupID && (prior.MemberID == descriptor.MemberID || prior.StoreID == descriptor.StoreID) {
					return ErrCorrupt
				}
			}
		} else {
			order = append(order, 0)
			copy(order[position+1:], order[position:len(order)-1])
		}
		order[position] = uint32(index)
	}
	if len(retiredLogKeys) > 1 {
		slices.Sort(retiredLogKeys)
		retiredLogKeys = slices.Compact(retiredLogKeys)
	}
	s.descriptors, s.descriptorOrder, s.retiredLogKeys, s.nextLogKey = descriptors, order, retiredLogKeys, uint64(len(descriptors))+1
	s.publishStateSnapshotLocked()
	return nil
}
func writeNodeMeta(dir string, identity NodeIdentity, key Key, logID [16]byte, bounds nodeStoreBounds, cryptoState fileCrypto) error {
	plain, err := marshalNodeIdentity(identity, bounds)
	if err != nil {
		return err
	}
	if len(key.ID) > math.MaxUint16 || len(key.Wrapped) > math.MaxUint16 {
		return ErrBounds
	}
	header := make([]byte, nodeMetaHeaderBytes+len(key.ID)+len(key.Wrapped))
	copy(header[:8], nodeMetaMagic[:])
	binary.LittleEndian.PutUint16(header[8:10], 1)
	binary.LittleEndian.PutUint16(header[10:12], uint16(len(key.ID)))
	binary.LittleEndian.PutUint16(header[12:14], uint16(len(key.Wrapped)))
	copy(header[16:32], logID[:])
	nonce := deriveNonce(cryptoState.nonceKey, "node-meta", 0)
	copy(header[32:44], nonce[:])
	copy(header[nodeMetaHeaderBytes:], key.ID)
	copy(header[nodeMetaHeaderBytes+len(key.ID):], key.Wrapped)
	ciphertext := cryptoState.aead.Seal(nil, nonce[:], plain, header)
	path := filepath.Join(dir, nodeMetaName)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(header); err == nil {
		_, err = f.Write(ciphertext)
	}
	if err == nil {
		err = pageio.DataSync(f)
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(pageio.DataSync(directory), directory.Close())
}

func replacementDescriptor(previous, next GroupDescriptor) bool {
	if previous.MemberID == next.MemberID || previous.StoreID == next.StoreID {
		return false
	}
	next.LogKey, next.MemberID, next.StoreID = previous.LogKey, previous.MemberID, previous.StoreID
	return next == previous
}
