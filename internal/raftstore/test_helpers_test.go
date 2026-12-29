package raftstore

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

func currentTagContext(slot int, fileID [16]byte) []byte {
	result := make([]byte, 17)
	result[0] = byte(slot)
	copy(result[1:], fileID[:])
	return result
}

func marshalCurrentPayload(state currentState) ([]byte, error) {
	return appendCurrentPayload(make([]byte, 0, 236), state)
}

func marshalGenerationSeal(seal generationSeal) ([]byte, error) {
	return appendGenerationSeal(make([]byte, 0, generationSealPayloadBytes), seal)
}

func marshalReadyPayload(batch raftmodel.PersistBatch) ([]byte, error) {
	return marshalReadyPayloadInto(nil, batch)
}

func marshalRetainedEntries(entries []*pb.Entry) ([]byte, error) {
	if len(entries) == 0 || len(entries) > MaxReadyEntries {
		return nil, fmt.Errorf("%w: retained entry count", ErrBounds)
	}
	capacity := retainedPayloadHeaderBytes
	var dataBytes uint64
	for _, entry := range entries {
		if entry == nil || len(entry.ProtoReflect().GetUnknown()) != 0 ||
			entry.GetType() < pb.EntryNormal || entry.GetType() > pb.EntryConfChangeV2 ||
			entry.GetIndex() == 0 || entry.GetIndex() == math.MaxUint64 ||
			entry.GetTerm() == 0 || entry.GetTerm() == math.MaxUint64 ||
			len(entry.GetData()) > raftmodel.MaxProposalBytes ||
			capacity > math.MaxInt-32-len(entry.GetData()) {
			return nil, fmt.Errorf("%w: retained entry geometry", ErrBounds)
		}
		capacity += 32 + len(entry.GetData())
		dataBytes += uint64(len(entry.GetData()))
	}
	result := make([]byte, capacity)
	copy(result[0:8], retainedMagic[:])
	binary.LittleEndian.PutUint16(result[8:10], codecVersion)
	binary.LittleEndian.PutUint32(result[12:16], uint32(len(entries)))
	binary.LittleEndian.PutUint64(result[16:24], dataBytes)
	off := retainedPayloadHeaderBytes
	for _, entry := range entries {
		data := entry.GetData()
		binary.LittleEndian.PutUint32(result[off:], uint32(entry.GetType()))
		binary.LittleEndian.PutUint64(result[off+8:], entry.GetTerm())
		binary.LittleEndian.PutUint64(result[off+16:], entry.GetIndex())
		binary.LittleEndian.PutUint32(result[off+24:], uint32(len(data)))
		off += 32
		off += copy(result[off:], data)
	}
	return result, nil
}

func unmarshalRecord(data []byte, header headerState, options normalizedOptions) (decodedRecord, error) {
	if len(data) < recordPrefixBytes {
		return decodedRecord{}, fmt.Errorf("%w: short record", ErrCorrupt)
	}
	envelope, err := inspectRecordPrefix(data[:recordPrefixBytes], header, options)
	if err != nil {
		return decodedRecord{}, err
	}
	return unmarshalInspectedRecord(data, envelope, header, nil)
}
