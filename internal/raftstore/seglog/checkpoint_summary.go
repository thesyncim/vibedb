package seglog

import (
	"encoding/binary"
	"io"
)

const (
	checkpointSummaryHard = 1 << iota
	checkpointSummaryTruncate
	checkpointSummaryCheckpoint
	checkpointSummaryReady
	checkpointSummaryWave
)

type checkpointGroupSummary struct {
	GroupID uint64
	Summary sealedRunSummary
}

func summaryFlags(s sealedRunSummary, waveBit byte) byte {
	var flags byte
	if s.Hard != (HardState{}) {
		flags |= summaryHard
	}
	if s.TruncateIndex != 0 {
		flags |= summaryTruncate
	}
	if s.Checkpoint != (Checkpoint{}) {
		flags |= summaryCheckpoint
	}
	if s.NodeIncarnation != 0 {
		flags |= summaryReady
	}
	if s.LatestWaveID != (WaveID{}) {
		flags |= waveBit
	}
	return flags
}

func appendSummaryFields(dst []byte, s sealedRunSummary, flags, waveBit byte, inlineWave bool) ([]byte, error) {
	if flags&summaryHard != 0 {
		dst = appendUvarint(dst, s.Hard.Term)
		dst = appendUvarint(dst, s.Hard.Vote)
		dst = appendUvarint(dst, s.Hard.Commit)
	}
	if flags&summaryTruncate != 0 {
		dst = appendUvarint(dst, s.TruncateIndex)
		dst = appendUvarint(dst, s.TruncateTerm)
	}
	if flags&summaryCheckpoint != 0 {
		dst = append(dst, s.Checkpoint.ID[:]...)
		dst = appendUvarint(dst, s.Checkpoint.Index)
		dst = appendUvarint(dst, s.Checkpoint.Term)
	}
	if flags&summaryReady != 0 {
		dst = appendUvarint(dst, s.NodeIncarnation)
		dst = appendUvarint(dst, s.ReadyID)
		dst = append(dst, s.ReadyDigest[:]...)
		dst = append(dst, s.ReadyWaveID[:]...)
	}
	if flags&waveBit != 0 {
		if inlineWave {
			dst = append(dst, s.LatestWaveID[:]...)
			dst = append(dst, s.LatestWaveDigest[:]...)
			dst = appendUvarint(dst, s.LatestWaveSequence)
		} else {
			if s.RetryOrdinal == 0 {
				return nil, ErrCorrupt
			}
			dst = appendUvarint(dst, uint64(s.RetryOrdinal))
		}
	}
	return dst, nil
}

func readSummaryFields(s *sealedRunSummary, flags, waveBit byte, inlineWave bool, readVar func() uint64, readFixed func([]byte)) {
	if flags&summaryHard != 0 {
		s.Hard.Term = readVar()
		s.Hard.Vote = readVar()
		s.Hard.Commit = readVar()
	}
	if flags&summaryTruncate != 0 {
		s.TruncateIndex = readVar()
		s.TruncateTerm = readVar()
	}
	if flags&summaryCheckpoint != 0 {
		readFixed(s.Checkpoint.ID[:])
		s.Checkpoint.Index = readVar()
		s.Checkpoint.Term = readVar()
	}
	if flags&summaryReady != 0 {
		s.NodeIncarnation = readVar()
		s.ReadyID = readVar()
		readFixed(s.ReadyDigest[:])
		readFixed(s.ReadyWaveID[:])
	}
	if flags&waveBit != 0 && inlineWave {
		readFixed(s.LatestWaveID[:])
		readFixed(s.LatestWaveDigest[:])
		s.LatestWaveSequence = readVar()
	}
}

// appendCheckpointGroupSummary is the compact canonical control-state codec
// used by streamed anchor checkpoints. It carries no route geometry and stores
// the latest retry identity inline because checkpoint groups are independent.
func appendCheckpointGroupSummary(dst []byte, previousGroup uint64, group checkpointGroupSummary) ([]byte, error) {
	s := group.Summary
	if group.GroupID <= previousGroup || (s.LastIndex == 0) != (s.LastTerm == 0) || (s.TruncateIndex == 0) != (s.TruncateTerm == 0) || (s.LatestWaveID == (WaveID{})) != (s.LatestWaveDigest == ([32]byte{}) && s.LatestWaveSequence == 0) {
		return nil, ErrCorrupt
	}
	dst = appendUvarint(dst, group.GroupID-previousGroup)
	flags := summaryFlags(s, checkpointSummaryWave)
	dst = append(dst, flags)
	dst = appendUvarint(dst, s.LastIndex)
	dst = appendUvarint(dst, s.LastTerm)
	return appendSummaryFields(dst, s, flags, checkpointSummaryWave, true)
}

type checkpointByteReader interface {
	io.ByteReader
	Read([]byte) (int, error)
}

func readCanonicalUvarint(reader io.ByteReader) (uint64, error) {
	var raw [10]byte
	for i := range raw {
		b, err := reader.ReadByte()
		if err != nil {
			return 0, err
		}
		raw[i] = b
		if b < 0x80 {
			if i > 0 && b == 0 {
				return 0, ErrCorrupt
			}
			value, n := binary.Uvarint(raw[:i+1])
			if n != i+1 {
				return 0, ErrCorrupt
			}
			return value, nil
		}
	}
	return 0, ErrCorrupt
}

func readCheckpointGroupSummary(reader checkpointByteReader, previousGroup uint64) (checkpointGroupSummary, error) {
	var err error
	readVar := func() uint64 {
		if err != nil {
			return 0
		}
		v, e := readCanonicalUvarint(reader)
		if e != nil {
			err = e
		}
		return v
	}
	readFixed := func(dst []byte) {
		if err != nil {
			return
		}
		if _, e := io.ReadFull(reader, dst); e != nil {
			err = e
		}
	}
	delta := readVar()
	if err != nil || delta == 0 || previousGroup > ^uint64(0)-delta {
		return checkpointGroupSummary{}, ErrCorrupt
	}
	flags, ferr := reader.ReadByte()
	if ferr != nil || flags&^(checkpointSummaryHard|checkpointSummaryTruncate|checkpointSummaryCheckpoint|checkpointSummaryReady|checkpointSummaryWave) != 0 {
		return checkpointGroupSummary{}, ErrCorrupt
	}
	group := checkpointGroupSummary{GroupID: previousGroup + delta}
	s := &group.Summary
	s.LastIndex = readVar()
	s.LastTerm = readVar()
	if err != nil || (s.LastIndex == 0) != (s.LastTerm == 0) {
		return checkpointGroupSummary{}, ErrCorrupt
	}
	readSummaryFields(s, flags, checkpointSummaryWave, true, readVar, readFixed)
	if err != nil || (s.TruncateIndex == 0) != (s.TruncateTerm == 0) || flags&checkpointSummaryCheckpoint != 0 && (s.Checkpoint.ID == ([16]byte{}) || s.Checkpoint.Index == 0 || s.Checkpoint.Term == 0) || flags&checkpointSummaryReady != 0 && s.NodeIncarnation == 0 || flags&checkpointSummaryWave != 0 && (s.LatestWaveID == (WaveID{}) || s.LatestWaveDigest == ([32]byte{}) || s.LatestWaveSequence == 0) {
		return checkpointGroupSummary{}, ErrCorrupt
	}
	return group, nil
}
