package seglog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	pb "go.etcd.io/raft/v3/raftpb"
)

func inspectWaveHeader(header []byte) (uint64, error) {
	if len(header) != recordHeaderBytes || binary.LittleEndian.Uint16(header[4:6]) != RecordWave || binary.LittleEndian.Uint16(header[6:8]) != canonicalFormatMarker || binary.LittleEndian.Uint32(header[36:40]) != crc32.Checksum(header[:36], crcTable) {
		return 0, ErrCorrupt
	}
	total := uint64(binary.LittleEndian.Uint32(header[:4]))
	if total < 72 || total > maxRecordBytes {
		return 0, ErrCorrupt
	}
	return total, nil
}

func isAllZeroBytes(data []byte) bool {
	return len(data) > 0 && allZero(data)
}

func trailingZeroBytes(data []byte) int {
	n := 0
	i := len(data)
	for i >= 8 && binary.LittleEndian.Uint64(data[i-8:i]) == 0 {
		n += 8
		i -= 8
	}
	for i > 0 && data[i-1] == 0 {
		n++
		i--
	}
	return n
}

// isTornWavePayload distinguishes an un-acked EOF wave whose inode size grew
// before payload blocks hit disk (unwritten zero-filled digest/body/tail,
// including 512-byte sector / 4 KiB block boundary tears leaving < 16 trailing
// zero bytes) from bit-rot inside a previously committed complete wave.
func isTornWavePayload(frame []byte, off uint64) bool {
	if len(frame) < 72 {
		return false
	}
	if isAllZeroBytes(frame[recordHeaderBytes:72]) || isAllZeroBytes(frame[72:]) {
		return true
	}
	tz := trailingZeroBytes(frame[recordHeaderBytes:])
	if tz >= 16 {
		return true
	}
	return tz > 0 && (off+uint64(len(frame)-tz))%512 == 0
}

// isTornWaveHeader distinguishes an un-acked EOF wave whose header was zeroed
// or partially written before crash from bit-rot inside a previously committed
// complete wave's header.
func (e *Engine) isTornWaveHeader(frameHeader []byte, off, scanEnd uint64) bool {
	const maxTornActiveTailBytes = maxRecordBytes + (64 << 10)
	if scanEnd <= off || scanEnd-off > maxTornActiveTailBytes {
		return false
	}
	// Too short to hold a minimal complete wave (40B header + 32B digest).
	if scanEnd-off < 72 {
		return true
	}
	// Completely unwritten header block (e.g. inode EOF grew, blocks zero-filled).
	if isAllZeroBytes(frameHeader) {
		return true
	}
	// Header straddles a 512-byte sector boundary and one half stayed unwritten.
	if off/512 != (off+recordHeaderBytes-1)/512 {
		split := 512 - int(off%512)
		if split > 0 && split < len(frameHeader) && (isAllZeroBytes(frameHeader[:split]) || isAllZeroBytes(frameHeader[split:])) {
			return true
		}
	}
	// Partial header write where no payload bytes ever landed after the header.
	return e.isAllZeroActiveRange(off+recordHeaderBytes, scanEnd)
}

func (e *Engine) isAllZeroActiveRange(start, end uint64) bool {
	if end <= start {
		return true
	}
	const chunkBytes = 64 << 10
	buf := make([]byte, min(chunkBytes, int(end-start)))
	for pos := start; pos < end; {
		toRead := min(uint64(len(buf)), end-pos)
		n, err := e.log.active.ReadAt(buf[:toRead], int64(pos))
		if n <= 0 {
			return false
		}
		if !isAllZeroBytes(buf[:n]) {
			return false
		}
		pos += uint64(n)
		if err != nil && !errors.Is(err, io.EOF) {
			return false
		}
	}
	return true
}

// isTornActiveTail verifies that [off, scanEnd) can be a single un-acked torn
// wave write at EOF and does not precede any subsequent valid wave frame.
func (e *Engine) isTornActiveTail(off, scanEnd uint64) bool {
	const maxTornActiveTailBytes = maxRecordBytes + (64 << 10)
	if scanEnd <= off || scanEnd-off > maxTornActiveTailBytes {
		return false
	}
	var marker [4]byte
	binary.LittleEndian.PutUint16(marker[0:2], RecordWave)
	binary.LittleEndian.PutUint16(marker[2:4], canonicalFormatMarker)
	const scanChunkBytes = 64 << 10
	buf := make([]byte, scanChunkBytes)
	candHeader := make([]byte, recordHeaderBytes)
	pos := off + 5 // cand = pos - 4 >= off + 1
	for pos < scanEnd {
		toRead := min(uint64(len(buf)), scanEnd-pos)
		n, err := e.log.active.ReadAt(buf[:toRead], int64(pos))
		if n <= 0 {
			return false
		}
		window := buf[:n]
		search := 0
		for search < len(window) {
			idx := bytes.Index(window[search:], marker[:])
			if idx < 0 {
				break
			}
			cand := pos + uint64(search+idx) - 4
			if cand > off && scanEnd-cand >= recordHeaderBytes {
				if _, readErr := e.log.active.ReadAt(candHeader, int64(cand)); readErr == nil {
					if total, hdrErr := inspectWaveHeader(candHeader); hdrErr == nil && total <= scanEnd-cand {
						seq := binary.LittleEndian.Uint64(candHeader[8:16])
						if seq > e.sequence {
							candFrame := make([]byte, total)
							copy(candFrame, candHeader)
							if _, readErr := e.log.active.ReadAt(candFrame[recordHeaderBytes:], int64(cand+recordHeaderBytes)); readErr == nil {
								if _, _, _, decErr := decodeWaveFrameForEngine(candFrame, seq, e); decErr == nil {
									return false
								}
							}
						}
					}
				}
			}
			search += idx + 1
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return false
		}
		if pos+uint64(n) >= scanEnd || n <= 3 {
			break
		}
		pos += uint64(n) - 3
	}
	return true
}

func decodeWaveFrame(frame []byte, expectedSequence uint64) (WaveID, [32]byte, []ReadyBatch, error) {
	return decodeWaveFrameForEngine(frame, expectedSequence, nil)
}

func decodeWaveFrameForEngine(frame []byte, expectedSequence uint64, engine *Engine) (WaveID, [32]byte, []ReadyBatch, error) {
	if len(frame) < 72 {
		return WaveID{}, [32]byte{}, nil, ErrCorrupt
	}
	total, err := inspectWaveHeader(frame[:40])
	if err != nil || total != uint64(len(frame)) || binary.LittleEndian.Uint64(frame[8:16]) != expectedSequence || binary.LittleEndian.Uint32(frame[32:36]) != crc32.Checksum(frame[40:], crcTable) {
		return WaveID{}, [32]byte{}, nil, ErrCorrupt
	}
	var id WaveID
	copy(id[:], frame[16:32])
	if id == (WaveID{}) {
		return id, [32]byte{}, nil, ErrCorrupt
	}
	var stored [32]byte
	copy(stored[:], frame[40:72])
	var digest [32]byte
	if engine != nil {
		digest = engine.waveDigest(frame[72:], expectedSequence, id)
	} else {
		digest = sha256.Sum256(frame[72:])
	}
	if stored != digest {
		return id, digest, nil, ErrCorrupt
	}
	cursor := canonicalCursor{data: frame[72:]}
	count, err := cursor.uvarint()
	if err != nil || count == 0 || count > uint64(len(cursor.data)-cursor.off)/3 {
		return id, digest, nil, ErrCorrupt
	}
	batches := make([]ReadyBatch, 0, count)
	previous := uint64(0)
	for range count {
		delta, err := cursor.uvarint()
		if err != nil || delta == 0 || previous > ^uint64(0)-delta {
			return id, digest, nil, ErrCorrupt
		}
		group := previous + delta
		if group == engineWaveGroup {
			return id, digest, nil, ErrCorrupt
		}
		flags, err := cursor.byte()
		if err != nil || flags & ^byte(batchReplace|batchPrefix|batchCheckpoint|batchHard|batchTypes|batchIdentity|batchBlob|batchBegin) != 0 {
			return id, digest, nil, ErrCorrupt
		}
		batch := ReadyBatch{GroupID: group, ReadySpan: 1}
		if flags&batchIdentity != 0 {
			batch.NodeIncarnation, err = cursor.uvarint()
			if err != nil || batch.NodeIncarnation == 0 {
				return id, digest, nil, ErrCorrupt
			}
			batch.ReadyID, err = cursor.uvarint()
			if err != nil {
				return id, digest, nil, ErrCorrupt
			}
			if batch.ReadyID == 0 {
				version, versionErr := cursor.uvarint()
				span, spanErr := cursor.uvarint()
				batch.ReadyID, err = cursor.uvarint()
				if versionErr != nil || spanErr != nil || err != nil || version != readySpanVersion || span <= 1 || span > maxReadySpan || batch.ReadyID == 0 {
					return id, digest, nil, ErrCorrupt
				}
				batch.ReadySpan = span
			} else {
				batch.ReadySpan = 1
			}
			value, takeErr := cursor.take(16)
			if takeErr != nil {
				return id, digest, nil, ErrCorrupt
			}
			copy(batch.ReadyDigest[:], value)
			if batch.ReadyDigest == ([16]byte{}) {
				return id, digest, nil, ErrCorrupt
			}
		}
		if flags&batchBegin != 0 {
			batch.BeginIncarnation, err = cursor.uvarint()
			if err != nil || batch.BeginIncarnation == 0 {
				return id, digest, nil, ErrCorrupt
			}
		}
		if flags&batchReplace != 0 {
			batch.ReplaceFrom, err = cursor.uvarint()
			if err != nil || batch.ReplaceFrom == 0 {
				return id, digest, nil, ErrCorrupt
			}
		}
		if flags&batchPrefix != 0 {
			batch.TruncateIndex, err = cursor.uvarint()
			if err != nil {
				return id, digest, nil, ErrCorrupt
			}
			batch.TruncateTerm, err = cursor.uvarint()
			if err != nil {
				return id, digest, nil, ErrCorrupt
			}
		}
		if flags&batchCheckpoint != 0 {
			reference, readErr := cursor.take(16)
			if readErr != nil {
				return id, digest, nil, readErr
			}
			checkpoint := Checkpoint{}
			copy(checkpoint.ID[:], reference)
			checkpoint.Index, err = cursor.uvarint()
			if err != nil {
				return id, digest, nil, ErrCorrupt
			}
			checkpoint.Term, err = cursor.uvarint()
			if err != nil {
				return id, digest, nil, ErrCorrupt
			}
			batch.Checkpoint = &checkpoint
		}
		if flags&batchHard != 0 {
			hard := HardState{}
			hard.Term, err = cursor.uvarint()
			if err != nil {
				return id, digest, nil, ErrCorrupt
			}
			hard.Vote, err = cursor.uvarint()
			if err != nil {
				return id, digest, nil, ErrCorrupt
			}
			hard.Commit, err = cursor.uvarint()
			if err != nil {
				return id, digest, nil, ErrCorrupt
			}
			batch.Hard = &hard
		}
		entryCount, err := cursor.uvarint()
		minimumEntryBytes := uint64(3)
		if flags&batchTypes != 0 {
			minimumEntryBytes++
		}
		if flags&batchBlob != 0 {
			minimumEntryBytes++
		}
		if err != nil || entryCount > uint64(len(cursor.data)-cursor.off)/minimumEntryBytes {
			return id, digest, nil, ErrCorrupt
		}
		batch.Entries = make([]Entry, 0, entryCount)
		for range entryCount {
			entry := Entry{}
			entry.Index, err = cursor.uvarint()
			if err != nil {
				return id, digest, nil, ErrCorrupt
			}
			entry.Term, err = cursor.uvarint()
			if err != nil {
				return id, digest, nil, ErrCorrupt
			}
			if flags&batchTypes != 0 {
				entryType, typeErr := cursor.uvarint()
				if typeErr != nil || entryType > uint64(pb.EntryConfChangeV2) {
					return id, digest, nil, ErrCorrupt
				}
				entry.Type = pb.EntryType(entryType)
			}
			if !validEntryType(entry.Type) {
				return id, digest, nil, ErrCorrupt
			}
			if flags&batchBlob != 0 {
				entry.ExtentID, err = cursor.uvarint()
				if err != nil {
					return id, digest, nil, ErrCorrupt
				}
				entry.ExtentOffset, err = cursor.uvarint()
				if err != nil {
					return id, digest, nil, ErrCorrupt
				}
				entry.ExtentBytes, err = cursor.uvarint()
				if err != nil || entry.ExtentBytes < 16 || entry.ExtentOffset > ^uint64(0)-entry.ExtentBytes {
					return id, digest, nil, ErrCorrupt
				}
				entry.DataOffset, err = cursor.uvarint()
				if err != nil {
					return id, digest, nil, ErrCorrupt
				}
				entry.DataBytes, err = cursor.uvarint()
				if err != nil || entry.DataOffset > ^uint64(0)-entry.DataBytes || entry.DataOffset+entry.DataBytes > entry.ExtentBytes-16 {
					return id, digest, nil, ErrCorrupt
				}
			} else {
				size, readErr := cursor.uvarint()
				if readErr != nil || size > uint64(len(cursor.data)-cursor.off) {
					return id, digest, nil, ErrCorrupt
				}
				entry.dataOffset = uint64(72 + cursor.off)
				data, readErr := cursor.take(int(size))
				if readErr != nil {
					return id, digest, nil, ErrCorrupt
				}
				entry.Data = data
			}
			batch.Entries = append(batch.Entries, entry)
		}
		batches = append(batches, batch)
		previous = group
	}
	blobSize, err := cursor.uvarint()
	if err != nil || blobSize > uint64(len(cursor.data)-cursor.off) {
		return id, digest, nil, ErrCorrupt
	}
	blobOffset := uint64(72 + cursor.off)
	if _, err = cursor.take(int(blobSize)); err != nil {
		return id, digest, nil, ErrCorrupt
	}
	for i := range batches {
		for j := range batches[i].Entries {
			entry := &batches[i].Entries[j]
			if entry.ExtentBytes == 0 {
				continue
			}
			if entry.ExtentOffset > blobSize || entry.ExtentBytes > blobSize-entry.ExtentOffset {
				return id, digest, nil, ErrCorrupt
			}
			entry.dataOffset = blobOffset + entry.ExtentOffset
		}
	}
	if err = validateWaveExtents(batches, blobSize); err != nil {
		return id, digest, nil, ErrCorrupt
	}
	if !cursor.empty() {
		return id, digest, nil, ErrCorrupt
	}
	return id, digest, batches, nil
}

func (e *Engine) eventsForDecoded(batches []ReadyBatch, frameOffset, sequence uint64, id WaveID, digest [32]byte) ([]segmentEvent, error) {
	return e.eventsForDecodedInto(nil, batches, frameOffset, sequence, id, digest)
}

func (e *Engine) eventsForDecodedInto(dst []segmentEvent, batches []ReadyBatch, frameOffset, sequence uint64, id WaveID, digest [32]byte) ([]segmentEvent, error) {
	needed := 1 + len(batches)
	for i := range batches {
		needed += len(batches[i].Entries)
	}
	var events []segmentEvent
	if cap(dst) >= needed {
		events = dst[:0]
	} else {
		events = make([]segmentEvent, 0, needed)
	}
	for i := range batches {
		batch := &batches[i]
		g := e.groups[batch.GroupID]
		if g == nil {
			g = &engineGroup{owner: e, id: batch.GroupID}
			e.groups[batch.GroupID] = g
		}
		if _, err := validateBatch(g, batch); err != nil {
			return nil, fmt.Errorf("validate group %d durable-last %d hard=%+v truncate=%d/%d checkpoint=%+v batch entries=%d replace=%d prefix=%d/%d checkpoint=%+v hard=%+v: %w", batch.GroupID, durableLast(g), g.Hard, g.TruncateIndex, g.TruncateTerm, g.Checkpoint, len(batch.Entries), batch.ReplaceFrom, batch.TruncateIndex, batch.TruncateTerm, batch.Checkpoint, batch.Hard, err)
		}
		events = append(events, segmentEvent{Kind: eventWaveRef, GroupID: batch.GroupID, Index: sequence, Reference: id, Digest: digest})
		if batch.NodeIncarnation != 0 {
			events = append(events, segmentEvent{Kind: eventReadyState, GroupID: batch.GroupID, Incarnation: batch.NodeIncarnation, ReadyID: batch.ReadyID, ReadySpan: canonicalReadySpan(batch.ReadySpan), ReadyDigest: batch.ReadyDigest, Reference: id})
		}
		if batch.BeginIncarnation != 0 {
			events = append(events, segmentEvent{Kind: eventIncarnation, GroupID: batch.GroupID, Incarnation: batch.BeginIncarnation})
		}
		if batch.ReplaceFrom != 0 {
			predecessor, termErr := predecessorTerm(g, batch.ReplaceFrom)
			if termErr != nil {
				return nil, termErr
			}
			events = append(events, segmentEvent{Kind: RecordTruncateSuffix, GroupID: batch.GroupID, Index: batch.ReplaceFrom, Term: predecessor})
		}
		for _, entry := range batch.Entries {
			kind, bytes := eventKindForType(entry.Type), uint64(len(entry.Data))
			var reference [16]byte
			if entry.ExtentBytes != 0 {
				kind, bytes = blobEventKind(entry.Type), entry.ExtentBytes
				reference = id
			}
			// Match prepareWave: only authenticated blob extents carry a
			// BatchID in their entry route. Inline payloads have no extent AAD.
			events = append(events, segmentEvent{Kind: kind, GroupID: batch.GroupID, Index: entry.Index, Term: entry.Term, Offset: frameOffset + entry.dataOffset, Bytes: bytes, DataOffset: entry.DataOffset, DataBytes: entry.DataBytes, ReadyID: entry.ExtentID, Reference: reference})
		}
		if batch.TruncateIndex != 0 {
			events = append(events, segmentEvent{Kind: eventPrefix, GroupID: batch.GroupID, Index: batch.TruncateIndex, Term: batch.TruncateTerm})
		}
		if batch.Checkpoint != nil {
			events = append(events, segmentEvent{Kind: eventCheckpoint, GroupID: batch.GroupID, Index: batch.Checkpoint.Index, Term: batch.Checkpoint.Term, Reference: batch.Checkpoint.ID})
		}
		if batch.Hard != nil {
			events = append(events, segmentEvent{Kind: eventHardState, GroupID: batch.GroupID, Term: batch.Hard.Term, Vote: batch.Hard.Vote, Commit: batch.Hard.Commit})
		}
	}
	events = append(events, segmentEvent{Kind: eventWave, GroupID: engineWaveGroup, Index: sequence, Reference: id, Digest: digest})
	return events, nil
}
