package seglog

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"sync"

	pb "go.etcd.io/raft/v3/raftpb"
)

func OpenEngineAuthenticated(dir string, logID [16]byte, key [32]byte) (*Engine, error) {
	if logID == ([16]byte{}) || key == ([32]byte{}) {
		return nil, ErrRaftState
	}
	return openEngineAuthenticated(dir, syncActiveData, logID, key)
}

func openEngine(dir string, startupSync func(*os.File) error, logID [16]byte, key [32]byte) (*Engine, error) {
	return openEngineAuthenticated(dir, startupSync, logID, key)
}

func openEngineAuthenticated(dir string, startupSync func(*os.File) error, logID [16]byte, key [32]byte) (*Engine, error) {
	return openEngineAuthenticatedObserved(dir, startupSync, logID, key, nil)
}

func openEngineAuthenticatedObserved(dir string, startupSync func(*os.File) error, logID [16]byte, key [32]byte, recoveryIO *recoveryIOCounters) (*Engine, error) {
	if logID == ([16]byte{}) || key == ([32]byte{}) {
		return nil, ErrRaftState
	}
	metadata, segments, err := openMetadataStore(dir, logID, key)
	if err != nil {
		return nil, err
	}
	state := stateFromMetadata(metadata.slot, segments)
	l := &Log{dir: dir, state: state, metadata: metadata, authKey: key}
	if err = l.reconcileRotation(); err != nil {
		_ = metadata.Close()
		return nil, err
	}
	for i := range state.Reserves {
		if !state.Reserves[i].Ready {
			continue
		}
		file, openErr := os.OpenFile(segmentPath(dir, state.Reserves[i].FileID), os.O_RDWR, 0)
		var reconcileErr error
		if openErr == nil {
			reconcileErr = reconcileTentativeReserve(file, state.Reserves[i], metadata.slot, key)
		}
		if openErr != nil || reconcileErr != nil {
			if file != nil {
				_ = file.Close()
			}
			state.Reserves[i] = reserveDescriptor{}
			l.state.Reserves[i] = reserveDescriptor{}
			metadata.slot.Reserves[i] = reserveDescriptor{}
			metadata.needsHealing = true
			continue
		}
		l.reserveFiles[i] = file
	}
	e := &Engine{log: l, logID: logID, groups: make(map[uint64]*engineGroup), waves: make(map[WaveID]waveState), liveSealed: make(map[uint64]uint32), reclaimAfter: make([]uint64, len(l.state.Segments), cap(l.state.Segments)), sealedSummaries: make(map[uint64]sealedRunSummary), reclaimMinSegments: reclaimMinSegments, reclaimMaxSegments: reclaimMaxSegments, syncData: startupSync, writeAt: func(f *os.File, b []byte, off int64) (int, error) { return f.WriteAt(b, off) }, recoveryIO: recoveryIO}
	e.readerCond = sync.NewCond(&e.readerMu)
	e.authMAC = hmac.New(sha256.New, key[:])
	e.authKey = key
	if err = e.rebuild(); err != nil {
		_ = l.Close()
		return nil, err
	}
	if err = e.resumeReclaim(); err != nil {
		_ = l.Close()
		return nil, err
	}
	if err = e.sweepStartupOrphans(); err != nil {
		_ = l.Close()
		return nil, err
	}
	if l.active != nil {
		e.activeReader = &segmentReader{id: l.state.ActiveID, generation: l.state.ActiveGeneration, file: l.active, state: segmentReaderAccepting}
	}
	e.waveLimit = len(e.waves)
	e.publishAllMetaLocked()
	e.logReady.Store(l.active != nil)
	e.startSealer()
	return e, nil
}

// promoteCompletePending recognizes a fully synced seal suffix left on either
// side of the active-to-sealed rename. It publishes that already-authenticated
// result without truncating, rescanning frames, or rebuilding the index. A
// partial suffix is not an error here: the bounded pending-data recovery path
// below truncates it back to want.Bytes and seals it again.
func (e *Engine) promoteCompletePending(want SegmentMeta, previousID uint64, previousHash [32]byte) (SegmentMeta, segmentFooter, sealedIndexHeader, []sealedGroupRun, bool, error) {
	path := segmentPath(e.log.dir, want.FileID)
	meta, footer, err := readUnpublishedSealed(path, want.FileID, e.log.state.SegmentCapacity, e.log.state.LogID, previousID, previousHash, e.authKey)
	if err != nil {
		return SegmentMeta{}, segmentFooter{}, sealedIndexHeader{}, nil, false, nil
	}
	if footer.DataBytes != want.Bytes || footer.Records != want.Records || footer.Hash != want.Hash || meta.ID != want.ID || meta.Generation != want.Generation || meta.PreviousHash != want.PreviousHash {
		return SegmentMeta{}, segmentFooter{}, sealedIndexHeader{}, nil, false, ErrCorrupt
	}
	meta.FileID = want.FileID
	file, err := os.Open(path)
	if err != nil {
		return SegmentMeta{}, segmentFooter{}, sealedIndexHeader{}, nil, false, err
	}
	footer, header, runs, _, readErr := readSealedSealedMetadata(file, meta, e.log.state.SegmentCapacity, e.log.state.LogID, previousID, previousHash, e.authKey)
	closeErr := file.Close()
	if readErr != nil || closeErr != nil {
		return SegmentMeta{}, segmentFooter{}, sealedIndexHeader{}, nil, false, errors.Join(readErr, closeErr)
	}
	next := e.log.state
	next.Generation++
	next.Segments = slices.Clone(next.Segments)
	found := false
	for i := range next.Segments {
		if next.Segments[i] == want {
			next.Segments[i] = meta
			found = true
			break
		}
	}
	if !found {
		return SegmentMeta{}, segmentFooter{}, sealedIndexHeader{}, nil, false, ErrCorrupt
	}
	if err = e.log.publish(next); err != nil {
		return SegmentMeta{}, segmentFooter{}, sealedIndexHeader{}, nil, false, err
	}
	e.log.state = next
	if e.recoveryIO != nil {
		e.recoveryIO.pendingPromotions++
	}
	return meta, footer, header, runs, true, nil
}

func (e *Engine) rebuild() error {
	previousID, previousHash := e.log.state.AnchorID, e.log.state.AnchorHash
	baseApplied := e.log.metadata.base.Sequence == 0
	applyBase := func() error {
		if baseApplied {
			return nil
		}
		if e.sequence != 0 && e.sequence != e.log.metadata.base.Sequence {
			return ErrCorrupt
		}
		e.sequence = e.log.metadata.base.Sequence
		for i := range e.log.metadata.base.Groups {
			item := e.log.metadata.base.Groups[i]
			group := e.groups[item.GroupID]
			if group == nil {
				group = &engineGroup{owner: e, id: item.GroupID}
				e.groups[item.GroupID] = group
			}
			if err := e.applySealedRun(group, SegmentMeta{}, sealedIndexHeader{LastSequence: e.sequence}, sealedGroupRun{GroupID: item.GroupID, Summary: item.Summary}); err != nil {
				return err
			}
			e.recordSealedSummary(item.GroupID, item.Summary, e.sequence)
		}
		baseApplied = true
		return nil
	}
	for _, want := range e.log.state.Segments {
		if pendingSegment(want) {
			if err := applyBase(); err != nil {
				return err
			}
			sealed, footer, sealedHeader, runs, promoted, promoteErr := e.promoteCompletePending(want, previousID, previousHash)
			if promoteErr != nil {
				return promoteErr
			}
			if promoted {
				if sealedHeader.LastSequence != e.sequence+footer.Records {
					return ErrCorrupt
				}
				for i := range runs {
					run := runs[i]
					group := e.groups[run.GroupID]
					if group == nil {
						group = &engineGroup{owner: e, id: run.GroupID}
						e.groups[run.GroupID] = group
					}
					if applyErr := e.applySealedRun(group, sealed, sealedHeader, run); applyErr != nil {
						return applyErr
					}
				}
				if e.liveSealed[sealed.ID] == 0 {
					e.setReclaimFence(sealed.ID, sealedHeader.LastSequence)
				}
				e.sequence = sealedHeader.LastSequence
				previousID, previousHash = sealed.ID, sealed.Hash
				continue
			}
			file, err := os.OpenFile(segmentPath(e.log.dir, want.FileID), os.O_RDWR, 0)
			if err != nil {
				return err
			}
			headerBytes := make([]byte, segmentHeaderBytes)
			_, headerErr := file.ReadAt(headerBytes, 0)
			header, decodeErr := unmarshalSegmentHeader(headerBytes)
			certificateOK := validReserveCertificate(headerBytes[segmentIdentityBytes:], reserveDescriptor{FileID: want.FileID, Capacity: e.log.state.SegmentCapacity, Ready: true}, e.log.state.LogID, e.authKey)
			if headerErr != nil || decodeErr != nil || !certificateOK || header.ID != want.ID || header.Generation != want.Generation || header.PreviousID != previousID || header.PreviousHash != previousHash || header.LogID != e.log.state.LogID || header.FileID != want.FileID || header.Capacity != e.log.state.SegmentCapacity {
				_ = file.Close()
				return errors.Join(ErrCorrupt, headerErr, decodeErr)
			}
			st, statErr := file.Stat()
			if statErr != nil || uint64(st.Size()) < want.Bytes {
				_ = file.Close()
				return errors.Join(ErrCorrupt, statErr)
			}
			if uint64(st.Size()) != want.Bytes {
				if err = file.Truncate(int64(want.Bytes)); err != nil {
					_ = file.Close()
					return err
				}
			}
			if e.recoveryIO != nil {
				e.recoveryIO.pendingPayloadBytes += want.Bytes
			}
			sum, hashErr := hashPrefix(file, want.Bytes)
			if hashErr != nil || sum != want.Hash {
				_ = file.Close()
				return errors.Join(ErrCorrupt, hashErr)
			}
			events, records, scanErr := verifyWaveFrames(file, want.Bytes, want.ID, e)
			closeErr := file.Close()
			if scanErr != nil || closeErr != nil || records != want.Records {
				return errors.Join(ErrCorrupt, scanErr, closeErr)
			}
			seen := make(map[uint64]struct{})
			build := &segmentBuildArena{groups: make([]segmentGroupBuild, 0, len(events)), lastSequence: e.sequence}
			for i := range events {
				groupID := events[i].GroupID
				if groupID == engineWaveGroup {
					continue
				}
				if _, ok := seen[groupID]; ok {
					continue
				}
				seen[groupID] = struct{}{}
				if group := e.groups[groupID]; group != nil {
					build.groups = append(build.groups, segmentGroupBuild{GroupID: groupID, Final: groupSealSummary(group)})
				}
			}
			if err = e.finishFrozenSeal(e.log.state, want, events, build, nil, true); err != nil {
				return err
			}
			previousID, previousHash = want.ID, want.Hash
			continue
		}
		file, err := os.Open(segmentPath(e.log.dir, want.FileID))
		if err != nil {
			return err
		}
		footer, header, runs, metadataBytes, readErr := readSealedSealedMetadata(file, want, e.log.state.SegmentCapacity, e.log.state.LogID, previousID, previousHash, e.authKey)
		closeErr := file.Close()
		if readErr != nil {
			return readErr
		}
		if closeErr != nil {
			return closeErr
		}
		if e.recoveryIO != nil {
			e.recoveryIO.sealedMetadataReads++
			e.recoveryIO.sealedMetadataBytes += metadataBytes
		}
		belowBase := !baseApplied && header.LastSequence <= e.log.metadata.base.Sequence
		if belowBase {
			if footer.Records > header.LastSequence || e.sequence != 0 && header.LastSequence != e.sequence+footer.Records {
				return ErrCorrupt
			}
		} else {
			if err = applyBase(); err != nil {
				return err
			}
			if header.LastSequence != e.sequence+footer.Records {
				return ErrCorrupt
			}
		}
		for i := range runs {
			run := runs[i]
			group := e.groups[run.GroupID]
			if group == nil {
				group = &engineGroup{owner: e, id: run.GroupID}
				e.groups[run.GroupID] = group
			}
			if belowBase {
				err = e.applySealedRoute(group, want, header, run)
			} else {
				err = e.applySealedRun(group, want, header, run)
			}
			if err != nil {
				return err
			}
		}
		if e.liveSealed[want.ID] == 0 {
			e.setReclaimFence(want.ID, header.LastSequence)
		}
		e.sequence = header.LastSequence
		previousID, previousHash = want.ID, want.Hash
	}
	if err := applyBase(); err != nil {
		return err
	}
	if len(e.log.state.Segments) != 0 && len(e.readers) == 0 {
		e.readers = newReaderSlots(1)
	}
	headerBytes := make([]byte, segmentHeaderBytes)
	if _, err := e.log.active.ReadAt(headerBytes, 0); err != nil {
		return err
	}
	header, err := unmarshalSegmentHeader(headerBytes)
	if err != nil {
		return err
	}
	certificateOK := validReserveCertificate(headerBytes[segmentIdentityBytes:], reserveDescriptor{FileID: e.log.state.ActiveFileID, Capacity: e.log.state.SegmentCapacity, Ready: true}, e.log.state.LogID, e.authKey)
	if !certificateOK || header.ID != e.log.state.ActiveID || header.Generation != e.log.state.ActiveGeneration || header.PreviousID != previousID || header.PreviousHash != previousHash || header.LogID != e.log.state.LogID || header.FileID != e.log.state.ActiveFileID || header.Capacity != e.log.state.SegmentCapacity {
		return ErrCorrupt
	}
	stat, err := e.log.active.Stat()
	if err != nil {
		return err
	}
	if stat.Size() < segmentHeaderBytes || uint64(stat.Size()) > e.log.state.SegmentCapacity {
		return ErrCorrupt
	}
	end := uint64(stat.Size())
	sealMarker := e.log.state.DurableOffset
	scanEnd := end
	pendingSeal := sealMarker > segmentHeaderBytes
	if pendingSeal {
		if sealMarker > end {
			return ErrCorrupt
		}
		scanEnd = sealMarker
	}
	off := uint64(segmentHeaderBytes)
	recoveryHash := sha256.New()
	_, _ = recoveryHash.Write(headerBytes)
	var frameHeaderBuf [recordHeaderBytes]byte
	frameHeader := frameHeaderBuf[:]
	var frameBuf []byte
	var eventsBuf []segmentEvent
	for off < scanEnd {
		remaining := scanEnd - off
		if remaining < recordHeaderBytes {
			break
		}
		if _, err = e.log.active.ReadAt(frameHeader, int64(off)); err != nil {
			return err
		}
		if e.recoveryIO != nil {
			e.recoveryIO.activeScanBytes += recordHeaderBytes
		}
		total, headerErr := inspectWaveHeader(frameHeader)
		if headerErr != nil {
			if !pendingSeal && off >= sealMarker && e.isTornWaveHeader(frameHeader, off, scanEnd) && e.isTornActiveTail(off, scanEnd) {
				break
			}
			return headerErr
		}
		if total > remaining {
			break
		}
		if uint64(cap(frameBuf)) < total {
			frameBuf = make([]byte, total)
		}
		frame := frameBuf[:total]
		copy(frame, frameHeader)
		if _, err = e.log.active.ReadAt(frame[recordHeaderBytes:], int64(off+recordHeaderBytes)); err != nil {
			return err
		}
		if e.recoveryIO != nil {
			e.recoveryIO.activeScanBytes += total - recordHeaderBytes
		}
		id, digest, batches, parseErr := decodeWaveFrameForEngine(frame, e.sequence+1, e)
		if parseErr != nil {
			if !pendingSeal && off >= sealMarker && isTornWavePayload(frame, off) && e.isTornActiveTail(off, scanEnd) {
				break
			}
			return fmt.Errorf("rebuild decode active segment %d sequence %d: %w", header.ID, e.sequence+1, parseErr)
		}
		events, applyErr := e.eventsForDecodedInto(eventsBuf[:0], batches, off, e.sequence+1, id, digest)
		if applyErr != nil {
			return fmt.Errorf("rebuild prepare active segment %d sequence %d: %w", header.ID, e.sequence+1, applyErr)
		}
		eventsBuf = events
		for _, event := range events {
			e.applySequence = e.sequence + 1
			if applyErr = e.applyEvent(event, header.ID, false); applyErr != nil {
				return fmt.Errorf("rebuild active segment %d sequence %d group %d event %d: %w", header.ID, e.sequence+1, event.GroupID, event.Kind, applyErr)
			}
		}
		e.applySequence = 0
		e.log.events = append(e.log.events, events...)
		e.log.records++
		_, _ = recoveryHash.Write(frame)
		off += total
	}
	if pendingSeal && off != scanEnd {
		return ErrCorrupt
	}
	if off != end {
		if err = e.log.active.Truncate(int64(off)); err != nil {
			return err
		}
	}
	if err = restoreActiveAllocation(e.log.active, e.log.state.SegmentCapacity, int64(off)); err != nil {
		return err
	}
	// A process crash can leave a checksum-valid frame only in the page cache.
	// Before recovered state becomes observable, make the accepted prefix a
	// durable startup boundary (also persisting any torn-tail truncation).
	if err = e.syncData(e.log.active); err != nil {
		return err
	}
	if pendingSeal {
		next := e.log.state
		next.Generation++
		next.DurableOffset = segmentHeaderBytes
		if err = e.log.publish(next); err != nil {
			return err
		}
		e.log.state = next
	}
	e.log.activeOffset = off
	e.log.activeHash = recoveryHash
	return nil
}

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

func (e *Engine) DeepVerify() error {
	if err := e.log.usable(); err != nil {
		return err
	}
	verifier := &Engine{log: e.log, groups: make(map[uint64]*engineGroup), waves: make(map[WaveID]waveState), authKey: e.authKey}
	if e.authKey != ([32]byte{}) {
		verifier.authMAC = hmac.New(sha256.New, e.authKey[:])
	}
	previousID, previousHash := e.log.state.AnchorID, e.log.state.AnchorHash
	for _, want := range e.log.state.Segments {
		path := segmentPath(e.log.dir, want.FileID)
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		footer, header, runs, _, err := readSealedSealedMetadata(f, want, e.log.state.SegmentCapacity, e.log.state.LogID, previousID, previousHash, e.authKey)
		if err != nil {
			_ = f.Close()
			return err
		}
		sum, err := hashPrefix(f, footer.DataBytes)
		if err == nil && sum != footer.Hash {
			err = ErrCorrupt
		}
		var scanned []segmentEvent
		var records uint64
		if err == nil {
			scanned, records, err = verifyWaveFrames(f, footer.DataBytes, want.ID, verifier)
			if err != nil {
				err = fmt.Errorf("%w: segment %d frame verification", err, want.ID)
			}
		}
		if err == nil && (records != footer.Records || uint64(len(scanned)) != footer.Events || verifier.sequence != header.LastSequence) {
			err = fmt.Errorf("%w: segment %d frame/event/sequence counts", ErrCorrupt, want.ID)
		}
		if err == nil {
			err = verifySealedRuns(f, want, header, runs, verifier, e.authKey)
			if err != nil {
				err = fmt.Errorf("%w: segment %d route verification", err, want.ID)
			}
		}
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		previousID, previousHash = want.ID, want.Hash
	}
	activeEvents, records, err := verifyWaveFrames(e.log.active, e.log.activeOffset, e.log.state.ActiveID, verifier)
	if err != nil {
		return err
	}
	if records != e.log.records || !slices.Equal(canonicalEventOrder(activeEvents), canonicalEventOrder(e.log.events)) || verifier.sequence != e.sequence {
		return ErrCorrupt
	}
	sum, err := hashPrefix(e.log.active, e.log.activeOffset)
	if err != nil {
		return err
	}
	wantDigest := e.log.activeHash.Sum(nil)
	if !slices.Equal(sum[:], wantDigest) {
		return ErrCorrupt
	}
	return nil
}

func verifyWaveFrames(file *os.File, end, segmentID uint64, verifier *Engine) ([]segmentEvent, uint64, error) {
	off := uint64(segmentHeaderBytes)
	var headerBuf [recordHeaderBytes]byte
	header := headerBuf[:]
	var frameBuf []byte
	var events []segmentEvent
	var records uint64
	for off < end {
		if end-off < recordHeaderBytes {
			return nil, 0, ErrCorrupt
		}
		if _, err := file.ReadAt(header, int64(off)); err != nil {
			return nil, 0, err
		}
		total, err := inspectWaveHeader(header)
		if err != nil || total > end-off {
			return nil, 0, ErrCorrupt
		}
		if uint64(cap(frameBuf)) < total {
			frameBuf = make([]byte, total)
		}
		frame := frameBuf[:total]
		copy(frame, header)
		if _, err = file.ReadAt(frame[recordHeaderBytes:], int64(off+recordHeaderBytes)); err != nil {
			return nil, 0, err
		}
		id, digest, batches, err := decodeWaveFrameForEngine(frame, verifier.sequence+1, verifier)
		if err != nil {
			return nil, 0, err
		}
		decoded, err := verifier.eventsForDecoded(batches, off, verifier.sequence+1, id, digest)
		if err != nil {
			return nil, 0, err
		}
		for _, event := range decoded {
			if err = verifier.applyEvent(event, segmentID, false); err != nil {
				return nil, 0, err
			}
		}
		events = append(events, decoded...)
		records++
		off += total
	}
	if off != end {
		return nil, 0, ErrCorrupt
	}
	return events, records, nil
}
