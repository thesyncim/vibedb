package raftstore

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func recoverCurrent(file *os.File, header headerState, options normalizedOptions) (currentState, bool, error) {
	var decoded [CurrentSlotCount]slotDecode
	var decodeErrors [CurrentSlotCount]error
	for slot := 0; slot < CurrentSlotCount; slot++ {
		data := make([]byte, CurrentSlotBytes)
		if _, err := file.ReadAt(data, int64(StaticHeaderBytes+slot*CurrentSlotBytes)); err != nil {
			return currentState{}, false, fmt.Errorf("%w: read current slot %d: %v", ErrCorrupt, slot, err)
		}
		decoded[slot], decodeErrors[slot] = unmarshalCurrentSlot(data, slot, header)
	}
	valid := make([]int, 0, CurrentSlotCount)
	for slot := 0; slot < CurrentSlotCount; slot++ {
		if decodeErrors[slot] == nil && !decoded[slot].absent && !decoded[slot].torn {
			valid = append(valid, slot)
		}
	}
	if len(valid) == 0 {
		return currentState{}, false, errors.Join(ErrCorrupt, decodeErrors[0], decodeErrors[1], errors.New("no authenticated current slot"))
	}
	if len(valid) == 2 {
		left, right := decoded[valid[0]].state, decoded[valid[1]].state
		var selected currentState
		if left.generation > right.generation {
			selected = left
		} else {
			selected = right
		}
		lower := left.generation
		if right.generation < lower {
			lower = right.generation
		}
		if selected.generation != lower+1 {
			return currentState{}, false, fmt.Errorf("%w: current generations %d and %d are not adjacent", ErrCorrupt, left.generation, right.generation)
		}
		if err := validateSelectedCurrent(selected, header, options); err != nil {
			return currentState{}, false, err
		}
		return selected, false, nil
	}
	selectedSlot := valid[0]
	selected := decoded[selectedSlot].state
	other := 1 - selectedSlot
	recoveredTorn := false
	switch {
	case decodeErrors[other] != nil:
		return currentState{}, false, errors.Join(ErrCorrupt, fmt.Errorf("inactive current slot %d: %w", other, decodeErrors[other]))
	case decoded[other].torn:
		// A current-slot write can tear at any byte boundary over the older
		// contents of the inactive slot. The remaining authenticated slot is
		// therefore authoritative. This deliberately cannot distinguish that
		// local crash from corruption of a once-newer slot; the format has no
		// external anti-rollback witness.
		recoveredTorn = true
	case decoded[other].absent && selected.generation == 1 && selected.activeSlot == 0:
		// Canonical newly created image.
	case decoded[other].absent:
		// A torn sector/page update may read back as all zeroes. The other
		// authenticated slot remains the only selected state.
		recoveredTorn = true
	default:
		return currentState{}, false, fmt.Errorf("%w: missing inactive current slot after generation %d", ErrCorrupt, selected.generation)
	}
	if err := validateSelectedCurrent(selected, header, options); err != nil {
		return currentState{}, false, err
	}
	return selected, recoveredTorn, nil
}

func validateSelectedCurrent(current currentState, header headerState, options normalizedOptions) error {
	if current.generation == 0 || current.activeSlot < 0 || current.activeSlot >= CurrentSlotCount ||
		current.generation%CurrentSlotCount != uint64(current.activeSlot+1)%CurrentSlotCount ||
		current.walEnd < HeaderBytes+recordDamageGranule || current.walEnd > options.maxFileBytes || current.walEnd%recordDamageGranule != 0 ||
		current.recordSequence == 0 || current.recordSequence > options.maxRecords || current.hard == nil ||
		current.first != header.reference.index+1 || current.last < header.reference.index ||
		current.snapshotID != header.reference.id || current.snapshotIndex != header.reference.index ||
		current.snapshotTerm != header.reference.term || current.snapshotSize != header.reference.size || current.snapshotChunks != 1 ||
		current.snapshotDigest != header.reference.digest || current.hard.GetCommit() < header.reference.index || current.hard.GetCommit() > current.last {
		return fmt.Errorf("%w: selected current slot has impossible state", ErrCorrupt)
	}
	if current.retryPresent {
		if current.retry.incarnation == 0 || current.retry.readyID == 0 || current.currentIncarnation != current.retry.incarnation {
			return fmt.Errorf("%w: current retry identity", ErrCorrupt)
		}
	} else if current.retry != (retryKey{}) || current.retryDigest != ([32]byte{}) {
		return fmt.Errorf("%w: absent current retry has data", ErrCorrupt)
	}
	return nil
}

type generationRecovery struct {
	present bool
	seal    generationSeal
}

// Each sequential scan owns its crypto state and at most one record buffer.
// Decoders must detach any bytes that survive the next read.
type recoveryScanner struct {
	prefix [recordPrefixBytes]byte
	data   []byte
	decode recordDecodeWorkspace
	ready  readyDecoder
}

func (s *recoveryScanner) clear() {
	clear(s.prefix[:])
	clear(s.data[:cap(s.data)])
	clear(s.decode.aad[:cap(s.decode.aad)])
	clear(s.decode.plaintext[:cap(s.decode.plaintext)])
	clear(s.decode.tagContext[:])
	clear(s.decode.crypto.sequence[:])
	clear(s.decode.crypto.sum[:])
}

// Authenticate exactly the prefix we inspected, even on a short final read.
func (s *recoveryScanner) readBody(file *os.File, offset int64, size int) error {
	if cap(s.data) < size {
		s.data = make([]byte, size)
	}
	s.data = s.data[:size]
	copy(s.data, s.prefix[:])
	_, err := file.ReadAt(s.data[recordPrefixBytes:], offset+recordPrefixBytes)
	return err
}

func decodeBootstrapRecord(record decodedRecord, header *headerState, baseErr error, label string) (Bootstrap, error) {
	if record.envelope.kind != recordKindBootstrap ||
		uint64(len(record.payload)) != header.reference.size ||
		sha256.Sum256(record.payload) != header.reference.digest {
		return Bootstrap{}, fmt.Errorf("%w: %sbootstrap reference", baseErr, label)
	}
	bootstrap, snapshotBytes, decodeErr := unmarshalBootstrap(record.payload, header.identity.MemberID)
	if decodeErr != nil {
		return Bootstrap{}, decodeErr
	}
	if bootstrap.Snapshot.GetMetadata().GetIndex() != header.reference.index ||
		bootstrap.Snapshot.GetMetadata().GetTerm() != header.reference.term {
		return Bootstrap{}, fmt.Errorf("%w: %sbootstrap metadata", baseErr, label)
	}
	header.topologyRecoveryEpoch = bootstrap.TopologyRecoveryEpoch
	header.snapshot = bootstrap.Snapshot
	header.snapshotBytes = snapshotBytes
	return bootstrap, nil
}

func scanWALRecords(
	file *os.File,
	buffered *bufio.Reader,
	header *headerState,
	current currentState,
	options normalizedOptions,
	baseErr error,
	label string,
	scan *recoveryScanner,
	beforeRecord func() error,
	onRecord func(sequence uint64, record decodedRecord) error,
) error {
	offset := int64(HeaderBytes)
	previousDigest := header.headerDigest
	prefix := scan.prefix[:]
	for sequence := uint64(1); sequence <= current.recordSequence; sequence++ {
		if beforeRecord != nil {
			if err := beforeRecord(); err != nil {
				return err
			}
		}
		var err error
		if buffered != nil {
			_, err = io.ReadFull(buffered, prefix)
		} else {
			_, err = file.ReadAt(prefix, offset)
		}
		if err != nil {
			return fmt.Errorf("%w: read %srecord %d prefix: %v", baseErr, label, sequence, err)
		}
		envelope, err := inspectRecordPrefixWithWorkspace(prefix, *header, options, &scan.decode)
		if err != nil {
			return fmt.Errorf("%srecord %d: %w", label, sequence, err)
		}
		end, ok := addInt64(offset, envelope.total)
		if !ok || end > current.walEnd {
			return fmt.Errorf("%w: %srecord %d exceeds selected WAL end", baseErr, label, sequence)
		}
		if buffered != nil {
			if cap(scan.data) < envelope.total {
				clear(scan.data[:cap(scan.data)])
				scan.data = make([]byte, envelope.total)
			} else {
				scan.data = scan.data[:envelope.total]
			}
			copy(scan.data[:recordPrefixBytes], prefix)
			var n int
			n, err = io.ReadFull(buffered, scan.data[recordPrefixBytes:])
			if err == nil && n != envelope.total-recordPrefixBytes {
				err = io.ErrUnexpectedEOF
			}
		} else {
			err = scan.readBody(file, offset, envelope.total)
		}
		if err != nil {
			return fmt.Errorf("%w: read %srecord %d: %v", baseErr, label, sequence, err)
		}
		record, err := unmarshalInspectedRecord(scan.data, envelope, *header, &scan.decode)
		if err != nil {
			return fmt.Errorf("%srecord %d: %w", label, sequence, err)
		}
		if record.envelope.sequence != sequence || record.envelope.previous != previousDigest {
			return fmt.Errorf("%w: %srecord %d chain or sequence gap", baseErr, label, sequence)
		}
		if err := onRecord(sequence, record); err != nil {
			return err
		}
		previousDigest = record.digest
		offset = end
	}
	if offset != current.walEnd || previousDigest != current.chainDigest {
		return fmt.Errorf("%w: selected current slot does not bind %sWAL end", baseErr, label)
	}
	return nil
}

func recoverRecords(file *os.File, header *headerState, current currentState, options normalizedOptions) (logImage, generationRecovery, error) {
	if header == nil {
		return logImage{}, generationRecovery{}, fmt.Errorf("%w: nil header", ErrCorrupt)
	}
	var image logImage
	var lastReady retryKey
	var lastReadyDigest [32]byte
	var generation generationRecovery
	retainedHash := newRetainedSuffixHash(header.reference.index, header.reference.term)
	var retainedIncarnation uint64
	var retainedCount uint64
	var retainedBytes uint64
	scan := recoveryScanner{decode: newRecordDecodeWorkspace(*header)}
	defer scan.clear()
	err := scanWALRecords(file, nil, header, current, options, ErrCorrupt, "", &scan, nil, func(sequence uint64, record decodedRecord) error {
		switch {
		case sequence == 1:
			bootstrap, decodeErr := decodeBootstrapRecord(record, header, ErrCorrupt, "")
			if decodeErr != nil {
				return decodeErr
			}
			image = bootstrapImage(bootstrap.Snapshot)

		case record.envelope.kind == recordKindRetainedEntries:
			if generation.present || lastReady != (retryKey{}) {
				return fmt.Errorf("%w: retained entries after generation seal or Ready", ErrCorrupt)
			}
			if retainedIncarnation == 0 {
				retainedIncarnation = record.envelope.incarnation
			} else if retainedIncarnation != record.envelope.incarnation {
				return fmt.Errorf("%w: retained-entry incarnation changed", ErrCorrupt)
			}
			entries, decodeErr := unmarshalRetainedEntries(record.payload, options)
			if decodeErr != nil {
				return decodeErr
			}
			provisional := &pb.HardState{
				Term:   uint64Pointer(entries[len(entries)-1].GetTerm()),
				Commit: uint64Pointer(header.reference.index),
			}
			payload := readyPayload{hard: provisional, entries: entries}
			if applyErr := image.applyReadyPayload(payload, options); applyErr != nil {
				return fmt.Errorf("%w: recover retained entries: %w", ErrCorrupt, applyErr)
			}
			for _, entry := range entries {
				if retainedCount == math.MaxUint64 || retainedBytes > math.MaxUint64-uint64(32+len(entry.GetData())) {
					return fmt.Errorf("%w: retained suffix overflow", ErrCorrupt)
				}
				retainedHash.add(entry)
				retainedCount++
				retainedBytes += uint64(32 + len(entry.GetData()))
			}

		case record.envelope.kind == recordKindGenerationSeal:
			if generation.present || lastReady != (retryKey{}) {
				return fmt.Errorf("%w: repeated or late generation seal", ErrCorrupt)
			}
			seal, decodeErr := unmarshalGenerationSeal(record.payload)
			if decodeErr != nil {
				return decodeErr
			}
			if record.envelope.incarnation != seal.sourceCurrentIncarnation ||
				(retainedIncarnation != 0 && retainedIncarnation != seal.sourceCurrentIncarnation) {
				return fmt.Errorf("%w: generation record incarnation", ErrCorrupt)
			}
			if err := validateRecoveredGenerationSeal(
				seal, *header, current, image, retainedCount, retainedBytes,
				retainedHash.finish(), options,
			); err != nil {
				return err
			}
			delta, planErr := image.planReadyPayload(readyPayload{hard: seal.hard}, options)
			if planErr != nil {
				return fmt.Errorf("%w: generation HardState: %w", ErrCorrupt, planErr)
			}
			image.commitDelta(delta)
			generation = generationRecovery{present: true, seal: seal}

		case record.envelope.kind == recordKindReady:
			if retainedIncarnation != 0 && !generation.present {
				return fmt.Errorf("%w: Ready precedes generation seal", ErrCorrupt)
			}
			if current.currentIncarnation == 0 || record.envelope.incarnation > current.currentIncarnation ||
				(lastReady.incarnation != 0 && (record.envelope.incarnation < lastReady.incarnation ||
					(record.envelope.incarnation == lastReady.incarnation && record.envelope.readyID <= lastReady.readyID))) {
				return fmt.Errorf("%w: Ready identity regression", ErrCorrupt)
			}
			if generation.present && !generationReadyAfterSource(generation.seal, record.envelope.incarnation, record.envelope.readyID) {
				return fmt.Errorf("%w: generation Ready regressed source cursor", ErrCorrupt)
			}
			payload, decodeErr := scan.ready.decode(record.payload, options)
			if decodeErr != nil {
				return decodeErr
			}
			if bool(record.envelope.flags&1 != 0) != payload.mustSync {
				return fmt.Errorf("%w: Ready sync flag mismatch", ErrCorrupt)
			}
			if applyErr := image.applyReadyPayload(payload, options); applyErr != nil {
				return fmt.Errorf("%w: recover Ready %d: %v", ErrCorrupt, sequence, applyErr)
			}
			lastReady = retryKey{incarnation: record.envelope.incarnation, readyID: record.envelope.readyID}
			lastReadyDigest = sha256.Sum256(record.payload)

		default:
			return fmt.Errorf("%w: invalid record order", ErrCorrupt)
		}
		return nil
	})
	if err != nil {
		return logImage{}, generationRecovery{}, err
	}
	if retainedIncarnation != 0 && !generation.present {
		return logImage{}, generationRecovery{}, fmt.Errorf("%w: retained suffix lacks generation seal", ErrCorrupt)
	}
	if header.snapshot == nil ||
		image.first != current.first || image.last != current.last || !proto.Equal(image.hard, current.hard) ||
		header.topologyRecoveryEpoch != current.topologyRecoveryEpoch {
		return logImage{}, generationRecovery{}, fmt.Errorf("%w: selected current slot does not bind recovered image", ErrCorrupt)
	}
	if current.retryPresent {
		if lastReady != current.retry || lastReadyDigest != current.retryDigest {
			return logImage{}, generationRecovery{}, fmt.Errorf("%w: current retry does not bind final Ready", ErrCorrupt)
		}
	} else if lastReady != (retryKey{}) && current.currentIncarnation <= lastReady.incarnation {
		return logImage{}, generationRecovery{}, fmt.Errorf("%w: current incarnation does not fence recovered Ready", ErrCorrupt)
	}
	return image, generation, nil
}

// recoverReadyTail adopts the longest complete authenticated Ready chain after
// the last current-slot anchor. Persist writes and syncs one record before it
// can acknowledge that Ready, so every complete chained record is safe to
// replay. A missing or incomplete final record is an unacknowledged crash cut
// and terminates the tail. Authenticated records with invalid Raft state remain
// corruption: they were completely emitted by this writer and must not be
// silently discarded.
func recoverReadyTail(
	file *os.File,
	header headerState,
	current currentState,
	image logImage,
	options normalizedOptions,
) (currentState, logImage, error) {
	if file == nil || current.recordSequence == 0 || current.walEnd < HeaderBytes {
		return currentState{}, logImage{}, fmt.Errorf("%w: invalid Ready tail anchor", ErrCorrupt)
	}
	offset := current.walEnd
	previousDigest := current.chainDigest
	minimumReadyID := uint64(1)
	if current.retryPresent {
		if current.retry.incarnation != current.currentIncarnation || current.retry.readyID == math.MaxUint64 {
			return currentState{}, logImage{}, fmt.Errorf("%w: invalid Ready tail retry anchor", ErrCorrupt)
		}
		minimumReadyID = current.retry.readyID + 1
	}
	fileEnd := options.maxFileBytes
	if stat, statErr := file.Stat(); statErr == nil && stat.Size() < fileEnd {
		fileEnd = stat.Size()
	}
	scan := recoveryScanner{decode: newRecordDecodeWorkspace(header)}
	defer scan.clear()
	prefix := scan.prefix[:]
	for sequence := current.recordSequence + 1; sequence <= options.maxRecords; sequence++ {
		if _, err := file.ReadAt(prefix, offset); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return currentState{}, logImage{}, fmt.Errorf("%w: read Ready tail prefix: %v", ErrCorrupt, err)
		}
		if allZero(prefix) {
			nextOff, ok := addInt64(offset, recordDamageGranule)
			if ok && nextOff+recordPrefixBytes <= fileEnd {
				nextPrefix := make([]byte, recordPrefixBytes)
				if _, nextErr := file.ReadAt(nextPrefix, nextOff); nextErr == nil && !allZero(nextPrefix) {
					return currentState{}, logImage{}, fmt.Errorf("%w: nonzero Ready tail data follows zeroed granule at %d", ErrCorrupt, offset)
				} else if nextErr != nil && !errors.Is(nextErr, io.EOF) {
					return currentState{}, logImage{}, fmt.Errorf("%w: inspect Ready tail granule after zero: %v", ErrCorrupt, nextErr)
				}
			}
			break
		}
		envelope, err := inspectRecordPrefixWithWorkspace(prefix, header, options, &scan.decode)
		if err != nil {
			subsequent, subErr := hasSubsequentReadyRecord(file, offset+recordDamageGranule, fileEnd, sequence, current.currentIncarnation, header, options)
			if subErr != nil {
				return currentState{}, logImage{}, fmt.Errorf("%w: scan Ready tail after corrupt prefix: %v", ErrCorrupt, subErr)
			}
			if subsequent {
				return currentState{}, logImage{}, fmt.Errorf("%w: corrupt interior Ready tail prefix: %v", ErrCorrupt, err)
			}
			// A genuine partial write that tore the 160-byte prefix never reaches
			// the keyID/ciphertext bytes in the remainder of the same 512-byte sector.
			// Nonzero bytes immediately following a corrupt prefix therefore prove
			// prefix corruption of an emitted record rather than a torn tail write.
			const sectorBytes = 512
			if tailLen := int(min(int64(sectorBytes-recordPrefixBytes), fileEnd-(offset+recordPrefixBytes))); tailLen > 0 {
				sectorTail := make([]byte, tailLen)
				if _, tailErr := file.ReadAt(sectorTail, offset+recordPrefixBytes); tailErr == nil && !allZero(sectorTail) {
					return currentState{}, logImage{}, fmt.Errorf("%w: corrupt Ready tail prefix with populated record body: %v", ErrCorrupt, err)
				} else if tailErr != nil && !errors.Is(tailErr, io.EOF) {
					return currentState{}, logImage{}, fmt.Errorf("%w: inspect Ready tail sector after corrupt prefix: %v", ErrCorrupt, tailErr)
				}
			}
			break
		}
		// A previous Open may have published a new incarnation before
		// replacing its predecessor's torn append. Only the first unanchored
		// record can be such a remnant. Never replay a stale writer.
		stale := sequence == current.recordSequence+1 && !current.retryPresent && envelope.incarnation < current.currentIncarnation
		if envelope.kind != recordKindReady || envelope.sequence != sequence ||
			envelope.previous != previousDigest || (!stale && envelope.incarnation != current.currentIncarnation) ||
			envelope.readyID < minimumReadyID {
			return currentState{}, logImage{}, fmt.Errorf(
				"%w: Ready tail identity kind=%d sequence=%d/%d incarnation=%d/%d ready=%d/min-%d",
				ErrCorrupt, envelope.kind, envelope.sequence, sequence,
				envelope.incarnation, current.currentIncarnation, envelope.readyID, minimumReadyID,
			)
		}
		end, ok := addInt64(offset, envelope.total)
		if !ok || end > options.maxFileBytes {
			subsequent, subErr := hasSubsequentReadyRecord(file, offset+recordDamageGranule, fileEnd, sequence, current.currentIncarnation, header, options)
			if subErr != nil || subsequent {
				return currentState{}, logImage{}, fmt.Errorf("%w: out-of-bounds interior Ready tail record", ErrCorrupt)
			}
			break
		}
		if err = scan.readBody(file, offset, envelope.total); err != nil {
			if errors.Is(err, io.EOF) {
				image.tornTailBytes = envelope.total
				break
			}
			return currentState{}, logImage{}, fmt.Errorf("%w: read Ready tail record: %v", ErrCorrupt, err)
		}
		trailer := scan.data[len(scan.data)-recordChecksumBytes:]
		if stale && !allZero(trailer) {
			return currentState{}, logImage{}, fmt.Errorf("%w: stale Ready tail with populated checksum", ErrCorrupt)
		}
		record, err := unmarshalInspectedRecord(scan.data, envelope, header, &scan.decode)
		if err != nil {
			// A complete checksum and complement indicate an emitted frame.
			// Never scrub it on a CRC, key or authentication failure.
			if binary.LittleEndian.Uint32(trailer[4:]) == ^binary.LittleEndian.Uint32(trailer[:4]) {
				return currentState{}, logImage{}, fmt.Errorf("%w: damaged Ready tail with complete trailer: %w", ErrCorrupt, err)
			}
			// A crash can leave only one incomplete final record because the
			// writer does not begin its successor until this record's sync has
			// succeeded. Nonzero bytes at the next framed boundary or any valid
			// subsequent Ready record therefore prove corruption of an interior
			// acknowledged record.
			nextPrefix := make([]byte, recordPrefixBytes)
			if _, nextErr := file.ReadAt(nextPrefix, end); nextErr == nil && !allZero(nextPrefix) {
				return currentState{}, logImage{}, fmt.Errorf("%w: invalid interior Ready tail record: %v", ErrCorrupt, err)
			} else if nextErr != nil && !errors.Is(nextErr, io.EOF) {
				return currentState{}, logImage{}, fmt.Errorf("%w: inspect Ready tail successor: %v", ErrCorrupt, nextErr)
			}
			subsequent, subErr := hasSubsequentReadyRecord(file, offset+recordDamageGranule, fileEnd, sequence, 0, header, options)
			if subErr != nil {
				return currentState{}, logImage{}, fmt.Errorf("%w: scan Ready tail successors: %v", ErrCorrupt, subErr)
			}
			if subsequent {
				return currentState{}, logImage{}, fmt.Errorf("%w: invalid interior Ready tail record: %v", ErrCorrupt, err)
			}
			image.tornTailBytes = envelope.total
			break
		}
		payload, err := scan.ready.decode(record.payload, options)
		if err != nil || bool(record.envelope.flags&1 != 0) != payload.mustSync {
			return currentState{}, logImage{}, errors.Join(ErrCorrupt, err,
				errors.New("authenticated Ready tail payload is invalid"))
		}
		delta, err := image.planReadyPayload(payload, options)
		if err != nil {
			return currentState{}, logImage{}, fmt.Errorf("%w: apply authenticated Ready tail: %v", ErrCorrupt, err)
		}
		image.commitDelta(delta)
		current.walEnd = end
		current.recordSequence = sequence
		current.chainDigest = record.digest
		current.hard = delta.hard
		current.last = delta.last
		current.retryPresent = true
		current.retry = retryKey{incarnation: record.envelope.incarnation, readyID: record.envelope.readyID}
		current.retryDigest = sha256.Sum256(record.payload)
		offset = end
		previousDigest = record.digest
		if record.envelope.readyID == math.MaxUint64 {
			return currentState{}, logImage{}, fmt.Errorf("%w: Ready tail identity exhausted", ErrCorrupt)
		}
		minimumReadyID = record.envelope.readyID + 1
	}
	// Keep the anchor independent of the live image after the scan.
	if current.hard == image.hard {
		current.hard = cloneHardState(current.hard)
	}
	return current, image, nil
}

// hasSubsequentReadyRecord scans 4 KiB record granules in [start, fileEnd) for
// any valid subsequent Ready record in this file (zero matches all incarnations). It
// runs only when tail recovery encounters a corrupt or malformed candidate so
// clean opens incur zero extra I/O.
func hasSubsequentReadyRecord(
	file *os.File,
	start, fileEnd int64,
	minSequence, incarnation uint64,
	header headerState,
	options normalizedOptions,
) (bool, error) {
	if start < HeaderBytes || start >= fileEnd {
		return false, nil
	}
	const chunkGranules = 16
	buf := make([]byte, chunkGranules*recordDamageGranule)
	for pos := start; pos+recordPrefixBytes <= fileEnd; {
		want := min(int64(len(buf)), fileEnd-pos)
		n, err := file.ReadAt(buf[:want], pos)
		if err != nil && !errors.Is(err, io.EOF) {
			return false, err
		}
		if n < recordPrefixBytes {
			break
		}
		for off := 0; off+recordPrefixBytes <= n; off += recordDamageGranule {
			if buf[off] != recordMagic[0] || !bytes.Equal(buf[off:off+len(recordMagic)], recordMagic[:]) {
				continue
			}
			env, envErr := inspectRecordPrefix(buf[off:off+recordPrefixBytes], header, options)
			if envErr == nil && env.kind == recordKindReady &&
				env.sequence > minSequence && (incarnation == 0 || env.incarnation == incarnation) {
				return true, nil
			}
		}
		pos += int64(n)
		if err != nil {
			break
		}
	}
	return false, nil
}

func validateRecoveredGenerationSeal(
	seal generationSeal,
	header headerState,
	current currentState,
	image logImage,
	retainedCount uint64,
	retainedBytes uint64,
	retainedDigest [sha256.Size]byte,
	options normalizedOptions,
) error {
	if seal.identityDigest != generationIdentityDigest(header.identity) ||
		seal.topologyRecoveryEpoch != header.topologyRecoveryEpoch ||
		seal.baseIndex != header.reference.index || seal.baseTerm != header.reference.term ||
		seal.bootstrapDigest != header.reference.digest ||
		seal.confDigest != generationConfDigest(header.snapshot.GetMetadata().GetConfState()) ||
		seal.sourceWALEnd > uint64(options.maxFileBytes) ||
		seal.sourceRecordSequence > options.maxRecords ||
		seal.sourceFirst > seal.suffixFirst || seal.sourceLast != seal.suffixLast ||
		seal.suffixFirst != image.first || seal.suffixLast != image.last ||
		seal.suffixCount != retainedCount || seal.suffixBytes != retainedBytes ||
		seal.suffixBytes != uint64(image.liveBytes) || seal.suffixDigest != retainedDigest ||
		current.currentIncarnation < seal.sourceCurrentIncarnation {
		return fmt.Errorf("%w: generation seal does not bind recovered image", ErrCorrupt)
	}
	return nil
}
