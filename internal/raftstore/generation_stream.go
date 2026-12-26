package raftstore

import (
	"bufio"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

const generationReplayReadBufferBytes = 64 << 10

// generationScratchChunk names one authenticated retained-entry record in an
// unpublished target file. The slice is a tiny index over chunks, never over
// entries: chunk bytes and entry count are both independently bounded.
type generationScratchChunk struct {
	offset    int64
	total     int
	first     uint64
	last      uint64
	sequence  uint64
	previous  [sha256.Size]byte
	digest    [sha256.Size]byte
	footprint int64
}

// generationScratch is an overwriteable, disk-backed Raft log projection. It
// keeps only the current suffix above the future checkpoint. Source record
// ciphertext/plaintext, pending logical entries, retained encoding, and entry
// descriptors are all independently bounded by sealed format limits.
type generationScratch struct {
	store             *Store
	incarnation       uint64
	initialEnd        int64
	writeOffset       int64
	sequence          uint64
	previous          [sha256.Size]byte
	chunks            []generationScratchChunk
	pending           retainedEntryBatch
	pendingPlainBytes int
	pendingFootprint  int64
	payloadBuf        []byte
	recordBuf         []byte
	readBuf           []byte
	chunkBatch        retainedEntryBatch
	encodeWS          recordEncodeWorkspace
	decodeWS          recordDecodeWorkspace
	hard              *pb.HardState
	first             uint64
	last              uint64
	baseTerm          uint64
	baseKnown         bool
	lastTerm          uint64
	liveBytes         int64
	sourceFirst       uint64
	sourceLast        uint64
}

func newGenerationScratch(
	store *Store,
	baseIndex uint64,
	baseTerm uint64,
	baseKnown bool,
	incarnation uint64,
) (*generationScratch, error) {
	if store == nil || baseIndex == 0 || baseIndex == math.MaxUint64 ||
		incarnation == 0 || baseKnown && (baseTerm == 0 || baseTerm == math.MaxUint64) {
		return nil, ErrGenerationSource
	}
	return &generationScratch{
		store: store, incarnation: incarnation,
		initialEnd: store.current.walEnd, writeOffset: store.current.walEnd,
		sequence: store.current.recordSequence, previous: store.current.chainDigest,
		decodeWS: newRecordDecodeWorkspace(store.header),
		first:    baseIndex + 1, last: baseIndex,
		baseTerm: baseTerm, baseKnown: baseKnown, lastTerm: baseTerm,
	}, nil
}

func (scratch *generationScratch) clearBuffers() {
	if scratch == nil {
		return
	}
	scratch.pending.clear()
	scratch.chunkBatch.clear()
	clear(scratch.payloadBuf[:cap(scratch.payloadBuf)])
	scratch.payloadBuf = scratch.payloadBuf[:0]
	clear(scratch.recordBuf[:cap(scratch.recordBuf)])
	scratch.recordBuf = scratch.recordBuf[:0]
	clear(scratch.readBuf[:cap(scratch.readBuf)])
	scratch.readBuf = scratch.readBuf[:0]
	clear(scratch.encodeWS.aad[:cap(scratch.encodeWS.aad)])
	clear(scratch.encodeWS.tagContext[:])
	clear(scratch.encodeWS.crypto.sequence[:])
	clear(scratch.encodeWS.crypto.sum[:])
	clear(scratch.decodeWS.aad[:cap(scratch.decodeWS.aad)])
	clear(scratch.decodeWS.plaintext[:cap(scratch.decodeWS.plaintext)])
	clear(scratch.decodeWS.tagContext[:])
	clear(scratch.decodeWS.crypto.sequence[:])
	clear(scratch.decodeWS.crypto.sum[:])
}

func validateGenerationRetainedBatch(batch *retainedEntryBatch, options normalizedOptions) error {
	count := batch.len()
	if count > MaxReadyEntries || uint64(count) > options.maxEntries {
		return fmt.Errorf("%w: Ready entry count", ErrBounds)
	}
	var previousIndex uint64
	var previousTerm uint64
	var batchBytes int64
	for ordinal := range count {
		entry := batch.entries[ordinal]
		if entry.index == 0 || entry.index == math.MaxUint64 ||
			entry.term == 0 || entry.term == math.MaxUint64 ||
			entry.entryType < pb.EntryNormal || entry.entryType > pb.EntryConfChangeV2 ||
			(ordinal != 0 && (entry.index != previousIndex+1 ||
				entry.term < previousTerm)) ||
			uint64(entry.dataLen) > raftmodel.MaxProposalBytes ||
			batchBytes > int64(raftmodel.MaxUncommittedEntriesSize)-int64(entry.dataLen) {
			return fmt.Errorf("%w: malformed entry ordinal %d", ErrInvalid, ordinal)
		}
		previousIndex = entry.index
		previousTerm = entry.term
		batchBytes += int64(entry.dataLen)
	}
	return nil
}

func validateGenerationReadyEntries(entries []*pb.Entry, options normalizedOptions) error {
	if len(entries) > MaxReadyEntries || uint64(len(entries)) > options.maxEntries {
		return fmt.Errorf("%w: Ready entry count", ErrBounds)
	}
	var previousIndex uint64
	var previousTerm uint64
	var batchBytes int64
	for ordinal, entry := range entries {
		if entry == nil || entry.GetIndex() == 0 || entry.GetIndex() == math.MaxUint64 ||
			entry.GetTerm() == 0 || entry.GetTerm() == math.MaxUint64 ||
			len(entry.ProtoReflect().GetUnknown()) != 0 ||
			entry.GetType() < pb.EntryNormal || entry.GetType() > pb.EntryConfChangeV2 ||
			(ordinal != 0 && (entry.GetIndex() != previousIndex+1 ||
				entry.GetTerm() < previousTerm)) ||
			len(entry.GetData()) > raftmodel.MaxProposalBytes ||
			batchBytes > int64(raftmodel.MaxUncommittedEntriesSize)-int64(len(entry.GetData())) {
			return fmt.Errorf("%w: malformed entry ordinal %d", ErrInvalid, ordinal)
		}
		previousIndex = entry.GetIndex()
		previousTerm = entry.GetTerm()
		batchBytes += int64(len(entry.GetData()))
	}
	return nil
}

func (scratch *generationScratch) applyBatchRange(
	batch *retainedEntryBatch,
	startPos int,
	endPos int,
	committed uint64,
) error {
	if scratch == nil || scratch.store == nil || scratch.first == 0 ||
		scratch.last == math.MaxUint64 || scratch.first-1 > scratch.last ||
		(scratch.last >= scratch.first && !scratch.baseKnown) {
		return fmt.Errorf("%w: invalid generation scratch image", ErrCorrupt)
	}
	options := scratch.store.options
	count := endPos - startPos
	if count == 0 {
		return nil
	}
	start := batch.entries[startPos].index
	if start < scratch.first || start > scratch.last+1 {
		return fmt.Errorf("%w: entries start %d outside [%d,%d]",
			ErrInvalid, start, scratch.first, scratch.last+1)
	}
	boundaryTerm, err := scratch.term(start - 1)
	if err != nil || batch.entries[startPos].term < boundaryTerm {
		return fmt.Errorf("%w: entry term decreases across retained boundary", ErrInvalid)
	}
	overlapLast := batch.entries[endPos-1].index
	if overlapLast > scratch.last {
		overlapLast = scratch.last
	}
	if start <= overlapLast {
		if err := scratch.compareOverlapBatch(start, overlapLast, batch, startPos, committed); err != nil {
			return err
		}
	}
	removedBytes, err := scratch.footprintFrom(start)
	if err != nil {
		return err
	}
	newBytes := batch.footprintFrom(startPos)
	nextLive := scratch.liveBytes - removedBytes + newBytes
	newCount := start - scratch.first + uint64(count)
	if nextLive < 0 || nextLive > options.maxLiveBytes || newCount > options.maxEntries {
		return fmt.Errorf("%w: generation scratch live geometry", ErrBounds)
	}
	if err := scratch.truncate(start); err != nil {
		return err
	}
	if err := scratch.appendBatchRange(batch, startPos, endPos); err != nil {
		return err
	}
	scratch.liveBytes = nextLive
	scratch.last = batch.entries[endPos-1].index
	scratch.lastTerm = batch.entries[endPos-1].term
	return nil
}

// projectBatch applies one already-validated historical Ready to the logical
// suffix above the future checkpoint. The term at the checkpoint is historical
// state: it can be absent or lower than the final snapshot term until a later
// Ready regrows or overwrites that index.
func (scratch *generationScratch) projectBatch(
	batch *retainedEntryBatch,
	committed uint64,
) error {
	count := batch.len()
	if count == 0 {
		return nil
	}
	baseIndex := scratch.first - 1
	start := batch.entries[0].index
	last := batch.entries[count-1].index
	if start > baseIndex {
		return scratch.applyBatchRange(batch, 0, count, committed)
	}
	overlapLast := last
	if overlapLast > scratch.last {
		overlapLast = scratch.last
	}
	if start <= overlapLast {
		if err := scratch.compareOverlapBatch(start, overlapLast, batch, 0, committed); err != nil {
			return err
		}
	}
	baseKnown := last >= baseIndex
	var baseTerm uint64
	if baseKnown {
		baseTerm = batch.entries[baseIndex-start].term
	}
	scratch.reset(baseTerm, baseKnown)
	if last <= baseIndex {
		return nil
	}
	return scratch.applyBatchRange(batch, int(baseIndex+1-start), count, committed)
}

func (scratch *generationScratch) reset(baseTerm uint64, baseKnown bool) {
	clear(scratch.chunks)
	scratch.chunks = scratch.chunks[:0]
	scratch.clearPending()
	scratch.writeOffset = scratch.initialEnd
	scratch.sequence = scratch.store.current.recordSequence
	scratch.previous = scratch.store.current.chainDigest
	scratch.last = scratch.first - 1
	scratch.baseTerm = baseTerm
	scratch.baseKnown = baseKnown
	scratch.lastTerm = baseTerm
	scratch.liveBytes = 0
}

func (scratch *generationScratch) compareOverlapBatch(
	first uint64,
	last uint64,
	replacements *retainedEntryBatch,
	replStart int,
	committed uint64,
) error {
	for _, chunk := range scratch.chunks {
		if chunk.last < first {
			continue
		}
		if chunk.first > last {
			break
		}
		if err := scratch.readChunkInto(chunk, &scratch.chunkBatch); err != nil {
			return err
		}
		for i := range scratch.chunkBatch.len() {
			existing := scratch.chunkBatch.entries[i]
			index := existing.index
			if index < first || index > last {
				continue
			}
			replPos := replStart + int(index-first)
			replacement := replacements.entries[replPos]
			equal := scratch.chunkBatch.entrySemanticallyEqual(i, replacement, replacements.dataOf(replPos))
			if existing.term == replacement.term && !equal {
				return fmt.Errorf("%w: entry %d changes bytes within term %d",
					ErrCorrupt, index, replacement.term)
			}
			if index <= committed && !equal {
				return fmt.Errorf("%w: entry %d overwrites committed prefix", ErrInvalid, index)
			}
		}
	}
	for i := range scratch.pending.len() {
		existing := scratch.pending.entries[i]
		index := existing.index
		if index < first || index > last {
			continue
		}
		replPos := replStart + int(index-first)
		replacement := replacements.entries[replPos]
		equal := scratch.pending.entrySemanticallyEqual(i, replacement, replacements.dataOf(replPos))
		if existing.term == replacement.term && !equal {
			return fmt.Errorf("%w: entry %d changes bytes within term %d",
				ErrCorrupt, index, replacement.term)
		}
		if index <= committed && !equal {
			return fmt.Errorf("%w: entry %d overwrites committed prefix", ErrInvalid, index)
		}
	}
	return nil
}

func (scratch *generationScratch) term(index uint64) (uint64, error) {
	if index == scratch.first-1 {
		if !scratch.baseKnown {
			return 0, ErrInvalid
		}
		return scratch.baseTerm, nil
	}
	if index < scratch.first || index > scratch.last {
		return 0, ErrInvalid
	}
	if index == scratch.last {
		return scratch.lastTerm, nil
	}
	for _, chunk := range scratch.chunks {
		if index < chunk.first || index > chunk.last {
			continue
		}
		if err := scratch.readChunkInto(chunk, &scratch.chunkBatch); err != nil {
			return 0, err
		}
		return scratch.chunkBatch.entries[index-chunk.first].term, nil
	}
	if n := scratch.pending.len(); n != 0 {
		first := scratch.pending.entries[0].index
		last := scratch.pending.entries[n-1].index
		if index >= first && index <= last {
			return scratch.pending.entries[index-first].term, nil
		}
	}
	return 0, ErrCorrupt
}

func (scratch *generationScratch) footprintFrom(index uint64) (int64, error) {
	if index == scratch.last+1 {
		return 0, nil
	}
	var result int64
	for _, chunk := range scratch.chunks {
		if chunk.last < index {
			continue
		}
		if chunk.first >= index {
			result += chunk.footprint
			continue
		}
		if err := scratch.readChunkInto(chunk, &scratch.chunkBatch); err != nil {
			return 0, err
		}
		result += scratch.chunkBatch.footprintFrom(int(index - chunk.first))
	}
	if n := scratch.pending.len(); n != 0 {
		first := scratch.pending.entries[0].index
		last := scratch.pending.entries[n-1].index
		switch {
		case index <= first:
			result += scratch.pendingFootprint
		case index <= last:
			result += scratch.pending.footprintFrom(int(index - first))
		}
	}
	return result, nil
}

func (scratch *generationScratch) truncate(index uint64) error {
	if index == scratch.last+1 {
		return nil
	}
	for position, chunk := range scratch.chunks {
		if index < chunk.first || index > chunk.last {
			continue
		}
		if index == chunk.first {
			scratch.clearPending()
			scratch.writeOffset = chunk.offset
			scratch.sequence = chunk.sequence - 1
			scratch.previous = chunk.previous
			clear(scratch.chunks[position:])
			scratch.chunks = scratch.chunks[:position]
			return nil
		}
		if err := scratch.readChunkInto(chunk, &scratch.chunkBatch); err != nil {
			return err
		}
		keep := int(index - chunk.first)
		scratch.clearPending()
		clear(scratch.chunks[position+1:])
		scratch.chunks = scratch.chunks[:position]
		scratch.writeOffset = chunk.offset
		scratch.sequence = chunk.sequence - 1
		scratch.previous = chunk.previous
		if err := scratch.appendBatchRange(&scratch.chunkBatch, 0, keep); err != nil {
			return err
		}
		return nil
	}
	if n := scratch.pending.len(); n != 0 {
		first := scratch.pending.entries[0].index
		last := scratch.pending.entries[n-1].index
		if index >= first && index <= last {
			keep := int(index - first)
			scratch.pending.truncate(keep)
			scratch.recountPending()
			return nil
		}
	}
	return ErrCorrupt
}

func (scratch *generationScratch) appendBatchRange(batch *retainedEntryBatch, startPos, endPos int) error {
	for i := startPos; i < endPos; i++ {
		entry := batch.entries[i]
		dataLen := int(entry.dataLen)
		if !scratch.pendingCanAppend(dataLen) && scratch.pending.len() != 0 {
			if err := scratch.flushPending(); err != nil {
				return err
			}
		}
		if !scratch.pendingCanAppend(dataLen) {
			return ErrBounds
		}
		if err := scratch.pending.appendRaw(entry.entryType, entry.term, entry.index, batch.dataOf(i)); err != nil {
			return err
		}
		entryBytes := 32 + dataLen
		if scratch.pendingPlainBytes == 0 {
			scratch.pendingPlainBytes = retainedPayloadHeaderBytes
		}
		scratch.pendingPlainBytes += entryBytes
		scratch.pendingFootprint += int64(entryBytes)
	}
	return nil
}

func (scratch *generationScratch) pendingCanAppend(dataLen int) bool {
	if scratch.pending.len() >= MaxReadyEntries {
		return false
	}
	plainBytes := scratch.pendingPlainBytes
	if plainBytes == 0 {
		plainBytes = retainedPayloadHeaderBytes
	}
	plainBytes += 32 + dataLen
	if generationRecordBytes(plainBytes, len(scratch.store.header.keyID)) >
		scratch.store.options.maxRecordBytes {
		return false
	}
	return scratch.pending.len() == 0 || plainBytes <= DefaultGenerationRetainedChunkBytes
}

func (scratch *generationScratch) flushPending() error {
	if scratch.pending.len() == 0 {
		return nil
	}
	payload, err := appendRetainedEntryBatch(scratch.payloadBuf[:0], &scratch.pending)
	if err != nil {
		return err
	}
	scratch.payloadBuf = payload
	sequence := scratch.sequence + 1
	record, digest, _, err := marshalRecordInto(
		scratch.recordBuf, &scratch.encodeWS,
		recordKindRetainedEntries, 0, sequence, scratch.incarnation, 0,
		scratch.previous, payload, scratch.store.header, scratch.store.options,
	)
	if err != nil {
		return err
	}
	scratch.recordBuf = record
	end, ok := addInt64(scratch.writeOffset, len(record))
	if !ok || end > scratch.store.options.maxFileBytes {
		return ErrFull
	}
	if err := writeExactAt(
		scratch.store.options.ops, scratch.store.file, record, scratch.writeOffset,
	); err != nil {
		return persistenceError("write generation replay scratch", false, err)
	}
	scratch.chunks = append(scratch.chunks, generationScratchChunk{
		offset: scratch.writeOffset, total: len(record),
		first:    scratch.pending.entries[0].index,
		last:     scratch.pending.entries[scratch.pending.len()-1].index,
		sequence: sequence, previous: scratch.previous, digest: digest,
		footprint: scratch.pendingFootprint,
	})
	scratch.writeOffset = end
	scratch.sequence = sequence
	scratch.previous = digest
	scratch.clearPending()
	return nil
}

func (scratch *generationScratch) clearPending() {
	scratch.pending.reset()
	scratch.pendingPlainBytes = 0
	scratch.pendingFootprint = 0
}

func (scratch *generationScratch) recountPending() {
	scratch.pendingPlainBytes = 0
	scratch.pendingFootprint = 0
	if scratch.pending.len() == 0 {
		return
	}
	scratch.pendingPlainBytes = retainedPayloadHeaderBytes
	for i := range scratch.pending.len() {
		entryBytes := 32 + int(scratch.pending.entries[i].dataLen)
		scratch.pendingPlainBytes += entryBytes
		scratch.pendingFootprint += int64(entryBytes)
	}
}

func (scratch *generationScratch) readChunkInto(
	chunk generationScratchChunk,
	dst *retainedEntryBatch,
) error {
	if cap(scratch.readBuf) < chunk.total {
		scratch.readBuf = make([]byte, chunk.total)
	}
	data := scratch.readBuf[:chunk.total]
	n, err := scratch.store.file.ReadAt(data, chunk.offset)
	if err != nil || n != len(data) {
		return fmt.Errorf("%w: read generation scratch chunk: %v", ErrCorrupt, err)
	}
	if len(data) < recordPrefixBytes {
		return fmt.Errorf("%w: short record", ErrCorrupt)
	}
	envelope, err := inspectRecordPrefixWithWorkspace(
		data[:recordPrefixBytes], scratch.store.header, scratch.store.options, &scratch.decodeWS,
	)
	if err != nil {
		return err
	}
	record, err := unmarshalInspectedRecord(
		data, envelope, scratch.store.header, &scratch.decodeWS,
	)
	if err != nil {
		return err
	}
	if record.envelope.kind != recordKindRetainedEntries ||
		record.envelope.sequence != chunk.sequence ||
		record.envelope.incarnation != scratch.incarnation ||
		record.envelope.previous != chunk.previous || record.digest != chunk.digest {
		return fmt.Errorf("%w: generation scratch identity", ErrCorrupt)
	}
	if err := unmarshalRetainedEntryBatchInto(dst, record.payload, scratch.store.options, false); err != nil {
		return errors.Join(ErrCorrupt, err)
	}
	if dst.len() == 0 || dst.entries[0].index != chunk.first ||
		dst.entries[dst.len()-1].index != chunk.last {
		return ErrCorrupt
	}
	return nil
}

// replaySourceIntoGeneration validates the exact captured current-slot cut and
// reconstructs its logical image in the target WAL's private scratch stream.
func (builder *GenerationBuilder) replaySourceIntoGeneration(
	stage *Store,
) (*generationScratch, headerState, error) {
	if builder.source == nil {
		return nil, headerState{}, ErrClosed
	}
	header := cloneGenerationHeader(builder.header)
	checkpointIndex := builder.input.Snapshot.GetMetadata().GetIndex()
	checkpointTerm := builder.input.Snapshot.GetMetadata().GetTerm()
	offset := int64(HeaderBytes)
	sourceLength := builder.current.walEnd - offset
	if sourceLength <= 0 {
		return nil, headerState{}, ErrGenerationSource
	}
	sourceReader := bufio.NewReaderSize(
		io.NewSectionReader(builder.source, offset, sourceLength),
		generationReplayReadBufferBytes,
	)
	var prefix [recordPrefixBytes]byte
	var recordData []byte
	var retainedBatch retainedEntryBatch
	var readyBatch retainedEntryBatch
	var scratch *generationScratch
	finished := false
	decodeWorkspace := newRecordDecodeWorkspace(header)
	defer func() {
		clear(prefix[:])
		clear(recordData[:cap(recordData)])
		clear(decodeWorkspace.aad[:cap(decodeWorkspace.aad)])
		clear(decodeWorkspace.plaintext[:cap(decodeWorkspace.plaintext)])
		clear(decodeWorkspace.tagContext[:])
		clear(decodeWorkspace.crypto.sequence[:])
		clear(decodeWorkspace.crypto.sum[:])
		retainedBatch.clear()
		readyBatch.clear()
		if !finished && scratch != nil {
			scratch.clearBuffers()
		}
	}()
	previousDigest := header.headerDigest
	var sourceHard *pb.HardState
	var sourceFirst uint64
	var sourceLast uint64
	var sourceLastTerm uint64
	var lastReady retryKey
	var lastReadyDigest [sha256.Size]byte
	retainedHash := newRetainedSuffixHash(header.reference.index, header.reference.term)
	var retainedIncarnation uint64
	var retainedCount uint64
	var retainedBytes uint64
	var sourceGeneration generationSeal
	sourceGenerationSeen := false
	for sequence := uint64(1); sequence <= builder.current.recordSequence; sequence++ {
		if err := builder.cancelled(); err != nil {
			return nil, headerState{}, err
		}
		if _, err := io.ReadFull(sourceReader, prefix[:]); err != nil {
			return nil, headerState{}, fmt.Errorf("%w: read source record %d prefix: %v",
				ErrGenerationSource, sequence, err)
		}
		envelope, err := inspectRecordPrefixWithWorkspace(
			prefix[:], header, builder.options, &decodeWorkspace,
		)
		if err != nil {
			return nil, headerState{}, fmt.Errorf("source record %d: %w", sequence, err)
		}
		end, ok := addInt64(offset, envelope.total)
		if !ok || end > builder.current.walEnd {
			return nil, headerState{}, fmt.Errorf("%w: source record %d exceeds captured cut",
				ErrGenerationSource, sequence)
		}
		if cap(recordData) < envelope.total {
			clear(recordData[:cap(recordData)])
			recordData = make([]byte, envelope.total)
		} else {
			recordData = recordData[:envelope.total]
		}
		copy(recordData[:recordPrefixBytes], prefix[:])
		n, readErr := io.ReadFull(sourceReader, recordData[recordPrefixBytes:])
		if readErr != nil || n != len(recordData)-recordPrefixBytes {
			return nil, headerState{}, fmt.Errorf("%w: read source record %d: %v",
				ErrGenerationSource, sequence, readErr)
		}
		record, err := unmarshalInspectedRecord(
			recordData, envelope, header, &decodeWorkspace,
		)
		if err != nil {
			return nil, headerState{}, fmt.Errorf("source record %d: %w", sequence, err)
		}
		if record.envelope.sequence != sequence || record.envelope.previous != previousDigest {
			return nil, headerState{}, fmt.Errorf("%w: source record %d chain gap",
				ErrGenerationSource, sequence)
		}
		switch {
		case sequence == 1:
			if record.envelope.kind != recordKindBootstrap ||
				uint64(len(record.payload)) != header.reference.size ||
				sha256.Sum256(record.payload) != header.reference.digest {
				return nil, headerState{}, fmt.Errorf("%w: source bootstrap reference",
					ErrGenerationSource)
			}
			bootstrap, snapshotBytes, decodeErr := unmarshalBootstrap(
				record.payload, header.identity.MemberID,
			)
			if decodeErr != nil {
				return nil, headerState{}, decodeErr
			}
			if bootstrap.Snapshot.GetMetadata().GetIndex() != header.reference.index ||
				bootstrap.Snapshot.GetMetadata().GetTerm() != header.reference.term {
				return nil, headerState{}, fmt.Errorf("%w: source bootstrap metadata",
					ErrGenerationSource)
			}
			header.topologyRecoveryEpoch = bootstrap.TopologyRecoveryEpoch
			header.snapshot = bootstrap.Snapshot
			header.snapshotBytes = snapshotBytes
			image := bootstrapImage(bootstrap.Snapshot)
			sourceHard = cloneHardState(image.hard)
			sourceFirst = image.first
			sourceLast = image.last
			sourceLastTerm = image.baseTerm
			baseKnown := image.last == checkpointIndex
			var historicalBaseTerm uint64
			if baseKnown {
				historicalBaseTerm = image.baseTerm
			}
			scratch, err = newGenerationScratch(
				stage, checkpointIndex, historicalBaseTerm, baseKnown,
				builder.current.currentIncarnation,
			)
			if err != nil {
				return nil, headerState{}, err
			}

		case record.envelope.kind == recordKindRetainedEntries && scratch != nil:
			if builder.parentBinding == ([sha256.Size]byte{}) || sourceGenerationSeen ||
				lastReady != (retryKey{}) {
				return nil, headerState{}, fmt.Errorf("%w: retained source record order",
					ErrGenerationSource)
			}
			if retainedIncarnation == 0 {
				retainedIncarnation = record.envelope.incarnation
			} else if retainedIncarnation != record.envelope.incarnation {
				return nil, headerState{}, fmt.Errorf("%w: retained source incarnation",
					ErrGenerationSource)
			}
			if decodeErr := unmarshalRetainedEntryBatchInto(&retainedBatch, record.payload, builder.options, false); decodeErr != nil ||
				retainedBatch.len() == 0 || retainedBatch.entries[0].index != sourceLast+1 {
				return nil, headerState{}, errors.Join(ErrGenerationSource, decodeErr)
			}
			if validateErr := validateGenerationRetainedBatch(&retainedBatch, builder.options); validateErr != nil {
				return nil, headerState{}, errors.Join(ErrGenerationSource, validateErr)
			}
			if retainedBatch.entries[0].term < sourceLastTerm {
				return nil, headerState{}, fmt.Errorf("%w: retained source term regression",
					ErrGenerationSource)
			}
			if projectErr := scratch.projectBatch(&retainedBatch, sourceHard.GetCommit()); projectErr != nil {
				return nil, headerState{}, errors.Join(ErrGenerationSource, projectErr)
			}
			for i := range retainedBatch.len() {
				entry := retainedBatch.entries[i]
				footprint := uint64(32 + uint64(entry.dataLen))
				if retainedCount == math.MaxUint64 ||
					retainedBytes > math.MaxUint64-footprint {
					return nil, headerState{}, ErrBounds
				}
				retainedHash.addRetained(entry, retainedBatch.dataOf(i))
				retainedCount++
				retainedBytes += footprint
			}
			sourceLast = retainedBatch.entries[retainedBatch.len()-1].index
			sourceLastTerm = retainedBatch.entries[retainedBatch.len()-1].term

		case record.envelope.kind == recordKindGenerationSeal && scratch != nil:
			if builder.parentBinding == ([sha256.Size]byte{}) || sourceGenerationSeen ||
				lastReady != (retryKey{}) {
				return nil, headerState{}, fmt.Errorf("%w: source generation seal order",
					ErrGenerationSource)
			}
			seal, decodeErr := unmarshalGenerationSeal(record.payload)
			if decodeErr != nil {
				return nil, headerState{}, decodeErr
			}
			if seal.bindingDigest != builder.parentBinding ||
				seal.familyID != builder.familyID || seal.generation == math.MaxUint64 ||
				seal.generation+1 != builder.generation ||
				seal.identityDigest != generationIdentityDigest(header.identity) ||
				seal.topologyRecoveryEpoch != header.topologyRecoveryEpoch ||
				seal.baseIndex != header.reference.index || seal.baseTerm != header.reference.term ||
				seal.bootstrapDigest != header.reference.digest ||
				seal.confDigest != generationConfDigest(header.snapshot.GetMetadata().GetConfState()) ||
				seal.suffixFirst != sourceFirst || seal.suffixLast != sourceLast ||
				seal.suffixCount != retainedCount || seal.suffixBytes != retainedBytes ||
				seal.suffixDigest != retainedHash.finish() ||
				record.envelope.incarnation != seal.sourceCurrentIncarnation ||
				(retainedIncarnation != 0 && retainedIncarnation != seal.sourceCurrentIncarnation) ||
				seal.hard.GetTerm() < sourceLastTerm ||
				seal.hard.GetCommit() < header.reference.index ||
				seal.hard.GetCommit() > sourceLast {
				return nil, headerState{}, fmt.Errorf("%w: source generation seal binding",
					ErrGenerationSource)
			}
			sourceHard = cloneHardState(seal.hard)
			sourceGeneration = seal
			sourceGenerationSeen = true

		case record.envelope.kind == recordKindReady && scratch != nil:
			if builder.parentBinding != ([sha256.Size]byte{}) && !sourceGenerationSeen {
				return nil, headerState{}, fmt.Errorf("%w: Ready precedes source generation seal",
					ErrGenerationSource)
			}
			if builder.current.currentIncarnation == 0 ||
				record.envelope.incarnation > builder.current.currentIncarnation ||
				(sourceGenerationSeen && !generationReadyAfterSource(sourceGeneration, record.envelope.incarnation, record.envelope.readyID)) ||
				(lastReady.incarnation != 0 &&
					(record.envelope.incarnation < lastReady.incarnation ||
						(record.envelope.incarnation == lastReady.incarnation &&
							record.envelope.readyID <= lastReady.readyID))) {
				return nil, headerState{}, fmt.Errorf("%w: source Ready identity regression",
					ErrGenerationSource)
			}
			payload, decodeErr := unmarshalReadyPayloadView(record.payload, builder.options)
			if decodeErr != nil {
				return nil, headerState{}, decodeErr
			}
			if bool(record.envelope.flags&1 != 0) != payload.mustSync {
				return nil, headerState{}, fmt.Errorf("%w: source Ready sync flag",
					ErrGenerationSource)
			}
			if payload.hard != nil && len(payload.hard.ProtoReflect().GetUnknown()) != 0 {
				return nil, headerState{}, fmt.Errorf("%w: source HardState unknown fields",
					ErrGenerationSource)
			}
			if validateErr := validateGenerationReadyEntries(
				payload.entries, builder.options,
			); validateErr != nil {
				return nil, headerState{}, fmt.Errorf("%w: source Ready %d: %w",
					ErrGenerationSource, sequence, validateErr)
			}
			nextLast := sourceLast
			nextLastTerm := sourceLastTerm
			if len(payload.entries) != 0 {
				start := payload.entries[0].GetIndex()
				if start < sourceFirst || start > sourceLast+1 {
					return nil, headerState{}, fmt.Errorf(
						"%w: source entries start %d outside [%d,%d]",
						ErrGenerationSource, start, sourceFirst, sourceLast+1,
					)
				}
				nextLast = payload.entries[len(payload.entries)-1].GetIndex()
				nextLastTerm = payload.entries[len(payload.entries)-1].GetTerm()
				if sourceHard.GetCommit() > nextLast {
					return nil, headerState{}, fmt.Errorf(
						"%w: source Ready truncates committed index %d to %d",
						ErrGenerationSource, sourceHard.GetCommit(), nextLast,
					)
				}
				readyBatch.reset()
				for _, entry := range payload.entries {
					if appendErr := readyBatch.appendRaw(entry.GetType(), entry.GetTerm(), entry.GetIndex(), entry.GetData()); appendErr != nil {
						return nil, headerState{}, fmt.Errorf("%w: source Ready %d: %w",
							ErrGenerationSource, sequence, appendErr)
					}
				}
				if projectErr := scratch.projectBatch(
					&readyBatch, sourceHard.GetCommit(),
				); projectErr != nil {
					return nil, headerState{}, fmt.Errorf("%w: source Ready %d: %w",
						ErrGenerationSource, sequence, projectErr)
				}
			}
			nextHard := sourceHard
			if !isEmptyHardState(payload.hard) {
				candidate := payload.hard
				if candidate.GetTerm() == math.MaxUint64 ||
					candidate.GetTerm() < sourceHard.GetTerm() ||
					candidate.GetCommit() < sourceHard.GetCommit() ||
					(candidate.GetTerm() == sourceHard.GetTerm() &&
						sourceHard.GetVote() != 0 && candidate.GetVote() != sourceHard.GetVote()) ||
					candidate.GetCommit() < sourceFirst-1 || candidate.GetCommit() > nextLast ||
					(candidate.GetTerm() == 0 && candidate.GetVote() != 0) ||
					(candidate.GetVote() != 0 && raft.IsLocalMsgTarget(candidate.GetVote())) {
					return nil, headerState{}, fmt.Errorf(
						"%w: source HardState regression", ErrGenerationSource,
					)
				}
				nextHard = candidate
			}
			if nextHard.GetTerm() < nextLastTerm || nextHard.GetCommit() > nextLast {
				return nil, headerState{}, fmt.Errorf(
					"%w: source HardState does not cover durable log", ErrGenerationSource,
				)
			}
			sourceHard = nextHard
			sourceLast = nextLast
			sourceLastTerm = nextLastTerm
			lastReady = retryKey{
				incarnation: record.envelope.incarnation, readyID: record.envelope.readyID,
			}
			lastReadyDigest = sha256.Sum256(record.payload)

		default:
			return nil, headerState{}, fmt.Errorf("%w: invalid source record order",
				ErrGenerationSource)
		}
		previousDigest = record.digest
		offset = end
	}
	if sourceHard != nil && (sourceHard.GetTerm() != builder.current.hard.GetTerm() ||
		sourceHard.GetVote() != builder.current.hard.GetVote() ||
		sourceHard.GetCommit() > builder.current.hard.GetCommit()) {
		return nil, headerState{}, fmt.Errorf(
			"%w: captured HardState %v does not match replayed HardState %v",
			ErrGenerationSource, builder.current.hard, sourceHard,
		)
	}
	if scratch == nil || sourceHard == nil ||
		(builder.parentBinding != ([sha256.Size]byte{})) != sourceGenerationSeen ||
		offset != builder.current.walEnd ||
		previousDigest != builder.current.chainDigest ||
		sourceFirst != builder.current.first || sourceLast != builder.current.last ||
		!scratch.baseKnown || scratch.baseTerm != checkpointTerm ||
		scratch.last != builder.current.last ||
		header.topologyRecoveryEpoch != builder.current.topologyRecoveryEpoch {
		return nil, headerState{}, fmt.Errorf("%w: captured current does not bind source replay",
			ErrGenerationSource)
	}
	if builder.current.retryPresent {
		if lastReady != builder.current.retry || lastReadyDigest != builder.current.retryDigest {
			return nil, headerState{}, fmt.Errorf("%w: source retry binding",
				ErrGenerationSource)
		}
	} else if lastReady != (retryKey{}) &&
		builder.current.currentIncarnation <= lastReady.incarnation {
		return nil, headerState{}, fmt.Errorf("%w: source incarnation fence",
			ErrGenerationSource)
	}
	// A durable checkpoint can certify the final commit-only notification that
	// the WAL deliberately left volatile. Fold that publication-backed floor
	// into the HardState sealed into the replacement generation only after the
	// captured source current has been proven byte-for-byte above.
	if sourceHard.GetCommit() < checkpointIndex {
		sourceHard = cloneHardState(sourceHard)
		commit := checkpointIndex
		sourceHard.Commit = &commit
	}
	scratch.hard = sourceHard
	scratch.sourceFirst = sourceFirst
	scratch.sourceLast = sourceLast
	finished = true
	return scratch, header, nil
}

func (builder *GenerationBuilder) finishGenerationScratch(
	stage *Store,
	scratch *generationScratch,
	sourceHeader headerState,
) error {
	defer scratch.clearBuffers()
	if err := scratch.flushPending(); err != nil {
		return err
	}
	baseIndex := builder.input.Snapshot.GetMetadata().GetIndex()
	baseTerm := builder.input.Snapshot.GetMetadata().GetTerm()
	term, err := scratch.term(baseIndex)
	if err != nil || term != baseTerm {
		return ErrGenerationSource
	}
	bootstrapPayload, _, err := marshalBootstrap(Bootstrap{
		TopologyRecoveryEpoch: sourceHeader.topologyRecoveryEpoch,
		Snapshot:              builder.input.Snapshot,
	}, sourceHeader.identity.MemberID)
	if err != nil {
		return err
	}
	wantRetainedBytes, err := scratch.footprintFrom(baseIndex + 1)
	if err != nil {
		return err
	}

	offset := scratch.initialEnd
	sequence := stage.current.recordSequence
	previous := stage.current.chainDigest
	retainedHash := newRetainedSuffixHash(baseIndex, baseTerm)
	var retainedCount uint64
	var retainedBytes uint64
	for _, chunk := range scratch.chunks {
		if err := builder.cancelled(); err != nil {
			return err
		}
		if chunk.first <= baseIndex || chunk.offset != offset ||
			chunk.sequence != sequence+1 || chunk.previous != previous {
			return fmt.Errorf("%w: generation scratch chain", ErrCorrupt)
		}
		if err := scratch.readChunkInto(chunk, &scratch.chunkBatch); err != nil {
			return err
		}
		for i := range scratch.chunkBatch.len() {
			entry := scratch.chunkBatch.entries[i]
			footprint := uint64(32 + uint64(entry.dataLen))
			if retainedCount == math.MaxUint64 ||
				retainedBytes > math.MaxUint64-footprint {
				return ErrBounds
			}
			retainedHash.addRetained(entry, scratch.chunkBatch.dataOf(i))
			retainedCount++
			retainedBytes += footprint
		}
		end, ok := addInt64(offset, chunk.total)
		if !ok || end > stage.options.maxFileBytes {
			return ErrFull
		}
		offset = end
		sequence = chunk.sequence
		previous = chunk.digest
	}
	if retainedCount != scratch.last-baseIndex ||
		retainedBytes != uint64(wantRetainedBytes) ||
		offset != scratch.writeOffset || sequence != scratch.sequence ||
		previous != scratch.previous {
		return fmt.Errorf("%w: retained suffix geometry", ErrCorrupt)
	}
	seal := generationSeal{
		familyID: builder.familyID, generation: builder.generation,
		parentBindingDigest: builder.parentBinding,
		identityDigest:      generationIdentityDigest(sourceHeader.identity),
		sourceFileID:        sourceHeader.fileID, sourceHeaderDigest: sourceHeader.headerDigest,
		sourceCurrentGeneration:  builder.current.generation,
		sourceWALEnd:             uint64(builder.current.walEnd),
		sourceRecordSequence:     builder.current.recordSequence,
		sourceChainDigest:        builder.current.chainDigest,
		sourceCurrentIncarnation: builder.current.currentIncarnation,
		sourceReadyID:            builder.sourceReadyID,
		topologyRecoveryEpoch:    sourceHeader.topologyRecoveryEpoch,
		baseIndex:                baseIndex, baseTerm: baseTerm,
		bootstrapDigest:     sha256.Sum256(bootstrapPayload),
		snapshotBaseDigest:  builder.input.SnapshotBaseDigest,
		confDigest:          generationConfDigest(builder.input.Snapshot.GetMetadata().GetConfState()),
		retentionCommitment: builder.input.RetentionCommitment,
		hard:                cloneHardState(scratch.hard), suffixFirst: baseIndex + 1,
		suffixLast: scratch.last, suffixCount: retainedCount,
		suffixBytes: retainedBytes, suffixDigest: retainedHash.finish(),
		sourceFirst: scratch.sourceFirst, sourceLast: scratch.sourceLast,
	}
	seal.bindingDigest = generationBindingDigest(seal)
	if err := validateGenerationSealStatic(seal); err != nil {
		return err
	}
	var sealBuf [generationSealPayloadBytes]byte
	sealPayload, err := appendGenerationSeal(sealBuf[:0], seal)
	if err != nil {
		return err
	}
	sequence++
	sealRecord, sealDigest, _, err := marshalRecordInto(
		scratch.recordBuf, &scratch.encodeWS,
		recordKindGenerationSeal, 0, sequence, builder.current.currentIncarnation,
		0, previous, sealPayload, stage.header, stage.options,
	)
	if err != nil {
		return err
	}
	scratch.recordBuf = sealRecord
	end, ok := addInt64(offset, len(sealRecord))
	if !ok || end > stage.options.maxFileBytes || sequence > stage.options.maxRecords {
		return ErrFull
	}
	if err := writeExactAt(stage.options.ops, stage.file, sealRecord, offset); err != nil {
		return persistenceError("write WAL generation seal", false, err)
	}
	if err := builder.cancelled(); err != nil {
		return err
	}
	if err := stage.options.ops.sync(stage.file); err != nil {
		return persistenceError("sync WAL generation records", false, err)
	}
	stage.syncCount++
	next := stage.current
	next.activeSlot = 1
	next.generation = 2
	next.walEnd = end
	next.recordSequence = sequence
	next.chainDigest = sealDigest
	next.currentIncarnation = builder.current.currentIncarnation
	next.hard = cloneHardState(scratch.hard)
	next.first = baseIndex + 1
	next.last = scratch.last
	next.retryPresent = false
	next.retry = retryKey{}
	next.retryDigest = [sha256.Size]byte{}
	currentBytes, _, err := marshalCurrentSlot(next, next.activeSlot, stage.header)
	if err != nil {
		return err
	}
	if err := writeExactAt(
		stage.options.ops, stage.file, currentBytes,
		int64(StaticHeaderBytes+next.activeSlot*CurrentSlotBytes),
	); err != nil {
		return persistenceError("write WAL generation current slot", true, err)
	}
	if err := stage.options.ops.sync(stage.file); err != nil {
		return persistenceError("sync WAL generation current slot", true, err)
	}
	stage.syncCount++
	stage.current = next
	stage.generation = generationRecovery{present: true, seal: seal}
	builder.seal = seal
	builder.loaded = true
	return nil
}
