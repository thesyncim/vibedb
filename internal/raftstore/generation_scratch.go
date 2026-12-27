package raftstore

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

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

// Retained records and replayed Ready records share the same decoded bounds.
func validateGenerationBatch(batch *retainedEntryBatch, maxEntries uint64) error {
	count := batch.len()
	if count > MaxReadyEntries || uint64(count) > maxEntries {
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
		if err := scratch.chunkBatch.checkOverlap(first, last, replacements, replStart, committed); err != nil {
			return err
		}
	}
	return scratch.pending.checkOverlap(first, last, replacements, replStart, committed)
}

// checkOverlap checks the same immutable prefix in flushed and pending chunks.
// The replacement at replStart corresponds to first.
func (batch *retainedEntryBatch) checkOverlap(
	first, last uint64, replacements *retainedEntryBatch, replStart int, committed uint64,
) error {
	for i := range batch.len() {
		existing := batch.entries[i]
		index := existing.index
		if index < first || index > last {
			continue
		}
		replPos := replStart + int(index-first)
		replacement := replacements.entries[replPos]
		equal := batch.entrySemanticallyEqual(i, replacement, replacements.dataOf(replPos))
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
