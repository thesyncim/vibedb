package raftstore

import (
	"bufio"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

const generationReplayReadBufferBytes = 64 << 10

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
	var sourceHardTerm uint64
	var sourceHardVote uint64
	var sourceHardCommit uint64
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
			sourceHardTerm = sourceHard.GetTerm()
			sourceHardVote = sourceHard.GetVote()
			sourceHardCommit = sourceHard.GetCommit()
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
			if validateErr := validateGenerationBatch(&retainedBatch, builder.options.maxEntries); validateErr != nil {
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
			sourceHardTerm = sourceHard.GetTerm()
			sourceHardVote = sourceHard.GetVote()
			sourceHardCommit = sourceHard.GetCommit()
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
			payload, decodeErr := unmarshalReadyPayloadInto(&readyBatch, record.payload, builder.options)
			if decodeErr != nil {
				return nil, headerState{}, decodeErr
			}
			if bool(record.envelope.flags&1 != 0) != payload.mustSync {
				return nil, headerState{}, fmt.Errorf("%w: source Ready sync flag",
					ErrGenerationSource)
			}
			if validateErr := validateGenerationBatch(&readyBatch, builder.options.maxEntries); validateErr != nil {
				return nil, headerState{}, fmt.Errorf("%w: source Ready %d: %w",
					ErrGenerationSource, sequence, validateErr)
			}
			nextLast := sourceLast
			nextLastTerm := sourceLastTerm
			if readyBatch.len() != 0 {
				start := readyBatch.entries[0].index
				if start < sourceFirst || start > sourceLast+1 {
					return nil, headerState{}, fmt.Errorf(
						"%w: source entries start %d outside [%d,%d]",
						ErrGenerationSource, start, sourceFirst, sourceLast+1,
					)
				}
				nextLast = readyBatch.entries[readyBatch.len()-1].index
				nextLastTerm = readyBatch.entries[readyBatch.len()-1].term
				if sourceHardCommit > nextLast {
					return nil, headerState{}, fmt.Errorf(
						"%w: source Ready truncates committed index %d to %d",
						ErrGenerationSource, sourceHardCommit, nextLast,
					)
				}
				if projectErr := scratch.projectBatch(
					&readyBatch, sourceHardCommit,
				); projectErr != nil {
					return nil, headerState{}, fmt.Errorf("%w: source Ready %d: %w",
						ErrGenerationSource, sequence, projectErr)
				}
			}
			nextTerm, nextVote, nextCommit := sourceHardTerm, sourceHardVote, sourceHardCommit
			if payload.hardPresent && (payload.term != 0 || payload.vote != 0 || payload.commit != 0) {
				if payload.term == math.MaxUint64 ||
					payload.term < sourceHardTerm ||
					payload.commit < sourceHardCommit ||
					(payload.term == sourceHardTerm &&
						sourceHardVote != 0 && payload.vote != sourceHardVote) ||
					payload.commit < sourceFirst-1 || payload.commit > nextLast ||
					(payload.term == 0 && payload.vote != 0) ||
					(payload.vote != 0 && raft.IsLocalMsgTarget(payload.vote)) {
					return nil, headerState{}, fmt.Errorf(
						"%w: source HardState regression", ErrGenerationSource,
					)
				}
				nextTerm, nextVote, nextCommit = payload.term, payload.vote, payload.commit
			}
			if nextTerm < nextLastTerm || nextCommit > nextLast {
				return nil, headerState{}, fmt.Errorf(
					"%w: source HardState does not cover durable log", ErrGenerationSource,
				)
			}
			sourceHardTerm, sourceHardVote, sourceHardCommit = nextTerm, nextVote, nextCommit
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
	if sourceHard != nil {
		sourceHard = newHardState(sourceHardTerm, sourceHardVote, sourceHardCommit)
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
