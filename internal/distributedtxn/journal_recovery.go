package distributedtxn

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"slices"

	"github.com/thesyncim/vibedb/internal/pageio"
)

func appendJournalEntry(dst []byte, kind journalEntryKind, state byte, revision uint64, id ID, payload []byte) []byte {
	entryBytes := int(journalEncodedEntryBytes(len(payload)))
	start := len(dst)
	dst = slices.Grow(dst, entryBytes)
	dst = dst[:start+entryBytes]
	entry := dst[start:]
	copy(entry[:4], journalEntryMagic[:])
	entry[4], entry[5] = byte(kind), state
	entry[6], entry[7] = 0, 0
	binary.LittleEndian.PutUint32(entry[8:12], uint32(len(payload)))
	binary.LittleEndian.PutUint64(entry[12:20], revision)
	copy(entry[20:36], id[:])
	binary.LittleEndian.PutUint32(entry[36:40], crc32.Checksum(entry[:36], castagnoli))
	copy(entry[journalEntryHeaderBytes:], payload)
	binary.LittleEndian.PutUint32(entry[len(entry)-4:], crc32.Checksum(entry[:len(entry)-4], castagnoli))
	return dst
}

func validJournalEntryHeader(header []byte) (int64, bool, bool) {
	if len(header) < journalEntryHeaderBytes ||
		!equal4(header[:4], journalEntryMagic) ||
		binary.LittleEndian.Uint16(header[6:8]) != 0 ||
		binary.LittleEndian.Uint32(header[36:40]) != crc32.Checksum(header[:36], castagnoli) {
		return 0, false, false
	}
	payloadBytes := int64(binary.LittleEndian.Uint32(header[8:12]))
	if payloadBytes < 0 || payloadBytes > MaxTargetRecordBytes {
		return payloadBytes, true, false
	}
	return payloadBytes, true, true
}

func (j *Journal) isTornEOFTail(offset, size int64) bool {
	remaining := size - offset
	// Allow up to one 64 KiB filesystem block of EOF-extension slack beyond
	// the maximum valid entry size.
	const maxTornEOFTailBytes = int64(journalEntryHeaderBytes) + MaxTargetRecordBytes + 4 + (64 << 10)
	if remaining <= 0 || remaining > maxTornEOFTailBytes {
		return false
	}
	// A torn EOF tail cannot precede any subsequent valid committed entry.
	// Scan [offset+1, size) for any valid VTJ1 entry; if one exists, the
	// corruption at offset is mid-log bit-rot and must fail closed.
	const scanChunkBytes = 64 << 10
	buf := make([]byte, scanChunkBytes)
	var candHeader [journalEntryHeaderBytes]byte
	var candBuf []byte
	pos := offset + 1
	for pos < size {
		toRead := min(int64(len(buf)), size-pos)
		n, err := j.file.ReadAt(buf[:toRead], pos)
		if n <= 0 {
			return false
		}
		window := buf[:n]
		search := 0
		for search < len(window) {
			idx := bytes.Index(window[search:], journalEntryMagic[:])
			if idx < 0 {
				break
			}
			cand := pos + int64(search+idx)
			if size-cand >= journalEntryHeaderBytes {
				if _, readErr := j.file.ReadAt(candHeader[:], cand); readErr == nil {
					payloadBytes, _, ok := validJournalEntryHeader(candHeader[:])
					if ok {
						entryBytes := int64(journalEntryHeaderBytes) + payloadBytes + 4
						if cand+entryBytes <= size {
							var candEntry []byte
							candEntry, candBuf = journalEntryScratch(candBuf, entryBytes)
							if _, readErr := j.file.ReadAt(candEntry, cand); readErr == nil &&
								binary.LittleEndian.Uint32(candEntry[len(candEntry)-4:]) ==
									crc32.Checksum(candEntry[:len(candEntry)-4], castagnoli) {
								return false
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
		if pos+int64(n) >= size {
			break
		}
		// Overlap by 3 bytes so a 4-byte magic spanning chunk boundaries is not missed.
		step := int64(n) - 3
		if step <= 0 {
			break
		}
		pos += step
	}
	return true
}

func (j *Journal) recover() error {
	info, err := j.file.Stat()
	if err != nil {
		return err
	}
	size := info.Size()
	if size < 0 || uint64(size) > MaxRetainedJournalBytes {
		return ErrTooLarge
	}
	var offset int64
	var header [journalEntryHeaderBytes]byte
	var entryScratch []byte
	var targetScratch []TransactionTargetRef
	var identityScratch []byte
	for offset < size {
		remaining := size - offset
		if remaining < journalEntryHeaderBytes {
			return j.truncateTornTail(offset)
		}
		if _, err := j.file.ReadAt(header[:], offset); err != nil {
			return err
		}
		payloadBytes, headerCRCValid, sizeValid := validJournalEntryHeader(header[:])
		if headerCRCValid && !sizeValid {
			return ErrTooLarge
		}
		if !headerCRCValid {
			if j.isTornEOFTail(offset, size) {
				return j.truncateTornTail(offset)
			}
			return ErrCorrupt
		}
		entryBytes := int64(journalEntryHeaderBytes) + payloadBytes + 4
		if entryBytes > remaining {
			if j.isTornEOFTail(offset, size) {
				return j.truncateTornTail(offset)
			}
			return ErrCorrupt
		}
		var entry []byte
		entry, entryScratch = journalEntryScratch(entryScratch, entryBytes)
		if _, err := j.file.ReadAt(entry, offset); err != nil {
			return err
		}
		if binary.LittleEndian.Uint32(entry[len(entry)-4:]) !=
			crc32.Checksum(entry[:len(entry)-4], castagnoli) {
			if entryBytes == remaining || j.isTornEOFTail(offset, size) {
				return j.truncateTornTail(offset)
			}
			return ErrCorrupt
		}
		if journalEntryKind(entry[4]) == journalManifestSegment && targetScratch == nil {
			targetScratch = make([]TransactionTargetRef, MaxManifestPageTargets)
			identityScratch = make([]byte, MaxManifestPageTargets*MaxShardIdentityBytes*2)
		}
		if err := j.replayEntry(entry, targetScratch, identityScratch); err != nil {
			return err
		}
		offset += entryBytes
	}
	j.retainedBytes = uint64(offset)
	if err := j.rebuildControlReserveLocked(); err != nil {
		return err
	}
	_, err = j.file.Seek(0, io.SeekEnd)
	return err
}

func (j *Journal) truncateTornTail(offset int64) error {
	if err := j.file.Truncate(offset); err != nil {
		return err
	}
	if err := pageio.DataSync(j.file); err != nil {
		return err
	}
	j.retainedBytes = uint64(offset)
	if err := j.rebuildControlReserveLocked(); err != nil {
		return err
	}
	_, err := j.file.Seek(0, io.SeekEnd)
	return err
}

func (j *Journal) replayEntry(
	entry []byte,
	targetScratch []TransactionTargetRef, identityScratch []byte,
) error {
	kind := journalEntryKind(entry[4])
	state := entry[5]
	revision := binary.LittleEndian.Uint64(entry[12:20])
	var id ID
	copy(id[:], entry[20:36])
	payload := entry[journalEntryHeaderBytes : len(entry)-4]
	switch kind {
	case journalCoordinatorStage:
		record, err := OpenCoordinator(payload)
		if err != nil || record.ID != id || record.Revision != revision || byte(record.State) != state {
			return ErrCorrupt
		}
		return j.replayCoordinatorStage(payload, record)
	case journalTargetStage:
		var scopes [MaxIntentScopes]IntentScope
		record, err := OpenTargetInto(payload, scopes[:])
		if err != nil || record.ID != id || record.Revision != revision || byte(record.State) != state {
			return ErrCorrupt
		}
		return j.replayTargetStage(payload, record)
	case journalCoordinatorTransition:
		if len(payload) != 0 {
			return ErrCorrupt
		}
		return j.replayCoordinatorTransition(id, revision, CoordinatorState(state))
	case journalTargetTransition:
		if len(payload) != 0 {
			return ErrCorrupt
		}
		return j.replayTargetTransition(id, revision, TargetState(state))
	case journalTargetFence:
		if len(payload) != 0 || TargetState(state) != TargetAborted || revision != 2 {
			return ErrCorrupt
		}
		return j.replayTargetFence(id)
	case journalManifestSegment:
		if state != 0 || revision == 0 {
			return ErrCorrupt
		}
		page, err := OpenManifestSegment(payload, targetScratch, identityScratch)
		if err != nil || uint64(page.Segment.Index)+1 != revision {
			return ErrCorrupt
		}
		return j.replayManifestSegment(id, payload, page)
	case journalManifestCoordinatorStage:
		record, err := OpenManifestCoordinator(payload)
		if err != nil || record.ID != id || record.Revision != revision || byte(record.State) != state {
			return ErrCorrupt
		}
		return j.replayManifestCoordinatorStage(payload, record)
	case journalManifestCoordinatorSeal:
		if len(payload) != manifestDescriptorBytes {
			return ErrCorrupt
		}
		descriptor := openManifestDescriptor(payload)
		if !descriptor.valid() {
			return ErrCorrupt
		}
		return j.replayManifestCoordinatorSeal(id, revision, CoordinatorState(state), descriptor)
	case journalCompactedCoordinator:
		return j.replayCompactedCoordinator(id, revision, CoordinatorState(state), payload)
	case journalCompactedTarget:
		return j.replayCompactedTarget(id, revision, TargetState(state), payload)
	case journalInteractiveDecision:
		return j.replayInteractiveDecision(id, revision, TxnDecisionStatus(state), payload)
	case journalInteractiveDecisionResolved:
		if len(payload) != 0 || state != 0 {
			return ErrCorrupt
		}
		return j.replayInteractiveDecisionResolved(id, revision)
	default:
		return ErrUnsupported
	}
}

// replayCompactedCoordinator restores a retired coordinator tombstone without
// replaying its (potentially very large) segmented target manifest or full stage.
func (j *Journal) replayCompactedCoordinator(
	id ID,
	revision uint64,
	state CoordinatorState,
	raw []byte,
) error {
	if id.IsZero() || revision != 3 || state != CoordinatorRetired || j.coordinators.getOrZero(id) != nil {
		return ErrCorrupt
	}
	if len(raw) == compactedCoordinatorTombstoneBytes && equal4(raw[:4], compactedCoordinatorTombstoneMagic) {
		flags := raw[4]
		if flags > 1 {
			return ErrCorrupt
		}
		var stageDigest Digest
		copy(stageDigest[:], raw[5:37])
		j.coordinators.set(id, &journalRecord{
			status: Status{
				Role: RoleCoordinator, ID: id, Revision: revision, CoordinatorState: state,
			},
			stageDigest:   stageDigest,
			stageDigested: true,
			hasManifest:   flags == 1,
		})
		return nil
	}
	if len(raw) >= 4 && equal4(raw[:4], coordinatorMagic) {
		var scratch [MaxInlineTargets]TransactionTargetRef
		record, err := OpenCoordinatorInto(raw, scratch[:])
		if err != nil || record.ID != id || record.Revision != 1 ||
			record.State != CoordinatorStaging {
			return ErrCorrupt
		}
		j.coordinators.set(id, &journalRecord{status: Status{
			Role: RoleCoordinator, ID: id, Revision: revision, CoordinatorState: state,
		}, stage: bytes.Clone(raw)})
		return nil
	}
	record, err := OpenManifestCoordinator(raw)
	if err != nil || record.ID != id || record.Revision != 1 ||
		record.State != CoordinatorStaging {
		return ErrCorrupt
	}
	j.coordinators.set(id, &journalRecord{status: Status{
		Role: RoleCoordinator, ID: id, Revision: revision, CoordinatorState: state,
	}, stage: bytes.Clone(raw), manifest: record.Manifest, hasManifest: true})
	return nil
}

// replayCompactedTarget restores a terminal target tombstone in one compact entry.
func (j *Journal) replayCompactedTarget(
	id ID,
	revision uint64,
	state TargetState,
	raw []byte,
) error {
	if id.IsZero() || j.targets.getOrZero(id) != nil ||
		(state != TargetAborted && state != TargetReleased) {
		return ErrCorrupt
	}
	if len(raw) == 0 {
		if state != TargetAborted || revision != 2 {
			return ErrCorrupt
		}
		j.targets.set(id, &journalRecord{status: Status{
			Role: RoleTarget, ID: id, Revision: revision, TargetState: state,
		}})
		return nil
	}
	if len(raw) == compactedTargetTombstoneBytes && equal4(raw[:4], compactedTargetTombstoneMagic) {
		if (state == TargetAborted && (revision < 2 || revision > 3)) ||
			(state == TargetReleased && (revision < 3 || revision > 4)) {
			return ErrCorrupt
		}
		var stageDigest, mutationDigest Digest
		copy(stageDigest[:], raw[4:36])
		copy(mutationDigest[:], raw[36:68])
		j.targets.set(id, &journalRecord{
			status: Status{
				Role: RoleTarget, ID: id, Revision: revision,
				TargetState: state, MutationDigest: mutationDigest,
			},
			stageDigest:   stageDigest,
			stageDigested: true,
		})
		return nil
	}
	var scopes [MaxIntentScopes]IntentScope
	record, err := OpenTargetInto(raw, scopes[:])
	if err != nil || record.ID != id || record.Revision != 1 ||
		record.State != TargetStaged ||
		(state == TargetAborted && (revision < 2 || revision > 3)) ||
		(state == TargetReleased && (revision < 3 || revision > 4)) {
		return ErrCorrupt
	}
	j.targets.set(id, &journalRecord{status: Status{
		Role: RoleTarget, ID: id, Revision: revision,
		TargetState: state, MutationDigest: record.MutationDigest,
	}, stage: bytes.Clone(raw), bucketBits: record.BucketBits,
		scopes: append([]IntentScope(nil), record.IntentScopes...)})
	return nil
}

func (j *Journal) replayTargetFence(id ID) error {
	if id.IsZero() || j.targets.getOrZero(id) != nil {
		return ErrCorrupt
	}
	j.targets.set(id, &journalRecord{status: Status{
		Role: RoleTarget, ID: id, Revision: 2, TargetState: TargetAborted,
	}})
	return nil
}

func (j *Journal) replayCoordinatorStage(raw []byte, record CoordinatorRecord) error {
	if record.State != CoordinatorStaging {
		return ErrCorrupt
	}
	if prior := j.coordinators.getOrZero(record.ID); prior != nil {
		if !bytes.Equal(prior.stage, raw) {
			return ErrJournalConflict
		}
		return nil
	}
	rec := &journalRecord{
		status: Status{Role: RoleCoordinator, ID: record.ID, Revision: record.Revision,
			CoordinatorState: record.State},
		stage: bytes.Clone(raw),
	}
	rec.renewRecoveryLocked(journalNow())
	j.coordinators.set(record.ID, rec)
	return nil
}

func (j *Journal) replayManifestSegment(id ID, raw []byte, page ManifestPage) error {
	if id.IsZero() {
		return ErrCorrupt
	}
	coordinator := j.coordinators.getOrZero(id)
	if coordinator == nil || !coordinator.hasManifest ||
		coordinator.status.CoordinatorState != CoordinatorStaging {
		return ErrCorrupt
	}
	manifest := j.manifests.getOrZero(id)
	if manifest == nil {
		manifest = &journalManifest{}
		j.manifests.set(id, manifest)
	}
	index := uint64(page.Segment.Index)
	segmentCount := uint64(len(manifest.segments))
	if index < segmentCount {
		if !bytes.Equal(manifest.segments[int(index)], raw) {
			return ErrJournalConflict
		}
		return nil
	}
	if index != segmentCount ||
		page.Segment.FirstTarget != manifest.targetCount ||
		!manifest.pageWithinDescriptor(page, len(raw), coordinator.manifest) {
		return ErrCorrupt
	}
	if j.manifestBytes > MaxActiveManifestBytes ||
		uint64(len(raw)) > MaxActiveManifestBytes-j.manifestBytes {
		return ErrTooLarge
	}
	first := &page.Targets[0]
	if manifest.targetCount != 0 && compareIdentityBytes(
		manifest.lastDistribution[:manifest.lastDistributionLen],
		manifest.lastShard[:manifest.lastShardLen],
		first.Distribution, first.Shard,
	) >= 0 {
		return ErrCorrupt
	}
	last := &page.Targets[len(page.Targets)-1]
	copy(manifest.lastDistribution[:], last.Distribution)
	copy(manifest.lastShard[:], last.Shard)
	manifest.lastDistributionLen = uint8(len(last.Distribution))
	manifest.lastShardLen = uint8(len(last.Shard))
	manifest.chain = appendManifestChain(manifest.chain, page.Segment.Index, page.Segment.Digest)
	manifest.targetCount += uint64(page.Segment.TargetCount)
	manifest.encodedBytes += uint64(len(raw))
	manifest.segments = append(manifest.segments, bytes.Clone(raw))
	j.manifestBytes += uint64(len(raw))
	return nil
}

func (j *Journal) replayManifestCoordinatorStage(
	raw []byte,
	record ManifestCoordinatorRecord,
) error {
	if record.State != CoordinatorStaging {
		return ErrCorrupt
	}
	if prior := j.coordinators.getOrZero(record.ID); prior != nil {
		if !prior.hasManifest || !bytes.Equal(prior.stage, raw) {
			return ErrJournalConflict
		}
		return nil
	}
	rec := &journalRecord{
		status: Status{Role: RoleCoordinator, ID: record.ID, Revision: record.Revision,
			CoordinatorState: record.State},
		stage: bytes.Clone(raw), manifest: record.Manifest, hasManifest: true,
	}
	rec.renewRecoveryLocked(journalNow())
	j.coordinators.set(record.ID, rec)
	if j.manifests.getOrZero(record.ID) == nil {
		j.manifests.set(record.ID, &journalManifest{})
	}
	return nil
}

func (j *Journal) replayManifestCoordinatorSeal(
	id ID,
	revision uint64,
	next CoordinatorState,
	descriptor ManifestDescriptor,
) error {
	record := j.coordinators.getOrZero(id)
	if record == nil || !record.hasManifest || record.manifest != descriptor ||
		revision != record.status.Revision+1 ||
		(next != CoordinatorCommitted && next != CoordinatorAborted) ||
		!record.status.CoordinatorState.CanTransitionTo(next) {
		return ErrCorrupt
	}
	if next == CoordinatorCommitted && j.manifestDescriptor(id) != descriptor {
		return ErrCorrupt
	}
	record.status.Revision = revision
	record.status.CoordinatorState = next
	return nil
}

func (j *Journal) manifestDescriptor(id ID) ManifestDescriptor {
	manifest := j.manifests.getOrZero(id)
	if manifest == nil || manifest.targetCount == 0 || len(manifest.segments) == 0 ||
		uint64(len(manifest.segments)) > uint64(^uint32(0)) {
		return ManifestDescriptor{}
	}
	descriptor := ManifestDescriptor{
		TargetCount:  manifest.targetCount,
		EncodedBytes: manifest.encodedBytes,
		SegmentCount: uint32(len(manifest.segments)),
	}
	descriptor.Root = finishManifestRoot(manifest.chain, descriptor)
	return descriptor
}

func (j *Journal) replayTargetStage(raw []byte, record TargetRecord) error {
	if record.State != TargetStaged {
		return ErrCorrupt
	}
	if prior := j.targets.getOrZero(record.ID); prior != nil {
		if !bytes.Equal(prior.stage, raw) {
			return ErrJournalConflict
		}
		return nil
	}
	j.targets.set(record.ID, &journalRecord{
		status: Status{Role: RoleTarget, ID: record.ID, Revision: record.Revision,
			TargetState: record.State, MutationDigest: record.MutationDigest},
		stage: bytes.Clone(raw), bucketBits: record.BucketBits,
		scopes: append([]IntentScope(nil), record.IntentScopes...),
	})
	j.addBarrierLocked(record.ID, record.BucketBits, record.IntentScopes)
	return nil
}

func (j *Journal) replayCoordinatorTransition(id ID, revision uint64, next CoordinatorState) error {
	record := j.coordinators.getOrZero(id)
	if record == nil || revision != record.status.Revision+1 ||
		!record.status.CoordinatorState.CanTransitionTo(next) {
		return ErrCorrupt
	}
	record.status.Revision = revision
	record.status.CoordinatorState = next
	if next == CoordinatorRetired {
		j.releaseManifestLocked(id)
	}
	return nil
}

func (j *Journal) releaseManifestLocked(id ID) {
	manifest := j.manifests.getOrZero(id)
	if manifest == nil {
		return
	}
	if manifest.encodedBytes <= j.manifestBytes {
		j.manifestBytes -= manifest.encodedBytes
	} else {
		// Recovery and staging preserve this invariant. Keep future admission
		// fail-closed if an internal caller ever violates it.
		j.manifestBytes = MaxActiveManifestBytes + 1
	}
	clear(manifest.segments)
	j.manifests.delete(id)
}

func (j *Journal) replayTargetTransition(id ID, revision uint64, next TargetState) error {
	record := j.targets.getOrZero(id)
	if record == nil || revision != record.status.Revision+1 ||
		!record.status.TargetState.CanTransitionTo(next) {
		return ErrCorrupt
	}
	record.status.Revision = revision
	record.status.TargetState = next
	if next == TargetAborted || next == TargetReleased {
		j.removeBarrierLocked(id)
	}
	return nil
}

func journalEntryScratch(scratch []byte, entryBytes int64) ([]byte, []byte) {
	if entryBytes > 1<<20 {
		return make([]byte, entryBytes), scratch
	}
	if int64(cap(scratch)) < entryBytes {
		scratch = make([]byte, entryBytes)
	}
	return scratch[:entryBytes], scratch
}
