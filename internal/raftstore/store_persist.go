package raftstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

// PersistGroup appends an ordered bounded sequence of Ready records and crosses
// one shared durability barrier. Recovery may retain any complete prefix after
// an unacknowledged crash, which is safe Raft stable storage; responses are
// released only after the whole submitted group reaches the barrier. An
// outcome-unknown error pins the exact group for byte-identical retry.
func (store *Store) PersistGroup(batches []raftmodel.PersistBatch) error {
	store.lockMutation()
	defer store.mu.Unlock()
	defer store.publishReadSnapshotLocked()
	defer store.publishAdmissionLocked()
	if err := store.checkBaseLocked(); err != nil {
		return err
	}
	if len(batches) == 0 || len(batches) > MaxPersistGroupBatches {
		return persistenceError("validate Ready group size", false, ErrInvalid)
	}
	if !store.begun || store.observedReadyID == math.MaxUint64 {
		return persistenceError("validate Ready group owner", false, ErrInvalid)
	}

	working := logImage{
		hard: store.image.hard, first: store.image.first,
		last: store.image.last, baseTerm: store.image.baseTerm,
		liveBytes: store.image.liveBytes,
	}
	working.entries = append(store.groupEntriesScratch[:0], store.image.entries...)
	defer func() {
		clear(working.entries)
		store.groupEntriesScratch = working.entries[:0]
	}()

	var keys [MaxPersistGroupBatches]retryKey
	var digests [MaxPersistGroupBatches][32]byte
	var deltas [MaxPersistGroupBatches]imageDelta
	var payloads [MaxPersistGroupBatches][]byte
	var empty [MaxPersistGroupBatches]bool
	var volatileCommit [MaxPersistGroupBatches]bool
	totalPayloadBytes := 0
	for _, batch := range batches {
		if isEmptyHardState(batch.HardState) && len(batch.Entries) == 0 {
			continue
		}
		payloadBytes, err := readyPayloadSize(batch)
		if err != nil || totalPayloadBytes > math.MaxInt-payloadBytes {
			return persistenceError("reserve Ready group payload", false, errors.Join(ErrBounds, err))
		}
		totalPayloadBytes += payloadBytes
	}
	if cap(store.payloadArena) < totalPayloadBytes {
		store.payloadArena = make([]byte, totalPayloadBytes)
	} else {
		store.payloadArena = store.payloadArena[:totalPayloadBytes]
	}
	payloadOffset := 0
	expected := store.observedReadyID
	for index, batch := range batches {
		if batch.NodeIncarnation == 0 || batch.NodeIncarnation != store.current.currentIncarnation ||
			batch.ReadyID == 0 || expected == math.MaxUint64 || batch.ReadyID != expected+1 {
			return persistenceError("validate Ready group order", false, ErrInvalid)
		}
		expected = batch.ReadyID
		keys[index] = retryKey{incarnation: batch.NodeIncarnation, readyID: batch.ReadyID}
		var err error
		empty[index], payloads[index], digests[index], deltas[index], err =
			store.prepareBatchAgainstImageLocked(batch, &working, store.payloadArena[payloadOffset:payloadOffset])
		if err != nil {
			return persistenceError("validate Ready group", false, err)
		}
		if !empty[index] {
			payloadOffset += len(payloads[index])
			volatileCommit[index] = isVolatileCommitOnly(&working, batch, deltas[index])
			commitImageDelta(&working, deltas[index])
		}
	}

	if store.pending != nil {
		if store.pending.kind != pendingPersistGroup || store.pending.groupCount != len(batches) {
			return ErrPersistenceUnknown
		}
		for index := range batches {
			if store.pending.groupKeys[index] != keys[index] ||
				store.pending.groupDigests[index] != digests[index] {
				return persistenceError("validate pending Ready group retry", false, ErrRetryConflict)
			}
		}
		return store.settlePendingLocked()
	}

	nonempty := 0
	for index := range batches {
		if empty[index] || volatileCommit[index] {
			continue
		}
		nonempty++
		if len(payloads[index]) > store.options.maxRecordBytes {
			return persistenceError("reserve Ready group", false, ErrBounds)
		}
	}
	if nonempty == 0 {
		published := false
		for index := range batches {
			if volatileCommit[index] {
				commitImageDelta(&store.image, deltas[index])
				published = true
			}
		}
		if !published {
			if err := store.proveCurrentNamespace(); err != nil {
				store.poisonNamespace(err, false)
				return persistenceError("prove WAL for empty Ready group", false, err)
			}
		}
		store.observedReadyID = keys[len(batches)-1].readyID
		store.observedReadyDigest = digests[len(batches)-1]
		return nil
	}
	if uint64(nonempty) > store.options.maxRecords-store.current.recordSequence {
		return persistenceError("reserve Ready group", false, ErrFull)
	}
	pending := &store.pendingState
	*pending = pendingMutation{
		kind: pendingPersistGroup, key: keys[len(batches)-1],
		semanticDigest: digests[len(batches)-1], groupCount: len(batches),
	}
	pending.next = store.current
	totalRecordBytes := 0
	for index := range batches {
		if empty[index] || volatileCommit[index] {
			continue
		}
		recordBytes, ok := readyRecordSize(len(payloads[index]), len(store.header.keyID))
		if !ok || recordBytes > store.options.maxRecordBytes || totalRecordBytes > math.MaxInt-recordBytes {
			return persistenceError("reserve Ready group record", false, ErrBounds)
		}
		totalRecordBytes += recordBytes
	}
	if cap(store.recordArena) < totalRecordBytes {
		store.recordArena = make([]byte, totalRecordBytes)
	} else {
		store.recordArena = store.recordArena[:totalRecordBytes]
	}
	recordOffset := 0
	groupRecordStart := pending.next.walEnd
	for index, batch := range batches {
		pending.mustSync = pending.mustSync || batch.MustSync
		pending.groupKeys[index] = keys[index]
		pending.groupDigests[index] = digests[index]
		pending.groupDeltas[index] = deltas[index]
		pending.groupPublish[index] = !empty[index]
		if empty[index] || volatileCommit[index] {
			continue
		}
		if pending.next.recordSequence == math.MaxUint64 {
			return persistenceError("advance Ready group sequence", false, ErrBounds)
		}
		sequence := pending.next.recordSequence + 1
		flags := uint8(0)
		if batch.MustSync {
			flags = 1
		}
		record, recordDigest, _, err := marshalRecordInto(
			store.recordArena[recordOffset:recordOffset], &store.recordEncode,
			recordKindReady, flags, sequence, batch.NodeIncarnation, batch.ReadyID,
			pending.next.chainDigest, payloads[index], store.header, store.options,
		)
		if err != nil {
			return persistenceError("encode Ready group record", false, err)
		}
		end, ok := addInt64(pending.next.walEnd, len(record))
		if !ok || end > store.options.maxFileBytes {
			return persistenceError("reserve Ready group record", false, ErrFull)
		}
		pending.groupRecords[index] = record
		recordOffset += len(record)
		pending.next.walEnd = end
		pending.next.recordSequence = sequence
		pending.next.chainDigest = recordDigest
		pending.next.hard = deltas[index].hard
		pending.next.last = deltas[index].last
		pending.next.retryPresent = true
		pending.next.retry = keys[index]
		pending.next.retryDigest = digests[index]
	}
	pending.groupRecordBytes = store.recordArena[:recordOffset]
	pending.groupRecordStart = groupRecordStart
	store.pending = pending
	return store.settlePendingLocked()
}

// Persist implements raftmodel.StableStore. Every nonempty accepted batch is
// one authenticated, chained append followed by one durability barrier. Cold
// recovery scans the bounded valid Ready tail beyond the last current-slot
// anchor. Current slots are incarnation/generation anchors, not per-Ready
// selectors; removing their second sync is safe because an incomplete final
// record was never acknowledged and is ignored as a torn tail.
func (store *Store) Persist(batch raftmodel.PersistBatch) error {
	store.lockMutation()
	defer store.mu.Unlock()
	defer store.publishReadSnapshotLocked()
	defer store.publishAdmissionLocked()
	if err := store.checkBaseLocked(); err != nil {
		return err
	}
	if !store.begun || batch.NodeIncarnation == 0 || batch.NodeIncarnation != store.current.currentIncarnation || batch.ReadyID == 0 {
		return persistenceError("validate Ready identity", false, ErrInvalid)
	}
	if store.pending != nil && (store.pending.kind != pendingPersist || store.pending.key != (retryKey{incarnation: batch.NodeIncarnation, readyID: batch.ReadyID})) {
		return ErrPersistenceUnknown
	}
	retryingObserved := store.observedReadyID != 0 && batch.ReadyID == store.observedReadyID
	empty, payloadBytes, semanticDigest, delta, err := store.prepareBatchLocked(batch)
	if err != nil && store.pending != nil {
		return persistenceError("validate pending retry", false, ErrRetryConflict)
	}
	if err != nil && retryingObserved {
		return persistenceError("validate exact retry", false, ErrRetryConflict)
	}
	if err != nil {
		return persistenceError("validate Ready", false, err)
	}
	if store.pending != nil {
		if store.pending.semanticDigest != semanticDigest {
			return persistenceError("validate pending retry", false, ErrRetryConflict)
		}
		return store.settlePendingLocked()
	}
	if retryingObserved {
		if semanticDigest != store.observedReadyDigest {
			return persistenceError("validate exact retry", false, ErrRetryConflict)
		}
		if err := store.proveCurrentNamespace(); err != nil {
			store.poisonNamespace(err, false)
			return persistenceError("prove WAL on Ready retry", false, err)
		}
		return nil
	}
	if store.observedReadyID == math.MaxUint64 || batch.ReadyID != store.observedReadyID+1 {
		return persistenceError("validate Ready order", false, ErrInvalid)
	}
	key := retryKey{incarnation: batch.NodeIncarnation, readyID: batch.ReadyID}
	if store.attemptedReady != (retryKey{}) && (store.attemptedReady != key || store.attemptedReadyDigest != semanticDigest) {
		return persistenceError("validate attempted Ready retry", false, ErrRetryConflict)
	}
	if empty {
		if err := store.proveCurrentNamespace(); err != nil {
			store.poisonNamespace(err, false)
			return persistenceError("prove WAL for empty Ready", false, err)
		}
		store.observedReadyID = batch.ReadyID
		store.observedReadyDigest = semanticDigest
		return nil
	}
	if isVolatileCommitOnly(&store.image, batch, delta) {
		commitImageDelta(&store.image, delta)
		store.observedReadyID = batch.ReadyID
		store.observedReadyDigest = semanticDigest
		store.attemptedReady = retryKey{}
		store.attemptedReadyDigest = [32]byte{}
		return nil
	}
	if store.attemptedReady == (retryKey{}) {
		store.attemptedReady = key
		store.attemptedReadyDigest = semanticDigest
	}
	if store.current.recordSequence >= store.options.maxRecords {
		return persistenceError("reserve Ready", false, ErrFull)
	}
	if store.current.recordSequence == math.MaxUint64 || store.current.generation == math.MaxUint64 {
		return persistenceError("advance WAL sequence", false, ErrBounds)
	}
	sequence := store.current.recordSequence + 1
	flags := uint8(0)
	if batch.MustSync {
		flags = 1
	}
	record, recordDigest, _, err := marshalRecordInto(store.recordArena[:0], &store.recordEncode,
		recordKindReady, flags, sequence, batch.NodeIncarnation, batch.ReadyID,
		store.current.chainDigest, payloadBytes, store.header, store.options)
	if err != nil {
		return persistenceError("encode Ready record", false, err)
	}
	end, ok := addInt64(store.current.walEnd, len(record))
	if !ok || end > store.options.maxFileBytes {
		return persistenceError("reserve Ready record", false, ErrFull)
	}
	if err := writeExactAt(store.options.ops, store.file, record, store.current.walEnd); err != nil {
		return persistenceError("write Ready record", false, err)
	}
	next := store.current
	next.walEnd = end
	next.recordSequence = sequence
	next.chainDigest = recordDigest
	next.hard = delta.hard
	next.last = delta.last
	next.retryPresent = true
	next.retry = retryKey{incarnation: batch.NodeIncarnation, readyID: batch.ReadyID}
	next.retryDigest = semanticDigest
	store.recordArena = record
	pending := &store.pendingState
	*pending = pendingMutation{
		kind: pendingPersist, key: key, semanticDigest: semanticDigest,
		next: next, delta: delta, mustSync: batch.MustSync,
	}
	store.pending = pending
	return store.settlePendingLocked()
}

func (store *Store) settlePendingLocked() error {
	pending := store.pending
	if pending == nil {
		return ErrInvalid
	}
	if pending.kind == pendingPersistGroup {
		fused := pending.mustSync && !store.unsynced &&
			store.options.ops.recordBarrier == nil && store.options.ops.durableWriteAt != nil
		// The append and its durability barrier run with the store lock
		// released: Raft storage reads on the owner lane (FirstIndex, Term,
		// Entries) must never queue behind disk latency. They keep reading the
		// committed image; mutators wait in lockMutation. The image, cut, and
		// counters change only after the lock is reacquired.
		synced, ioErr := store.writeReadyGroupUnlocked(pending, fused)
		if synced {
			store.syncCount++
		}
		if ioErr != nil {
			return ioErr
		}
		if pending.mustSync {
			store.unsynced = false
		} else {
			store.unsynced = true
		}
		if err := store.proveCurrentNamespace(); err != nil {
			store.poisonNamespace(err, true)
			return persistenceError("prove WAL after Ready group sync", true, err)
		}
		store.current = pending.next
		for index := 0; index < pending.groupCount; index++ {
			if pending.groupPublish[index] {
				commitImageDelta(&store.image, pending.groupDeltas[index])
			}
		}
		store.observedReadyID = pending.key.readyID
		store.observedReadyDigest = pending.semanticDigest
		store.attemptedReady = retryKey{}
		store.attemptedReadyDigest = [32]byte{}
		store.pending = nil
		return nil
	}
	if pending.kind == pendingPersist {
		if pending.mustSync {
			if err := recordDurabilityBarrier(store.options.ops, store.file); err != nil {
				return persistenceError("sync Ready record", true, err)
			}
			store.syncCount++
			store.unsynced = false
		} else {
			store.unsynced = true
		}
		if err := store.proveCurrentNamespace(); err != nil {
			store.poisonNamespace(err, true)
			return persistenceError("prove WAL after Ready sync", true, err)
		}
		store.current = pending.next
		commitImageDelta(&store.image, pending.delta)
		store.observedReadyID = pending.key.readyID
		store.observedReadyDigest = pending.semanticDigest
		store.attemptedReady = retryKey{}
		store.attemptedReadyDigest = [32]byte{}
		store.pending = nil
		return nil
	}
	if err := store.proveCurrentNamespace(); err != nil {
		unknown := pending.currentAttempted
		store.poisonNamespace(err, unknown)
		return persistenceError("prove WAL before current slot", unknown, err)
	}
	if !pending.currentAttempted {
		// A newly constructed pending mutation has never touched the inactive
		// slot. Write it directly; only an outcome-unknown retry needs to inspect
		// the slot and avoid repeating an already completed write.
		pending.currentAttempted = true
		if err := writeExactAt(store.options.ops, store.file, pending.currentBytes, pending.currentOffset); err != nil {
			return persistenceError("write current slot", true, err)
		}
	} else {
		existing := make([]byte, CurrentSlotBytes)
		if _, err := store.options.ops.readAt(store.file, existing, pending.currentOffset); err != nil {
			return persistenceError("read current slot during retry settlement", true, err)
		}
		if !bytes.Equal(existing, pending.currentBytes) {
			if err := writeExactAt(store.options.ops, store.file, pending.currentBytes, pending.currentOffset); err != nil {
				return persistenceError("write current slot", true, err)
			}
		}
	}
	if err := store.options.ops.sync(store.file); err != nil {
		return persistenceError("sync current slot", true, err)
	}
	store.syncCount++
	store.unsynced = false
	if err := store.proveCurrentNamespace(); err != nil {
		store.poisonNamespace(err, true)
		return persistenceError("prove WAL after current slot", true, err)
	}
	store.current = pending.next
	switch pending.kind {
	case pendingBegin:
		store.begun = true
		store.observedReadyID = 0
		store.observedReadyDigest = [32]byte{}
		store.attemptedReady = retryKey{}
		store.attemptedReadyDigest = [32]byte{}
	}
	store.pending = nil
	return nil
}

// writeReadyGroupUnlocked performs one Ready group's record write and, when
// required, its durability barrier with store.mu released. It is called with
// the write lock held and returns with it held. synced reports a completed
// barrier.
func (store *Store) writeReadyGroupUnlocked(pending *pendingMutation, fused bool) (synced bool, err error) {
	ops, file := store.options.ops, store.file
	records, start := pending.groupRecordBytes, pending.groupRecordStart
	store.writing = true
	store.writeIdle = make(chan struct{})
	store.mu.Unlock()
	defer func() {
		store.mu.Lock()
		store.writing = false
		close(store.writeIdle)
		store.writeIdle = nil
	}()
	if fused {
		if err := writeDurableExactAt(ops, file, records, start); err != nil {
			return false, persistenceError("write durable Ready group", true, err)
		}
		return true, nil
	}
	if err := writeExactAt(ops, file, records, start); err != nil {
		return false, persistenceError("write Ready group", true, err)
	}
	if pending.mustSync {
		if err := recordDurabilityBarrier(ops, file); err != nil {
			return false, persistenceError("sync Ready group", true, err)
		}
		return true, nil
	}
	return false, nil
}

func (store *Store) prepareBatchLocked(batch raftmodel.PersistBatch) (bool, []byte, [32]byte, imageDelta, error) {
	empty, encoded, digest, delta, err := store.prepareBatchAgainstImageLocked(batch, &store.image, store.payloadArena[:0])
	if err == nil && !empty {
		store.payloadArena = encoded
	}
	return empty, encoded, digest, delta, err
}

// isVolatileCommitOnly identifies the commit-index notification that follows
// already-durable log replication. It changes neither term nor vote, carries
// no log bytes, and requires no barrier. The state machine's durable
// publication certifies the final such notification across restart; the next
// ordinary WAL record also folds it into persisted HardState.
func isVolatileCommitOnly(image *logImage, batch raftmodel.PersistBatch, delta imageDelta) bool {
	return image != nil && image.hard != nil && !batch.MustSync &&
		len(batch.Entries) == 0 && canonicalEmptySnapshot(batch.Snapshot) &&
		!isEmptyHardState(batch.HardState) && delta.hard != nil &&
		delta.hard.GetTerm() == image.hard.GetTerm() &&
		delta.hard.GetVote() == image.hard.GetVote() &&
		delta.hard.GetCommit() >= image.hard.GetCommit()
}

func (store *Store) prepareBatchAgainstImageLocked(
	batch raftmodel.PersistBatch,
	image *logImage,
	destination []byte,
) (bool, []byte, [32]byte, imageDelta, error) {
	if !canonicalEmptySnapshot(batch.Snapshot) {
		return false, nil, [32]byte{}, imageDelta{}, ErrUnsupportedSnapshot
	}
	if len(batch.Entries) > MaxReadyEntries {
		return false, nil, [32]byte{}, imageDelta{}, ErrBounds
	}
	if batch.HardState != nil && len(batch.HardState.ProtoReflect().GetUnknown()) != 0 {
		return false, nil, [32]byte{}, imageDelta{}, ErrInvalid
	}
	empty := isEmptyHardState(batch.HardState) && len(batch.Entries) == 0
	if empty {
		return true, nil, emptyReadyDigest(batch.MustSync), imageDelta{}, nil
	}
	payload := readyPayload{
		hard: batch.HardState, entries: batch.Entries,
		mustSync: batch.MustSync, owned: batch.TransferOwnership,
	}
	delta, err := planReadyPayload(image, payload, store.options)
	if err != nil {
		return false, nil, [32]byte{}, imageDelta{}, err
	}
	encoded, err := marshalReadyPayloadInto(destination, batch)
	if err != nil {
		return false, nil, [32]byte{}, imageDelta{}, err
	}
	return false, encoded, sha256.Sum256(encoded), delta, nil
}

func canonicalEmptySnapshot(snapshot *pb.Snapshot) bool {
	return snapshot == nil || (len(snapshot.GetData()) == 0 && snapshot.GetMetadata() == nil && len(snapshot.ProtoReflect().GetUnknown()) == 0)
}

func emptyReadyDigest(mustSync bool) [32]byte {
	var encoded [40]byte
	binary.LittleEndian.PutUint16(encoded[0:2], codecVersion)
	if mustSync {
		binary.LittleEndian.PutUint16(encoded[2:4], 1)
	}
	return sha256.Sum256(encoded[:])
}
