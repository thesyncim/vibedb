package seglog

import (
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"github.com/thesyncim/vibedb/internal/pageio"
	"hash"
	"io"
	"os"
	"path/filepath"
)

const metadataName = "META"

type metadataStore struct {
	dir               string
	file              *os.File
	key               [32]byte
	authMAC           hash.Hash
	authSum           [32]byte
	slot              metadataSlot
	slotIndex         uint8
	slotBuffer        [metadataSlotBytes]byte
	recordBuf         [catalogRecordBytes]byte
	needsHealing      bool
	bankSlots         [2]metadataSlot
	bankUsable        [2]bool
	bankHealthy       [2]bool
	bankRecoveryFloor [2]uint64
	base              checkpointBase
}

var errCheckpointRetirementCapacity = errors.New("seglog: checkpoint retirement queue capacity")

type checkpointRef struct {
	id   fileID
	hash [32]byte
}

func checkpointRefs(slot metadataSlot) [2]checkpointRef {
	return [2]checkpointRef{
		{id: fileID(slot.CheckpointID), hash: slot.CheckpointHash},
		{id: fileID(slot.PreviousCheckpointID), hash: slot.PreviousCheckpointHash},
	}
}

// carryCheckpointRetirements records only checkpoint files that disappear from
// both banks after this publication. The opposite bank is still on disk after
// publish, so checking only the candidate slot would delete a file needed by
// fallback recovery.
func (store *metadataStore) carryCheckpointRetirements(next *metadataSlot) error {
	if store == nil || next == nil || store.slotIndex >= uint8(len(store.bankSlots)) || !store.bankUsable[store.slotIndex] || next.RetiredCheckpointCount > maxRetiredCheckpoints {
		return ErrCorrupt
	}
	working := *next
	var protected [4]fileID
	protectedN := 0
	hasProtected := func(id fileID) bool {
		for i := range protectedN {
			if protected[i] == id {
				return true
			}
		}
		return false
	}
	addProtected := func(id fileID) {
		if !hasProtected(id) {
			protected[protectedN] = id
			protectedN++
		}
	}
	for _, ref := range checkpointRefs(working) {
		if ref.id == (fileID{}) {
			if ref.hash != ([32]byte{}) {
				return ErrCorrupt
			}
			continue
		}
		if ref.hash == ([32]byte{}) {
			return ErrCorrupt
		}
		addProtected(ref.id)
	}
	// publish overwrites the bank opposite slotIndex. The selected bank is the
	// post-publication fallback bank and must remain protected as a whole.
	for _, ref := range checkpointRefs(store.bankSlots[store.slotIndex]) {
		if ref.id == (fileID{}) {
			if ref.hash != ([32]byte{}) {
				return ErrCorrupt
			}
			continue
		}
		if ref.hash == ([32]byte{}) {
			return ErrCorrupt
		}
		addProtected(ref.id)
	}

	var queued [maxRetiredCheckpoints]checkpointRef
	queuedN := 0
	findQueued := func(id fileID) ([32]byte, bool) {
		for i := range queuedN {
			if queued[i].id == id {
				return queued[i].hash, true
			}
		}
		return [32]byte{}, false
	}
	for i := 0; i < int(working.RetiredCheckpointCount); i++ {
		ref := working.RetiredCheckpoints[i]
		if ref.ID == (fileID{}) || ref.Hash == ([32]byte{}) {
			return ErrCorrupt
		}
		if hasProtected(ref.ID) {
			return ErrCorrupt
		}
		if _, exists := findQueued(ref.ID); exists {
			return ErrCorrupt
		}
		queued[queuedN] = checkpointRef{id: ref.ID, hash: ref.Hash}
		queuedN++
	}

	// A bank that is not currently valid is healed by a later authenticated
	// clone before checkpoint files are eligible for deletion. Its untrusted
	// bytes must not become a deletion claim here.
	for bank, slot := range store.bankSlots {
		if !store.bankUsable[bank] {
			continue
		}
		for _, ref := range checkpointRefs(slot) {
			if ref.id == (fileID{}) {
				if ref.hash != ([32]byte{}) {
					return ErrCorrupt
				}
				continue
			}
			if ref.hash == ([32]byte{}) {
				return ErrCorrupt
			}
			if hasProtected(ref.id) {
				continue
			}
			if previous, exists := findQueued(ref.id); exists {
				if previous != ref.hash {
					return ErrCorrupt
				}
				continue
			}
			if working.RetiredCheckpointCount >= maxRetiredCheckpoints {
				return errors.Join(ErrBounds, errCheckpointRetirementCapacity)
			}
			working.RetiredCheckpoints[working.RetiredCheckpointCount] = retiredCheckpointDescriptor{ID: ref.id, Hash: ref.hash}
			working.RetiredCheckpointCount++
			queued[queuedN] = ref
			queuedN++
		}
	}
	*next = working
	return nil
}

var metadataPhysicalFile = metadataAllocateThrough

func preallocateMetadataRing(file *os.File) error {
	if err := metadataPhysicalFile(file, metadataCatalogEnd); err != nil {
		return err
	}
	stat, err := file.Stat()
	if err != nil {
		return err
	}
	allocated, ok := allocatedFileBytes(stat)
	// META has one intentional sparse alignment hole between slot 1 and the
	// catalog. Apart from that bounded hole, physical blocks cover the entire
	// fixed circular catalog for the lifetime of the store.
	const boundedHole = metadataCatalogStart
	if !ok || allocated > ^uint64(0)-boundedHole || allocated+boundedHole < metadataCatalogEnd {
		return ErrBounds
	}
	return nil
}

func stateFromMetadata(slot metadataSlot, sealed []SegmentMeta) metadataState {
	segments := make([]SegmentMeta, len(sealed), len(sealed)+1)
	copy(segments, sealed)
	if slot.HasPending {
		segments = append(segments, SegmentMeta{ID: slot.Pending.ID, Generation: slot.Pending.Generation, Bytes: slot.Pending.Bytes, Records: slot.Pending.Records, PreviousHash: slot.Pending.PreviousHash, Hash: slot.Pending.Hash, FileID: slot.Pending.FileID, State: SegmentFrozenPending})
	}
	return metadataState{Generation: slot.Generation, ActiveID: slot.Active.ID, ActiveGeneration: slot.Active.Generation, DurableSegmentID: slot.Active.ID, DurableOffset: segmentHeaderBytes, LogID: slot.LogID, ActiveFileID: slot.Active.FileID, SegmentCapacity: slot.Active.Capacity, AnchorID: slot.AnchorID, AnchorGeneration: slot.AnchorGeneration, AnchorHash: slot.AnchorHash, Reserves: slot.Reserves, Segments: segments}
}

func metadataSlotFromState(slot metadataSlot, state metadataState) metadataSlot {
	slot.Generation, slot.LogID = state.Generation, state.LogID
	slot.AnchorID, slot.AnchorGeneration, slot.AnchorHash = state.AnchorID, state.AnchorGeneration, state.AnchorHash
	slot.Active = activeDescriptor{FileID: state.ActiveFileID, ID: state.ActiveID, Generation: state.ActiveGeneration, PreviousID: state.ActiveID - 1, Capacity: state.SegmentCapacity}
	slot.Reserves = state.Reserves
	slot.HasPending, slot.Pending = false, pendingDescriptor{}
	if state.ActiveID == 1 {
		slot.Active.PreviousID = 0
	} else if len(state.Segments) != 0 {
		slot.Active.PreviousHash = state.Segments[len(state.Segments)-1].Hash
	} else {
		slot.Active.PreviousHash = state.AnchorHash
	}
	if len(state.Segments) != 0 && pendingSegment(state.Segments[len(state.Segments)-1]) {
		pending := state.Segments[len(state.Segments)-1]
		slot.HasPending = true
		slot.Pending = pendingDescriptor{FileID: pending.FileID, ID: pending.ID, Generation: pending.Generation, Bytes: pending.Bytes, Records: pending.Records, PreviousHash: pending.PreviousHash, Hash: pending.Hash}
	}
	return slot
}

func createMetadataStore(dir string, initial metadataSlot, key [32]byte) (*metadataStore, error) {
	tmp := filepath.Join(dir, ".META.tmp")
	final := filepath.Join(dir, metadataName)
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o640)
	if err != nil {
		return nil, err
	}
	store := &metadataStore{dir: dir, file: file, key: key, authMAC: hmac.New(sha256.New, key[:]), slot: initial, bankSlots: [2]metadataSlot{initial, initial}, bankUsable: [2]bool{true, true}, bankHealthy: [2]bool{true, true}, bankRecoveryFloor: [2]uint64{metadataCatalogStart, metadataCatalogStart}}
	clean := true
	defer func() {
		if clean {
			_ = file.Close()
			_ = os.Remove(tmp)
		}
	}()
	if err = file.Truncate(metadataCatalogStart); err != nil {
		return nil, err
	}
	if err = preallocateMetadataRing(file); err != nil {
		return nil, err
	}
	if err = marshalMetadataSlotMAC(store.slotBuffer[:], initial, store.authMAC, &store.authSum); err != nil {
		return nil, err
	}
	if err = writeFullAt(file, store.slotBuffer[:], metadataSlot0Offset); err == nil {
		err = writeFullAt(file, store.slotBuffer[:], metadataSlot1Offset)
	}
	if err == nil {
		err = pageio.DataSync(file)
	}
	if err == nil {
		err = os.Rename(tmp, final)
	}
	if err == nil {
		err = syncDir(dir)
	}
	if err != nil {
		return nil, err
	}
	clean = false
	return store, nil
}

func openMetadataStore(dir string, logID [16]byte, key [32]byte) (*metadataStore, []SegmentMeta, error) {
	file, err := os.OpenFile(filepath.Join(dir, metadataName), os.O_RDWR, 0)
	if err != nil {
		return nil, nil, err
	}
	store := &metadataStore{dir: dir, file: file, key: key, authMAC: hmac.New(sha256.New, key[:])}
	var slots [2]metadataSlot
	var valid [2]bool
	var usedPrevious [2]bool
	var candidates [2][]SegmentMeta
	var bases [2]checkpointBase
	for i, off := range []int64{metadataSlot0Offset, metadataSlot1Offset} {
		if readFullAt(file, store.slotBuffer[:], off) != nil {
			continue
		}
		slot, decodeErr := unmarshalMetadataSlot(store.slotBuffer[:], key)
		if decodeErr == nil && slot.LogID == logID {
			if segments, base, fallback, chainErr := readCatalogBounded(dir, file, slot, key); chainErr == nil {
				slots[i], candidates[i], valid[i] = slot, segments, true
				bases[i] = base
				usedPrevious[i] = fallback
			}
		}
	}
	chosen := -1
	if valid[0] {
		chosen = 0
	}
	if valid[1] && (chosen < 0 || slots[1].Generation > slots[chosen].Generation) {
		chosen = 1
	}
	if chosen < 0 {
		_ = file.Close()
		return nil, nil, ErrCorrupt
	}
	store.slot, store.slotIndex = slots[chosen], uint8(chosen)
	store.base = bases[chosen]
	store.bankSlots, store.bankUsable = slots, valid
	for i := range valid {
		store.bankHealthy[i] = valid[i] && !usedPrevious[i]
	}
	for i := range valid {
		if !valid[i] {
			continue
		}
		store.bankRecoveryFloor[i] = metadataCatalogStart
		if usedPrevious[i] {
			store.bankRecoveryFloor[i] = slots[i].PreviousCheckpointTail
		} else if slots[i].CheckpointID != ([16]byte{}) {
			store.bankRecoveryFloor[i] = slots[i].CheckpointTail
		}
	}
	store.needsHealing = !store.bankHealthy[0] || !store.bankHealthy[1]
	if usedPrevious[chosen] {
		store.slot.CheckpointID, store.slot.CheckpointTail, store.slot.CheckpointHash = store.slot.PreviousCheckpointID, store.slot.PreviousCheckpointTail, store.slot.PreviousCheckpointHash
		store.slot.PreviousCheckpointID, store.slot.PreviousCheckpointTail, store.slot.PreviousCheckpointHash = [16]byte{}, 0, [32]byte{}
		store.needsHealing = true
	}
	return store, candidates[chosen], nil
}

func readCatalogBounded(dir string, file *os.File, slot metadataSlot, key [32]byte) ([]SegmentMeta, checkpointBase, bool, error) {
	if slot.CatalogTail < metadataCatalogStart || (slot.CatalogTail-metadataCatalogStart)%catalogRecordBytes != 0 {
		return nil, checkpointBase{}, false, ErrCorrupt
	}
	segments, base, tail, digest, lastRecordGeneration, err := readCatalogCheckpoint(dir, slot, key)
	usedPrevious := false
	if err != nil && slot.PreviousCheckpointID != ([16]byte{}) {
		fallback := slot
		fallback.CheckpointID = slot.PreviousCheckpointID
		fallback.CheckpointTail = slot.PreviousCheckpointTail
		fallback.CheckpointHash = slot.PreviousCheckpointHash
		segments, base, tail, digest, lastRecordGeneration, err = readCatalogCheckpoint(dir, fallback, key)
		usedPrevious = err == nil
	}
	if err != nil {
		return nil, checkpointBase{}, false, err
	}
	count := (slot.CatalogTail - tail) / catalogRecordBytes
	if count > catalogCheckpointHardRecords {
		return nil, checkpointBase{}, false, ErrBounds
	}
	if cap(segments)-len(segments) < int(count) {
		grown := make([]SegmentMeta, len(segments), len(segments)+int(count))
		copy(grown, segments)
		segments = grown
	}
	lastID, lastGeneration, lastHash := slot.AnchorID, slot.AnchorGeneration, slot.AnchorHash
	if len(segments) != 0 {
		last := segments[len(segments)-1]
		lastID, lastGeneration, lastHash = last.ID, last.Generation, last.Hash
	}
	var raw [catalogRecordBytes]byte
	for tail < slot.CatalogTail {
		offset, offsetErr := catalogPhysicalOffset(tail)
		if offsetErr != nil {
			return nil, checkpointBase{}, false, offsetErr
		}
		if err := readFullAt(file, raw[:], offset); err != nil {
			return nil, checkpointBase{}, false, err
		}
		record, recordHash, err := unmarshalCatalogRecord(raw[:], key)
		if err != nil || record.PreviousTail != tail || record.PreviousHash != digest || record.Generation <= lastRecordGeneration || record.Generation > slot.Generation {
			return nil, checkpointBase{}, false, ErrCorrupt
		}
		switch record.Kind {
		case catalogSeal:
			segment := record.Segment
			segment.PreviousHash = lastHash
			segment.FileID = record.FileID
			if segment.ID != lastID+1 || segment.Generation != lastGeneration+1 {
				return nil, checkpointBase{}, false, ErrCorrupt
			}
			segments = append(segments, segment)
			lastID, lastGeneration, lastHash = segment.ID, segment.Generation, segment.Hash
		case catalogAnchor:
			if record.AnchorID <= slot.AnchorID || record.AnchorGeneration <= slot.AnchorGeneration || len(segments) == 0 {
				return nil, checkpointBase{}, false, ErrCorrupt
			}
			cut := 0
			for cut < len(segments) && segments[cut].ID <= record.AnchorID {
				cut++
			}
			if cut == 0 {
				return nil, checkpointBase{}, false, ErrCorrupt
			}
			removed := segments[cut-1]
			if removed.ID != record.AnchorID || removed.Generation != record.AnchorGeneration || removed.Hash != record.AnchorHash {
				return nil, checkpointBase{}, false, ErrCorrupt
			}
			segments = append(segments[:0], segments[cut:]...)
			lastID, lastGeneration, lastHash = record.AnchorID, record.AnchorGeneration, record.AnchorHash
			if len(segments) != 0 {
				last := segments[len(segments)-1]
				lastID, lastGeneration, lastHash = last.ID, last.Generation, last.Hash
			}
		}
		tail += catalogRecordBytes
		digest = recordHash
		lastRecordGeneration = record.Generation
	}
	if digest != slot.CatalogHash {
		return nil, checkpointBase{}, false, ErrCorrupt
	}
	if slot.HasPending {
		if slot.Pending.ID != lastID+1 || slot.Pending.Generation != lastGeneration+1 || slot.Pending.PreviousHash != lastHash || slot.Active.PreviousID != slot.Pending.ID || slot.Active.PreviousHash != slot.Pending.Hash {
			return nil, checkpointBase{}, false, ErrCorrupt
		}
	} else if slot.Active.PreviousID != lastID || slot.Active.Generation != lastGeneration+1 || slot.Active.PreviousHash != lastHash {
		return nil, checkpointBase{}, false, ErrCorrupt
	}
	owners := [4]fileID{slot.Active.FileID, slot.Pending.FileID, slot.Reserves[0].FileID, slot.Reserves[1].FileID}
	for ownerIndex, id := range owners {
		if id == (fileID{}) {
			continue
		}
		for i := range segments {
			if segments[i].FileID == id {
				return nil, checkpointBase{}, false, ErrCorrupt
			}
		}
		for i := 0; i < ownerIndex; i++ {
			if owners[i] == id {
				return nil, checkpointBase{}, false, ErrCorrupt
			}
		}
	}
	return segments, base, usedPrevious, nil
}

func catalogSuffixRecords(slot metadataSlot) uint64 {
	base := uint64(metadataCatalogStart)
	if slot.CheckpointID != ([16]byte{}) {
		base = slot.CheckpointTail
	}
	if slot.CatalogTail < base {
		return ^uint64(0)
	}
	return (slot.CatalogTail - base) / catalogRecordBytes
}

func (store *metadataStore) previewRecord(record catalogRecord, generation uint64) (uint64, [32]byte, error) {
	if store == nil {
		return 0, [32]byte{}, ErrCorrupt
	}
	return store.previewRecordFromSlot(store.slot, record, generation)
}

func (store *metadataStore) previewRecordFromSlot(base metadataSlot, record catalogRecord, generation uint64) (uint64, [32]byte, error) {
	if store == nil || generation != base.Generation+1 {
		return 0, [32]byte{}, ErrCorrupt
	}
	record.Generation = generation
	record.PreviousTail = base.CatalogTail
	record.PreviousHash = base.CatalogHash
	var encoded [catalogRecordBytes]byte
	digest, err := marshalCatalogRecord(encoded[:], record, store.key)
	return base.CatalogTail + catalogRecordBytes, digest, err
}

type preparedMetadataPublish struct {
	next      metadataSlot
	nextIndex uint8
}

// prepareAndSync validates next, writes any catalog record and the next
// metadata slot to disk, and syncs store.file without mutating any
// reader-visible in-memory fields on store. Callers must serialize
// prepareAndSync + commitPublished under Engine.metadataMu (without holding
// Engine.metaMu during disk I/O), then call commitPublished under Engine.metaMu.
func (store *metadataStore) prepareAndSync(next metadataSlot, record *catalogRecord) (preparedMetadataPublish, error) {
	if store == nil || store.file == nil || next.Generation != store.slot.Generation+1 {
		return preparedMetadataPublish{}, ErrCorrupt
	}
	// Calculate checkpoint ownership before touching the catalog or metadata
	// file. The local next value is intentionally mutated only in this call, so
	// a queue-capacity or validation failure cannot partially publish an intent.
	if err := store.carryCheckpointRetirements(&next); err != nil {
		return preparedMetadataPublish{}, err
	}
	if record != nil {
		ringBytes := catalogRingRecords * catalogRecordBytes
		if catalogRingRecords == 0 || catalogRingRecords > metadataCatalogRecords || ringBytes/catalogRecordBytes != catalogRingRecords {
			return preparedMetadataPublish{}, ErrBounds
		}
		if store.slot.CatalogTail >= metadataCatalogStart+ringBytes {
			overwrite := store.slot.CatalogTail - ringBytes
			for i := range store.bankUsable {
				if !store.bankUsable[i] {
					return preparedMetadataPublish{}, ErrBounds
				}
				bank := store.bankSlots[i]
				floor := store.bankRecoveryFloor[i]
				if overwrite >= floor && overwrite < bank.CatalogTail {
					return preparedMetadataPublish{}, ErrBounds
				}
			}
		}
		record.Generation = next.Generation
		record.PreviousTail = store.slot.CatalogTail
		record.PreviousHash = store.slot.CatalogHash
		if store.authMAC == nil {
			store.authMAC = hmac.New(sha256.New, store.key[:])
		}
		digest, err := marshalCatalogRecordMAC(store.recordBuf[:], *record, store.authMAC, &store.authSum)
		if err != nil {
			return preparedMetadataPublish{}, err
		}
		offset, offsetErr := catalogPhysicalOffset(store.slot.CatalogTail)
		if offsetErr != nil {
			return preparedMetadataPublish{}, offsetErr
		}
		if err = writeFullAt(store.file, store.recordBuf[:], offset); err != nil {
			return preparedMetadataPublish{}, err
		}
		next.CatalogTail = store.slot.CatalogTail + catalogRecordBytes
		next.CatalogHash = digest
	} else if next.CatalogTail != store.slot.CatalogTail || next.CatalogHash != store.slot.CatalogHash {
		return preparedMetadataPublish{}, ErrCorrupt
	}
	if store.authMAC == nil {
		store.authMAC = hmac.New(sha256.New, store.key[:])
	}
	if err := marshalMetadataSlotMAC(store.slotBuffer[:], next, store.authMAC, &store.authSum); err != nil {
		return preparedMetadataPublish{}, err
	}
	nextIndex := store.slotIndex ^ 1
	offset := int64(metadataSlot0Offset)
	if nextIndex != 0 {
		offset = metadataSlot1Offset
	}
	if err := writeFullAt(store.file, store.slotBuffer[:], offset); err != nil {
		return preparedMetadataPublish{}, err
	}
	if err := pageio.DataSync(store.file); err != nil {
		return preparedMetadataPublish{}, err
	}
	return preparedMetadataPublish{next: next, nextIndex: nextIndex}, nil
}

// commitPublished installs a synced publication into in-memory metadata state.
// Must be called under Engine.metaMu.Lock() while holding Engine.metadataMu.
func (store *metadataStore) commitPublished(p preparedMetadataPublish) {
	store.slot, store.slotIndex = p.next, p.nextIndex
	store.bankSlots[p.nextIndex], store.bankUsable[p.nextIndex] = p.next, true
	store.bankHealthy[p.nextIndex] = true
	store.needsHealing = !store.bankHealthy[0] || !store.bankHealthy[1]
	store.bankRecoveryFloor[p.nextIndex] = metadataCatalogStart
	if p.next.CheckpointID != ([16]byte{}) {
		store.bankRecoveryFloor[p.nextIndex] = p.next.CheckpointTail
	}
}

func (store *metadataStore) publish(next metadataSlot, record *catalogRecord) error {
	prepared, err := store.prepareAndSync(next, record)
	if err != nil {
		return err
	}
	store.commitPublished(prepared)
	return nil
}

func (store *metadataStore) Close() error {
	if store == nil || store.file == nil {
		return nil
	}
	err := store.file.Close()
	store.file = nil
	return err
}

func writeFullAt(file *os.File, data []byte, offset int64) error {
	for len(data) != 0 {
		n, err := file.WriteAt(data, offset)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data, offset = data[n:], offset+int64(n)
	}
	return nil
}
