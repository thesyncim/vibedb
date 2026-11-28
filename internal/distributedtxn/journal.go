package distributedtxn

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
)

var (
	ErrJournalClosed                   = errors.New("distributed transaction journal is closed")
	ErrJournalConflict                 = errors.New("distributed transaction journal identity conflicts with durable state")
	ErrJournalNotFound                 = errors.New("distributed transaction journal identity was not found")
	ErrJournalBusy                     = errors.New("distributed transaction journal has another active participant")
	ErrOutcomeUnknown                  = errors.New("distributed transaction journal durability outcome is unknown")
	journalEntryMagic                  = [4]byte{'V', 'T', 'J', '1'}
	compactedCoordinatorTombstoneMagic = [4]byte{'V', 'T', 'C', 'T'}
	compactedTargetTombstoneMagic      = [4]byte{'V', 'T', 'T', 'T'}
)

const (
	journalEntryHeaderBytes            = 40
	compactedCoordinatorTombstoneBytes = 4 + 1 + 32
	compactedTargetTombstoneBytes      = 4 + 32 + 32

	// MaxRetainedJournalBytes is one live journal generation's finite on-disk
	// admission bound. Appends stay within the generation until canonical
	// compaction atomically replaces it and reclaims superseded transitions and
	// retired manifest pages. Data admission reserves the exact worst-case
	// decision/retirement bytes for every active record, so reaching the ceiling
	// cannot strand admitted work. This is a byte bound, never a transaction or
	// target-count bound.
	MaxRetainedJournalBytes = uint64(8 << 30)

	// MaxActiveManifestBytes bounds exact resident segmented-page bytes across
	// all non-retired coordinators in one journal. Retiring a coordinator drops
	// its pages immediately while retaining its fixed tombstone/status.
	MaxActiveManifestBytes = uint64(512 << 20)
)

type journalEntryKind uint8

const (
	journalCoordinatorStage journalEntryKind = iota + 1
	journalTargetStage
	journalCoordinatorTransition
	journalTargetTransition
	journalTargetFence
	journalManifestSegment
	journalManifestCoordinatorStage
	journalManifestCoordinatorSeal
	journalCompactedCoordinator
	journalCompactedTarget
	journalCoordinatorPulse
)

type RecordRole uint8

const (
	RoleInvalid RecordRole = iota
	RoleCoordinator
	RoleTarget
)

// Status is the allocation-free result of a journal lookup or transition.
// Exactly one typed state is populated according to Role.
type Status struct {
	Role             RecordRole
	ID               ID
	Revision         uint64
	CoordinatorState CoordinatorState
	TargetState      TargetState
	MutationDigest   Digest
	RecoveryPulse    uint8
}

type journalRecord struct {
	status        Status
	stage         []byte
	stageDigest   Digest
	stageDigested bool
	bucketBits    uint8
	scopes        []IntentScope
	manifest      ManifestDescriptor
	hasManifest   bool
}

func (r *journalRecord) matchesStage(raw []byte) bool {
	if len(r.stage) > 0 {
		return bytes.Equal(r.stage, raw)
	}
	if r.stageDigested {
		return r.stageDigest == sha256.Sum256(raw)
	}
	return false
}

func (r *journalRecord) hasStage() bool {
	return len(r.stage) > 0 || r.stageDigested
}

func (r *journalRecord) stageHash() (Digest, bool) {
	if len(r.stage) > 0 {
		return sha256.Sum256(r.stage), true
	}
	return r.stageDigest, r.stageDigested
}

type journalManifest struct {
	segments            [][]byte
	targetCount         uint64
	encodedBytes        uint64
	chain               Digest
	lastDistribution    [MaxShardIdentityBytes]byte
	lastShard           [MaxShardIdentityBytes]byte
	lastDistributionLen uint8
	lastShardLen        uint8
}

type barrierScope struct {
	start uint32
	end   uint32
	id    ID
}

// Journal is one shard-local, append-only transaction journal. Stage payloads
// are written once; state changes append fixed-size deltas. The in-memory index
// is published only after fsync succeeds, and a sync failure poisons the handle
// so callers must reopen and resolve the durable outcome from recovery.
type Journal struct {
	mu             sync.RWMutex
	file           *os.File
	coordinators   map[ID]*journalRecord
	targets        map[ID]*journalRecord
	manifests      map[ID]*journalManifest
	retainedBytes  uint64
	manifestBytes  uint64
	controlReserve uint64
	sticky         error
	closed         bool
	barriers       int
	globalBarriers int
	barrierBits    uint8
	barrierIndex   []barrierScope
	barrierChanged chan struct{}
	path           string
}

// JournalUsage is an exact byte-accounting snapshot. ControlReserveBytes is
// already unavailable to new data: it is held for decisions and retirement of
// admitted records.
type JournalUsage struct {
	RetainedBytes       uint64
	ActiveManifestBytes uint64
	ControlReserveBytes uint64
}

func journalEncodedEntryBytes(payloadBytes int) uint64 {
	return uint64(journalEntryHeaderBytes) + uint64(payloadBytes) + 4
}

func coordinatorControlReserve(state CoordinatorState, manifest bool) uint64 {
	const transition = uint64(journalEntryHeaderBytes + 4)
	switch state {
	case CoordinatorStaging:
		if manifest {
			return journalEncodedEntryBytes(manifestDescriptorBytes) + transition*4
		}
		return transition * 5
	case CoordinatorCommitted, CoordinatorAborted:
		return transition
	default:
		return 0
	}
}

func coordinatorStatusControlReserve(status Status, manifest bool) uint64 {
	reserve := coordinatorControlReserve(status.CoordinatorState, manifest)
	if status.CoordinatorState != CoordinatorStaging || status.RecoveryPulse == 0 {
		return reserve
	}
	used := uint64(status.RecoveryPulse) * uint64(journalEntryHeaderBytes+4)
	if used >= reserve {
		return 0
	}
	return reserve - used
}

func targetControlReserve(state TargetState) uint64 {
	const transition = uint64(journalEntryHeaderBytes + 4)
	switch state {
	case TargetStaged:
		return transition * 3
	case TargetPrepared:
		return transition * 2
	case TargetApplied:
		return transition
	default:
		return 0
	}
}

func (j *Journal) admitsDataLocked(payloadBytes int, additionalReserve uint64) bool {
	entryBytes := journalEncodedEntryBytes(payloadBytes)
	if j.retainedBytes > MaxRetainedJournalBytes ||
		j.controlReserve > MaxRetainedJournalBytes-j.retainedBytes {
		return false
	}
	available := MaxRetainedJournalBytes - j.retainedBytes - j.controlReserve
	return entryBytes <= available && additionalReserve <= available-entryBytes
}

func (j *Journal) replaceControlReserveLocked(old, next uint64) {
	if old > j.controlReserve {
		// Preserve fail-closed admission if a future internal caller violates
		// the accounting invariant after its control entry is already durable.
		j.controlReserve = MaxRetainedJournalBytes + 1
		return
	}
	j.controlReserve = j.controlReserve - old + next
}

func (j *Journal) rebuildControlReserveLocked() error {
	var reserve uint64
	add := func(bytes uint64) bool {
		if bytes > MaxRetainedJournalBytes-reserve {
			return false
		}
		reserve += bytes
		return true
	}
	for _, record := range j.coordinators {
		if !add(coordinatorStatusControlReserve(record.status, record.hasManifest)) {
			return ErrTooLarge
		}
	}
	for _, record := range j.targets {
		if !add(targetControlReserve(record.status.TargetState)) {
			return ErrTooLarge
		}
	}
	if j.retainedBytes > MaxRetainedJournalBytes ||
		reserve > MaxRetainedJournalBytes-j.retainedBytes {
		return ErrTooLarge
	}
	j.controlReserve = reserve
	return nil
}

// OpenJournal opens or creates path, recovers every checksummed entry, and
// removes only a torn final write. Corruption before the tail fails closed.
func OpenJournal(path string) (*Journal, error) {
	if path == "" {
		return nil, errors.New("distributed transaction journal path is empty")
	}
	_, statErr := os.Stat(path)
	created := errors.Is(statErr, os.ErrNotExist)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if created {
		dir, openErr := os.Open(filepath.Dir(path))
		if openErr != nil {
			_ = file.Close()
			return nil, openErr
		}
		err = dir.Sync()
		err = errors.Join(err, dir.Close())
		if err != nil {
			_ = file.Close()
			return nil, err
		}
	}
	j := &Journal{
		file: file, coordinators: make(map[ID]*journalRecord),
		targets: make(map[ID]*journalRecord), manifests: make(map[ID]*journalManifest),
		barrierChanged: make(chan struct{}), path: path,
	}
	if err := j.recover(); err != nil {
		_ = file.Close()
		return nil, err
	}
	// A compaction temporary is never authoritative: before rename the current
	// journal is authoritative, and after rename the temporary name is absent.
	// Reclaim a crash-left workspace only after the primary recovered cleanly.
	if err := removeStaleJournalCompaction(path); err != nil {
		_ = file.Close()
		return nil, err
	}
	return j, nil
}

func encodeJournalEntry(kind journalEntryKind, state byte, revision uint64, id ID, payload []byte) []byte {
	entryBytes := journalEncodedEntryBytes(len(payload))
	entry := make([]byte, int(entryBytes))
	copy(entry[:4], journalEntryMagic[:])
	entry[4], entry[5] = byte(kind), state
	binary.LittleEndian.PutUint32(entry[8:12], uint32(len(payload)))
	binary.LittleEndian.PutUint64(entry[12:20], revision)
	copy(entry[20:36], id[:])
	binary.LittleEndian.PutUint32(entry[36:40], crc32.Checksum(entry[:36], castagnoli))
	copy(entry[journalEntryHeaderBytes:], payload)
	binary.LittleEndian.PutUint32(entry[len(entry)-4:], crc32.Checksum(entry[:len(entry)-4], castagnoli))
	return entry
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
							candEntry := make([]byte, entryBytes)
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
		entry := make([]byte, entryBytes)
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
	if err := j.file.Sync(); err != nil {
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
	case journalCoordinatorPulse:
		if len(payload) != 0 {
			return ErrCorrupt
		}
		return j.replayCoordinatorPulse(id, revision, state)
	default:
		return ErrUnsupported
	}
}

func (j *Journal) replayCoordinatorPulse(id ID, revision uint64, pulse uint8) error {
	record := j.coordinators[id]
	if record == nil || record.status.Revision != revision ||
		record.status.CoordinatorState != CoordinatorStaging || pulse == 0 ||
		pulse != record.status.RecoveryPulse+1 {
		return ErrCorrupt
	}
	record.status.RecoveryPulse = pulse
	return nil
}

// replayCompactedCoordinator restores a retired coordinator tombstone without
// replaying its (potentially very large) segmented target manifest or full stage.
func (j *Journal) replayCompactedCoordinator(
	id ID,
	revision uint64,
	state CoordinatorState,
	raw []byte,
) error {
	if id.IsZero() || revision != 3 || state != CoordinatorRetired || j.coordinators[id] != nil {
		return ErrCorrupt
	}
	if len(raw) == compactedCoordinatorTombstoneBytes && equal4(raw[:4], compactedCoordinatorTombstoneMagic) {
		flags := raw[4]
		if flags > 1 {
			return ErrCorrupt
		}
		var stageDigest Digest
		copy(stageDigest[:], raw[5:37])
		j.coordinators[id] = &journalRecord{
			status: Status{
				Role: RoleCoordinator, ID: id, Revision: revision, CoordinatorState: state,
			},
			stageDigest:   stageDigest,
			stageDigested: true,
			hasManifest:   flags == 1,
		}
		return nil
	}
	if len(raw) >= 4 && equal4(raw[:4], coordinatorMagic) {
		var scratch [MaxInlineTargets]TransactionTargetRef
		record, err := OpenCoordinatorInto(raw, scratch[:])
		if err != nil || record.ID != id || record.Revision != 1 ||
			record.State != CoordinatorStaging {
			return ErrCorrupt
		}
		j.coordinators[id] = &journalRecord{status: Status{
			Role: RoleCoordinator, ID: id, Revision: revision, CoordinatorState: state,
		}, stage: bytes.Clone(raw)}
		return nil
	}
	record, err := OpenManifestCoordinator(raw)
	if err != nil || record.ID != id || record.Revision != 1 ||
		record.State != CoordinatorStaging {
		return ErrCorrupt
	}
	j.coordinators[id] = &journalRecord{status: Status{
		Role: RoleCoordinator, ID: id, Revision: revision, CoordinatorState: state,
	}, stage: bytes.Clone(raw), manifest: record.Manifest, hasManifest: true}
	return nil
}

// replayCompactedTarget restores a terminal target tombstone in one compact entry.
func (j *Journal) replayCompactedTarget(
	id ID,
	revision uint64,
	state TargetState,
	raw []byte,
) error {
	if id.IsZero() || j.targets[id] != nil ||
		(state != TargetAborted && state != TargetReleased) {
		return ErrCorrupt
	}
	if len(raw) == 0 {
		if state != TargetAborted || revision != 2 {
			return ErrCorrupt
		}
		j.targets[id] = &journalRecord{status: Status{
			Role: RoleTarget, ID: id, Revision: revision, TargetState: state,
		}}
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
		j.targets[id] = &journalRecord{
			status: Status{
				Role: RoleTarget, ID: id, Revision: revision,
				TargetState: state, MutationDigest: mutationDigest,
			},
			stageDigest:   stageDigest,
			stageDigested: true,
		}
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
	j.targets[id] = &journalRecord{status: Status{
		Role: RoleTarget, ID: id, Revision: revision,
		TargetState: state, MutationDigest: record.MutationDigest,
	}, stage: bytes.Clone(raw), bucketBits: record.BucketBits,
		scopes: append([]IntentScope(nil), record.IntentScopes...)}
	return nil
}

func (j *Journal) replayTargetFence(id ID) error {
	if id.IsZero() || j.targets[id] != nil {
		return ErrCorrupt
	}
	j.targets[id] = &journalRecord{status: Status{
		Role: RoleTarget, ID: id, Revision: 2, TargetState: TargetAborted,
	}}
	return nil
}

func (j *Journal) replayCoordinatorStage(raw []byte, record CoordinatorRecord) error {
	if record.State != CoordinatorStaging {
		return ErrCorrupt
	}
	if prior := j.coordinators[record.ID]; prior != nil {
		if !bytes.Equal(prior.stage, raw) {
			return ErrJournalConflict
		}
		return nil
	}
	j.coordinators[record.ID] = &journalRecord{
		status: Status{Role: RoleCoordinator, ID: record.ID, Revision: record.Revision,
			CoordinatorState: record.State},
		stage: bytes.Clone(raw),
	}
	return nil
}

func (j *Journal) replayManifestSegment(id ID, raw []byte, page ManifestPage) error {
	if id.IsZero() {
		return ErrCorrupt
	}
	coordinator := j.coordinators[id]
	if coordinator == nil || !coordinator.hasManifest ||
		coordinator.status.CoordinatorState != CoordinatorStaging {
		return ErrCorrupt
	}
	manifest := j.manifests[id]
	if manifest == nil {
		manifest = &journalManifest{}
		j.manifests[id] = manifest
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
		!manifestPageWithinDescriptor(manifest, page, len(raw), coordinator.manifest) {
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
	if prior := j.coordinators[record.ID]; prior != nil {
		if !prior.hasManifest || !bytes.Equal(prior.stage, raw) {
			return ErrJournalConflict
		}
		return nil
	}
	j.coordinators[record.ID] = &journalRecord{
		status: Status{Role: RoleCoordinator, ID: record.ID, Revision: record.Revision,
			CoordinatorState: record.State},
		stage: bytes.Clone(raw), manifest: record.Manifest, hasManifest: true,
	}
	if j.manifests[record.ID] == nil {
		j.manifests[record.ID] = &journalManifest{}
	}
	return nil
}

func (j *Journal) replayManifestCoordinatorSeal(
	id ID,
	revision uint64,
	next CoordinatorState,
	descriptor ManifestDescriptor,
) error {
	record := j.coordinators[id]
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
	manifest := j.manifests[id]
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
	if prior := j.targets[record.ID]; prior != nil {
		if !bytes.Equal(prior.stage, raw) {
			return ErrJournalConflict
		}
		return nil
	}
	j.targets[record.ID] = &journalRecord{
		status: Status{Role: RoleTarget, ID: record.ID, Revision: record.Revision,
			TargetState: record.State, MutationDigest: record.MutationDigest},
		stage: bytes.Clone(raw), bucketBits: record.BucketBits,
		scopes: append([]IntentScope(nil), record.IntentScopes...),
	}
	j.addBarrierLocked(record.ID, record.BucketBits, record.IntentScopes)
	return nil
}

func (j *Journal) replayCoordinatorTransition(id ID, revision uint64, next CoordinatorState) error {
	record := j.coordinators[id]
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
	manifest := j.manifests[id]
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
	delete(j.manifests, id)
}

func (j *Journal) replayTargetTransition(id ID, revision uint64, next TargetState) error {
	record := j.targets[id]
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

func (j *Journal) addBarrierLocked(id ID, bucketBits uint8, scopes []IntentScope) {
	j.barriers++
	if len(scopes) == 0 {
		j.globalBarriers++
		return
	}
	j.barrierBits = bucketBits
	for i := range scopes {
		position := sort.Search(len(j.barrierIndex), func(index int) bool {
			return j.barrierIndex[index].start >= scopes[i].Start
		})
		j.barrierIndex = append(j.barrierIndex, barrierScope{})
		copy(j.barrierIndex[position+1:], j.barrierIndex[position:])
		j.barrierIndex[position] = barrierScope{
			start: scopes[i].Start, end: scopes[i].End, id: id,
		}
	}
}

func (j *Journal) removeBarrierLocked(id ID) {
	if j.barriers <= 0 {
		return
	}
	record := j.targets[id]
	if record != nil && len(record.scopes) == 0 {
		if j.globalBarriers > 0 {
			j.globalBarriers--
		}
	} else {
		write := 0
		for i := range j.barrierIndex {
			if j.barrierIndex[i].id == id {
				continue
			}
			j.barrierIndex[write] = j.barrierIndex[i]
			write++
		}
		clear(j.barrierIndex[write:])
		j.barrierIndex = j.barrierIndex[:write]
		if len(j.barrierIndex) == 0 {
			j.barrierBits = 0
		}
	}
	j.barriers--
	close(j.barrierChanged)
	j.barrierChanged = make(chan struct{})
}

func (j *Journal) writeEntryLocked(kind journalEntryKind, state byte, revision uint64, id ID, payload []byte) error {
	if j.closed {
		return ErrJournalClosed
	}
	if j.sticky != nil {
		return j.sticky
	}
	payloadBytes := uint64(len(payload))
	entryBytes := uint64(journalEntryHeaderBytes) + payloadBytes + 4
	if j.retainedBytes > MaxRetainedJournalBytes ||
		entryBytes > MaxRetainedJournalBytes-j.retainedBytes ||
		entryBytes > uint64(^uint(0)>>1) || payloadBytes > MaxTargetRecordBytes {
		return ErrTooLarge
	}
	entry := encodeJournalEntry(kind, state, revision, id, payload)
	n, err := j.file.Write(entry)
	if err == nil && n != len(entry) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = j.file.Sync()
	}
	if err != nil {
		j.sticky = errors.Join(ErrOutcomeUnknown, err)
		return j.sticky
	}
	j.retainedBytes += entryBytes
	return nil
}

func (j *Journal) StageCoordinator(raw []byte) (Status, error) {
	var arena [MaxInlineTargets]TransactionTargetRef
	record, err := OpenCoordinatorInto(raw, arena[:])
	if err != nil || record.State != CoordinatorStaging {
		return Status{}, errors.Join(ErrCorrupt, err)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if prior := j.coordinators[record.ID]; prior != nil {
		if !prior.hasManifest && prior.matchesStage(raw) {
			return prior.status, nil
		}
		return Status{}, ErrJournalConflict
	}
	reserve := coordinatorControlReserve(record.State, false)
	if !j.admitsDataLocked(len(raw), reserve) {
		return Status{}, ErrTooLarge
	}
	if err := j.writeEntryLocked(journalCoordinatorStage, byte(record.State), record.Revision, record.ID, raw); err != nil {
		return Status{}, err
	}
	owned := bytes.Clone(raw)
	status := Status{Role: RoleCoordinator, ID: record.ID, Revision: record.Revision,
		CoordinatorState: record.State}
	j.coordinators[record.ID] = &journalRecord{status: status, stage: owned}
	j.controlReserve += reserve
	return status, nil
}

// StageManifestSegment durably appends one canonical manifest page. Pages must
// arrive in order; retries of the exact page are idempotent. targets and
// identities are caller scratch and may be reused immediately after return.
func (j *Journal) StageManifestSegment(
	id ID,
	raw []byte,
	targets []TransactionTargetRef, identities []byte,
) (ManifestSegment, error) {
	if id.IsZero() {
		return ManifestSegment{}, ErrCorrupt
	}
	page, err := OpenManifestSegment(raw, targets, identities)
	if err != nil {
		return ManifestSegment{}, err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	coordinator := j.coordinators[id]
	if coordinator == nil || !coordinator.hasManifest ||
		coordinator.status.CoordinatorState != CoordinatorStaging {
		return ManifestSegment{}, ErrJournalConflict
	}
	manifest := j.manifests[id]
	if manifest == nil {
		manifest = &journalManifest{}
		j.manifests[id] = manifest
	}
	index := uint64(page.Segment.Index)
	segmentCount := uint64(len(manifest.segments))
	if index < segmentCount {
		if bytes.Equal(manifest.segments[int(index)], raw) {
			return page.Segment, nil
		}
		return ManifestSegment{}, ErrJournalConflict
	}
	if index != segmentCount || page.Segment.FirstTarget != manifest.targetCount ||
		!manifestPageWithinDescriptor(manifest, page, len(raw), coordinator.manifest) {
		return ManifestSegment{}, ErrJournalConflict
	}
	if !j.admitsDataLocked(len(raw), 0) {
		return ManifestSegment{}, ErrTooLarge
	}
	if j.manifestBytes > MaxActiveManifestBytes ||
		uint64(len(raw)) > MaxActiveManifestBytes-j.manifestBytes {
		return ManifestSegment{}, ErrTooLarge
	}
	first := &page.Targets[0]
	if manifest.targetCount != 0 && compareIdentityBytes(
		manifest.lastDistribution[:manifest.lastDistributionLen],
		manifest.lastShard[:manifest.lastShardLen],
		first.Distribution, first.Shard,
	) >= 0 {
		return ManifestSegment{}, ErrCorrupt
	}
	if err := j.writeEntryLocked(
		journalManifestSegment, 0, uint64(page.Segment.Index)+1, id, raw,
	); err != nil {
		return ManifestSegment{}, err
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
	return page.Segment, nil
}

func manifestPageWithinDescriptor(
	manifest *journalManifest,
	page ManifestPage,
	rawBytes int,
	descriptor ManifestDescriptor,
) bool {
	if manifest == nil || !descriptor.valid() || rawBytes <= 0 ||
		page.Segment.Index >= descriptor.SegmentCount {
		return false
	}
	nextTargets := manifest.targetCount + uint64(page.Segment.TargetCount)
	nextBytes := manifest.encodedBytes + uint64(rawBytes)
	nextSegments64 := uint64(len(manifest.segments)) + 1
	if nextTargets > descriptor.TargetCount || nextBytes > descriptor.EncodedBytes ||
		nextSegments64 > uint64(descriptor.SegmentCount) {
		return false
	}
	nextSegments := uint32(nextSegments64)
	if nextSegments == descriptor.SegmentCount {
		if nextTargets != descriptor.TargetCount || nextBytes != descriptor.EncodedBytes {
			return false
		}
		candidate := ManifestDescriptor{
			TargetCount:  nextTargets,
			EncodedBytes: nextBytes,
			SegmentCount: nextSegments,
		}
		candidate.Root = finishManifestRoot(
			appendManifestChain(manifest.chain, page.Segment.Index, page.Segment.Digest),
			candidate,
		)
		return candidate == descriptor
	}
	return nextTargets < descriptor.TargetCount && nextBytes < descriptor.EncodedBytes
}

// StageManifestCoordinator durably begins a segmented coordinator with its
// exact descriptor and recovery deadline. Ordered pages may be appended only
// while this coordinator remains staging; commit is refused until the page set
// exactly matches the descriptor.
func (j *Journal) StageManifestCoordinator(raw []byte) (Status, error) {
	record, err := OpenManifestCoordinator(raw)
	if err != nil || record.State != CoordinatorStaging {
		return Status{}, errors.Join(ErrCorrupt, err)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if prior := j.coordinators[record.ID]; prior != nil {
		if prior.hasManifest && prior.matchesStage(raw) {
			return prior.status, nil
		}
		return Status{}, ErrJournalConflict
	}
	if manifest := j.manifests[record.ID]; manifest != nil && len(manifest.segments) != 0 {
		return Status{}, ErrJournalConflict
	}
	reserve := coordinatorControlReserve(record.State, true)
	if !j.admitsDataLocked(len(raw), reserve) {
		return Status{}, ErrTooLarge
	}
	if err := j.writeEntryLocked(
		journalManifestCoordinatorStage, byte(record.State), record.Revision, record.ID, raw,
	); err != nil {
		return Status{}, err
	}
	status := Status{Role: RoleCoordinator, ID: record.ID, Revision: record.Revision,
		CoordinatorState: record.State}
	j.coordinators[record.ID] = &journalRecord{
		status: status, stage: bytes.Clone(raw), manifest: record.Manifest, hasManifest: true,
	}
	j.manifests[record.ID] = &journalManifest{}
	j.controlReserve += reserve
	return status, nil
}

// SealManifestCoordinator writes the commit/abort decision together with the
// exact manifest descriptor. A detached or substituted page set therefore
// cannot acquire a valid coordinator decision.
func (j *Journal) SealManifestCoordinator(
	id ID,
	expected uint64,
	next CoordinatorState,
) (Status, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	record := j.coordinators[id]
	if record == nil || !record.hasManifest {
		return Status{}, ErrJournalNotFound
	}
	if next == CoordinatorCommitted && j.manifestDescriptor(id) != record.manifest {
		return Status{}, ErrJournalConflict
	}
	if record.status.Revision == expected+1 && record.status.CoordinatorState == next {
		return record.status, nil
	}
	if record.status.Revision != expected ||
		(next != CoordinatorCommitted && next != CoordinatorAborted) ||
		!record.status.CoordinatorState.CanTransitionTo(next) {
		return Status{}, ErrJournalConflict
	}
	payload, err := appendManifestDescriptor(nil, record.manifest)
	if err != nil {
		return Status{}, err
	}
	if err := j.writeEntryLocked(
		journalManifestCoordinatorSeal, byte(next), expected+1, id, payload,
	); err != nil {
		return Status{}, err
	}
	j.replaceControlReserveLocked(
		coordinatorStatusControlReserve(record.status, true),
		coordinatorControlReserve(next, true),
	)
	record.status.Revision++
	record.status.CoordinatorState = next
	return record.status, nil
}

func (j *Journal) StageTarget(raw []byte) (Status, error) {
	var scopes [MaxIntentScopes]IntentScope
	record, err := OpenTargetInto(raw, scopes[:])
	if err != nil || record.State != TargetStaged {
		return Status{}, errors.Join(ErrCorrupt, err)
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if prior := j.targets[record.ID]; prior != nil {
		if prior.matchesStage(raw) {
			return prior.status, nil
		}
		return Status{}, ErrJournalConflict
	}
	// Overlapping participants fail fast instead of waiting and forming a
	// cross-shard deadlock. Disjoint bucket intervals may prepare concurrently.
	if j.scopeConflictLocked(record.BucketBits, record.IntentScopes) {
		return Status{}, ErrJournalBusy
	}
	reserve := targetControlReserve(record.State)
	if !j.admitsDataLocked(len(raw), reserve) {
		return Status{}, ErrTooLarge
	}
	if err := j.writeEntryLocked(journalTargetStage, byte(record.State), record.Revision, record.ID, raw); err != nil {
		return Status{}, err
	}
	status := Status{Role: RoleTarget, ID: record.ID, Revision: record.Revision,
		TargetState: record.State, MutationDigest: record.MutationDigest}
	j.targets[record.ID] = &journalRecord{
		status: status, stage: bytes.Clone(raw),
		bucketBits: record.BucketBits, scopes: append([]IntentScope(nil), record.IntentScopes...),
	}
	j.controlReserve += reserve
	j.addBarrierLocked(record.ID, record.BucketBits, record.IntentScopes)
	return status, nil
}

func (j *Journal) Status(id ID) (Status, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.targets[id]
	if record == nil {
		record = j.coordinators[id]
	}
	if record == nil {
		return Status{}, false
	}
	return record.status, true
}

// Usage reports exact retained, resident manifest, and reserved control bytes.
func (j *Journal) Usage() JournalUsage {
	if j == nil {
		return JournalUsage{}
	}
	j.mu.RLock()
	defer j.mu.RUnlock()
	return JournalUsage{
		RetainedBytes:       j.retainedBytes,
		ActiveManifestBytes: j.manifestBytes,
		ControlReserveBytes: j.controlReserve,
	}
}

// CoordinatorStatus returns only the coordinator role for id. A coordinator
// shard may also be a data target for the same transaction, so protocol
// callers must not use the compatibility Status lookup when the role matters.
func (j *Journal) CoordinatorStatus(id ID) (Status, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators[id]
	if record == nil {
		return Status{}, false
	}
	return record.status, true
}

// TargetStatus returns only the target role for id. Coordinator and
// target records have independent revisions and may coexist on one shard.
func (j *Journal) TargetStatus(id ID) (Status, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.targets[id]
	if record == nil {
		return Status{}, false
	}
	return record.status, true
}

func (j *Journal) TransitionCoordinator(id ID, expected uint64, next CoordinatorState) (Status, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	record := j.coordinators[id]
	if record == nil {
		return Status{}, ErrJournalNotFound
	}
	if record.status.Revision == expected+1 && record.status.CoordinatorState == next {
		return record.status, nil
	}
	if record.hasManifest && record.status.CoordinatorState == CoordinatorStaging &&
		(next == CoordinatorCommitted || next == CoordinatorAborted) {
		return Status{}, ErrJournalConflict
	}
	if record.status.Revision != expected || !record.status.CoordinatorState.CanTransitionTo(next) {
		return Status{}, ErrJournalConflict
	}
	if err := j.writeEntryLocked(journalCoordinatorTransition, byte(next), expected+1, id, nil); err != nil {
		return Status{}, err
	}
	j.replaceControlReserveLocked(
		coordinatorStatusControlReserve(record.status, record.hasManifest),
		coordinatorControlReserve(next, record.hasManifest),
	)
	record.status.Revision++
	record.status.CoordinatorState = next
	if next == CoordinatorRetired {
		j.releaseManifestLocked(id)
	}
	return record.status, nil
}

// PulseCoordinator advances one durable logical recovery observation without
// changing the coordinator revision or decision. The immutable stage record
// supplies the maximum pulse, so no caller or wall clock can widen the lease.
func (j *Journal) PulseCoordinator(id ID, expected uint64, next uint8) (Status, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	record := j.coordinators[id]
	if record == nil {
		return Status{}, ErrJournalNotFound
	}
	limit, err := coordinatorRecoveryPulseLimit(record.stage, record.hasManifest)
	if err != nil {
		return Status{}, err
	}
	if record.status.Revision != expected ||
		record.status.CoordinatorState != CoordinatorStaging || next == 0 ||
		next > limit {
		return Status{}, ErrJournalConflict
	}
	if record.status.RecoveryPulse >= next {
		return record.status, nil
	}
	if next != record.status.RecoveryPulse+1 {
		return Status{}, ErrJournalConflict
	}
	const pulseBytes = uint64(journalEntryHeaderBytes + 4)
	if j.controlReserve < pulseBytes {
		return Status{}, ErrCorrupt
	}
	if err = j.writeEntryLocked(journalCoordinatorPulse, next, expected, id, nil); err != nil {
		return Status{}, err
	}
	j.controlReserve -= pulseBytes
	record.status.RecoveryPulse = next
	return record.status, nil
}

func coordinatorRecoveryPulseLimit(stage []byte, manifest bool) (uint8, error) {
	var deadline int64
	if manifest {
		record, err := OpenManifestCoordinator(stage)
		if err != nil {
			return 0, err
		}
		deadline = record.RecoveryDeadline
	} else {
		record, err := OpenCoordinator(stage)
		if err != nil {
			return 0, err
		}
		deadline = record.RecoveryDeadline
	}
	if deadline <= 0 || deadline > int64(MaxRecoveryPulses) {
		return 0, ErrCorrupt
	}
	return uint8(deadline), nil
}

func (j *Journal) TransitionTarget(id ID, expected uint64, next TargetState) (Status, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	record := j.targets[id]
	if record == nil {
		return Status{}, ErrJournalNotFound
	}
	if record.status.Revision == expected+1 && record.status.TargetState == next {
		return record.status, nil
	}
	if record.status.Revision != expected || !record.status.TargetState.CanTransitionTo(next) {
		return Status{}, ErrJournalConflict
	}
	if err := j.writeEntryLocked(journalTargetTransition, byte(next), expected+1, id, nil); err != nil {
		return Status{}, err
	}
	j.replaceControlReserveLocked(
		targetControlReserve(record.status.TargetState),
		targetControlReserve(next),
	)
	record.status.Revision++
	record.status.TargetState = next
	if next == TargetAborted || next == TargetReleased {
		j.removeBarrierLocked(id)
	}
	return record.status, nil
}

// AbortTarget aborts an existing staged/prepared target or durably
// installs an ABORTED tombstone for a missing initial revision. The tombstone
// fences a delayed StageTarget after recovery has chosen abort.
func (j *Journal) AbortTarget(id ID, expected uint64) (Status, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	record := j.targets[id]
	if record == nil {
		if id.IsZero() || expected != 1 {
			return Status{}, ErrJournalNotFound
		}
		if err := j.writeEntryLocked(
			journalTargetFence, byte(TargetAborted), expected+1, id, nil,
		); err != nil {
			return Status{}, err
		}
		status := Status{
			Role: RoleTarget, ID: id, Revision: expected + 1,
			TargetState: TargetAborted,
		}
		j.targets[id] = &journalRecord{status: status}
		return status, nil
	}
	if record.status.Revision == expected+1 && record.status.TargetState == TargetAborted {
		return record.status, nil
	}
	if record.status.Revision != expected ||
		!record.status.TargetState.CanTransitionTo(TargetAborted) {
		return Status{}, ErrJournalConflict
	}
	if err := j.writeEntryLocked(
		journalTargetTransition, byte(TargetAborted), expected+1, id, nil,
	); err != nil {
		return Status{}, err
	}
	j.replaceControlReserveLocked(
		targetControlReserve(record.status.TargetState),
		targetControlReserve(TargetAborted),
	)
	record.status.Revision++
	record.status.TargetState = TargetAborted
	j.removeBarrierLocked(id)
	return record.status, nil
}

// WaitNoTargetBarrier waits only for active target scopes that
// intersect access. An absent access scope is the fail-safe whole-shard form.
// Transaction commands bypass this gate so recovery can always make progress.
func (j *Journal) WaitNoTargetBarrier(
	ctx context.Context,
	bucketBits uint8,
	access []IntentScope,
) error {
	for {
		j.mu.RLock()
		if j.closed {
			j.mu.RUnlock()
			return ErrJournalClosed
		}
		if !j.scopeConflictLocked(bucketBits, access) {
			j.mu.RUnlock()
			return nil
		}
		changed := j.barrierChanged
		j.mu.RUnlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// TargetBarrierConflict is the non-blocking form used while assembling a
// distributed read cut. A caller must first hold its shard-local read gate so a
// target cannot appear between this check and fence publication.
func (j *Journal) TargetBarrierConflict(
	bucketBits uint8,
	access []IntentScope,
) (bool, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.closed {
		return false, ErrJournalClosed
	}
	return j.scopeConflictLocked(bucketBits, access), nil
}

func (j *Journal) scopeConflictLocked(bucketBits uint8, access []IntentScope) bool {
	if j.barriers == 0 {
		return false
	}
	if j.globalBarriers != 0 || len(access) == 0 || bucketBits != j.barrierBits {
		return true
	}
	for i := range access {
		position := sort.Search(len(j.barrierIndex), func(index int) bool {
			return j.barrierIndex[index].end > access[i].Start
		})
		if position < len(j.barrierIndex) && j.barrierIndex[position].start < access[i].End {
			return true
		}
	}
	return false
}

// Target returns a decoded immutable view of the stage payload. Its byte
// slices remain valid until Journal.Close and must not be modified.
func (j *Journal) Target(id ID) (TargetRecord, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.targets[id]
	if record == nil || len(record.stage) == 0 {
		return TargetRecord{}, ErrJournalNotFound
	}
	return OpenTarget(record.stage)
}

// TransactionTargetStage returns the immutable checksummed target stage bytes.
func (j *Journal) TransactionTargetStage(id ID) ([]byte, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.targets[id]
	if record == nil {
		return nil, ErrJournalNotFound
	}
	if len(record.stage) == 0 {
		return nil, nil
	}
	return record.stage, nil
}

// Coordinator returns a decoded immutable view of the coordinator stage
// payload. Target slices alias journal-owned storage and remain valid
// until Close.
func (j *Journal) Coordinator(id ID) (CoordinatorRecord, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators[id]
	if record == nil || len(record.stage) == 0 {
		return CoordinatorRecord{}, ErrJournalNotFound
	}
	return OpenCoordinator(record.stage)
}

// ManifestCoordinator returns the fixed-size segmented coordinator stage.
func (j *Journal) ManifestCoordinator(id ID) (ManifestCoordinatorRecord, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators[id]
	if record == nil || !record.hasManifest || len(record.stage) == 0 {
		return ManifestCoordinatorRecord{}, ErrJournalNotFound
	}
	return OpenManifestCoordinator(record.stage)
}

// ManifestPage decodes one persisted page into caller-owned scratch. Recovery
// can iterate [0, SegmentCount) without materializing the aggregate manifest.
func (j *Journal) ManifestPage(
	id ID,
	index uint32,
	targets []TransactionTargetRef, identities []byte,
) (ManifestPage, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators[id]
	manifest := j.manifests[id]
	if record == nil || !record.hasManifest || manifest == nil ||
		uint64(index) >= uint64(len(manifest.segments)) {
		return ManifestPage{}, ErrJournalNotFound
	}
	return OpenManifestSegment(manifest.segments[int(index)], targets, identities)
}

// CoordinatorStage returns the immutable checksummed stage bytes for id. The
// returned slice aliases journal-owned memory and remains valid until Close.
func (j *Journal) CoordinatorStage(id ID) ([]byte, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators[id]
	if record == nil {
		return nil, ErrJournalNotFound
	}
	return record.stage, nil
}

// NextCoordinator returns the smallest non-retired coordinator identity after
// the exclusive cursor. It scans the bounded active index without allocating;
// recovery is cold-path work and does not impose a sorted structure on stage
// or status hot paths.
func (j *Journal) NextCoordinator(after ID) (Status, []byte, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	var (
		selected ID
		found    bool
	)
	for id, record := range j.coordinators {
		if record.status.CoordinatorState == CoordinatorRetired ||
			slices.Compare(id[:], after[:]) <= 0 {
			continue
		}
		if !found || slices.Compare(id[:], selected[:]) < 0 {
			selected, found = id, true
		}
	}
	if !found {
		return Status{}, nil, false
	}
	record := j.coordinators[selected]
	return record.status, record.stage, true
}

func (j *Journal) Close() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.closed = true
	close(j.barrierChanged)
	return j.file.Close()
}
