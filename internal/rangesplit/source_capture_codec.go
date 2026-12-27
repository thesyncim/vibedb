package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

var (
	sourceCaptureHeaderDomain = []byte("vibedb/range-split/source-capture-header\x00")
	sourceCaptureEntryDomain  = []byte("vibedb/range-split/source-capture-entry\x00")
	sourceCaptureFinishDomain = []byte("vibedb/range-split/source-capture-finish\x00")
)

const (
	// sourceCaptureFormat is the sole current-format corruption sentinel. Zero
	// selects the only grammar; every other value fails closed rather than
	// dispatching to a compatibility decoder.
	sourceCaptureFormat = uint16(0)

	sourceCaptureHeaderKind = uint8(1)
	sourceCaptureEntryKind  = uint8(2)
	sourceCaptureFinishKind = uint8(3)
	sourceCaptureHeaderKey  = uint64(0)
	sourceCaptureFinishKey  = uint64(math.MaxUint64)

	sourceCaptureEnvelopeBytes         = 16
	sourceCaptureHeaderFixedBytes      = 264
	sourceCaptureEntryFixedBytes       = 264
	sourceCaptureFinishFixedBytes      = 224
	sourceCaptureTransitionHeaderBytes = 56

	sourceCaptureBeforePresent = uint8(1 << 0)
	sourceCaptureAfterPresent  = uint8(1 << 1)
	sourceCapturePresenceMask  = sourceCaptureBeforePresent | sourceCaptureAfterPresent
)

var sourceCaptureMagic = [8]byte{'V', 'D', 'B', 'C', 'A', 'P', 0, 0}

// RecognizesSourceCaptureHeader identifies this private capture grammar for
// startup dispatch. It is not an authorization or a replacement for Begin's
// complete recipe and chain validation.
func RecognizesSourceCaptureHeader(raw []byte) bool {
	// The table length is a u32 followed by a reserved zero word.
	tableBytes := len(raw) - sourceCaptureHeaderFixedBytes
	return tableBytes > 0 && tableBytes <= replication.MaxTableBytes &&
		validSourceCaptureEnvelope(raw, sourceCaptureHeaderKind, sourceCaptureHeaderFixedBytes) &&
		binary.LittleEndian.Uint64(raw[16:24]) == uint64(tableBytes)
}

// Both record kinds start with magic[8], format[2], kind[1], reserved[1], and
// totalBytes[4]. Bytes 16:20 are the table length or transition count;
// bytes 20:24 are reserved. Header metadata occupies bytes 24:264 before the
// table. Entry metadata and all five digests occupy bytes 24:248, the
// commit clock after the entry (wall i64, logical i32, zero pad) bytes
// 248:264, before the packed transition frames.

type sourceCaptureEntry struct {
	Applied               uint64
	Term                  uint64
	BeforeOwnershipEpoch  uint64
	AfterOwnershipEpoch   uint64
	BeforeRoutingVersion  uint64
	AfterRoutingVersion   uint64
	BeforeRouteGeneration uint64
	AfterRouteGeneration  uint64
	PreviousEntryDigest   [sha256.Size]byte
	EntryDigest           [sha256.Size]byte
	BeforeDataChainDigest [sha256.Size]byte
	AfterDataChainDigest  [sha256.Size]byte
	AfterCommitClock      hlc.Timestamp
	Transitions           []TailTransition
	Digest                [sha256.Size]byte
}

func (c *SourceCapture) appendHeader(
	dst []byte,
	state replicatedstate.State,
	workspace *SourceCaptureWorkspace,
) ([]byte, ChildArtifactSourceCut, error) {
	cut := sourceCut(state)
	collection := byteview.Bytes(c.partitioner.collection)
	total := uint64(sourceCaptureHeaderFixedBytes) + uint64(len(collection))
	if cut.Applied == 0 || cut.Applied == math.MaxUint64 ||
		cut.Term == 0 || cut.Term == math.MaxUint64 ||
		state.Binding.OwnershipEpoch == 0 || state.Binding.RoutingVersion == 0 ||
		state.Binding.RouteGeneration == 0 || uint64(c.partitioner.target) == 0 ||
		cut.DataChainDigest == ([32]byte{}) || cut.BaseDigest == ([32]byte{}) ||
		cut.EntryDigest == ([32]byte{}) || len(collection) == 0 ||
		len(collection) > replication.MaxTableBytes ||
		total > math.MaxUint32 || total > uint64(math.MaxInt) {
		return dst, ChildArtifactSourceCut{}, ErrSourceCapture
	}
	digest := c.hashHeader(state, workspace)
	var frame []byte
	dst, frame = appendSourceCaptureEnvelope(dst, sourceCaptureHeaderKind, int(total))
	binary.LittleEndian.PutUint32(frame[16:20], uint32(len(collection)))
	copy(frame[24:56], c.partitioner.digest[:])
	copy(frame[56:88], c.placement[:])
	copy(frame[88:120], state.DataChainDigest[:])
	copy(frame[120:152], state.SnapshotBaseDigest[:])
	copy(frame[152:184], state.LastEntryDigest[:])
	copy(frame[184:216], digest[:])
	binary.LittleEndian.PutUint64(frame[216:224], state.Applied)
	binary.LittleEndian.PutUint64(frame[224:232], state.LastTerm)
	binary.LittleEndian.PutUint64(frame[232:240], state.Binding.OwnershipEpoch)
	binary.LittleEndian.PutUint64(frame[240:248], state.Binding.RoutingVersion)
	binary.LittleEndian.PutUint64(frame[248:256], state.Binding.RouteGeneration)
	binary.LittleEndian.PutUint64(frame[256:264], uint64(c.partitioner.target))
	copy(frame[sourceCaptureHeaderFixedBytes:], collection)
	return dst, cut, nil
}

func (c *SourceCapture) appendEntry(
	dst []byte,
	transition replicatedstate.CapturedTransition,
	workspace *SourceCaptureWorkspace,
) ([]byte, error) {
	encodedBytes, err := c.MaxEncodedBytes(transition.Bounds())
	if err != nil {
		return dst, err
	}
	workspace.resetTransitions(transition.MutationCount())
	defer workspace.releaseTransitions()
	multiRelation := c.partitioner.RelationCount() > 1
	var previousRelation replication.RelationID
	var previous []byte
	for index := 0; index < transition.MutationCount(); index++ {
		mutation := transition.Mutation(index)
		relation, relOK := c.partitioner.resolveTransitionRelation(mutation.Relation)
		if !relOK || len(mutation.Key) == 0 || len(mutation.Key) > replication.MaxMutationKeyBytes ||
			previous != nil && !relationKeyFollows(previousRelation, previous, relation, mutation.Key) ||
			mutation.Before == nil && mutation.After == nil ||
			mutation.Before != nil && (len(mutation.Before) == 0 ||
				len(mutation.Before) > replication.MaxMutationValueBytes) ||
			mutation.After != nil && (len(mutation.After) == 0 ||
				len(mutation.After) > replication.MaxMutationValueBytes) {
			return dst, ErrSourceCapture
		}
		witness, witnessErr := c.captureBeforeWitness(relation, mutation.Key, mutation.Before, workspace)
		if witnessErr != nil {
			return dst, witnessErr
		}
		workspace.transitions[index] = TailTransition{
			Relation: relation, Key: mutation.Key, BeforeWitness: witness, After: mutation.After,
		}
		previousRelation = relation
		previous = mutation.Key
	}
	record := &workspace.record
	*record = sourceCaptureEntry{
		Applied: transition.Applied, Term: transition.Term,
		BeforeOwnershipEpoch:  transition.BeforeOwnershipEpoch,
		AfterOwnershipEpoch:   transition.AfterOwnershipEpoch,
		BeforeRoutingVersion:  transition.BeforeRoutingVersion,
		AfterRoutingVersion:   transition.AfterRoutingVersion,
		BeforeRouteGeneration: transition.BeforeRouteGeneration,
		AfterRouteGeneration:  transition.AfterRouteGeneration,
		PreviousEntryDigest:   transition.PreviousEntryDigest,
		EntryDigest:           transition.EntryDigest,
		BeforeDataChainDigest: transition.BeforeDataChainDigest,
		AfterDataChainDigest:  transition.AfterDataChainDigest,
		AfterCommitClock:      transition.AfterCommitClock,
		Transitions:           workspace.transitions,
	}
	digest := c.hashEntry(record, workspace)
	var frame []byte
	dst, frame = appendSourceCaptureEnvelope(dst, sourceCaptureEntryKind, encodedBytes)
	binary.LittleEndian.PutUint32(frame[16:20], uint32(transition.MutationCount()))
	values := [...]uint64{
		transition.Applied, transition.Term,
		transition.BeforeOwnershipEpoch, transition.AfterOwnershipEpoch,
		transition.BeforeRoutingVersion, transition.AfterRoutingVersion,
		transition.BeforeRouteGeneration, transition.AfterRouteGeneration,
	}
	for index, value := range values {
		start := 24 + index*8
		binary.LittleEndian.PutUint64(frame[start:start+8], value)
	}
	for index, value := range [][32]byte{
		transition.PreviousEntryDigest, transition.EntryDigest,
		transition.BeforeDataChainDigest, transition.AfterDataChainDigest, digest,
	} {
		start := 88 + index*sha256.Size
		copy(frame[start:start+sha256.Size], value[:])
	}
	binary.LittleEndian.PutUint64(frame[248:256], uint64(transition.AfterCommitClock.WallTime))
	binary.LittleEndian.PutUint32(frame[256:260], uint32(transition.AfterCommitClock.Logical))
	cursor := sourceCaptureEntryFixedBytes
	for index := 0; index < transition.MutationCount(); index++ {
		mutation := &workspace.transitions[index]
		header := frame[cursor : cursor+sourceCaptureTransitionHeaderBytes]
		// Single-relation captures keep the relation word reserved.
		var relation replication.RelationID
		if multiRelation {
			relation = mutation.Relation
		}
		putWitnessedRowHeader(header, relation, len(mutation.Key), len(mutation.After), &mutation.BeforeWitness, mutation.After != nil)
		cursor += sourceCaptureTransitionHeaderBytes
		copy(frame[cursor:], mutation.Key)
		cursor += len(mutation.Key)
		copy(frame[cursor:], mutation.After)
		cursor += len(mutation.After)
	}
	if cursor != len(frame) {
		panic("rangesplit: source capture size invariant")
	}
	return dst, nil
}

// Decoded transitions borrow the input until the next use. Encoding borrows
// the caller's mutations only for the duration of appendEntry.
func (workspace *SourceCaptureWorkspace) resetTransitions(count int) {
	workspace.releaseTransitions()
	if cap(workspace.transitions) < count {
		workspace.transitions = make([]TailTransition, count)
	} else {
		workspace.transitions = workspace.transitions[:count]
	}
}

func (workspace *SourceCaptureWorkspace) releaseTransitions() {
	clear(workspace.transitions)
	workspace.transitions = workspace.transitions[:0]
	workspace.record.Transitions = nil
}

func (c *SourceCapture) captureBeforeWitness(
	relation replication.RelationID,
	key []byte,
	document []byte,
	workspace *SourceCaptureWorkspace,
) (TailBeforeWitness, error) {
	if document == nil {
		return TailBeforeWitness{}, nil
	}
	point, err := c.partitioner.RelationPoint(relation, key, document, &workspace.document)
	if err != nil || len(document) == 0 || len(document) > replication.MaxMutationValueBytes {
		return TailBeforeWitness{}, errors.Join(ErrSourceCapture, err)
	}
	if c.partitioner.childFor(point) < 0 {
		return TailBeforeWitness{}, ErrSourceCapture
	}
	digest := sha256.Sum256(document)
	if digest == ([sha256.Size]byte{}) {
		return TailBeforeWitness{}, ErrSourceCapture
	}
	return TailBeforeWitness{
		Present: true, Point: point, DocumentBytes: uint32(len(document)),
		Digest: digest,
	}, nil
}

func (c *SourceCapture) decodeHeader(
	raw []byte,
	workspace *SourceCaptureWorkspace,
) (ChildArtifactSourceCut, sourceCapturePublication, error) {
	if !RecognizesSourceCaptureHeader(raw) {
		return ChildArtifactSourceCut{}, sourceCapturePublication{}, ErrSourceCapture
	}
	collection := raw[sourceCaptureHeaderFixedBytes:len(raw):len(raw)]
	if !bytes.Equal(collection, byteview.Bytes(c.partitioner.collection)) {
		return ChildArtifactSourceCut{}, sourceCapturePublication{}, ErrSourceCapture
	}
	var plan, placement, dataChain, base, entry, digest [sha256.Size]byte
	copy(plan[:], raw[24:56])
	copy(placement[:], raw[56:88])
	copy(dataChain[:], raw[88:120])
	copy(base[:], raw[120:152])
	copy(entry[:], raw[152:184])
	copy(digest[:], raw[184:216])
	if plan != c.partitioner.digest || placement != c.placement ||
		binary.LittleEndian.Uint64(raw[256:264]) != uint64(c.partitioner.target) {
		return ChildArtifactSourceCut{}, sourceCapturePublication{}, ErrSourceCapture
	}
	publication := sourceCapturePublication{
		applied:         binary.LittleEndian.Uint64(raw[216:224]),
		term:            binary.LittleEndian.Uint64(raw[224:232]),
		ownershipEpoch:  binary.LittleEndian.Uint64(raw[232:240]),
		routingVersion:  binary.LittleEndian.Uint64(raw[240:248]),
		routeGeneration: binary.LittleEndian.Uint64(raw[248:256]),
		entryDigest:     entry,
		dataChainDigest: dataChain,
	}
	if (TailSourceCoordinates{OwnershipEpoch: publication.ownershipEpoch, RoutingVersion: publication.routingVersion, RouteGeneration: publication.routeGeneration}) != c.partitioner.initialCoordinates(publication.routeGeneration) {
		return ChildArtifactSourceCut{}, sourceCapturePublication{}, ErrSourceCapture
	}
	if publication.applied == 0 || publication.applied == math.MaxUint64 ||
		publication.term == 0 || publication.term == math.MaxUint64 ||
		publication.ownershipEpoch == 0 || publication.routingVersion == 0 ||
		publication.routeGeneration == 0 || dataChain == ([sha256.Size]byte{}) ||
		base == ([sha256.Size]byte{}) || entry == ([sha256.Size]byte{}) {
		return ChildArtifactSourceCut{}, sourceCapturePublication{}, ErrSourceCapture
	}
	state := replicatedstate.State{
		Applied: publication.applied, LastTerm: publication.term,
		LastEntryDigest: entry, DataChainDigest: dataChain, SnapshotBaseDigest: base,
		Binding: replicatedstate.Binding{
			OwnershipEpoch:  publication.ownershipEpoch,
			RoutingVersion:  publication.routingVersion,
			RouteGeneration: publication.routeGeneration,
		},
	}
	if digest != c.hashHeader(state, workspace) {
		return ChildArtifactSourceCut{}, sourceCapturePublication{}, ErrSourceCapture
	}
	return sourceCut(state), publication, nil
}

func (c *SourceCapture) decodeEntry(
	raw []byte,
	workspace *SourceCaptureWorkspace,
) (sourceCaptureEntry, error) {
	if !validSourceCaptureEnvelope(raw, sourceCaptureEntryKind, sourceCaptureEntryFixedBytes) ||
		binary.LittleEndian.Uint32(raw[20:24]) != 0 {
		return sourceCaptureEntry{}, ErrSourceCapture
	}
	transitionCount := uint64(binary.LittleEndian.Uint32(raw[16:20]))
	if transitionCount > c.maxTransitions() {
		return sourceCaptureEntry{}, ErrSourceCapture
	}
	maximumBytes := uint64(sourceCaptureEntryFixedBytes) +
		transitionCount*sourceCaptureTransitionHeaderBytes + replication.MaxCommandBytes
	if uint64(len(raw)) > maximumBytes {
		return sourceCaptureEntry{}, ErrSourceCapture
	}
	record := &workspace.record
	*record = sourceCaptureEntry{
		Applied:               binary.LittleEndian.Uint64(raw[24:32]),
		Term:                  binary.LittleEndian.Uint64(raw[32:40]),
		BeforeOwnershipEpoch:  binary.LittleEndian.Uint64(raw[40:48]),
		AfterOwnershipEpoch:   binary.LittleEndian.Uint64(raw[48:56]),
		BeforeRoutingVersion:  binary.LittleEndian.Uint64(raw[56:64]),
		AfterRoutingVersion:   binary.LittleEndian.Uint64(raw[64:72]),
		BeforeRouteGeneration: binary.LittleEndian.Uint64(raw[72:80]),
		AfterRouteGeneration:  binary.LittleEndian.Uint64(raw[80:88]),
	}
	for index, target := range [...]*[sha256.Size]byte{
		&record.PreviousEntryDigest,
		&record.EntryDigest,
		&record.BeforeDataChainDigest,
		&record.AfterDataChainDigest,
		&record.Digest,
	} {
		start := 88 + index*sha256.Size
		copy(target[:], raw[start:start+sha256.Size])
	}
	record.AfterCommitClock = hlc.Timestamp{
		WallTime: int64(binary.LittleEndian.Uint64(raw[248:256])),
		Logical:  int32(binary.LittleEndian.Uint32(raw[256:260])),
	}
	if !allChildArtifactZero(raw[260:264]) {
		return sourceCaptureEntry{}, ErrSourceCapture
	}
	count := int(transitionCount)
	workspace.resetTransitions(count)
	cursor := sourceCaptureEntryFixedBytes
	multiRelation := c.partitioner.RelationCount() > 1
	var previousRelation replication.RelationID
	var previous []byte
	for index := 0; index < count; index++ {
		if len(raw)-cursor < sourceCaptureTransitionHeaderBytes {
			return sourceCaptureEntry{}, ErrSourceCapture
		}
		header := raw[cursor : cursor+sourceCaptureTransitionHeaderBytes]
		flags := header[0]
		rawRelation := replication.RelationID(binary.LittleEndian.Uint16(header[2:4]))
		var relation replication.RelationID
		if multiRelation {
			if rawRelation == 0 || int(rawRelation) > c.partitioner.RelationCount() {
				return sourceCaptureEntry{}, ErrSourceCapture
			}
			relation = rawRelation
		} else {
			if rawRelation != 0 {
				return sourceCaptureEntry{}, ErrSourceCapture
			}
			relation = 1
		}
		keyBytes := uint64(binary.LittleEndian.Uint32(header[4:8]))
		afterBytes := uint64(binary.LittleEndian.Uint32(header[12:16]))
		afterPresent := flags&sourceCaptureAfterPresent != 0
		before := beforeWitnessFromHeader(header)
		if flags == 0 || flags&^sourceCapturePresenceMask != 0 || header[1] != 0 ||
			keyBytes == 0 || keyBytes > replication.MaxMutationKeyBytes ||
			afterPresent != (afterBytes != 0) || afterBytes > replication.MaxMutationValueBytes ||
			!before.valid() || before.Present && c.partitioner.childFor(before.Point) < 0 {
			return sourceCaptureEntry{}, ErrSourceCapture
		}
		payloadBytes := keyBytes + afterBytes
		cursor += sourceCaptureTransitionHeaderBytes
		if payloadBytes > uint64(len(raw)-cursor) {
			return sourceCaptureEntry{}, ErrSourceCapture
		}
		keyEnd := cursor + int(keyBytes)
		afterEnd := keyEnd + int(afterBytes)
		key := raw[cursor:keyEnd:keyEnd]
		var after []byte
		if afterPresent {
			after = raw[keyEnd:afterEnd:afterEnd]
		}
		relProfile, relOK := c.partitioner.Relation(relation)
		if !relOK ||
			previous != nil && !relationKeyFollows(previousRelation, previous, relation, key) ||
			after != nil && relProfile.Kind == replicatedstate.RelationJSON && vibejson.Validate(after) != nil {
			return sourceCaptureEntry{}, ErrSourceCapture
		}
		workspace.transitions[index] = TailTransition{
			Relation: relation, Key: key, BeforeWitness: before, After: after,
		}
		previousRelation = relation
		previous = key
		cursor = afterEnd
	}
	if cursor != len(raw) {
		return sourceCaptureEntry{}, ErrSourceCapture
	}
	record.Transitions = workspace.transitions[:count:count]
	if !validSourceCaptureEntry(record) || c.hashEntry(record, workspace) != record.Digest {
		return sourceCaptureEntry{}, ErrSourceCapture
	}
	return *record, nil
}

func appendSourceCaptureEnvelope(dst []byte, kind uint8, total int) ([]byte, []byte) {
	start := len(dst)
	dst = slices.Grow(dst, total)
	dst = dst[:start+total]
	frame := dst[start:]
	clear(frame)
	copy(frame[0:8], sourceCaptureMagic[:])
	binary.LittleEndian.PutUint16(frame[8:10], sourceCaptureFormat)
	frame[10] = kind
	binary.LittleEndian.PutUint32(frame[12:16], uint32(total))
	return dst, frame
}

func validSourceCaptureEnvelope(raw []byte, kind uint8, fixed int) bool {
	return len(raw) >= sourceCaptureEnvelopeBytes && len(raw) >= fixed &&
		[8]byte(raw[:8]) == sourceCaptureMagic &&
		binary.LittleEndian.Uint16(raw[8:10]) == sourceCaptureFormat &&
		binary.LittleEndian.Uint16(raw[10:12]) == uint16(kind) &&
		uint64(binary.LittleEndian.Uint32(raw[12:16])) == uint64(len(raw))
}

func (c *SourceCapture) hashHeader(
	state replicatedstate.State,
	workspace *SourceCaptureWorkspace,
) [32]byte {
	h := captureHasher(workspace)
	_, _ = h.Write(sourceCaptureHeaderDomain)
	_, _ = h.Write(c.partitioner.digest[:])
	_, _ = h.Write(c.placement[:])
	hashTailFrame(h, &workspace.size, byteview.Bytes(c.partitioner.collection))
	fixed := workspace.fixed[:0]
	fixed = append(fixed, state.DataChainDigest[:]...)
	fixed = append(fixed, state.SnapshotBaseDigest[:]...)
	fixed = append(fixed, state.LastEntryDigest[:]...)
	fixed = binary.LittleEndian.AppendUint64(fixed, state.Applied)
	fixed = binary.LittleEndian.AppendUint64(fixed, state.LastTerm)
	fixed = binary.LittleEndian.AppendUint64(fixed, state.Binding.OwnershipEpoch)
	fixed = binary.LittleEndian.AppendUint64(fixed, state.Binding.RoutingVersion)
	fixed = binary.LittleEndian.AppendUint64(fixed, state.Binding.RouteGeneration)
	fixed = binary.LittleEndian.AppendUint64(fixed, uint64(c.partitioner.target))
	_, _ = h.Write(fixed)
	_ = h.Sum(workspace.digest[:0])
	return workspace.digest
}

func (c *SourceCapture) hashEntry(
	record *sourceCaptureEntry,
	workspace *SourceCaptureWorkspace,
) [32]byte {
	h := captureHasher(workspace)
	_, _ = h.Write(sourceCaptureEntryDomain)
	_, _ = h.Write(c.partitioner.digest[:])
	_, _ = h.Write(c.placement[:])
	fixed := workspace.fixed[:0]
	for _, value := range []uint64{
		record.Applied, record.Term,
		record.BeforeOwnershipEpoch, record.AfterOwnershipEpoch,
		record.BeforeRoutingVersion, record.AfterRoutingVersion,
		record.BeforeRouteGeneration, record.AfterRouteGeneration,
		uint64(len(record.Transitions)),
	} {
		fixed = binary.LittleEndian.AppendUint64(fixed, value)
	}
	_, _ = h.Write(fixed)
	_, _ = h.Write(record.PreviousEntryDigest[:])
	_, _ = h.Write(record.EntryDigest[:])
	_, _ = h.Write(record.BeforeDataChainDigest[:])
	_, _ = h.Write(record.AfterDataChainDigest[:])
	clock := binary.LittleEndian.AppendUint64(workspace.fixed[:0], uint64(record.AfterCommitClock.WallTime))
	clock = binary.LittleEndian.AppendUint32(clock, uint32(record.AfterCommitClock.Logical))
	_, _ = h.Write(clock)
	multiRelation := c.partitioner.RelationCount() > 1
	for index := range record.Transitions {
		transition := &record.Transitions[index]
		if multiRelation {
			binary.LittleEndian.PutUint16(workspace.size[:2], uint16(transition.Relation))
			_, _ = h.Write(workspace.size[:2])
		}
		hashTailFrame(h, &workspace.size, transition.Key)
		hashBeforeWitness(h, &workspace.fixed, transition.BeforeWitness)
		hashOptionalCaptureFrame(h, &workspace.size, transition.After)
	}
	_ = h.Sum(workspace.digest[:0])
	return workspace.digest
}

func (c *SourceCapture) appendFinish(
	dst []byte,
	publication sourceCapturePublication,
	workspace *SourceCaptureWorkspace,
) []byte {
	digest := c.hashFinish(publication, workspace)
	var frame []byte
	dst, frame = appendSourceCaptureEnvelope(dst, sourceCaptureFinishKind, sourceCaptureFinishFixedBytes)
	copy(frame[24:56], c.partitioner.digest[:])
	copy(frame[56:88], c.placement[:])
	copy(frame[88:120], publication.dataChainDigest[:])
	copy(frame[120:152], publication.entryDigest[:])
	copy(frame[152:184], digest[:])
	binary.LittleEndian.PutUint64(frame[184:192], publication.applied)
	binary.LittleEndian.PutUint64(frame[192:200], publication.term)
	binary.LittleEndian.PutUint64(frame[200:208], publication.ownershipEpoch)
	binary.LittleEndian.PutUint64(frame[208:216], publication.routingVersion)
	binary.LittleEndian.PutUint64(frame[216:224], publication.routeGeneration)
	return dst
}

func (c *SourceCapture) decodeFinish(
	raw []byte,
	publication sourceCapturePublication,
	workspace *SourceCaptureWorkspace,
) error {
	if !validSourceCaptureEnvelope(raw, sourceCaptureFinishKind, sourceCaptureFinishFixedBytes) ||
		len(raw) != sourceCaptureFinishFixedBytes ||
		binary.LittleEndian.Uint64(raw[16:24]) != 0 {
		return ErrSourceCapture
	}
	var plan, placement, dataChain, entry, digest [sha256.Size]byte
	copy(plan[:], raw[24:56])
	copy(placement[:], raw[56:88])
	copy(dataChain[:], raw[88:120])
	copy(entry[:], raw[120:152])
	copy(digest[:], raw[152:184])
	got := sourceCapturePublication{
		applied:         binary.LittleEndian.Uint64(raw[184:192]),
		term:            binary.LittleEndian.Uint64(raw[192:200]),
		ownershipEpoch:  binary.LittleEndian.Uint64(raw[200:208]),
		routingVersion:  binary.LittleEndian.Uint64(raw[208:216]),
		routeGeneration: binary.LittleEndian.Uint64(raw[216:224]),
		entryDigest:     entry,
		dataChainDigest: dataChain,
	}
	if plan != c.partitioner.digest || placement != c.placement || got != publication ||
		!c.partitioner.matchesCaptureFinish(got) || digest != c.hashFinish(got, workspace) {
		return ErrSourceCapture
	}
	return nil
}

func (c *SourceCapture) hashFinish(
	publication sourceCapturePublication,
	workspace *SourceCaptureWorkspace,
) [sha256.Size]byte {
	h := captureHasher(workspace)
	_, _ = h.Write(sourceCaptureFinishDomain)
	_, _ = h.Write(c.partitioner.digest[:])
	_, _ = h.Write(c.placement[:])
	fixed := workspace.fixed[:0]
	fixed = append(fixed, publication.dataChainDigest[:]...)
	fixed = append(fixed, publication.entryDigest[:]...)
	fixed = binary.LittleEndian.AppendUint64(fixed, publication.applied)
	fixed = binary.LittleEndian.AppendUint64(fixed, publication.term)
	fixed = binary.LittleEndian.AppendUint64(fixed, publication.ownershipEpoch)
	fixed = binary.LittleEndian.AppendUint64(fixed, publication.routingVersion)
	fixed = binary.LittleEndian.AppendUint64(fixed, publication.routeGeneration)
	_, _ = h.Write(fixed)
	_ = h.Sum(workspace.digest[:0])
	return workspace.digest
}

func hashBeforeWitness(h hash.Hash, fixed *[144]byte, witness TailBeforeWitness) {
	if !witness.Present {
		fixed[0] = 0
		_, _ = h.Write(fixed[:1])
		return
	}
	fixed[0] = 1
	copy(fixed[1:9], witness.Point[:])
	binary.LittleEndian.PutUint32(fixed[9:13], witness.DocumentBytes)
	copy(fixed[13:45], witness.Digest[:])
	_, _ = h.Write(fixed[:45])
}

func captureHasher(workspace *SourceCaptureWorkspace) hash.Hash {
	if workspace.hasher == nil {
		workspace.hasher = sha256.New()
	}
	workspace.hasher.Reset()
	return workspace.hasher
}

func hashOptionalCaptureFrame(h hash.Hash, size *[8]byte, value []byte) {
	if value == nil {
		size[0] = 0
		_, _ = h.Write(size[:1])
		return
	}
	size[0] = 1
	_, _ = h.Write(size[:1])
	hashTailFrame(h, size, value)
}

func validSourceCaptureEntry(record *sourceCaptureEntry) bool {
	return record.Applied != 0 && record.Applied != math.MaxUint64 &&
		record.Term != 0 && record.Term != math.MaxUint64 &&
		record.BeforeOwnershipEpoch != 0 && record.AfterOwnershipEpoch != 0 &&
		record.BeforeRoutingVersion != 0 && record.AfterRoutingVersion != 0 &&
		record.BeforeRouteGeneration != 0 && record.AfterRouteGeneration != 0 &&
		record.PreviousEntryDigest != ([32]byte{}) && record.EntryDigest != ([32]byte{}) &&
		record.BeforeDataChainDigest != ([32]byte{}) && record.AfterDataChainDigest != ([32]byte{}) &&
		!record.AfterCommitClock.IsEmpty() && record.AfterCommitClock.Logical >= 0
}
