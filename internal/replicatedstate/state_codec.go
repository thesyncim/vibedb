package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/requestledger"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	stateCodecFormat                  = uint16(2)
	stateHeaderBytes                  = 424
	stateTransactionHeaderBytes       = 464
	stateRequestLedgerHeaderBytes     = 504
	stateExecutionPinHeaderBytes      = 528
	stateRelationPlacementHeaderBytes = 560
	stateFenceHeaderBytes             = 624
	stateRefusalHeaderBytes           = 672
	stateExecutionSessionHeaderBytes  = 680
	stateReclaimFloorHeaderBytes      = 688
	recordChecksumLen                 = sha256.Size
	stackRecordChecksumBytes          = 1024
)

var (
	stateMagic          = [8]byte{'V', 'D', 'B', 'R', 'S', 'M', 0, 0}
	stateChecksumDomain = []byte("vibedb/replicated-state/state-checksum\x00")
)

// RecordKind identifies what produced the most recent persisted publication.
type RecordKind uint8

const (
	RecordStaticSnapshot RecordKind = 1
	RecordNormal         RecordKind = 2
	RecordConfiguration  RecordKind = 3
	RecordOwnership      RecordKind = 4
	// RecordImportedSnapshot anchors an independently bootstrapped shard at a
	// certified staged image. Its synthetic entry digest becomes the prefix for
	// every later local Raft apply.
	RecordImportedSnapshot RecordKind = 5
	// RecordSchema retires one live relation bundle after durably binding the
	// exact prepared replacement and catalog authorization.
	RecordSchema RecordKind = 6
	// RecordTransitionRefused is an ownership or schema transition whose
	// replicated preconditions no longer held when it applied. The binding is
	// unchanged; State.TransitionRefusal names the refused command.
	RecordTransitionRefused RecordKind = 7
	// RecordManifest is a metadata-only manifest step applied in place: the
	// relation bundle and its rows are unchanged, the schema generation and
	// apply contract advance, and the hidden manifest overlay row describes
	// the published manifest.
	RecordManifest RecordKind = 8
)

// State is the exact durable publication stored at the fixed state key.
type State struct {
	Binding         Binding
	Applied         uint64
	LastTerm        uint64
	LastKind        RecordKind
	LastEntryType   pb.EntryType
	LastEntryDigest [32]byte
	// DataChainDigest is the history-sensitive logical data transition chain.
	// It advances from exact changed rows and is intentionally distinct from
	// the canonical full-image digest produced at certification boundaries.
	DataChainDigest     [32]byte
	ApplyContractDigest [32]byte
	ConfState           *pb.ConfState
	ReplicaSetVersion   uint64
	BootstrapDigest     [32]byte
	// SnapshotBaseDigest binds the exact Raft snapshot certificate that most
	// recently established this state-machine base. Normal ordered applies
	// preserve it; installing a newer certified base replaces it atomically.
	SnapshotBaseDigest [32]byte
	SessionCount       uint64
	SessionSlotCount   uint64
	// SessionEpochHighWater is the greatest Raft apply index assigned by a
	// SessionOpen. It is the durable shard-wide anti-resurrection fence retained
	// after an individual session header and retry ring are reclaimed.
	SessionEpochHighWater uint64
	// AuthorityBindingCount is the bounded number of class-independent stable
	// identities whose authority survives session release.
	AuthorityBindingCount uint64
	// ExecutionSessionLapseCount counts execution-session lapse rows: one per
	// execution session that holds no pin. Lapse rows sort before session
	// rows, so the state row counts them like every other session row.
	ExecutionSessionLapseCount uint64
	// Transaction counters authenticate the complete hidden transaction image.
	// The zero tuple retains the original compact state-envelope geometry.
	TransactionControlCount  uint64
	ActiveTransactionCount   uint64
	TransactionPayloadRows   uint64
	TransactionIntentRows    uint64
	TransactionResidentBytes uint64
	// RequestLedgerRows and RequestLedgerResidentBytes authenticate every
	// request-ledger row in the hidden table. Resident bytes are exact
	// key+value bytes, independent of allocator or storage-page accounting.
	RequestLedgerRows          uint64
	RequestLedgerResidentBytes uint64
	RequestLedgerReservedBytes uint64
	RequestLedgerAckRows       uint64
	RequestLedgerAckBytes      uint64
	// Execution-pin counters authenticate both the durable lifecycle rows and
	// the active logical-scope index. Terminal tombstones remain retained to
	// fence delayed acquire commands; only the active index is reclaimed.
	ExecutionPinRecordCount   uint64
	ActiveExecutionPinCount   uint64
	ExecutionPinResidentBytes uint64
	// RelationPlacementDigest authenticates the fixed-size incremental image
	// accumulators for every placement-capable global-index relation. Zero means
	// the opened bundle exposes no such relation contract.
	RelationPlacementDigest [sha256.Size]byte
	// FenceOriginDigest binds the original command fence. FenceApplied is the
	// first apply index of the current fence, or zero for the initial fence.
	FenceOriginDigest [sha256.Size]byte
	FenceApplied      uint64
	// HistoricalFenceCount and HistoricalFenceSlots authenticate retained
	// historical fences and their retry slots. UnfencedSessionSlots counts
	// retained ResultStaleFence slots, which do not belong to a command fence.
	HistoricalFenceCount uint64
	HistoricalFenceSlots uint64
	UnfencedSessionSlots uint64
	// TransitionRefusal is the most recent ownership or schema transition
	// refused at apply. Zero means none has been refused.
	TransitionRefusal TransitionRefusal
	// CommitClock is the group's replicated commit clock: the timestamp of
	// the entry at Applied. Every applied entry advances it strictly by
	// raftmodel.NextCommitClock; it is zero only at the static bootstrap.
	CommitClock hlc.Timestamp
	// TransactionReclaimFloor is the smallest begin wall a command may carry
	// to create a transaction control. Reclaiming a retired control raises it
	// past that control's begin wall, so a delayed creation of a reclaimed
	// transaction is refused and cannot recreate its state. It only rises,
	// never exceeds the commit clock's wall by more than one, and outlives
	// every control: zero means nothing was reclaimed yet.
	TransactionReclaimFloor int64
	// ContentApplied is the index of the last entry that could have changed a
	// relation row or the schema. An image of the group taken at or after it
	// still describes the group. It depends on the log alone, never on what a
	// row holds: an entry counts by its kind and the fence and route gate it
	// met (entryStagesRows), whatever its result. A schema change refused under
	// an active transaction counts as well, so that no later copy of it can
	// apply (refuseTransitionLocked). Snapshots carry it, and a
	// split child or a restored group starts at its own image's index.
	ContentApplied uint64
}

type confStateInline4 struct {
	conf      pb.ConfState
	ids       [4]uint64
	autoLeave bool
}

type confStateInline8 struct {
	conf      pb.ConfState
	ids       [8]uint64
	autoLeave bool
}

// openConfStateCanonical decodes a deterministic pb.ConfState wire payload
// matching appendConfStateDeterministic (fields 1..4 repeated non-packed
// varint uint64 in order, field 5 optional bool varint 0 or 1, minimal
// varints, no unknown fields) with a single allocation when total <= 8 and
// zero reflection.
func openConfStateCanonical(src []byte) (*pb.ConfState, error) {
	if len(src) == 0 {
		return nil, ErrStateCorrupt
	}
	var nVoters, nLearners, nOutgoing, nNext int
	var hasAutoLeave, autoLeaveVal bool
	var prevField protowire.Number
	rem := src
	for len(rem) > 0 {
		num, typ, tn := protowire.ConsumeTag(rem)
		if tn != 1 || typ != protowire.VarintType || num < 1 || num > 5 || num < prevField {
			return nil, ErrStateCorrupt
		}
		prevField = num
		rem = rem[tn:]
		v, vn := protowire.ConsumeVarint(rem)
		if vn <= 0 || protowire.SizeVarint(v) != vn {
			return nil, ErrStateCorrupt
		}
		rem = rem[vn:]
		switch num {
		case 1:
			nVoters++
		case 2:
			nLearners++
		case 3:
			nOutgoing++
		case 4:
			nNext++
		case 5:
			if hasAutoLeave || v > 1 {
				return nil, ErrStateCorrupt
			}
			hasAutoLeave = true
			autoLeaveVal = v == 1
		}
	}
	total := nVoters + nLearners + nOutgoing + nNext
	var conf *pb.ConfState
	var slab []uint64
	if total <= 4 {
		box := new(confStateInline4)
		conf = &box.conf
		if total > 0 {
			slab = box.ids[:total]
		}
		if hasAutoLeave {
			box.autoLeave = autoLeaveVal
			conf.AutoLeave = &box.autoLeave
		}
	} else if total <= 8 {
		box := new(confStateInline8)
		conf = &box.conf
		slab = box.ids[:total]
		if hasAutoLeave {
			box.autoLeave = autoLeaveVal
			conf.AutoLeave = &box.autoLeave
		}
	} else {
		conf = new(pb.ConfState)
		slab = make([]uint64, total)
		if hasAutoLeave {
			b := autoLeaveVal
			conf.AutoLeave = &b
		}
	}
	oV, oL, oO, oN := 0, nVoters, nVoters+nLearners, nVoters+nLearners+nOutgoing
	if nVoters > 0 {
		conf.Voters = slab[oV:oL:oL]
	}
	if nLearners > 0 {
		conf.Learners = slab[oL:oO:oO]
	}
	if nOutgoing > 0 {
		conf.VotersOutgoing = slab[oO:oN:oN]
	}
	if nNext > 0 {
		conf.LearnersNext = slab[oN:total:total]
	}
	rem = src
	iV, iL, iO, iN := 0, 0, 0, 0
	for len(rem) > 0 {
		num, _, tn := protowire.ConsumeTag(rem)
		rem = rem[tn:]
		v, vn := protowire.ConsumeVarint(rem)
		rem = rem[vn:]
		switch num {
		case 1:
			conf.Voters[iV] = v
			iV++
		case 2:
			conf.Learners[iL] = v
			iL++
		case 3:
			conf.VotersOutgoing[iO] = v
			iO++
		case 4:
			conf.LearnersNext[iN] = v
			iN++
		}
	}
	return conf, nil
}

func appendConfStateDeterministic(dst []byte, cs *pb.ConfState) []byte {
	for _, v := range cs.Voters {
		dst = protowire.AppendTag(dst, 1, protowire.VarintType)
		dst = protowire.AppendVarint(dst, v)
	}
	for _, v := range cs.Learners {
		dst = protowire.AppendTag(dst, 2, protowire.VarintType)
		dst = protowire.AppendVarint(dst, v)
	}
	for _, v := range cs.VotersOutgoing {
		dst = protowire.AppendTag(dst, 3, protowire.VarintType)
		dst = protowire.AppendVarint(dst, v)
	}
	for _, v := range cs.LearnersNext {
		dst = protowire.AppendTag(dst, 4, protowire.VarintType)
		dst = protowire.AppendVarint(dst, v)
	}
	if cs.AutoLeave != nil {
		dst = protowire.AppendTag(dst, 5, protowire.VarintType)
		dst = protowire.AppendVarint(dst, protowire.EncodeBool(*cs.AutoLeave))
	}
	return dst
}

func sizeConfState(cs *pb.ConfState) int {
	n := 0
	for _, v := range cs.Voters {
		n += 1 + protowire.SizeVarint(v)
	}
	for _, v := range cs.Learners {
		n += 1 + protowire.SizeVarint(v)
	}
	for _, v := range cs.VotersOutgoing {
		n += 1 + protowire.SizeVarint(v)
	}
	for _, v := range cs.LearnersNext {
		n += 1 + protowire.SizeVarint(v)
	}
	if cs.AutoLeave != nil {
		n += 2
	}
	return n
}

// AppendState appends one strict binary State envelope. On error dst is
// unchanged. Input strings must not overlap the writable append region in
// dst's current backing array; such aliases are rejected before dst is
// modified. Aliases into an old backing array are safe when append relocates.
func AppendState(dst []byte, state State) ([]byte, error) {
	if err := validateState(state); err != nil {
		return dst, err
	}
	var confStack [256]byte
	conf := appendConfStateDeterministic(confStack[:0], state.ConfState)
	return appendStateWithConf(dst, state, conf)
}

// appendStateWithConf is the normal-apply encoder. The Machine has already
// validated and durably adopted its immutable ConfState at bootstrap or the
// last configuration entry, so repeating Changer.Restore for every ordinary
// batch adds no new correctness proof. The caller supplies the deterministic
// encoding and this function still enforces exact envelope geometry/aliasing.
func appendStateWithConf(dst []byte, state State, conf []byte) ([]byte, error) {
	if state.ConfState == nil || len(conf) != sizeConfState(state.ConfState) {
		return dst, ErrStateCorrupt
	}
	headerBytes := stateEncodingHeader(state)
	total, err := stateEncodingSize(state, len(conf))
	if err != nil {
		return dst, err
	}
	region := writableAppendRegion(dst, total)
	if byteStringOverlap(region, state.Binding.Distribution) ||
		byteStringOverlap(region, state.Binding.Shard) {
		return dst, ErrCodecAlias
	}
	start := len(dst)
	dst = appendZeroBytes(dst, total)
	frame := dst[start:]
	copy(frame[0:8], stateMagic[:])
	binary.LittleEndian.PutUint16(frame[8:10], stateCodecFormat)
	frame[10] = byte(state.LastKind)
	frame[11] = byte(state.LastEntryType)
	binary.LittleEndian.PutUint16(frame[12:14], uint16(headerBytes))
	binary.LittleEndian.PutUint32(frame[16:20], uint32(total))
	binary.LittleEndian.PutUint32(frame[20:24], uint32(total-headerBytes-recordChecksumLen))
	binary.LittleEndian.PutUint64(frame[24:32], state.Applied)
	binary.LittleEndian.PutUint64(frame[32:40], state.LastTerm)
	binary.LittleEndian.PutUint64(frame[40:48], state.ReplicaSetVersion)
	binary.LittleEndian.PutUint64(frame[48:56], state.SessionCount)
	binary.LittleEndian.PutUint64(frame[56:64], state.Binding.TopologyRecoveryEpoch)
	binary.LittleEndian.PutUint64(frame[64:72], state.Binding.AllocationGeneration)
	binary.LittleEndian.PutUint64(frame[72:80], state.Binding.ActivePolicyGeneration)
	binary.LittleEndian.PutUint64(frame[80:88], state.Binding.ProtectionEpoch)
	binary.LittleEndian.PutUint64(frame[88:96], state.Binding.OwnershipEpoch)
	binary.LittleEndian.PutUint64(frame[96:104], state.Binding.SchemaGeneration)
	binary.LittleEndian.PutUint64(frame[104:112], state.Binding.RoutingVersion)
	binary.LittleEndian.PutUint64(frame[112:120], state.Binding.RouteGeneration)
	copy(frame[120:136], state.Binding.ClusterID[:])
	copy(frame[136:152], state.Binding.ClusterIncarnation[:])
	copy(frame[152:168], state.Binding.ShardIncarnation[:])
	copy(frame[168:184], state.Binding.GroupID[:])
	copy(frame[184:216], state.LastEntryDigest[:])
	copy(frame[216:248], state.DataChainDigest[:])
	copy(frame[248:280], state.ApplyContractDigest[:])
	copy(frame[280:312], state.BootstrapDigest[:])
	copy(frame[312:344], state.SnapshotBaseDigest[:])
	binary.LittleEndian.PutUint16(frame[344:346], uint16(len(state.Binding.Distribution)))
	binary.LittleEndian.PutUint16(frame[346:348], uint16(len(state.Binding.Shard)))
	binary.LittleEndian.PutUint32(frame[348:352], uint32(len(conf)))
	binary.LittleEndian.PutUint64(frame[352:360], state.SessionSlotCount)
	binary.LittleEndian.PutUint64(frame[360:368], state.SessionEpochHighWater)
	binary.LittleEndian.PutUint64(frame[368:376], state.AuthorityBindingCount)
	copy(frame[376:384], state.Binding.OwnedRange.Start[:])
	copy(frame[384:392], state.Binding.OwnedRange.End.Point[:])
	if state.Binding.OwnedRange.End.Max {
		frame[392] = 1
	}
	binary.LittleEndian.PutUint64(frame[400:408], uint64(state.CommitClock.WallTime))
	binary.LittleEndian.PutUint32(frame[408:412], uint32(state.CommitClock.Logical))
	binary.LittleEndian.PutUint64(frame[416:424], state.ContentApplied)
	if headerBytes >= stateTransactionHeaderBytes {
		binary.LittleEndian.PutUint64(frame[424:432], state.TransactionControlCount)
		binary.LittleEndian.PutUint64(frame[432:440], state.ActiveTransactionCount)
		binary.LittleEndian.PutUint64(frame[440:448], state.TransactionPayloadRows)
		binary.LittleEndian.PutUint64(frame[448:456], state.TransactionIntentRows)
		binary.LittleEndian.PutUint64(frame[456:464], state.TransactionResidentBytes)
	}
	if headerBytes >= stateRequestLedgerHeaderBytes {
		binary.LittleEndian.PutUint64(frame[464:472], state.RequestLedgerRows)
		binary.LittleEndian.PutUint64(frame[472:480], state.RequestLedgerResidentBytes)
		binary.LittleEndian.PutUint64(frame[480:488], state.RequestLedgerReservedBytes)
		binary.LittleEndian.PutUint64(frame[488:496], state.RequestLedgerAckRows)
		binary.LittleEndian.PutUint64(frame[496:504], state.RequestLedgerAckBytes)
	}
	if headerBytes >= stateExecutionPinHeaderBytes {
		binary.LittleEndian.PutUint64(frame[504:512], state.ExecutionPinRecordCount)
		binary.LittleEndian.PutUint64(frame[512:520], state.ActiveExecutionPinCount)
		binary.LittleEndian.PutUint64(frame[520:528], state.ExecutionPinResidentBytes)
	}
	if headerBytes >= stateRelationPlacementHeaderBytes {
		copy(frame[528:560], state.RelationPlacementDigest[:])
	}
	if headerBytes >= stateFenceHeaderBytes {
		copy(frame[560:592], state.FenceOriginDigest[:])
		binary.LittleEndian.PutUint64(frame[592:600], state.FenceApplied)
		binary.LittleEndian.PutUint64(frame[600:608], state.HistoricalFenceCount)
		binary.LittleEndian.PutUint64(frame[608:616], state.HistoricalFenceSlots)
		binary.LittleEndian.PutUint64(frame[616:624], state.UnfencedSessionSlots)
	}
	if headerBytes >= stateRefusalHeaderBytes {
		binary.LittleEndian.PutUint64(frame[624:632], state.TransitionRefusal.Applied)
		binary.LittleEndian.PutUint64(frame[632:640], uint64(state.TransitionRefusal.Reason))
		copy(frame[640:672], state.TransitionRefusal.Digest[:])
	}
	if headerBytes >= stateExecutionSessionHeaderBytes {
		binary.LittleEndian.PutUint64(frame[672:680], state.ExecutionSessionLapseCount)
	}
	if headerBytes == stateReclaimFloorHeaderBytes {
		binary.LittleEndian.PutUint64(frame[680:688], uint64(state.TransactionReclaimFloor))
	}
	cursor := headerBytes
	cursor += copy(frame[cursor:], state.Binding.Distribution)
	cursor += copy(frame[cursor:], state.Binding.Shard)
	cursor += copy(frame[cursor:], conf)
	sealRecord(frame, stateChecksumDomain)
	return dst, nil
}

// OpenState strictly decodes one complete State envelope.
func OpenState(src []byte) (State, error) {
	if len(src) < stateHeaderBytes+recordChecksumLen || len(src) > MaxStateEnvelopeBytes {
		return State{}, fmt.Errorf("%w: state length", ErrStateCorrupt)
	}
	headerBytes := int(binary.LittleEndian.Uint16(src[12:14]))
	if !bytes.Equal(src[0:8], stateMagic[:]) ||
		binary.LittleEndian.Uint16(src[8:10]) != stateCodecFormat ||
		(headerBytes != stateHeaderBytes && headerBytes != stateTransactionHeaderBytes &&
			headerBytes != stateRequestLedgerHeaderBytes &&
			headerBytes != stateExecutionPinHeaderBytes &&
			headerBytes != stateRelationPlacementHeaderBytes &&
			headerBytes != stateFenceHeaderBytes &&
			headerBytes != stateRefusalHeaderBytes &&
			headerBytes != stateExecutionSessionHeaderBytes &&
			headerBytes != stateReclaimFloorHeaderBytes) ||
		binary.LittleEndian.Uint16(src[14:16]) != 0 {
		return State{}, fmt.Errorf("%w: state header", ErrStateCorrupt)
	}
	total64 := uint64(binary.LittleEndian.Uint32(src[16:20]))
	body64 := uint64(binary.LittleEndian.Uint32(src[20:24]))
	if total64 != uint64(len(src)) ||
		body64 != uint64(len(src)-headerBytes-recordChecksumLen) ||
		!verifyRecord(src, stateChecksumDomain) {
		return State{}, fmt.Errorf("%w: state size or checksum", ErrStateCorrupt)
	}
	distributionLen64 := uint64(binary.LittleEndian.Uint16(src[344:346]))
	shardLen64 := uint64(binary.LittleEndian.Uint16(src[346:348]))
	confLen64 := uint64(binary.LittleEndian.Uint32(src[348:352]))
	if distributionLen64+shardLen64+confLen64 != body64 || confLen64 == 0 ||
		distributionLen64 > uint64(len(src)) || shardLen64 > uint64(len(src)) ||
		confLen64 > uint64(len(src)) {
		return State{}, fmt.Errorf("%w: state body lengths", ErrStateCorrupt)
	}
	distributionLen, shardLen, confLen := int(distributionLen64), int(shardLen64), int(confLen64)
	var state State
	state.LastKind = RecordKind(src[10])
	state.LastEntryType = pb.EntryType(src[11])
	state.Applied = binary.LittleEndian.Uint64(src[24:32])
	state.LastTerm = binary.LittleEndian.Uint64(src[32:40])
	state.ReplicaSetVersion = binary.LittleEndian.Uint64(src[40:48])
	state.SessionCount = binary.LittleEndian.Uint64(src[48:56])
	state.Binding.TopologyRecoveryEpoch = binary.LittleEndian.Uint64(src[56:64])
	state.Binding.AllocationGeneration = binary.LittleEndian.Uint64(src[64:72])
	state.Binding.ActivePolicyGeneration = binary.LittleEndian.Uint64(src[72:80])
	state.Binding.ProtectionEpoch = binary.LittleEndian.Uint64(src[80:88])
	state.Binding.OwnershipEpoch = binary.LittleEndian.Uint64(src[88:96])
	state.Binding.SchemaGeneration = binary.LittleEndian.Uint64(src[96:104])
	state.Binding.RoutingVersion = binary.LittleEndian.Uint64(src[104:112])
	state.Binding.RouteGeneration = binary.LittleEndian.Uint64(src[112:120])
	copy(state.Binding.ClusterID[:], src[120:136])
	copy(state.Binding.ClusterIncarnation[:], src[136:152])
	copy(state.Binding.ShardIncarnation[:], src[152:168])
	copy(state.Binding.GroupID[:], src[168:184])
	copy(state.LastEntryDigest[:], src[184:216])
	copy(state.DataChainDigest[:], src[216:248])
	copy(state.ApplyContractDigest[:], src[248:280])
	copy(state.BootstrapDigest[:], src[280:312])
	copy(state.SnapshotBaseDigest[:], src[312:344])
	state.SessionSlotCount = binary.LittleEndian.Uint64(src[352:360])
	state.SessionEpochHighWater = binary.LittleEndian.Uint64(src[360:368])
	state.AuthorityBindingCount = binary.LittleEndian.Uint64(src[368:376])
	copy(state.Binding.OwnedRange.Start[:], src[376:384])
	copy(state.Binding.OwnedRange.End.Point[:], src[384:392])
	if src[392] > 1 || !allZero(src[393:400]) {
		return State{}, fmt.Errorf("%w: ownership range", ErrStateCorrupt)
	}
	state.Binding.OwnedRange.End.Max = src[392] == 1
	state.CommitClock = hlc.Timestamp{
		WallTime: int64(binary.LittleEndian.Uint64(src[400:408])),
		Logical:  int32(binary.LittleEndian.Uint32(src[408:412])),
	}
	if !allZero(src[412:416]) {
		return State{}, fmt.Errorf("%w: commit clock", ErrStateCorrupt)
	}
	state.ContentApplied = binary.LittleEndian.Uint64(src[416:424])
	if headerBytes >= stateTransactionHeaderBytes {
		state.TransactionControlCount = binary.LittleEndian.Uint64(src[424:432])
		state.ActiveTransactionCount = binary.LittleEndian.Uint64(src[432:440])
		state.TransactionPayloadRows = binary.LittleEndian.Uint64(src[440:448])
		state.TransactionIntentRows = binary.LittleEndian.Uint64(src[448:456])
		state.TransactionResidentBytes = binary.LittleEndian.Uint64(src[456:464])
		if headerBytes == stateTransactionHeaderBytes && !stateHasTransactions(state) {
			return State{}, fmt.Errorf("%w: noncanonical empty transaction extension", ErrStateCorrupt)
		}
	}
	if headerBytes >= stateRequestLedgerHeaderBytes {
		state.RequestLedgerRows = binary.LittleEndian.Uint64(src[464:472])
		state.RequestLedgerResidentBytes = binary.LittleEndian.Uint64(src[472:480])
		state.RequestLedgerReservedBytes = binary.LittleEndian.Uint64(src[480:488])
		state.RequestLedgerAckRows = binary.LittleEndian.Uint64(src[488:496])
		state.RequestLedgerAckBytes = binary.LittleEndian.Uint64(src[496:504])
		if headerBytes == stateRequestLedgerHeaderBytes && !stateHasRequestLedger(state) {
			return State{}, fmt.Errorf("%w: noncanonical empty request-ledger extension", ErrStateCorrupt)
		}
	}
	if headerBytes >= stateExecutionPinHeaderBytes {
		state.ExecutionPinRecordCount = binary.LittleEndian.Uint64(src[504:512])
		state.ActiveExecutionPinCount = binary.LittleEndian.Uint64(src[512:520])
		state.ExecutionPinResidentBytes = binary.LittleEndian.Uint64(src[520:528])
		if headerBytes == stateExecutionPinHeaderBytes && !stateHasExecutionPins(state) {
			return State{}, fmt.Errorf("%w: noncanonical empty execution-pin extension", ErrStateCorrupt)
		}
	}
	if headerBytes >= stateRelationPlacementHeaderBytes {
		copy(state.RelationPlacementDigest[:], src[528:560])
		if headerBytes == stateRelationPlacementHeaderBytes && !stateHasRelationPlacement(state) {
			return State{}, fmt.Errorf("%w: empty relation placement extension", ErrStateCorrupt)
		}
	}
	if headerBytes >= stateFenceHeaderBytes {
		copy(state.FenceOriginDigest[:], src[560:592])
		state.FenceApplied = binary.LittleEndian.Uint64(src[592:600])
		state.HistoricalFenceCount = binary.LittleEndian.Uint64(src[600:608])
		state.HistoricalFenceSlots = binary.LittleEndian.Uint64(src[608:616])
		state.UnfencedSessionSlots = binary.LittleEndian.Uint64(src[616:624])
		if headerBytes == stateFenceHeaderBytes && !stateHasFence(state) {
			return State{}, fmt.Errorf("%w: noncanonical empty fence extension", ErrStateCorrupt)
		}
	}
	if headerBytes >= stateRefusalHeaderBytes {
		state.TransitionRefusal.Applied = binary.LittleEndian.Uint64(src[624:632])
		reason := binary.LittleEndian.Uint64(src[632:640])
		if reason > uint64(maxTransitionRefusalReason) {
			return State{}, fmt.Errorf("%w: transition refusal reason", ErrStateCorrupt)
		}
		state.TransitionRefusal.Reason = TransitionRefusalReason(reason)
		copy(state.TransitionRefusal.Digest[:], src[640:672])
		if headerBytes == stateRefusalHeaderBytes && !stateHasTransitionRefusal(state) {
			return State{}, fmt.Errorf("%w: noncanonical empty refusal extension", ErrStateCorrupt)
		}
	}
	if headerBytes >= stateExecutionSessionHeaderBytes {
		state.ExecutionSessionLapseCount = binary.LittleEndian.Uint64(src[672:680])
		if headerBytes == stateExecutionSessionHeaderBytes && state.ExecutionSessionLapseCount == 0 {
			return State{}, fmt.Errorf("%w: noncanonical empty execution-session extension", ErrStateCorrupt)
		}
	}
	if headerBytes == stateReclaimFloorHeaderBytes {
		state.TransactionReclaimFloor = int64(binary.LittleEndian.Uint64(src[680:688]))
		if state.TransactionReclaimFloor <= 0 {
			return State{}, fmt.Errorf("%w: noncanonical reclaim floor extension", ErrStateCorrupt)
		}
	}
	cursor := headerBytes
	ident := string(src[cursor : cursor+distributionLen+shardLen])
	state.Binding.Distribution = ident[:distributionLen]
	state.Binding.Shard = ident[distributionLen:]
	cursor += distributionLen + shardLen
	confBytes := src[cursor : cursor+confLen]
	conf, err := openConfStateCanonical(confBytes)
	if err != nil {
		return State{}, fmt.Errorf("%w: ConfState", ErrStateCorrupt)
	}
	state.ConfState = conf
	if err := validateStateStructure(state); err != nil {
		return State{}, err
	}
	if err := raftmodel.ValidateConfState(state.ConfState, state.Applied); err != nil {
		return State{}, fmt.Errorf("%w: invalid ConfState: %v", ErrStateCorrupt, err)
	}
	if err := validateStateRecord(state); err != nil {
		return State{}, err
	}
	return state, nil
}

func validateState(state State) error {
	if err := validateStateStructure(state); err != nil {
		return err
	}
	if len(state.ConfState.ProtoReflect().GetUnknown()) != 0 {
		return fmt.Errorf("%w: unknown ConfState fields", ErrStateCorrupt)
	}
	if err := raftmodel.ValidateConfState(state.ConfState, state.Applied); err != nil {
		return fmt.Errorf("%w: invalid ConfState: %v", ErrStateCorrupt, err)
	}
	return validateStateRecord(state)
}

// validateStateStructure proves every invariant that does not depend on the
// contents of ConfState. A normal transition can reuse a previously validated,
// Machine-owned immutable ConfState at a greater applied index; membership
// validation is monotonic in that index and need not rebuild the Raft progress
// tracker for every command.
func validateStateStructure(state State) error {
	if err := state.Binding.validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrStateCorrupt, err)
	}
	if state.Applied == 0 || state.Applied == math.MaxUint64 ||
		state.LastTerm == 0 || state.LastTerm == math.MaxUint64 || state.ConfState == nil ||
		state.ReplicaSetVersion == 0 || state.ReplicaSetVersion > state.Applied ||
		state.ReplicaSetVersion == math.MaxUint64 || state.SessionCount > state.Applied-1 ||
		state.SessionSlotCount > state.Applied-1 ||
		state.SessionEpochHighWater > state.Applied ||
		state.ContentApplied == 0 || state.ContentApplied > state.Applied ||
		state.AuthorityBindingCount > state.Applied-1 ||
		state.SessionCount > MaxRetainedSessions ||
		state.AuthorityBindingCount > 2*MaxRetainedSessions ||
		state.SessionCount > state.AuthorityBindingCount ||
		state.ExecutionSessionLapseCount > state.SessionCount ||
		state.SessionSlotCount > state.SessionCount*MaxSessionRetryWindow ||
		state.DataChainDigest == ([32]byte{}) || state.ApplyContractDigest == ([32]byte{}) ||
		state.SnapshotBaseDigest == ([32]byte{}) {
		return fmt.Errorf("%w: invalid state scalar", ErrStateCorrupt)
	}
	if !validStateTransactionCounters(state) {
		return fmt.Errorf("%w: invalid transaction counters", ErrStateCorrupt)
	}
	if !validStateRequestLedgerCounters(state) {
		return fmt.Errorf("%w: invalid request-ledger counters", ErrStateCorrupt)
	}
	if !validStateExecutionPinCounters(state) {
		return fmt.Errorf("%w: invalid execution-pin counters", ErrStateCorrupt)
	}
	if !validStateFenceCounters(state) {
		return fmt.Errorf("%w: invalid fence counters", ErrStateCorrupt)
	}
	if !validStateTransitionRefusal(state) {
		return fmt.Errorf("%w: invalid transition refusal", ErrStateCorrupt)
	}
	if !validStateCommitClock(state) {
		return fmt.Errorf("%w: invalid commit clock", ErrStateCorrupt)
	}
	if state.TransactionReclaimFloor < 0 {
		return fmt.Errorf("%w: invalid reclaim floor", ErrStateCorrupt)
	}
	return nil
}

// validStateCommitClock requires a zero clock exactly at the static bootstrap
// and a strictly positive clock after any applied entry. An imported snapshot
// anchors a new group at whatever clock its certified image carries.
func validStateCommitClock(state State) bool {
	switch {
	case state.CommitClock.Logical < 0:
		return false
	case state.LastKind == RecordStaticSnapshot:
		return state.CommitClock.IsEmpty()
	case state.LastKind == RecordImportedSnapshot:
		return true
	default:
		return !state.CommitClock.IsEmpty()
	}
}

func validateStateRecord(state State) error {
	switch state.LastKind {
	case RecordStaticSnapshot:
		if state.LastEntryType != pb.EntryNormal || state.Applied != 1 ||
			state.LastTerm != 1 || state.ReplicaSetVersion != 1 || state.SessionCount != 0 ||
			state.SessionSlotCount != 0 || state.SessionEpochHighWater != 0 ||
			state.AuthorityBindingCount != 0 || state.ExecutionSessionLapseCount != 0 ||
			stateHasTransactions(state) ||
			// A successor can inherit prepaid ACKs for terminal heads. Each
			// needs at least a head, continuation and terminal. Open checks
			// the release gate, exact bytes and absence of open requests.
			state.RequestLedgerReservedBytes%(requestledger.FixedStorageKeyBytes+requestledger.AckRecordBytes) != 0 ||
			state.RequestLedgerReservedBytes/(requestledger.FixedStorageKeyBytes+requestledger.AckRecordBytes) > state.RequestLedgerRows/3 ||
			stateHasExecutionPins(state) ||
			state.LastEntryDigest != state.BootstrapDigest {
			return fmt.Errorf("%w: invalid static snapshot state", ErrStateCorrupt)
		}
	case RecordNormal:
		if state.LastEntryType != pb.EntryNormal || state.Applied <= 1 ||
			state.ReplicaSetVersion >= state.Applied {
			return fmt.Errorf("%w: normal entry type", ErrStateCorrupt)
		}
	case RecordConfiguration:
		if state.Applied <= 1 ||
			(state.LastEntryType != pb.EntryConfChange && state.LastEntryType != pb.EntryConfChangeV2) ||
			state.ReplicaSetVersion != state.Applied {
			return fmt.Errorf("%w: configuration entry type", ErrStateCorrupt)
		}
		want, err := configurationEntryDigest(raftmodel.ApplyMeta{
			Index: state.Applied, Term: state.LastTerm, Type: state.LastEntryType,
		}, state.ConfState)
		if err != nil || state.LastEntryDigest != want {
			return fmt.Errorf("%w: configuration entry digest", ErrStateCorrupt)
		}
	case RecordOwnership:
		if state.LastEntryType != pb.EntryNormal || state.Applied <= 1 ||
			state.ReplicaSetVersion >= state.Applied {
			return fmt.Errorf("%w: ownership entry type", ErrStateCorrupt)
		}
	case RecordSchema:
		if state.LastEntryType != pb.EntryNormal || state.Applied <= 1 ||
			state.ReplicaSetVersion >= state.Applied {
			return fmt.Errorf("%w: schema entry type", ErrStateCorrupt)
		}
	case RecordManifest:
		if state.LastEntryType != pb.EntryNormal || state.Applied <= 1 ||
			state.ReplicaSetVersion >= state.Applied {
			return fmt.Errorf("%w: manifest entry type", ErrStateCorrupt)
		}
	case RecordTransitionRefused:
		if state.LastEntryType != pb.EntryNormal || state.Applied <= 1 ||
			state.ReplicaSetVersion >= state.Applied ||
			state.TransitionRefusal.Applied != state.Applied {
			return fmt.Errorf("%w: refused transition entry", ErrStateCorrupt)
		}
	case RecordImportedSnapshot:
		if state.LastEntryType != pb.EntryNormal || state.Applied <= 1 ||
			state.ReplicaSetVersion >= state.Applied || state.SessionCount != 0 ||
			state.SessionSlotCount != 0 || state.SessionEpochHighWater != state.Applied ||
			state.AuthorityBindingCount != 0 || state.ExecutionSessionLapseCount != 0 ||
			state.LastEntryDigest == ([sha256.Size]byte{}) {
			return fmt.Errorf("%w: imported snapshot state", ErrStateCorrupt)
		}
	default:
		return fmt.Errorf("%w: record kind", ErrStateCorrupt)
	}
	return nil
}

func appendZeroBytes(dst []byte, n int) []byte {
	start := len(dst)
	dst = slices.Grow(dst, n)[:start+n]
	clear(dst[start:])
	return dst
}

func recordChecksum(frame, domain []byte) [sha256.Size]byte {
	payloadLen := len(frame) - recordChecksumLen
	total := len(domain) + payloadLen
	if total <= stackRecordChecksumBytes {
		var buf [stackRecordChecksumBytes]byte
		n := copy(buf[:], domain)
		copy(buf[n:], frame[:payloadLen])
		return sha256.Sum256(buf[:total])
	}
	h := sha256.New()
	_, _ = h.Write(domain)
	_, _ = h.Write(frame[:payloadLen])
	var digest [sha256.Size]byte
	_ = h.Sum(digest[:0])
	return digest
}

func sealRecord(frame, domain []byte) {
	digest := recordChecksum(frame, domain)
	copy(frame[len(frame)-recordChecksumLen:], digest[:])
}

func verifyRecord(frame, domain []byte) bool {
	if len(frame) < recordChecksumLen {
		return false
	}
	want := recordChecksum(frame, domain)
	return bytes.Equal(want[:], frame[len(frame)-recordChecksumLen:])
}

func allZero(src []byte) bool {
	i := 0
	for ; i+8 <= len(src); i += 8 {
		if binary.LittleEndian.Uint64(src[i:]) != 0 {
			return false
		}
	}
	for ; i < len(src); i++ {
		if src[i] != 0 {
			return false
		}
	}
	return true
}

func cloneConfState(state *pb.ConfState) *pb.ConfState {
	return raftmodel.CloneConfState(state)
}

func equalStatePublication(state State, applied uint64, digest [32]byte, conf *pb.ConfState, version uint64) bool {
	return state.Applied == applied && state.DataChainDigest == digest &&
		state.ReplicaSetVersion == version && raftmodel.EqualConfState(state.ConfState, conf)
}

func cloneState(state State) State {
	state.ConfState = cloneConfState(state.ConfState)
	return state
}

func equalState(left, right State) bool {
	return left.Binding == right.Binding && left.Applied == right.Applied &&
		left.LastTerm == right.LastTerm && left.LastKind == right.LastKind &&
		left.LastEntryType == right.LastEntryType &&
		left.LastEntryDigest == right.LastEntryDigest &&
		left.DataChainDigest == right.DataChainDigest &&
		left.ApplyContractDigest == right.ApplyContractDigest &&
		left.ReplicaSetVersion == right.ReplicaSetVersion &&
		left.BootstrapDigest == right.BootstrapDigest &&
		left.SnapshotBaseDigest == right.SnapshotBaseDigest &&
		left.SessionCount == right.SessionCount &&
		left.SessionSlotCount == right.SessionSlotCount &&
		left.SessionEpochHighWater == right.SessionEpochHighWater &&
		left.AuthorityBindingCount == right.AuthorityBindingCount &&
		left.ExecutionSessionLapseCount == right.ExecutionSessionLapseCount &&
		left.TransactionControlCount == right.TransactionControlCount &&
		left.ActiveTransactionCount == right.ActiveTransactionCount &&
		left.TransactionPayloadRows == right.TransactionPayloadRows &&
		left.TransactionIntentRows == right.TransactionIntentRows &&
		left.TransactionResidentBytes == right.TransactionResidentBytes &&
		left.RequestLedgerRows == right.RequestLedgerRows &&
		left.RequestLedgerResidentBytes == right.RequestLedgerResidentBytes &&
		left.RequestLedgerReservedBytes == right.RequestLedgerReservedBytes &&
		left.RequestLedgerAckRows == right.RequestLedgerAckRows &&
		left.RequestLedgerAckBytes == right.RequestLedgerAckBytes &&
		left.ExecutionPinRecordCount == right.ExecutionPinRecordCount &&
		left.ActiveExecutionPinCount == right.ActiveExecutionPinCount &&
		left.ExecutionPinResidentBytes == right.ExecutionPinResidentBytes &&
		left.RelationPlacementDigest == right.RelationPlacementDigest &&
		left.FenceOriginDigest == right.FenceOriginDigest &&
		left.FenceApplied == right.FenceApplied &&
		left.HistoricalFenceCount == right.HistoricalFenceCount &&
		left.HistoricalFenceSlots == right.HistoricalFenceSlots &&
		left.UnfencedSessionSlots == right.UnfencedSessionSlots &&
		left.TransitionRefusal == right.TransitionRefusal &&
		left.CommitClock == right.CommitClock &&
		left.TransactionReclaimFloor == right.TransactionReclaimFloor &&
		left.ContentApplied == right.ContentApplied &&
		raftmodel.EqualConfState(left.ConfState, right.ConfState)
}

func stateHasTransitionRefusal(state State) bool {
	return state.TransitionRefusal != (TransitionRefusal{})
}

func validStateTransitionRefusal(state State) bool {
	refusal := state.TransitionRefusal
	if !stateHasTransitionRefusal(state) {
		return true
	}
	return refusal.Applied > 1 && refusal.Applied <= state.Applied &&
		refusal.Reason != TransitionRefusedNone && refusal.Reason <= maxTransitionRefusalReason &&
		refusal.Digest != ([32]byte{})
}

func stateHasFence(state State) bool {
	return state.FenceOriginDigest != ([sha256.Size]byte{}) || state.FenceApplied != 0 ||
		state.HistoricalFenceCount != 0 || state.HistoricalFenceSlots != 0 ||
		state.UnfencedSessionSlots != 0
}

func validStateFenceCounters(state State) bool {
	if state.FenceApplied > state.Applied ||
		state.HistoricalFenceCount > state.HistoricalFenceSlots ||
		state.HistoricalFenceSlots > state.SessionSlotCount ||
		state.UnfencedSessionSlots > state.SessionSlotCount-state.HistoricalFenceSlots {
		return false
	}
	if state.FenceOriginDigest == ([sha256.Size]byte{}) &&
		(state.FenceApplied != 0 || state.HistoricalFenceSlots != 0) {
		return false
	}
	return state.HistoricalFenceSlots == 0 || state.FenceApplied != 0
}

func stateHasRelationPlacement(state State) bool {
	return state.RelationPlacementDigest != ([sha256.Size]byte{})
}

func stateHasRequestLedger(state State) bool {
	return state.RequestLedgerRows != 0 || state.RequestLedgerResidentBytes != 0 ||
		state.RequestLedgerReservedBytes != 0 || state.RequestLedgerAckRows != 0 ||
		state.RequestLedgerAckBytes != 0
}

func validStateRequestLedgerCounters(state State) bool {
	if !stateHasRequestLedger(state) {
		return true
	}
	// Every row has at least the fixed 34-byte request-ledger key and a
	// checksummed value. Exact key+value accounting is verified at reopen.
	const minimumResidentBytes = uint64(34 + 4)
	if state.RequestLedgerRows == 0 || state.RequestLedgerResidentBytes == 0 ||
		state.RequestLedgerRows > math.MaxUint64/minimumResidentBytes ||
		state.RequestLedgerResidentBytes < state.RequestLedgerRows*minimumResidentBytes ||
		state.RequestLedgerResidentBytes > math.MaxUint64-state.RequestLedgerReservedBytes {
		return false
	}
	if state.RequestLedgerAckRows > state.RequestLedgerRows ||
		state.RequestLedgerAckBytes > state.RequestLedgerResidentBytes ||
		(state.RequestLedgerAckRows == 0) != (state.RequestLedgerAckBytes == 0) {
		return false
	}
	return true
}

func stateHasTransactions(state State) bool {
	return state.TransactionControlCount != 0 || state.ActiveTransactionCount != 0 ||
		state.TransactionPayloadRows != 0 || state.TransactionIntentRows != 0 ||
		state.TransactionResidentBytes != 0
}

func validStateTransactionCounters(state State) bool {
	if !stateHasTransactions(state) {
		return true
	}
	// One entry creates at most two controls (a fused coordinator begin
	// creates the coordinator and its local participant), so a group that
	// applied n entries after bootstrap holds at most 2n.
	if state.TransactionControlCount == 0 || state.TransactionControlCount > MaxRetainedTransactions ||
		(state.TransactionControlCount+1)/2 > state.Applied-1 ||
		state.ActiveTransactionCount > state.TransactionControlCount ||
		state.TransactionResidentBytes == 0 ||
		state.TransactionPayloadRows > state.TransactionResidentBytes ||
		state.TransactionIntentRows > state.TransactionResidentBytes ||
		state.TransactionPayloadRows > math.MaxUint64-state.TransactionIntentRows {
		return false
	}
	minimumControlBytes := uint64(transactionControlStorageKeyBytes +
		transactionControlHeaderBytes + recordChecksumLen)
	if state.TransactionControlCount > math.MaxUint64/minimumControlBytes ||
		state.TransactionResidentBytes < state.TransactionControlCount*minimumControlBytes {
		return false
	}
	// No upper bound: a paged target's resident bytes grow with its staged
	// pages and are bounded only by the store. The reopen scan proves the
	// counter equals the bytes it finds.
	return true
}

func stateHasExecutionPins(state State) bool {
	return state.ExecutionPinRecordCount != 0 || state.ActiveExecutionPinCount != 0 ||
		state.ExecutionPinResidentBytes != 0
}

func validStateExecutionPinCounters(state State) bool {
	if !stateHasExecutionPins(state) {
		return true
	}
	if state.ExecutionPinRecordCount == 0 ||
		state.ExecutionPinRecordCount > state.Applied-1 ||
		state.ExecutionPinRecordCount > MaxActiveExecutionPins ||
		state.ActiveExecutionPinCount != state.ExecutionPinRecordCount {
		return false
	}
	const recordResident = uint64(executionPinRecordStorageKeyBytes + executionpin.RecordBytes)
	const activeResident = uint64(executionPinActiveStorageKeyBytes + executionPinActiveValueBytes)
	if state.ExecutionPinRecordCount > math.MaxUint64/recordResident ||
		state.ActiveExecutionPinCount > math.MaxUint64/activeResident {
		return false
	}
	recordBytes := state.ExecutionPinRecordCount * recordResident
	activeBytes := state.ActiveExecutionPinCount * activeResident
	return recordBytes <= math.MaxUint64-activeBytes &&
		state.ExecutionPinResidentBytes == recordBytes+activeBytes
}

func stateSystemRowCount(state State) (uint64, bool) {
	values := [...]uint64{
		1, state.SessionCount, state.SessionSlotCount, state.AuthorityBindingCount,
		state.ExecutionSessionLapseCount,
		state.HistoricalFenceCount,
		state.TransactionControlCount, state.TransactionPayloadRows, state.TransactionIntentRows,
		state.RequestLedgerRows,
		state.ExecutionPinRecordCount, state.ActiveExecutionPinCount,
	}
	var total uint64
	for _, value := range values {
		if total > math.MaxUint64-value {
			return 0, false
		}
		total += value
	}
	return total, true
}

func equalStateExceptSnapshotBaseDigest(left, right State) bool {
	left.SnapshotBaseDigest = right.SnapshotBaseDigest
	return equalState(left, right)
}
