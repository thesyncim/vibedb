package replication

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/splitcapture"
)

// OpenCommand validates one exact command envelope and returns a borrowed
// view. It performs no allocation on valid input.
func OpenCommand(src []byte) (CommandView, error) {
	if err := openEnvelopeHeader(src, "command", commandMagic, commandHeaderBytes, MaxCommandBytes, func(sentinel uint16) error {
		if sentinel != commandCodecSentinel {
			return unsupportedCommandSentinel(sentinel)
		}
		return nil
	}); err != nil {
		return CommandView{}, err
	}
	total := binary.LittleEndian.Uint32(src[16:20])
	bodyBytes := binary.LittleEndian.Uint32(src[20:24])
	if err := verifyEnvelopeLengths(src, commandHeaderBytes, total, bodyBytes, "command"); err != nil {
		return CommandView{}, err
	}
	kind, ok := openCommandKind(src[10])
	authorityClass := CommandAuthorityClass(src[11])
	flags := binary.LittleEndian.Uint16(src[14:16])
	if !ok || !validCommandAuthorityClass(authorityClass) ||
		(flags != 0 && !((kind == CommandMutationBatch || kind == CommandTransaction) && flags == commandFlagCompactBatches)) ||
		binary.LittleEndian.Uint16(src[246:248]) != 0 {
		return CommandView{}, semantic("command kind, flags, or reserved bytes")
	}
	if err := validateCommandAuthority(kind, authorityClass); err != nil {
		return CommandView{}, err
	}
	count := binary.LittleEndian.Uint32(src[24:28])
	relationCount := binary.LittleEndian.Uint16(src[28:30])
	inlineRelationID := RelationID(binary.LittleEndian.Uint16(src[30:32]))
	emptyRelations := count == 0 && relationCount == 0 && inlineRelationID == 0
	validNonEmptyRelations := count != 0 && uint64(count) <= MaxMutations &&
		relationCount != 0 && relationCount <= MaxRelationBatches &&
		(relationCount == 1) == (inlineRelationID != 0) &&
		inlineRelationID <= MaxRelationID
	switch kind {
	case CommandMutationBatch, CommandRetainedPrune:
		if !validNonEmptyRelations {
			return CommandView{}, semantic("mutation or relation batch count")
		}
	case CommandSessionRetire, CommandSessionRelease, CommandSessionOpen,
		CommandSessionRenew, CommandSessionRevoke:
		if !emptyRelations {
			return CommandView{}, semantic("session lifecycle command carries relation batches")
		}
	case CommandTransaction:
		if !emptyRelations && !validNonEmptyRelations {
			return CommandView{}, semantic("transaction mutation or relation batch count")
		}
	case CommandRequestLedger:
		if !emptyRelations {
			return CommandView{}, semantic("request ledger command carries relation batches")
		}
	case CommandRouteGate:
		if !emptyRelations {
			return CommandView{}, semantic("route-gate command header")
		}
	case CommandExecutionPin:
		if !IsExecutionPinAuthority(authorityClass) || !emptyRelations {
			return CommandView{}, semantic("execution-pin command header")
		}
	case CommandSplitCaptureActivate, CommandSplitCaptureRetire:
		if authorityClass != CommandAuthorityTopology || !emptyRelations {
			return CommandView{}, semantic("split capture command header")
		}
	}

	view := CommandView{kind: kind, AuthorityClass: authorityClass, compactBatches: flags == commandFlagCompactBatches}
	copy(view.ClusterID[:], src[32:48])
	copy(view.ClusterIncarnation[:], src[48:64])
	view.TopologyRecoveryEpoch = binary.LittleEndian.Uint64(src[64:72])
	copy(view.ShardIncarnation[:], src[72:88])
	copy(view.GroupID[:], src[88:104])
	view.AllocationGeneration = binary.LittleEndian.Uint64(src[104:112])
	view.ReplicaSetVersion = binary.LittleEndian.Uint64(src[112:120])
	view.ActivePolicyGeneration = binary.LittleEndian.Uint64(src[120:128])
	view.ProtectionEpoch = binary.LittleEndian.Uint64(src[128:136])
	view.OwnershipEpoch = binary.LittleEndian.Uint64(src[136:144])
	view.SchemaGeneration = binary.LittleEndian.Uint64(src[144:152])
	view.RoutingVersion = binary.LittleEndian.Uint64(src[152:160])
	view.RouteGeneration = binary.LittleEndian.Uint64(src[160:168])
	copy(view.ClientID[:], src[168:184])
	view.ClientEpoch = binary.LittleEndian.Uint64(src[184:192])
	view.ClientSequence = binary.LittleEndian.Uint64(src[192:200])
	copy(view.Fingerprint[:], src[200:232])
	copy(view.RetryHome[:], src[232:240])
	view.AckThrough = binary.LittleEndian.Uint64(src[248:256])

	bodyEnd := len(src) - envelopeChecksumBytes
	tenant, distribution, shard, cursor, err := openIdentitySlices(
		src, commandHeaderBytes, 240, -1,
		"command identity lengths", "command text identity is not valid UTF-8",
	)
	if err != nil {
		return CommandView{}, err
	}
	view.Tenant, view.Distribution, view.Shard = tenant, distribution, shard
	if err := validateCommandScalars(
		view.kind, view.ClusterID, view.ClusterIncarnation, view.ShardIncarnation,
		view.GroupID, view.ClientID, view.Fingerprint, true,
		view.TopologyRecoveryEpoch, view.AllocationGeneration, view.ReplicaSetVersion,
		view.ActivePolicyGeneration, view.ProtectionEpoch, view.OwnershipEpoch,
		view.SchemaGeneration, view.RoutingVersion, view.RouteGeneration,
		view.ClientEpoch, view.ClientSequence, view.AckThrough,
	); err != nil {
		return CommandView{}, err
	}
	payload := src[cursor:bodyEnd:bodyEnd]
	switch kind {
	case CommandMutationBatch, CommandRetainedPrune:
		if kind == CommandRetainedPrune {
			if authorityClass != CommandAuthorityTopology || len(payload) < retainedPruneProofBytes {
				return CommandView{}, semantic("retained prune proof body")
			}
			proof, proofOK := openRetainedPruneProof(payload[:retainedPruneProofBytes])
			if !proofOK || proof.BatchDigest != view.Fingerprint {
				return CommandView{}, semantic("retained prune proof")
			}
			view.retainedPrune = proof
			payload = payload[retainedPruneProofBytes:]
		}
		if view.compactBatches {
			if err := validateCompactRelationBytes(
				payload, count, relationCount, inlineRelationID,
			); err != nil {
				return CommandView{}, err
			}
		} else if err := validateRelationBytes(
			payload, count, relationCount, inlineRelationID,
		); err != nil {
			return CommandView{}, err
		}
		view.relationBytes = payload
		if kind == CommandRetainedPrune {
			view.mutationCount = count
			view.relationCount = relationCount
			view.inlineRelationID = inlineRelationID
			batches := view.RelationBatches()
			for batches.Next() {
				mutations := batches.Batch().Mutations()
				for mutations.Next() {
					mutationKind := mutations.Mutation().Kind
					if mutationKind != MutationDelete && mutationKind != MutationDeleteDigestEqual {
						return CommandView{}, semantic("retained prune carries non-delete mutation")
					}
				}
			}
		}
	case CommandSessionOpen, CommandSessionRenew, CommandSessionRevoke:
		if len(payload) != sessionLeaseBodyBytes {
			return CommandView{}, semantic("session lease body length")
		}
		view.ExpectedDeadlineUnixNano = int64(binary.LittleEndian.Uint64(payload[0:8]))
		view.NextDeadlineUnixNano = int64(binary.LittleEndian.Uint64(payload[8:16]))
		if err := validateCommandLease(
			kind, view.ExpectedDeadlineUnixNano, view.NextDeadlineUnixNano,
		); err != nil {
			return CommandView{}, err
		}
	case CommandSessionRetire, CommandSessionRelease:
		if len(payload) != 0 {
			return CommandView{}, semantic("session lifecycle body length")
		}
	case CommandTransaction:
		if len(payload) < transactionLengthBytes {
			return CommandView{}, corrupt("transaction control length")
		}
		controlBytes64 := uint64(binary.LittleEndian.Uint32(payload[:transactionLengthBytes]))
		if controlBytes64 == 0 || controlBytes64 > distributedtxn.MaxReplicatedCommandBytes ||
			controlBytes64 > uint64(len(payload)-transactionLengthBytes) {
			return CommandView{}, corrupt("transaction control overruns command body")
		}
		controlEnd := transactionLengthBytes + int(controlBytes64)
		controlBytes := payload[transactionLengthBytes:controlEnd:controlEnd]
		control, err := validatedTransactionControl(controlBytes)
		if err != nil {
			return CommandView{}, corrupt("transaction control")
		}
		if err := validateTransactionClientIdentity(
			view.ClientID, view.ClientEpoch, view.ClientSequence, view.AckThrough, control,
		); err != nil {
			return CommandView{}, err
		}
		relationBytes := payload[controlEnd:len(payload):len(payload)]
		if control.rangeChecks && count == 0 && relationCount == 0 && inlineRelationID == 0 &&
			len(relationBytes) == 0 {
			if view.compactBatches {
				return CommandView{}, semantic("compact flag on empty transaction command")
			}
			if control.mutationDigest != TransactionEmptyMutationDigest() {
				return CommandView{}, semantic("transaction mutation digest")
			}
		} else if transactionOperationCarriesRelationBatches(control.operation) {
			if count == 0 || relationCount == 0 {
				return CommandView{}, semantic("transaction prepare has no relation batches")
			}
			if view.compactBatches {
				if control.paged || control.operation != distributedtxn.ReplicatedApplySingleTarget {
					return CommandView{}, semantic("compact flag on unsupported transaction operation")
				}
				digest, digestErr := validateAndDigestCompactRelationBytes(
					relationBytes, count, relationCount, inlineRelationID,
				)
				if digestErr != nil {
					return CommandView{}, digestErr
				}
				if digest != control.mutationDigest {
					return CommandView{}, semantic("transaction mutation digest")
				}
			} else {
				if err := validateRelationBytes(
					relationBytes, count, relationCount, inlineRelationID,
				); err != nil {
					return CommandView{}, err
				}
				if !control.paged && transactionMutationDigestFromBytes(
					relationBytes, count, relationCount, inlineRelationID,
				) != control.mutationDigest {
					return CommandView{}, semantic("transaction mutation digest")
				}
			}
			view.relationBytes = relationBytes
		} else if count != 0 || relationCount != 0 || inlineRelationID != 0 || len(relationBytes) != 0 || view.compactBatches {
			return CommandView{}, semantic("transaction operation carries relation batches")
		}
		view.transactionBytes = controlBytes
		view.transactionRole = control.role
		view.transactionOp = control.operation
	case CommandRequestLedger:
		if len(payload) == 0 {
			return CommandView{}, semantic("request ledger body length")
		}
		ledger, err := requestledger.OpenCommandInto(payload, nil)
		if err != nil {
			return CommandView{}, corrupt("request ledger command")
		}
		view.requestLedgerBytes = payload
		view.requestLedgerIdentity = RequestLedgerIdentity{
			Operation: ledger.Operation, KeyDigest: ledger.KeyDigest,
			RequestDigest: ledger.RequestDigest, PlanRoot: ledger.PlanRoot,
			RangeIdentity: ledger.ExpectedRangeIdentity,
		}
	case CommandRouteGate:
		gate, gateErr := routegate.OpenCommand(payload)
		if len(payload) != routegate.CommandBytes || gateErr != nil ||
			!routeGateAuthorityMatches(authorityClass, gate.Operation) {
			return CommandView{}, semantic("route-gate command body")
		}
		view.routeGateBytes = payload
	case CommandExecutionPin:
		if len(payload) != executionpin.CommandBytes {
			return CommandView{}, semantic("execution-pin body length")
		}
		if _, err := openExecutionPinCommand(payload); err != nil {
			return CommandView{}, semantic("execution-pin command")
		}
		view.executionPinBytes = payload
	case CommandSplitCaptureActivate:
		if _, err := splitcapture.OpenCommand(payload); err != nil {
			return CommandView{}, semantic("split capture command body")
		}
		view.splitCaptureBytes = payload
	case CommandSplitCaptureRetire:
		if _, err := splitcapture.OpenRetire(payload); err != nil {
			return CommandView{}, semantic("split capture retirement body")
		}
		view.splitCaptureBytes = payload
	}
	view.raw = src[:len(src):len(src)]
	view.mutationCount = count
	view.relationCount = relationCount
	view.inlineRelationID = inlineRelationID
	return view, nil
}

func validateCompareIdentity(value []byte) bool {
	if len(value) < mutationDigestCompareBytes {
		return false
	}
	l := binary.LittleEndian.Uint64(value[:8])
	return l != 0 && l <= MaxMutationValueBytes && !allZero(value[8:mutationDigestCompareBytes])
}

func validateMutationBytes(src []byte, count uint32) error {
	cursor := 0
	for index := uint32(0); index < count; index++ {
		if len(src)-cursor < mutationHeaderBytes {
			return corrupt("mutation header overruns command body")
		}
		header := src[cursor : cursor+mutationHeaderBytes]
		kind := MutationKind(header[0])
		flags := header[1]
		timed := flags&mutationFlagTimed != 0
		returnDoc := flags&mutationFlagReturnDoc != 0
		if flags&^mutationFlagMask != 0 || timed && !kind.StoresRow() || returnDoc && !kind.CanReturnDoc() {
			return semantic("mutation reserved byte")
		}
		keyLen := int(binary.LittleEndian.Uint16(header[2:4]))
		valueLen64 := uint64(binary.LittleEndian.Uint32(header[4:8]))
		maxValueLen64 := uint64(MaxMutationValueBytes)
		switch kind {
		case MutationDelete, MutationCheckAbsent:
			maxValueLen64 = 0
		case MutationDeleteDigestEqual, MutationCheckDigestEqual:
			maxValueLen64 = mutationDigestCompareBytes
		case MutationPutDigestEqual:
			maxValueLen64 += mutationDigestCompareBytes
		}
		if timed {
			maxValueLen64 += hlc.StatementTimesBytes
		}
		if keyLen == 0 || keyLen > MaxMutationKeyBytes ||
			valueLen64 > maxValueLen64 {
			return semantic("mutation key or value length")
		}
		payload, ok := checkedAdd(uint64(keyLen), valueLen64, uint64(len(src)-cursor-mutationHeaderBytes))
		if !ok {
			return corrupt("mutation payload overruns command body")
		}
		cursor += mutationHeaderBytes
		end := cursor + int(payload)
		value := src[cursor+keyLen : end]
		if timed {
			row := len(value) - hlc.StatementTimesBytes
			if row < 0 || !(*hlc.StatementTimes)(value[row:]).Valid() {
				return semantic("mutation statement times")
			}
			value = value[:row]
		}
		switch kind {
		case MutationPutConflict:
			if _, _, ok := OpenConflictValue(value); !ok {
				return semantic("conflict mutation payload")
			}
		case MutationJSONInt64Delta:
			if !ValidJSONInt64Delta(value) {
				return semantic("JSON integer delta payload")
			}
		case MutationPut, MutationPutAbsentOrEqual, MutationPutAbsent, MutationPutPresent, MutationPutIfAbsent:
			if len(value) == 0 || len(value) > MaxMutationValueBytes {
				return semantic("put value length")
			}
		case MutationDelete, MutationCheckAbsent:
			if len(value) != 0 {
				return semantic("delete carries value bytes")
			}
		case MutationDeleteDigestEqual, MutationCheckDigestEqual:
			if len(value) != mutationDigestCompareBytes || !validateCompareIdentity(value) {
				return semantic("delete compare value identity")
			}
		case MutationPutDigestEqual:
			if len(value) <= mutationDigestCompareBytes ||
				len(value)-mutationDigestCompareBytes > MaxMutationValueBytes ||
				!validateCompareIdentity(value) {
				return semantic("put compare value identity")
			}
		default:
			return semantic("unknown mutation kind")
		}
		cursor = end
	}
	if cursor != len(src) {
		return corrupt("command body has trailing mutation bytes")
	}
	return nil
}

// relationBatchDecoder walks multi-relation framed payloads with shared
// ordering, bounds, overflow, and trailing-byte checks without allocating.
type relationBatchDecoder struct {
	src            []byte
	totalMutations uint32
	relationCount  uint16
	ordinal        uint16
	cursor         int
	mutations      uint32
	previous       RelationID
}

func newRelationBatchDecoder(
	src []byte,
	totalMutations uint32,
	relationCount uint16,
	inlineRelationID RelationID,
) (relationBatchDecoder, error) {
	if relationCount < 2 || relationCount > MaxRelationBatches || inlineRelationID != 0 {
		return relationBatchDecoder{}, semantic("relation batch count")
	}
	return relationBatchDecoder{
		src:            src,
		totalMutations: totalMutations,
		relationCount:  relationCount,
	}, nil
}

func (d *relationBatchDecoder) next() (relation RelationID, count uint32, payload []byte, done bool, err error) {
	if d.ordinal >= d.relationCount {
		if d.cursor != len(d.src) {
			return 0, 0, nil, false, corrupt("command body has trailing relation bytes")
		}
		if d.mutations != d.totalMutations {
			return 0, 0, nil, false, semantic("relation mutation count disagrees with command header")
		}
		return 0, 0, nil, true, nil
	}
	if len(d.src)-d.cursor < relationBatchHeaderBytes {
		return 0, 0, nil, false, corrupt("relation batch header overruns command body")
	}
	header := d.src[d.cursor : d.cursor+relationBatchHeaderBytes]
	relation = RelationID(binary.LittleEndian.Uint16(header[0:2]))
	batchCount := binary.LittleEndian.Uint16(header[2:4])
	payloadBytes64 := uint64(binary.LittleEndian.Uint32(header[4:8]))
	if relation == 0 || relation > MaxRelationID ||
		d.ordinal != 0 && relation <= d.previous || batchCount == 0 {
		return 0, 0, nil, false, semantic("relation batch order, identity, or mutation count")
	}
	remaining := uint64(len(d.src) - d.cursor - relationBatchHeaderBytes)
	if payloadBytes64 > remaining {
		return 0, 0, nil, false, corrupt("relation batch payload overruns command body")
	}
	d.cursor += relationBatchHeaderBytes
	end := d.cursor + int(payloadBytes64)
	payload = d.src[d.cursor:end]
	if d.mutations > uint32(MaxMutations)-uint32(batchCount) {
		return 0, 0, nil, false, semantic("mutation count")
	}
	d.mutations += uint32(batchCount)
	d.cursor = end
	d.previous = relation
	d.ordinal++
	return relation, uint32(batchCount), payload, false, nil
}

func nextValidatedCompactMutation(s *compactBatchCursorScratch) (Mutation, bool, error) {
	mv, ok, decErr := s.cursor.NextMutationInto(s.key[:0], s.val[:0], &s.times)
	if decErr != nil {
		return Mutation{}, false, corrupt("compact RMB1 row")
	}
	if !ok {
		return Mutation{}, false, nil
	}
	s.val = mv.Value
	m := Mutation{
		Kind: mv.Kind, Key: mv.Key, Value: mv.Value, ReturnDoc: mv.ReturnDoc,
		Times: mv.Times, ExpectedValueLength: mv.ExpectedValueLength, ExpectedValueDigest: mv.ExpectedValueDigest,
	}
	if err := validateMutation(m); err != nil {
		return Mutation{}, false, err
	}
	return m, true, nil
}

func validateAndDigestCompactRelationBytes(
	src []byte,
	totalMutations uint32,
	relationCount uint16,
	inlineRelationID RelationID,
) (distributedtxn.Digest, error) {
	s := compactBatchCursorScratchPool.Get()
	defer compactBatchCursorScratchPool.Put(s)
	if s.hash == nil {
		s.hash = sha256.New()
	} else {
		s.hash.Reset()
	}
	clear(s.framing[:])
	binary.LittleEndian.PutUint16(s.framing[0:2], relationCount)
	if relationCount == 1 {
		if inlineRelationID == 0 || inlineRelationID > MaxRelationID {
			return distributedtxn.Digest{}, semantic("inline relation identity")
		}
		binary.LittleEndian.PutUint16(s.framing[2:4], uint16(inlineRelationID))
	} else if relationCount < 2 || relationCount > MaxRelationBatches || inlineRelationID != 0 {
		return distributedtxn.Digest{}, semantic("relation batch count")
	}
	binary.LittleEndian.PutUint32(s.framing[4:8], totalMutations)

	hashBatch := func(rmb []byte, expectedCount uint32, writeRelHeader bool, rel RelationID) error {
		tail, err := s.cursor.Open(rmb)
		if err != nil || len(tail) != 0 {
			return corrupt("compact RMB1 frame")
		}
		if uint32(s.cursor.Rows()) != expectedCount {
			return semantic("compact RMB1 row count disagrees with command header")
		}
		if writeRelHeader {
			var rawPayload uint64
			for {
				m, ok, decErr := nextValidatedCompactMutation(s)
				if decErr != nil {
					return decErr
				}
				if !ok {
					break
				}
				var okAdd bool
				rawPayload, okAdd = checkedAdd(rawPayload, uint64(mutationHeaderBytes+len(m.Key)+mutationWireValueBytes(m)), MaxCommandBytes)
				if !okAdd {
					return ErrEnvelopeTooLarge
				}
			}
			clear(s.relationHeader[:])
			binary.LittleEndian.PutUint16(s.relationHeader[0:2], uint16(rel))
			binary.LittleEndian.PutUint16(s.relationHeader[2:4], uint16(expectedCount))
			binary.LittleEndian.PutUint32(s.relationHeader[4:8], uint32(rawPayload))
			_, _ = s.hash.Write(s.relationHeader[:])
			if _, err = s.cursor.Open(rmb); err != nil {
				return corrupt("compact RMB1 frame")
			}
		}
		var seen uint32
		for {
			m, ok, decErr := nextValidatedCompactMutation(s)
			if decErr != nil {
				return decErr
			}
			if !ok {
				break
			}
			writeMutationToDigest(s.hash, &s.mutationHeader, &s.compare, m)
			seen++
		}
		if seen != expectedCount {
			return semantic("compact RMB1 row count disagrees with decoded rows")
		}
		return nil
	}

	if err := walkRelationBytes(src, totalMutations, relationCount, inlineRelationID, func(rel RelationID, count uint32, payload []byte) error {
		return hashBatch(payload, count, relationCount > 1, rel)
	}); err != nil {
		return distributedtxn.Digest{}, err
	}
	s.hash.Sum(s.digest[:0])
	return finishTransactionMutationDigest(s.framing, s.digest), nil
}

func validateCompactMutationBytes(src []byte, expectedCount uint32) error {
	s := compactBatchCursorScratchPool.Get()
	defer compactBatchCursorScratchPool.Put(s)
	tail, err := s.cursor.Open(src)
	if err != nil || len(tail) != 0 {
		return corrupt("compact RMB1 frame")
	}
	if uint32(s.cursor.Rows()) != expectedCount {
		return semantic("compact RMB1 row count disagrees with command header")
	}
	var seen uint32
	for {
		_, ok, decErr := nextValidatedCompactMutation(s)
		if decErr != nil {
			return decErr
		}
		if !ok {
			break
		}
		seen++
	}
	if seen != expectedCount {
		return semantic("compact RMB1 row count disagrees with decoded rows")
	}
	return nil
}

func walkRelationBytes(
	src []byte,
	totalMutations uint32,
	relationCount uint16,
	inlineRelationID RelationID,
	fn func(RelationID, uint32, []byte) error,
) error {
	if relationCount == 1 {
		if inlineRelationID == 0 || inlineRelationID > MaxRelationID {
			return semantic("inline relation identity")
		}
		return fn(inlineRelationID, totalMutations, src)
	}
	dec, err := newRelationBatchDecoder(src, totalMutations, relationCount, inlineRelationID)
	if err != nil {
		return err
	}
	for {
		rel, count, payload, done, nextErr := dec.next()
		if nextErr != nil {
			return nextErr
		}
		if done {
			return nil
		}
		if err := fn(rel, count, payload); err != nil {
			return err
		}
	}
}

func validateCompactRelationBytes(src []byte, totalMutations uint32, relationCount uint16, inlineRelationID RelationID) error {
	return walkRelationBytes(src, totalMutations, relationCount, inlineRelationID, func(_ RelationID, count uint32, payload []byte) error {
		return validateCompactMutationBytes(payload, count)
	})
}

func validateRelationBytes(src []byte, totalMutations uint32, relationCount uint16, inlineRelationID RelationID) error {
	return walkRelationBytes(src, totalMutations, relationCount, inlineRelationID, func(_ RelationID, count uint32, payload []byte) error {
		return validateMutationBytes(payload, count)
	})
}
