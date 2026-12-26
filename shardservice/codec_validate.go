package shardservice

import (
	"errors"
	"sync"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/query"
)

// validSQLClock admits the absent (zero) clock or one that names both
// instants. Their order is not checked: both are wall-clock readings, and
// a clock step between them must not make a statement unservable.
func validSQLClock(clock query.Clock) bool {
	return clock == (query.Clock{}) || (clock.Transaction > 0 && clock.Statement > 0)
}

var errBadCommittedRead = errors.New("shardservice: frame carries an invalid committed read")

// validCommittedRead admits a committed read only on a single strong SQL
// SELECT: no other lane applies its intent rule.
func validCommittedRead(req *ShardRequest) bool {
	if !req.CommittedRead {
		return req.CommittedReadTransaction.IsZero() && req.CommittedReadRelation == 0
	}
	return req.CommittedReadTransaction.IsZero() == (req.CommittedReadRelation == 0) &&
		req.SQL != "" && req.ExecutionMode == ExecutionReadOnly && req.ReadPolicy == ReadStrong && req.ReadCut.IsEmpty() &&
		!req.RowBatch.present() && !req.DocumentScan.present() && !req.GlobalIndexLookup.present() &&
		!req.PrimaryKeyRead.present() && !req.mutationCapturePresent() && !req.Repartition.present() &&
		!req.Exchange.present() && req.Transaction.Operation == TransactionNone && !req.GraphRead.Present() &&
		req.ReadFenceID.IsZero() && !req.HasMinPosition
}

// validSQLCursorRequest admits a cursor step only on an ordinary read-only
// SQL statement; every other lane has its own paging or none.
func validSQLCursorRequest(req *ShardRequest) bool {
	if !req.Cursor.present() {
		return true
	}
	return req.Cursor.canonical() && req.SQL != "" && req.ExecutionMode == ExecutionReadOnly &&
		!req.RowBatch.present() && !req.DocumentScan.present() && !req.GlobalIndexLookup.present() &&
		!req.PrimaryKeyRead.present() && !req.mutationCapturePresent() && !req.Repartition.present() &&
		!req.Exchange.present() && req.Transaction.Operation == TransactionNone && !req.GraphRead.Present() &&
		req.ReadFenceID.IsZero() && !req.HasMinPosition
}

func validateTransactionRequest(tx *TransactionRequest, cacheDecodedMeta bool) error {
	if tx == nil {
		return errBadTransaction
	}
	if tx.Operation == TransactionNone {
		if !tx.ID.IsZero() || tx.Revision != 0 || tx.SegmentIndex != 0 || len(tx.Record) != 0 ||
			len(tx.ManifestSegment) != 0 {
			return errBadTransaction
		}
		return nil
	}
	if !tx.Operation.valid() {
		return errBadEnum
	}
	if tx.Operation.stages() {
		if !tx.ID.IsZero() || tx.Revision != 0 || tx.SegmentIndex != 0 || len(tx.Record) == 0 ||
			len(tx.ManifestSegment) != 0 {
			return errBadTransaction
		}
		var err error
		if tx.Operation == TransactionStageCoordinator {
			var targets [distributedtxn.MaxInlineTargets]distributedtxn.TransactionTargetRef
			_, err = distributedtxn.OpenCoordinatorInto(tx.Record, targets[:])
		} else {
			var scopes [distributedtxn.MaxIntentScopes]distributedtxn.IntentScope
			_, err = distributedtxn.OpenTargetInto(tx.Record, scopes[:])
		}
		if err != nil {
			return errors.Join(errBadTransaction, err)
		}
		return nil
	}
	if tx.Operation.stagesManifestCoordinator() {
		if !tx.ID.IsZero() || tx.Revision != 0 || tx.SegmentIndex != 0 || len(tx.Record) == 0 ||
			len(tx.ManifestSegment) == 0 {
			return errBadTransaction
		}
		record, err := distributedtxn.OpenManifestCoordinator(tx.Record)
		if err != nil {
			return errors.Join(errBadTransaction, err)
		}
		meta, err := inspectTransactionManifestFirstSegment(tx.ManifestSegment, record.Manifest)
		if err != nil {
			return errors.Join(errBadTransaction, err)
		}
		if cacheDecodedMeta {
			tx.manifestMeta = &meta
		}
		return nil
	}
	if tx.Operation.stagesManifestSegment() {
		if tx.ID.IsZero() || tx.Revision != 0 || tx.SegmentIndex != 0 || len(tx.Record) != 0 ||
			len(tx.ManifestSegment) == 0 {
			return errBadTransaction
		}
		meta, err := inspectTransactionManifestSegment(tx.ManifestSegment)
		if err != nil || meta.index == 0 {
			return errors.Join(errBadTransaction, err)
		}
		if cacheDecodedMeta {
			tx.manifestMeta = &meta
		}
		return nil
	}
	if tx.Operation.readsManifestSegment() {
		if tx.ID.IsZero() || tx.Revision != 0 || len(tx.Record) != 0 || len(tx.ManifestSegment) != 0 {
			return errBadTransaction
		}
		return nil
	}
	if tx.Operation == TransactionScanCoordinator {
		if tx.Revision != 0 || tx.SegmentIndex != 0 || len(tx.Record) != 0 || len(tx.ManifestSegment) != 0 {
			return errBadTransaction
		}
		return nil
	}
	if tx.ID.IsZero() || tx.SegmentIndex != 0 || len(tx.Record) != 0 || len(tx.ManifestSegment) != 0 {
		return errBadTransaction
	}
	lookup := tx.Operation == TransactionLookupCoordinator ||
		tx.Operation == TransactionLookupTarget || tx.Operation == TransactionReadTarget
	if (lookup && tx.Revision != 0) || (!lookup && tx.Revision == 0) {
		return errBadTransaction
	}
	return nil
}

func validateTransactionReply(tx TransactionReply) error {
	if tx.Role == TransactionRoleNone {
		if !tx.ID.IsZero() || tx.Revision != 0 ||
			tx.RecoveryExpired ||
			tx.CoordinatorState != distributedtxn.CoordinatorInvalid ||
			tx.TargetState != distributedtxn.TargetInvalid ||
			tx.RecordKind != TransactionRecordNone || tx.SegmentIndex != 0 || len(tx.Record) != 0 {
			return errBadTransaction
		}
		return nil
	}
	if tx.ID.IsZero() || tx.Revision == 0 {
		return errBadTransaction
	}
	switch tx.Role {
	case TransactionRoleCoordinator:
		if tx.CoordinatorState < distributedtxn.CoordinatorStaging ||
			tx.CoordinatorState > distributedtxn.CoordinatorRetired ||
			tx.TargetState != distributedtxn.TargetInvalid {
			return errBadTransaction
		}
		switch tx.RecordKind {
		case TransactionRecordNone:
			if tx.SegmentIndex != 0 || len(tx.Record) != 0 {
				return errBadTransaction
			}
		case TransactionRecordInlineCoordinator:
			if tx.SegmentIndex != 0 || len(tx.Record) == 0 {
				return errBadTransaction
			}
			var targets [distributedtxn.MaxInlineTargets]distributedtxn.TransactionTargetRef
			record, err := distributedtxn.OpenCoordinatorInto(tx.Record, targets[:])
			if err != nil || record.ID != tx.ID {
				return errors.Join(errBadTransaction, err)
			}
		case TransactionRecordManifestCoordinator:
			if tx.SegmentIndex != 0 || len(tx.Record) == 0 {
				return errBadTransaction
			}
			record, err := distributedtxn.OpenManifestCoordinator(tx.Record)
			if err != nil || record.ID != tx.ID {
				return errors.Join(errBadTransaction, err)
			}
		case TransactionRecordManifestSegment:
			if len(tx.Record) == 0 {
				return errBadTransaction
			}
			meta, err := inspectTransactionManifestSegment(tx.Record)
			if err != nil || meta.index != tx.SegmentIndex {
				return errors.Join(errBadTransaction, err)
			}
		default:
			return errBadTransaction
		}
	case TransactionRoleTarget:
		if tx.RecoveryExpired || tx.TargetState < distributedtxn.TargetStaged ||
			tx.TargetState > distributedtxn.TargetReleased ||
			tx.CoordinatorState != distributedtxn.CoordinatorInvalid {
			return errBadTransaction
		}
		if tx.SegmentIndex != 0 {
			return errBadTransaction
		}
		switch tx.RecordKind {
		case TransactionRecordNone:
			if len(tx.Record) != 0 {
				return errBadTransaction
			}
		case TransactionRecordTarget:
			if len(tx.Record) == 0 {
				return errBadTransaction
			}
			var scopes [distributedtxn.MaxIntentScopes]distributedtxn.IntentScope
			record, err := distributedtxn.OpenTargetInto(tx.Record, scopes[:])
			if err != nil || record.ID != tx.ID {
				return errors.Join(errBadTransaction, err)
			}
		default:
			return errBadTransaction
		}
	default:
		return errBadEnum
	}
	return nil
}

// openTransactionManifestSegment bounds all decoder scratch to one manifest
// page. The segmented lane is cold recovery/control traffic; it never sizes an
// allocation from an unauthenticated aggregate target count.
type transactionManifestScratch struct {
	targets [distributedtxn.MaxManifestPageTargets]distributedtxn.TransactionTargetRef
	// Prefix compression can reconstruct two full 255-byte identities per
	// target from one 64 KiB page. This exact one-page maximum is a scratch
	// bound, never an aggregate transaction allocation.
	identities [distributedtxn.MaxManifestPageTargets * distributedtxn.MaxShardIdentityBytes * 2]byte
}

var transactionManifestScratchPool = sync.Pool{New: func() any {
	return new(transactionManifestScratch)
}}

func borrowTransactionManifestScratch() *transactionManifestScratch {
	return transactionManifestScratchPool.Get().(*transactionManifestScratch)
}

func releaseTransactionManifestScratch(scratch *transactionManifestScratch) {
	if scratch != nil {
		transactionManifestScratchPool.Put(scratch)
	}
}

func inspectTransactionManifestSegment(raw []byte) (transactionManifestSegmentMeta, error) {
	scratch := borrowTransactionManifestScratch()
	defer releaseTransactionManifestScratch(scratch)
	page, err := distributedtxn.OpenManifestSegment(raw, scratch.targets[:], scratch.identities[:])
	if err != nil {
		return transactionManifestSegmentMeta{}, err
	}
	return transactionManifestMeta(page), nil
}

func inspectTransactionManifestFirstSegment(
	raw []byte,
	descriptor distributedtxn.ManifestDescriptor,
) (transactionManifestSegmentMeta, error) {
	reader, err := distributedtxn.NewManifestReader(descriptor)
	if err != nil {
		return transactionManifestSegmentMeta{}, err
	}
	scratch := borrowTransactionManifestScratch()
	defer releaseTransactionManifestScratch(scratch)
	page, err := reader.OpenNext(raw, scratch.targets[:], scratch.identities[:])
	if err != nil {
		return transactionManifestSegmentMeta{}, err
	}
	meta := transactionManifestMeta(page)
	if !manifestFirstPageWithinDescriptor(meta, len(raw), descriptor) {
		return transactionManifestSegmentMeta{}, distributedtxn.ErrCorrupt
	}
	if descriptor.SegmentCount == 1 {
		if err := reader.Seal(); err != nil {
			return transactionManifestSegmentMeta{}, err
		}
	}
	return meta, nil
}

func transactionManifestMeta(page distributedtxn.ManifestPage) transactionManifestSegmentMeta {
	first := page.Targets[0]
	meta := transactionManifestSegmentMeta{
		valid: true, index: page.Segment.Index,
		firstTarget:     page.Segment.FirstTarget,
		targetCount:     page.Segment.TargetCount,
		distributionLen: uint8(len(first.Distribution)), shardLen: uint8(len(first.Shard)),
		routingVersion: first.RoutingVersion, allocation: first.AllocationGeneration,
		ownershipEpoch: first.OwnershipEpoch,
	}
	copy(meta.distribution[:], first.Distribution)
	copy(meta.shard[:], first.Shard)
	return meta
}

func manifestFirstPageWithinDescriptor(
	meta transactionManifestSegmentMeta,
	rawBytes int,
	descriptor distributedtxn.ManifestDescriptor,
) bool {
	if !meta.valid || meta.index != 0 || meta.firstTarget != 0 || rawBytes <= 0 ||
		descriptor.SegmentCount == 0 || uint64(meta.targetCount) > descriptor.TargetCount ||
		uint64(rawBytes) > descriptor.EncodedBytes {
		return false
	}
	if descriptor.SegmentCount == 1 {
		return uint64(meta.targetCount) == descriptor.TargetCount &&
			uint64(rawBytes) == descriptor.EncodedBytes
	}
	return uint64(meta.targetCount) < descriptor.TargetCount &&
		uint64(rawBytes) < descriptor.EncodedBytes
}

func validGraphRead(req *ShardRequest) bool {
	return req.GraphRead.Valid() && req.ExecutionMode == ExecutionReadOnly &&
		(req.ReadPolicy == ReadStrong && req.ReadAppliedFloor == 0 ||
			req.ReadPolicy == ReadFollower && req.ReadAppliedFloor != 0) && req.ReadCut.IsEmpty() && !req.ReadAsOf &&
		req.SQL == "" && len(req.Params)+len(req.ParamTypes) == 0 && !req.PartialAggregate &&
		!req.RowBatch.present() && !req.HasMinPosition && req.BucketBits == 0 && len(req.AccessScopes) == 0 &&
		req.ReadFenceID.IsZero() && !req.GlobalIndexLookup.present() && !req.PrimaryKeyRead.present() &&
		!req.mutationCapturePresent() && !req.DocumentScan.present() && !req.Repartition.present() &&
		!req.Exchange.present() && req.Transaction.Operation == TransactionNone &&
		!req.FTSStats.present() && !req.FTSGlobalScore.present() && req.MaxRows == 1 && req.MaxResultBytes >= 128
}

func validateExchangeRequest(req *ShardRequest) error {
	if !req.Exchange.canonical() {
		return errBadExchange
	}
	if !req.Exchange.present() {
		return nil
	}
	if req.SQL != "" || len(req.Params) != 0 || len(req.ParamTypes) != 0 || req.PartialAggregate ||
		req.RowBatch.present() || req.HasMinPosition || req.MinPosition != (Position{}) ||
		req.MaxResultBytes != 0 || req.MaxRows != 0 || req.BucketBits != 0 ||
		len(req.AccessScopes) != 0 || !req.ReadFenceID.IsZero() ||
		req.GlobalIndexLookup.present() || req.PrimaryKeyRead.present() ||
		req.mutationCapturePresent() || req.DocumentScan.present() || req.Repartition.present() ||
		req.Transaction.Operation != TransactionNone {
		return errBadExchange
	}
	wantMode := ExecutionReadWrite
	if req.Exchange.Operation == ExchangePull {
		wantMode = ExecutionReadOnly
	}
	if req.ExecutionMode != wantMode {
		return errBadExchange
	}
	return nil
}

func validateRepartitionRequest(req *ShardRequest) error {
	if !req.Repartition.canonical() {
		return errBadRepartition
	}
	if !req.Repartition.present() {
		return nil
	}
	if req.SQL == "" || req.ExecutionMode != ExecutionReadOnly ||
		req.MaxRows == 0 || req.MaxResultBytes == 0 || req.RowBatch.present() ||
		req.GlobalIndexLookup.present() || req.PrimaryKeyRead.present() ||
		req.mutationCapturePresent() || req.DocumentScan.present() || req.Exchange.present() ||
		req.Transaction.Operation != TransactionNone {
		return errBadRepartition
	}
	return nil
}

// validateRequestCrossFields enforces cross-lane mutual-exclusion and mode
// rules shared by ValidateRequest and decodeRequestFields. Callers invoke
// validateExchangeRequest and validateRepartitionRequest beforehand.
func validateRequestCrossFields(req *ShardRequest) error {
	if req.MutationCapture && req.MutationImageCapture {
		return errBadMutationCapture
	}
	mutationCapture := req.mutationCapturePresent()
	if req.Transaction.Operation != TransactionNone &&
		(len(req.ParamTypes) != 0 || !req.ReadFenceID.IsZero() || req.GlobalIndexLookup.present() || req.PrimaryKeyRead.present() || mutationCapture || req.DocumentScan.present()) {
		if req.GlobalIndexLookup.present() {
			return errBadGlobalIndexLookup
		}
		return errBadTransaction
	}
	if req.GlobalIndexLookup.present() &&
		(req.SQL != "" || len(req.Params) != 0 || req.PrimaryKeyRead.present() || mutationCapture || req.DocumentScan.present() || req.ExecutionMode != ExecutionReadOnly) {
		return errBadGlobalIndexLookup
	}
	if req.PrimaryKeyRead.present() && (req.SQL == "" || mutationCapture || req.DocumentScan.present() || req.ExecutionMode != ExecutionReadOnly) {
		return errBadPrimaryKeyRead
	}
	if mutationCapture && (req.SQL == "" || req.ExecutionMode != ExecutionReadOnly || req.DocumentScan.present() ||
		!req.ReadFenceID.IsZero()) {
		return errBadMutationCapture
	}
	if req.DocumentScan.present() && (req.SQL != "" || len(req.Params) != 0 ||
		req.ExecutionMode != ExecutionReadOnly || !req.ReadFenceID.IsZero() ||
		req.MaxRows == 0 || req.MaxResultBytes == 0 || mutationCapture) {
		return errBadDocumentScan
	}
	if req.PartialAggregate && (req.SQL == "" || req.ExecutionMode != ExecutionReadOnly ||
		mutationCapture || req.DocumentScan.present() || req.GlobalIndexLookup.present() ||
		req.Transaction.Operation != TransactionNone) {
		return errBadPartialAggregate
	}
	if !req.RowBatch.canonical() || (req.RowBatch.present() &&
		(req.SQL == "" || req.ExecutionMode != ExecutionReadOnly || mutationCapture ||
			req.DocumentScan.present() || req.GlobalIndexLookup.present() ||
			req.Transaction.Operation != TransactionNone || req.MaxRows == 0 ||
			req.MaxResultBytes == 0)) {
		return errBadRowBatch
	}
	if !req.FTSStats.canonical() || (req.FTSStats.present() &&
		(req.SQL != "" || len(req.Params) != 0 || len(req.ParamTypes) != 0 ||
			req.ExecutionMode != ExecutionReadOnly || mutationCapture ||
			req.DocumentScan.present() || req.GlobalIndexLookup.present() ||
			req.PrimaryKeyRead.present() || req.PartialAggregate ||
			req.RowBatch.present() || req.Repartition.present() ||
			req.Exchange.present() || req.Transaction.Operation != TransactionNone ||
			req.FTSGlobalScore.present())) {
		return errBadFTSStats
	}
	if !req.FTSGlobalScore.canonical() || (req.FTSGlobalScore.present() &&
		(req.SQL == "" || req.ExecutionMode != ExecutionReadOnly || mutationCapture ||
			req.DocumentScan.present() || req.GlobalIndexLookup.present() ||
			req.PartialAggregate || req.RowBatch.present() ||
			req.Repartition.present() || req.Exchange.present() ||
			req.Transaction.Operation != TransactionNone || req.FTSStats.present())) {
		return errBadFTSGlobalScore
	}
	return nil
}

// ValidateRequest validates the complete semantic request grammar without
// serializing it. The replicated semantic dispatcher uses this entry point
// for its local path so local execution observes the same bounds and field
// exclusions as the authenticated wire path. It deliberately does not mutate
// req or retain any of its borrowed buffers.
func ValidateRequest(req *ShardRequest) error {
	if req == nil {
		return errors.New("shardservice: ValidateRequest requires a non-nil request")
	}
	if req.Deadline < 0 {
		return errNegativeDuration
	}
	if req.Extensions != "" && req.SQL == "" {
		return errBadExtensions
	}
	if !validSQLClock(req.SQLClock) {
		return errBadSQLClock
	}
	if !validSQLCursorRequest(req) {
		return errBadSQLCursor
	}
	if !validCommittedRead(req) {
		return errBadCommittedRead
	}
	if !req.ReadPolicy.valid() {
		return errBadEnum
	}
	if !req.ExecutionMode.valid() {
		return errBadEnum
	}
	if !validReadAppliedFloor(req.ReadPolicy, req.ReadAppliedFloor) {
		return errBadReadAppliedFloor
	}
	authorityPresent := req.Authority.Node != (rafttransport.NodeID{}) ||
		req.Authority.Generation != 0
	if authorityPresent && !req.Authority.Valid() {
		return errBadPresence
	}
	if len(req.Params) > maxParams {
		return errFieldTooLarge
	}
	if len(req.ParamTypes) != 0 &&
		(req.SQL == "" || !validSQLParameterTypes(req.Params, req.ParamTypes)) {
		return errBadParameterTypes
	}
	for i := range req.Params {
		p := req.Params[i]
		if !p.Kind.valid() {
			return errBadEnum
		}
		if !p.Valid() {
			return errBadParam
		}
	}
	if err := validateTransactionRequest(&req.Transaction, false); err != nil {
		return err
	}
	if err := validateExchangeRequest(req); err != nil {
		return err
	}
	if err := validateRepartitionRequest(req); err != nil {
		return err
	}
	if req.GraphRead.Present() && !validGraphRead(req) {
		return errBadGraphRead
	}
	if !req.GlobalIndexLookup.canonical() {
		return errBadGlobalIndexLookup
	}
	globalIndexLookupBytes := uint64(4)
	for i := range req.GlobalIndexLookup.KeyTuples {
		globalIndexLookupBytes += uint64(4 + len(req.GlobalIndexLookup.KeyTuples[i]))
		if globalIndexLookupBytes > maxFrameBody {
			return errFieldTooLarge
		}
	}
	if len(req.PrimaryKeyRead.Keys) > maxParams {
		return errFieldTooLarge
	}
	if !req.PrimaryKeyRead.canonical() {
		return errBadPrimaryKeyRead
	}
	if !req.DocumentScan.canonical() {
		return errBadDocumentScan
	}
	primaryReadBytes := uint64(1 + 4 + 4)
	if req.PrimaryKeyRead.Relation != 0 || req.PrimaryKeyRead.MaxDocumentBytes != 0 {
		primaryReadBytes += 1 + 4
	}
	for i := range req.PrimaryKeyRead.PrimaryPaths {
		primaryReadBytes += uint64(4 + len(req.PrimaryKeyRead.PrimaryPaths[i]))
		if primaryReadBytes > maxFrameBody {
			return errFieldTooLarge
		}
	}
	for i := range req.PrimaryKeyRead.Keys {
		primaryReadBytes += uint64(4 + len(req.PrimaryKeyRead.Keys[i]))
		if primaryReadBytes > maxFrameBody {
			return errFieldTooLarge
		}
	}
	if !distributedtxn.ValidateIntentScopes(req.AccessScopes, req.BucketBits) {
		return errBadTransaction
	}
	if err := validateRequestCrossFields(req); err != nil {
		return err
	}
	if req.HasMinPosition {
		if err := req.MinPosition.Validate(); err != nil {
			return err
		}
	} else if !req.MinPosition.IsZero() {
		return errNonCanonicalPosition
	}
	if _, err := requestFrameBytes(req); err != nil {
		return err
	}
	return nil
}

// RequestFrameBytes returns the exact encoded request size, including the
// five-byte frame header, without materializing a frame. It shares the same
// checked size grammar used by ValidateRequest and is intended for admission
// reservations at semantic and remote transport boundaries.
func RequestFrameBytes(req *ShardRequest) (int, error) {
	if err := ValidateRequest(req); err != nil {
		return 0, err
	}
	return requestFrameBytes(req)
}

func requestFrameBytes(req *ShardRequest) (int, error) {
	if req == nil {
		return 0, errBadParam
	}
	fc := frameSizeCounter{total: 1} // wire version
	add := fc.add
	addBytes := fc.addBytes
	addString := fc.addString
	if g := req.GraphRead; g.Present() {
		if g.Weight != 0 || g.Filter != 0 {
			if err := add(1 + 4 + 4 + len(g.Value)); err != nil {
				return 0, err
			}
		}
		if g.Blocks || g.Edge != 0 || len(g.Predicate) > 0 {
			if err := add(1 + 4 + 4 + len(g.Predicate)); err != nil {
				return 0, err
			}
		}
		if err := add(1 + 4 + 4 + 8 + 4 + len(g.IDs) + 4 + len(g.Start)); err != nil {
			return 0, err
		}
	}
	if err := addString(req.SQL); err != nil {
		return 0, err
	}
	if err := addString(string(req.Distribution)); err != nil {
		return 0, err
	}
	if err := addString(string(req.Shard)); err != nil {
		return 0, err
	}
	if err := add(8*3 + 1 + 1 + 8 + 8 + 8 + 4); err != nil {
		return 0, err
	}
	for _, parameter := range req.Params {
		if err := add(1); err != nil {
			return 0, err
		}
		switch parameter.Kind {
		case ParamBool:
			if err := add(1); err != nil {
				return 0, err
			}
		case ParamNumber, ParamString, ParamDocument:
			if err := addBytes(parameter.Bytes); err != nil {
				return 0, err
			}
		}
	}
	if req.HasMinPosition {
		if err := add(1 + 1 + len(req.MinPosition.Distribution) + 1 + len(req.MinPosition.Shard) + 16 + 8); err != nil {
			return 0, err
		}
	} else if err := add(1); err != nil {
		return 0, err
	}
	if len(req.AccessScopes) != 0 {
		if err := add(1 + 1 + 4 + 8*len(req.AccessScopes)); err != nil {
			return 0, err
		}
	}
	if !req.ReadFenceID.IsZero() {
		if err := add(1 + 16); err != nil {
			return 0, err
		}
	}
	if req.GlobalIndexLookup.present() {
		if err := add(1 + 8 + 8 + 4 + 1 + 1); err != nil {
			return 0, err
		}
		if err := addBytes(req.GlobalIndexLookup.Relation); err != nil {
			return 0, err
		}
		for _, tuple := range req.GlobalIndexLookup.KeyTuples {
			if err := addBytes(tuple); err != nil {
				return 0, err
			}
		}
	}
	if req.PrimaryKeyRead.present() {
		primaryKeyReadBytes := 1 + 4 + 4
		if req.PrimaryKeyRead.Relation != 0 || req.PrimaryKeyRead.MaxDocumentBytes != 0 {
			primaryKeyReadBytes += 1 + 4
		}
		if err := add(primaryKeyReadBytes); err != nil {
			return 0, err
		}
		for _, path := range req.PrimaryKeyRead.PrimaryPaths {
			if err := addBytes(path); err != nil {
				return 0, err
			}
		}
		for _, key := range req.PrimaryKeyRead.Keys {
			if err := addBytes(key); err != nil {
				return 0, err
			}
		}
	}
	if req.MutationCapture {
		if err := add(1); err != nil {
			return 0, err
		}
	}
	if req.DocumentScan.present() {
		if err := add(1); err != nil {
			return 0, err
		}
		if err := addBytes(req.DocumentScan.Relation); err != nil {
			return 0, err
		}
		if err := addBytes(req.DocumentScan.After); err != nil {
			return 0, err
		}
	}
	if req.PartialAggregate {
		if err := add(1); err != nil {
			return 0, err
		}
	}
	if req.RowBatch.present() {
		if err := add(1 + 4 + 4); err != nil {
			return 0, err
		}
	}
	if req.Repartition.present() {
		if err := add(1 + repartitionRequestBytes(req.Repartition)); err != nil {
			return 0, err
		}
	}
	if req.Exchange.present() {
		if err := add(1 + exchangeRequestBytes(req.Exchange)); err != nil {
			return 0, err
		}
	}
	if req.Transaction.Operation != TransactionNone {
		if err := add(1 + transactionRequestBytes(req.Transaction)); err != nil {
			return 0, err
		}
	}
	if req.Authority.Valid() {
		if err := add(1 + 16 + 8); err != nil {
			return 0, err
		}
	}
	if len(req.ParamTypes) != 0 {
		if err := add(1 + 4 + len(req.ParamTypes)); err != nil {
			return 0, err
		}
	}
	if req.FTSStats.present() {
		if err := add(1 + 4); err != nil {
			return 0, err
		}
		if err := addString(req.FTSStats.Table); err != nil {
			return 0, err
		}
		if err := addString(req.FTSStats.Path); err != nil {
			return 0, err
		}
		if err := addString(req.FTSStats.Query); err != nil {
			return 0, err
		}
	}
	if req.FTSGlobalScore.present() {
		if err := add(1 + 1 + 4 + 4 + 4 + len(req.FTSGlobalScore.ScoreCols)*4); err != nil {
			return 0, err
		}
		if err := addString(req.FTSGlobalScore.Query); err != nil {
			return 0, err
		}
		if err := addBytes(req.FTSGlobalScore.GlobalStats); err != nil {
			return 0, err
		}
	}
	if req.MutationImageCapture {
		if err := add(1); err != nil {
			return 0, err
		}
	}
	if !req.ReadCut.IsEmpty() {
		if err := add(1 + hlc.BinarySize); err != nil {
			return 0, err
		}
	}
	if req.ReadAppliedFloor != 0 {
		if err := add(1 + 8); err != nil {
			return 0, err
		}
	}
	if req.ReadAsOf {
		if err := add(1); err != nil {
			return 0, err
		}
	}
	if req.Extensions != "" {
		if err := add(1); err != nil {
			return 0, err
		}
		if err := addString(req.Extensions); err != nil {
			return 0, err
		}
	}
	if req.Cursor.present() {
		if err := add(1 + 1 + 4 + 8 + 8 + 8); err != nil {
			return 0, err
		}
	}
	if req.SQLClock != (query.Clock{}) {
		if err := add(1 + 8 + 8); err != nil {
			return 0, err
		}
	}
	if req.CommittedRead {
		if err := add(1 + len(req.CommittedReadTransaction) + 4); err != nil {
			return 0, err
		}
	}
	return fc.total + 5, nil // tag and four-byte length are included in the frame header
}

func repartitionRequestBytes(request RepartitionRequest) int {
	// fixed operation plus stage, attempt, producer, key/target counts and
	// block rows/bytes, followed by the memory ceiling.
	total := 16 + 4*7 + 8
	for _, column := range request.KeyColumns {
		_ = column
		total += 4
	}
	for _, target := range request.Targets {
		total += 4 + len(target.Address) + 4 + len(target.Distribution) +
			4 + len(target.Shard) + 8*3
	}
	return total
}

func exchangeRequestBytes(request ExchangeRequest) int {
	total := 1 + 16 + 4 + 4 + 4
	switch request.Operation {
	case ExchangeOpen:
		total += 4*3 + 8*4
	case ExchangePush:
		// producer, sequence, rows, final marker, and the length-prefixed
		// mailbox bytes.
		total += 4 + 4 + 4 + 1 + 4 + len(request.Batch.Data)
	case ExchangePull:
		total++
		if request.HasAck {
			total += 4 + 4
		}
	case ExchangeReduce:
		total += 16 + 4*3 + 4 + len(request.Kinds) + 4 + 4*len(request.GroupKeys) + 8 + 4 + 4
	}
	return total
}

func transactionRequestBytes(request TransactionRequest) int {
	total := 1
	switch {
	case request.Operation.stages():
		total += 4 + len(request.Record)
	case request.Operation.stagesManifestCoordinator():
		total += 4 + len(request.Record) + 4 + len(request.ManifestSegment)
	case request.Operation.stagesManifestSegment():
		total += 16 + 4 + len(request.ManifestSegment)
	case request.Operation.readsManifestSegment():
		total += 16 + 4
	default:
		total += 16 + 8
	}
	return total
}
