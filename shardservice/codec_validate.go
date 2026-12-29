package shardservice

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/memlife"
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

const (
	laneSQL uint32 = 1 << iota
	laneParams
	laneParamTypes
	lanePartialAgg
	laneRowBatch
	laneMinPos
	laneAccessScopes
	laneReadFence
	laneGlobalIndex
	lanePrimaryKey
	laneMutationCapture
	laneDocumentScan
	laneRepartition
	laneExchange
	laneTx
	laneGraphRead
	laneFTSStats
	laneFTSScore
)

func (req *ShardRequest) activeLanes() uint32 {
	var m uint32
	if req.SQL != "" {
		m |= laneSQL
	}
	if len(req.Params) != 0 {
		m |= laneParams
	}
	if len(req.ParamTypes) != 0 {
		m |= laneParamTypes
	}
	if req.PartialAggregate {
		m |= lanePartialAgg
	}
	if req.RowBatch.present() {
		m |= laneRowBatch
	}
	if req.HasMinPosition {
		m |= laneMinPos
	}
	if len(req.AccessScopes) != 0 {
		m |= laneAccessScopes
	}
	if !req.ReadFenceID.IsZero() {
		m |= laneReadFence
	}
	if req.GlobalIndexLookup.present() {
		m |= laneGlobalIndex
	}
	if req.PrimaryKeyRead.present() {
		m |= lanePrimaryKey
	}
	if req.mutationCapturePresent() {
		m |= laneMutationCapture
	}
	if req.DocumentScan.present() {
		m |= laneDocumentScan
	}
	if req.Repartition.present() {
		m |= laneRepartition
	}
	if req.Exchange.present() {
		m |= laneExchange
	}
	if req.Transaction.Operation != TransactionNone {
		m |= laneTx
	}
	if req.GraphRead.Present() {
		m |= laneGraphRead
	}
	if req.FTSStats.present() {
		m |= laneFTSStats
	}
	if req.FTSGlobalScore.present() {
		m |= laneFTSScore
	}
	return m
}

const sqlOnlyForbiddenLanes = laneRowBatch | laneDocumentScan | laneGlobalIndex |
	lanePrimaryKey | laneMutationCapture | laneRepartition | laneExchange |
	laneTx | laneGraphRead | laneReadFence | laneMinPos

// validCommittedRead admits a committed read only on a single strong SQL
// SELECT: no other lane applies its intent rule.
func (req *ShardRequest) validCommittedRead() bool {
	if !req.CommittedRead {
		return req.CommittedReadTransaction.IsZero() && req.CommittedReadRelation == 0
	}
	return req.CommittedReadTransaction.IsZero() == (req.CommittedReadRelation == 0) &&
		req.SQL != "" && req.ExecutionMode == ExecutionReadOnly && req.ReadPolicy == ReadStrong &&
		req.ReadCut.IsEmpty() && req.activeLanes()&sqlOnlyForbiddenLanes == 0
}

// validSQLCursor admits a cursor step only on an ordinary read-only
// SQL statement; every other lane has its own paging or none.
func (req *ShardRequest) validSQLCursor() bool {
	if !req.Cursor.present() {
		return true
	}
	return req.Cursor.canonical() && req.SQL != "" && req.ExecutionMode == ExecutionReadOnly &&
		req.activeLanes()&sqlOnlyForbiddenLanes == 0
}

func (tx *TransactionRequest) validate(cacheDecodedMeta bool) error {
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

func (tx TransactionReply) validate() error {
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

var transactionManifestScratchPool = memlife.NewPool(nil, func(s *transactionManifestScratch) bool {
	clear(s.targets[:])
	return true
})

func inspectTransactionManifestSegment(raw []byte) (transactionManifestSegmentMeta, error) {
	scratch := transactionManifestScratchPool.Get()
	defer transactionManifestScratchPool.Put(scratch)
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
	scratch := transactionManifestScratchPool.Get()
	defer transactionManifestScratchPool.Put(scratch)
	page, err := reader.OpenNext(raw, scratch.targets[:], scratch.identities[:])
	if err != nil {
		return transactionManifestSegmentMeta{}, err
	}
	meta := transactionManifestMeta(page)
	if !meta.firstPageWithinDescriptor(len(raw), descriptor) {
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

func (meta transactionManifestSegmentMeta) firstPageWithinDescriptor(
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

func (req *ShardRequest) validGraphRead() bool {
	return req.GraphRead.Valid() && req.ExecutionMode == ExecutionReadOnly &&
		(req.ReadPolicy == ReadStrong && req.ReadAppliedFloor == 0 ||
			req.ReadPolicy == ReadFollower && req.ReadAppliedFloor != 0) && req.ReadCut.IsEmpty() && !req.ReadAsOf &&
		req.BucketBits == 0 && req.activeLanes() == laneGraphRead &&
		req.MaxRows == 1 && req.MaxResultBytes >= 128
}

func (req *ShardRequest) validateExchange() error {
	if !req.Exchange.canonical() {
		return errBadExchange
	}
	if !req.Exchange.present() {
		return nil
	}
	if req.activeLanes()&^laneExchange != 0 || req.MinPosition != (Position{}) ||
		req.MaxResultBytes != 0 || req.MaxRows != 0 || req.BucketBits != 0 {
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

func (req *ShardRequest) validateRepartition() error {
	if !req.Repartition.canonical() {
		return errBadRepartition
	}
	if !req.Repartition.present() {
		return nil
	}
	const forbidden = laneRowBatch | laneGlobalIndex | lanePrimaryKey | laneMutationCapture |
		laneDocumentScan | laneExchange | laneTx
	if req.SQL == "" || req.ExecutionMode != ExecutionReadOnly ||
		req.MaxRows == 0 || req.MaxResultBytes == 0 || req.activeLanes()&forbidden != 0 {
		return errBadRepartition
	}
	return nil
}

// validateCrossFields enforces cross-lane mutual-exclusion and mode
// rules shared by Validate and requestFields. Callers invoke
// validateExchange and validateRepartition beforehand.
func (req *ShardRequest) validateCrossFields() error {
	if req.MutationCapture && req.MutationImageCapture {
		return errBadMutationCapture
	}
	lanes := req.activeLanes()
	if lanes&laneTx != 0 &&
		lanes&(laneParamTypes|laneReadFence|laneGlobalIndex|lanePrimaryKey|laneMutationCapture|laneDocumentScan) != 0 {
		if lanes&laneGlobalIndex != 0 {
			return errBadGlobalIndexLookup
		}
		return errBadTransaction
	}
	if lanes&laneGlobalIndex != 0 &&
		(lanes&(laneSQL|laneParams|lanePrimaryKey|laneMutationCapture|laneDocumentScan) != 0 || req.ExecutionMode != ExecutionReadOnly) {
		return errBadGlobalIndexLookup
	}
	if lanes&lanePrimaryKey != 0 &&
		(lanes&laneSQL == 0 || lanes&(laneMutationCapture|laneDocumentScan) != 0 || req.ExecutionMode != ExecutionReadOnly) {
		return errBadPrimaryKeyRead
	}
	if lanes&laneMutationCapture != 0 &&
		(lanes&laneSQL == 0 || req.ExecutionMode != ExecutionReadOnly || lanes&(laneDocumentScan|laneReadFence) != 0) {
		return errBadMutationCapture
	}
	if lanes&laneDocumentScan != 0 &&
		(lanes&(laneSQL|laneParams|laneReadFence|laneMutationCapture) != 0 ||
			req.ExecutionMode != ExecutionReadOnly || req.MaxRows == 0 || req.MaxResultBytes == 0) {
		return errBadDocumentScan
	}
	if lanes&lanePartialAgg != 0 &&
		(lanes&laneSQL == 0 || req.ExecutionMode != ExecutionReadOnly ||
			lanes&(laneMutationCapture|laneDocumentScan|laneGlobalIndex|laneTx) != 0) {
		return errBadPartialAggregate
	}
	if !req.RowBatch.canonical() || (lanes&laneRowBatch != 0 &&
		(lanes&laneSQL == 0 || req.ExecutionMode != ExecutionReadOnly ||
			lanes&(laneMutationCapture|laneDocumentScan|laneGlobalIndex|laneTx) != 0 ||
			req.MaxRows == 0 || req.MaxResultBytes == 0)) {
		return errBadRowBatch
	}
	const ftsStatsForbidden = laneSQL | laneParams | laneParamTypes | laneMutationCapture | laneDocumentScan |
		laneGlobalIndex | lanePrimaryKey | lanePartialAgg | laneRowBatch | laneRepartition | laneExchange | laneTx | laneFTSScore
	if !req.FTSStats.canonical() || (lanes&laneFTSStats != 0 &&
		(req.ExecutionMode != ExecutionReadOnly || lanes&ftsStatsForbidden != 0)) {
		return errBadFTSStats
	}
	const ftsScoreForbidden = laneMutationCapture | laneDocumentScan | laneGlobalIndex | lanePartialAgg |
		laneRowBatch | laneRepartition | laneExchange | laneTx | laneFTSStats
	if !req.FTSGlobalScore.canonical() || (lanes&laneFTSScore != 0 &&
		(lanes&laneSQL == 0 || req.ExecutionMode != ExecutionReadOnly || lanes&ftsScoreForbidden != 0)) {
		return errBadFTSGlobalScore
	}
	return nil
}

// Validate checks the complete semantic request grammar without
// serializing it. The replicated semantic dispatcher uses this entry point
// for its local path so local execution observes the same bounds and field
// exclusions as the authenticated wire path. It deliberately does not mutate
// req or retain any of its borrowed buffers.
func (req *ShardRequest) Validate() error {
	_, err := req.frameBytes()
	return err
}

func (req *ShardRequest) validateFields() error {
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
	if !req.validSQLCursor() {
		return errBadSQLCursor
	}
	if !req.validCommittedRead() {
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
	if err := req.Transaction.validate(false); err != nil {
		return err
	}
	if err := req.validateExchange(); err != nil {
		return err
	}
	if err := req.validateRepartition(); err != nil {
		return err
	}
	if req.GraphRead.Present() && !req.validGraphRead() {
		return errBadGraphRead
	}
	if !req.GlobalIndexLookup.canonical() {
		return errBadGlobalIndexLookup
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
	if !distributedtxn.ValidateIntentScopes(req.AccessScopes, req.BucketBits) {
		return errBadTransaction
	}
	if err := req.validateCrossFields(); err != nil {
		return err
	}
	if req.HasMinPosition {
		if err := req.MinPosition.Validate(); err != nil {
			return err
		}
	} else if !req.MinPosition.IsZero() {
		return errNonCanonicalPosition
	}
	return nil
}

// RequestFrameBytes returns the exact encoded request size, including the
// five-byte frame header, without materializing a frame. It shares the same
// checked size grammar used by ShardRequest.Validate for admission
// reservations at semantic and remote transport boundaries.
func RequestFrameBytes(req *ShardRequest) (int, error) {
	return req.frameBytes()
}

func (req *ShardRequest) frameBytes() (int, error) {
	if err := req.validateFields(); err != nil {
		return 0, err
	}
	fc := frameSizeCounter{total: 1} // wire version
	if g := req.GraphRead; g.Present() {
		if g.Weight != 0 || g.Filter != 0 {
			fc.add(1 + 4 + 4 + len(g.Value))
		}
		if g.Blocks || g.Edge != 0 || len(g.Predicate) > 0 {
			fc.add(1 + 4 + 4 + len(g.Predicate))
		}
		fc.add(1 + 4 + 4 + 8 + 4 + len(g.IDs) + 4 + len(g.Start))
	}
	fc.addString(req.SQL)
	fc.addString(string(req.Distribution))
	fc.addString(string(req.Shard))
	fc.add(8*3 + 1 + 1 + 8 + 8 + 8 + 4)
	for _, parameter := range req.Params {
		fc.add(1)
		switch parameter.Kind {
		case ParamBool:
			fc.add(1)
		case ParamNumber, ParamString, ParamDocument:
			fc.addBytes(parameter.Bytes)
		}
	}
	if req.HasMinPosition {
		fc.add(1 + 1 + len(req.MinPosition.Distribution) + 1 + len(req.MinPosition.Shard) + 16 + 8)
	} else {
		fc.add(1)
	}
	if len(req.AccessScopes) != 0 {
		fc.add(1 + 1 + 4 + 8*len(req.AccessScopes))
	}
	if !req.ReadFenceID.IsZero() {
		fc.add(1 + 16)
	}
	if req.GlobalIndexLookup.present() {
		fc.add(1 + 8 + 8 + 4 + 1 + 1)
		fc.addBytes(req.GlobalIndexLookup.Relation)
		for _, tuple := range req.GlobalIndexLookup.KeyTuples {
			fc.addBytes(tuple)
		}
	}
	if req.PrimaryKeyRead.present() {
		primaryKeyReadBytes := 1 + 4 + 4
		if req.PrimaryKeyRead.Relation != 0 || req.PrimaryKeyRead.MaxDocumentBytes != 0 {
			primaryKeyReadBytes += 1 + 4
		}
		fc.add(primaryKeyReadBytes)
		for _, path := range req.PrimaryKeyRead.PrimaryPaths {
			fc.addBytes(path)
		}
		for _, key := range req.PrimaryKeyRead.Keys {
			fc.addBytes(key)
		}
	}
	if req.MutationCapture {
		fc.add(1)
	}
	if req.DocumentScan.present() {
		fc.add(1)
		fc.addBytes(req.DocumentScan.Relation)
		fc.addBytes(req.DocumentScan.After)
	}
	if req.PartialAggregate {
		fc.add(1)
	}
	if req.RowBatch.present() {
		fc.add(1 + 4 + 4)
	}
	if req.Repartition.present() {
		fc.add(1 + req.Repartition.encodedBytes())
	}
	if req.Exchange.present() {
		fc.add(1 + req.Exchange.encodedBytes())
	}
	if req.Transaction.Operation != TransactionNone {
		fc.add(1 + req.Transaction.encodedBytes())
	}
	if req.Authority.Valid() {
		fc.add(1 + 16 + 8)
	}
	if len(req.ParamTypes) != 0 {
		fc.add(1 + 4 + len(req.ParamTypes))
	}
	if req.FTSStats.present() {
		fc.add(1 + 4)
		fc.addString(req.FTSStats.Table)
		fc.addString(req.FTSStats.Path)
		fc.addString(req.FTSStats.Query)
	}
	if req.FTSGlobalScore.present() {
		fc.add(1 + 1 + 4 + 4 + 4 + len(req.FTSGlobalScore.ScoreCols)*4)
		fc.addString(req.FTSGlobalScore.Query)
		fc.addBytes(req.FTSGlobalScore.GlobalStats)
	}
	if req.MutationImageCapture {
		fc.add(1)
	}
	if !req.ReadCut.IsEmpty() {
		fc.add(1 + hlc.BinarySize)
	}
	if req.ReadAppliedFloor != 0 {
		fc.add(1 + 8)
	}
	if req.ReadAsOf {
		fc.add(1)
	}
	if req.Extensions != "" {
		fc.add(1)
		fc.addString(req.Extensions)
	}
	if req.Cursor.present() {
		fc.add(1 + 1 + 4 + 8 + 8 + 8)
	}
	if req.SQLClock != (query.Clock{}) {
		fc.add(1 + 8 + 8)
	}
	if req.CommittedRead {
		fc.add(1 + len(req.CommittedReadTransaction) + 4)
	}
	if fc.err != nil {
		return 0, fc.err
	}
	return fc.total + 5, nil // tag and four-byte length are included in the frame header
}

func (request RepartitionRequest) encodedBytes() int {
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

func (request ExchangeRequest) encodedBytes() int {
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

func (request TransactionRequest) encodedBytes() int {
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
