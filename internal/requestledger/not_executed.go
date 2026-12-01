package requestledger

// A Planning head has dispatched nothing: no execution pin, wave, or
// participant command exists before PhaseSealed, and PhaseExpired has no edge
// to PhaseSealed. OperationRetireExpiredPlanning therefore settles an Expired
// head as the definite outcome "not executed".
//
// The retire leaves nothing behind to reclaim. Its precondition is a cleaned
// Expired head: CleanupPlanning has already deleted every appended plan page.
// In one apply batch it deletes the head row and the open-request row,
// releases every byte the head reserved, marks the issuer sequence
// GC-complete, and installs the request's prepaid ACK tombstone already in
// AckGCComplete with the head row's bytes accounted as reclaimed. Until that
// batch applies, the head stays Expired in the open-request index, so a
// failure at any step is rediscovered by the next recovery pass.
//
// The tombstone is an ordinary AckRecord whose result, ACK-token, and release
// certificate digests are the domain-separated not-executed witness of the
// key. A real terminal's ResultDigest hashes its result under a different
// domain and a real ACK-token digest hashes a secret token, so a request that
// executed can never carry this witness, and no client can acknowledge it.
// Every later command for the identity, Create included, meets the tombstone.
//
// Invariant enforced at reopen and snapshot admission: a not-executed
// tombstone is AckGCComplete at TerminalRevision+2, and its request has no
// other row (no head, plan page, wave, continuation, terminal, payload, route
// pin, prepared terminal or schema-pin row) and no open-request row.

var notExecutedDomain = []byte("vibedb/request-ledger/not-executed\x00")

// RetireExpiredRequestBytes is the payload size of
// OperationRetireExpiredPlanning: the command carries no payload. Its
// SubjectDigest is the head's PlanBuildID, its ExpectedRevision the Expired
// head's revision, and its Revision ExpectedRevision+2: the tombstone's
// initial and collected revisions.
const RetireExpiredRequestBytes = 0

// notExecutedCollectRows bounds the one synthetic collection step the
// tombstone records: the head row is the only row it reclaims.
const notExecutedCollectRows = 1

// NotExecutedDigest is the not-executed witness for one request key digest.
func NotExecutedDigest(keyDigest Digest) Digest { return digestBytes(notExecutedDomain, keyDigest[:]) }

// NotExecuted reports whether the tombstone settles a request that never
// executed.
func (record AckRecord) NotExecuted() bool {
	witness := NotExecutedDigest(record.KeyDigest)
	return record.ResultDigest == witness && record.AckTokenDigest == witness &&
		record.ReleaseCertificateDigest == witness && record.TerminalResultBytes == 0
}

// ValidNotExecutedTombstone checks the shape a not-executed tombstone must
// have: collected, at the revision the retire wrote.
func ValidNotExecutedTombstone(record AckRecord) bool {
	return record.NotExecuted() && record.GCPhase == AckGCComplete &&
		record.TerminalRevision != ^uint64(0)-1 && record.Revision == record.TerminalRevision+2 &&
		record.ReclaimedBytes == record.PriorEncodedBytes
}

// ValidateRetireExpired checks the head an OperationRetireExpiredPlanning may
// settle: Expired, with every appended plan page already cleaned up.
func ValidateRetireExpired(head HeadRecord) error {
	if err := validateHead(head); err != nil || head.Phase != PhaseExpired ||
		head.AppendedPageCount != 0 || head.AppendedPlanBytes != 0 ||
		head.ExpiredCleanupNextPage != 0 || nonzeroDigest(head.PageChain) ||
		head.Revision >= ^uint64(0)-1 {
		return ErrInvalidState
	}
	return nil
}

// NewNotExecutedTombstone builds the collected tombstone that replaces a
// cleaned Expired head. headBytes is the head row's resident size (key plus
// value), the only bytes the retire reclaims. revision must be
// head.Revision+2.
func NewNotExecutedTombstone(head HeadRecord, revision, headBytes uint64) (AckRecord, error) {
	if err := ValidateRetireExpired(head); err != nil || revision != head.Revision+2 || headBytes == 0 {
		return AckRecord{}, ErrInvalidState
	}
	witness := NotExecutedDigest(head.KeyDigest)
	initial := AckRecord{
		Key: head.Key, KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest,
		PlanRoot: head.PlanRoot, TerminalContractDigest: head.TerminalContractDigest,
		CatalogGeneration: head.CatalogGeneration, PinID: head.PinID,
		PinDigest: head.PinDigest, RouteSchemaCertificateDigest: head.RouteSchemaCertificateDigest,
		ResultDigest: witness, AckTokenDigest: witness, ReleaseCertificateDigest: witness,
		Revision: head.Revision + 1, TerminalRevision: head.Revision,
		PriorEncodedBytes: headBytes, GCPhase: AckGCCollecting,
	}
	initial.AckDigest = ackDigest(initial)
	if err := validateAck(initial); err != nil {
		return AckRecord{}, err
	}
	collect, err := NewCollectRequest(initial.AckDigest, notExecutedCollectRows, uint32(min(headBytes, uint64(^uint32(0)))))
	if err != nil {
		return AckRecord{}, err
	}
	collected, err := AdvanceAckGC(initial, collect, revision, notExecutedCollectRows, headBytes, true)
	if err != nil || !ValidNotExecutedTombstone(collected) {
		return AckRecord{}, ErrInvalidState
	}
	return collected, nil
}
