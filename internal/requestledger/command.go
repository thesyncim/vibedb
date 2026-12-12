package requestledger

import (
	"crypto/sha256"
	"encoding/binary"
)

const (
	CommandFormat            = 1
	commandHeaderBytes       = 232
	MaxLifecyclePayloadBytes = MaxCommandBytes - commandHeaderBytes - checksumBytes
	AckRequestBytes          = 72
)

var commandMagic = [4]byte{'V', 'R', 'L', 'X'}

type Operation uint8

const (
	OperationInvalid Operation = iota
	OperationCreate
	OperationAppendPages
	OperationSeal
	OperationPutPending
	OperationAdvance
	OperationComplete
	OperationAck
	OperationGC
	OperationStagePayloadChunk
	OperationSealPayload
	OperationBeginPayloadBuild
	OperationExpirePlanning
	_ // 13 is retired; never reuse an operation code.
	_ // 14 is retired; never reuse an operation code.
	_ // 15 is retired; never reuse an operation code.
	_ // 16 is retired; never reuse an operation code.
	OperationCleanupPayload
	OperationPrepareTerminal
	OperationReleaseSchemaPin
	OperationRestartPlanning
	OperationCleanupPlanning
	OperationAdvanceIssuerHighwater
	OperationOpenIssuerLane
	_ // 24 is retired; never reuse an operation code.
	_ // 25 is retired; never reuse an operation code.
	OperationRetireExpiredPlanning
	OperationStageSinglePayload
	_ // 28 is retired; never reuse an operation code.
	OperationCreateAcquireExecutionPin
	OperationPrepareReleaseComplete

	// LastOperation is the sole inclusive admission bound for the current
	// request-ledger command grammar. Integrations must not duplicate a numeric
	// operation ceiling in completion or apply validation.
	LastOperation = OperationPrepareReleaseComplete
)

// Valid reports whether operation is a current command operation: within
// [OperationCreate, LastOperation] and not a retired code.
func (operation Operation) Valid() bool {
	switch {
	case operation < OperationCreate || operation > LastOperation:
		return false
	case operation > OperationExpirePlanning && operation < OperationCleanupPayload,
		operation > OperationOpenIssuerLane && operation < OperationRetireExpiredPlanning,
		operation > OperationStageSinglePayload && operation < OperationCreateAcquireExecutionPin:
		return false
	}
	return true
}

type Command struct {
	Operation             Operation
	ExpectedRevision      uint64
	Revision              uint64
	KeyDigest             Digest
	RequestDigest         Digest
	PlanRoot              Digest
	SubjectDigest         Digest
	ExpectedRangeIdentity Digest
	Home                  LedgerHome
	Payload               []byte
	Seal                  bool
}

type AckRequest struct {
	TerminalRevision uint64
	ResultDigest     Digest
	AckToken         AckToken
}

func AppendAckRequest(dst []byte, request AckRequest) ([]byte, error) {
	if request.TerminalRevision == 0 || !nonzeroDigest(request.ResultDigest) ||
		request.AckToken == (AckToken{}) {
		return dst, ErrCorrupt
	}
	dst = appendU64(dst, request.TerminalRevision)
	dst = append(dst, request.ResultDigest[:]...)
	return append(dst, request.AckToken[:]...), nil
}

func OpenAckRequest(raw []byte) (AckRequest, error) {
	if len(raw) != AckRequestBytes {
		return AckRequest{}, ErrCorrupt
	}
	request := AckRequest{TerminalRevision: binary.LittleEndian.Uint64(raw[:8]),
		ResultDigest: readDigest(raw[8:40])}
	copy(request.AckToken[:], raw[40:72])
	if request.TerminalRevision == 0 || !nonzeroDigest(request.ResultDigest) ||
		request.AckToken == (AckToken{}) {
		return AckRequest{}, ErrCorrupt
	}
	return request, nil
}

var ackRequestDomain = []byte("vibedb/request-ledger/ack-request\x00")

func AckRequestDigest(request AckRequest) Digest {
	const domain = "vibedb/request-ledger/ack-request\x00"
	var framed [len(domain) + 8 + 2*32]byte
	at := copy(framed[:], ackRequestDomain)
	binary.LittleEndian.PutUint64(framed[at:at+8], request.TerminalRevision)
	at += 8
	at += copy(framed[at:], request.ResultDigest[:])
	tokenDigest := AckTokenDigest(request.AckToken)
	copy(framed[at:], tokenDigest[:])
	return Digest(sha256.Sum256(framed[:]))
}

type CommandView struct {
	Command
	raw             []byte
	head            HeadRecord
	pages           PlanPageBatchView
	pending         PendingWaveView
	continuation    ContinuationRecord
	terminal        TerminalRecord
	ack             AckRequest
	gc              GCRequest
	payloadChunk    PayloadChunkRecord
	payloadBuild    PayloadBuildRecord
	expiry          PlanningExpiryRequest
	cleanup         PayloadCleanupRequest
	prepared        PreparedTerminalRecord
	schemaPin       SchemaPinReleaseRecord
	restart         PlanningRestartRequest
	planningCleanup PlanningCleanupRequest
	issuerAdvance   IssuerAdvanceRequest
	issuerOpen      IssuerHighwaterRecord
	singlePayload   SinglePayloadView
	createAcquire   CreateAcquireView
	// prepareReleaseComplete is the fused terminal payload.
	prepareReleaseComplete PrepareReleaseCompleteView
}

func (view CommandView) Bytes() []byte { return view.raw[:len(view.raw):len(view.raw)] }
func (view CommandView) Head() (HeadRecord, bool) {
	return view.head, view.Operation == OperationCreate
}
func (view CommandView) Pages() (PlanPageBatchView, bool) {
	return view.pages, view.Operation == OperationAppendPages
}
func (view CommandView) Pending() (PendingWaveView, bool) {
	return view.pending, view.Operation == OperationPutPending
}
func (view CommandView) Continuation() (ContinuationRecord, bool) {
	return view.continuation, view.Operation == OperationAdvance
}
func (view CommandView) Terminal() (TerminalRecord, bool) {
	return view.terminal, view.Operation == OperationComplete
}
func (view CommandView) AckRequest() (AckRequest, bool) {
	return view.ack, view.Operation == OperationAck
}
func (view CommandView) GCRequest() (GCRequest, bool) { return view.gc, view.Operation == OperationGC }
func (view CommandView) PayloadChunk() (PayloadChunkRecord, bool) {
	return view.payloadChunk, view.Operation == OperationStagePayloadChunk
}
func (view CommandView) PayloadBuild() (PayloadBuildRecord, bool) {
	return view.payloadBuild, view.Operation == OperationBeginPayloadBuild || view.Operation == OperationSealPayload
}
func (view CommandView) PlanningExpiry() (PlanningExpiryRequest, bool) {
	return view.expiry, view.Operation == OperationExpirePlanning
}
func (view CommandView) PayloadCleanup() (PayloadCleanupRequest, bool) {
	return view.cleanup, view.Operation == OperationCleanupPayload
}
func (view CommandView) PreparedTerminal() (PreparedTerminalRecord, bool) {
	return view.prepared, view.Operation == OperationPrepareTerminal
}
func (view CommandView) SchemaPinRelease() (SchemaPinReleaseRecord, bool) {
	return view.schemaPin, view.Operation == OperationReleaseSchemaPin
}
func (view CommandView) PlanningRestart() (PlanningRestartRequest, bool) {
	return view.restart, view.Operation == OperationRestartPlanning
}
func (view CommandView) PlanningCleanup() (PlanningCleanupRequest, bool) {
	return view.planningCleanup, view.Operation == OperationCleanupPlanning
}
func (view CommandView) IssuerAdvance() (IssuerAdvanceRequest, bool) {
	return view.issuerAdvance, view.Operation == OperationAdvanceIssuerHighwater
}
func (view CommandView) IssuerOpen() (IssuerHighwaterRecord, bool) {
	return view.issuerOpen, view.Operation == OperationOpenIssuerLane
}
func AppendCommand(dst []byte, command Command) ([]byte, error) {
	if err := validateCommandShape(command); err != nil {
		return dst, err
	}
	if len(command.Payload) > MaxLifecyclePayloadBytes {
		return dst, ErrTooLarge
	}
	start := len(dst)
	var out []byte
	dst, out = growZeroed(dst, commandHeaderBytes, commandHeaderBytes+len(command.Payload)+checksumBytes)
	copy(out[:4], commandMagic[:])
	out[8] = byte(command.Operation)
	if command.Seal {
		out[9] = 1
	}
	binary.LittleEndian.PutUint64(out[16:24], command.ExpectedRevision)
	binary.LittleEndian.PutUint64(out[24:32], command.Revision)
	putDigest(out[32:64], command.KeyDigest)
	putDigest(out[64:96], command.RequestDigest)
	putDigest(out[96:128], command.PlanRoot)
	putDigest(out[128:160], command.SubjectDigest)
	putDigest(out[160:192], command.ExpectedRangeIdentity)
	copy(out[192:224], command.Home[:])
	binary.LittleEndian.PutUint64(out[224:232], uint64(len(command.Payload)))
	dst = append(dst, command.Payload...)
	dst = appendChecksum(dst, start)
	return dst, nil
}

func OpenCommandInto(raw []byte, stepScratch []StepRef) (CommandView, error) {
	if len(raw) < commandHeaderBytes+checksumBytes || len(raw) > MaxCommandBytes ||
		!magicOK(raw, commandMagic) || !zeroBytes(raw[4:8]) || raw[9] > 1 || !zeroBytes(raw[10:16]) ||
		!checksumOK(raw) {
		return CommandView{}, ErrCorrupt
	}
	payloadBytes := binary.LittleEndian.Uint64(raw[224:232])
	want, ok := exactLength(commandHeaderBytes+checksumBytes, payloadBytes)
	if !ok || want != len(raw) || payloadBytes > MaxLifecyclePayloadBytes {
		return CommandView{}, ErrCorrupt
	}
	payload := raw[commandHeaderBytes : len(raw)-checksumBytes : len(raw)-checksumBytes]
	command := Command{
		Operation: Operation(raw[8]), ExpectedRevision: binary.LittleEndian.Uint64(raw[16:24]),
		Revision: binary.LittleEndian.Uint64(raw[24:32]), KeyDigest: readDigest(raw[32:64]),
		RequestDigest: readDigest(raw[64:96]), PlanRoot: readDigest(raw[96:128]),
		SubjectDigest: readDigest(raw[128:160]), Payload: payload,
		ExpectedRangeIdentity: readDigest(raw[160:192]), Seal: raw[9] == 1,
	}
	copy(command.Home[:], raw[192:224])
	if err := validateCommandShape(command); err != nil {
		return CommandView{}, ErrCorrupt
	}
	view := CommandView{Command: command, raw: raw[:len(raw):len(raw)]}
	var err error
	switch command.Operation {
	case OperationCreate:
		view.head, err = OpenHead(payload)
		if err == nil && (view.head.Revision != command.Revision || view.head.KeyDigest != command.KeyDigest ||
			view.head.RequestDigest != command.RequestDigest || view.head.PlanRoot != command.PlanRoot ||
			view.head.TerminalContractDigest != command.SubjectDigest ||
			(view.head.Phase != PhasePlanning && view.head.Phase != PhaseSealed)) {
			err = ErrCorrupt
		}
		if err == nil {
			home, homeErr := Home(view.head.Key)
			if homeErr != nil || home != command.Home {
				err = ErrCorrupt
			}
		}
	case OperationAppendPages:
		view.pages, err = OpenPlanPageBatch(payload)
		if err == nil {
			iter := view.pages.Iter()
			page, _, present := iter.Next()
			if !present || page.KeyDigest != command.KeyDigest || page.PlanRoot != command.PlanRoot ||
				page.PlanBuildID != command.SubjectDigest {
				err = ErrCorrupt
			}
		}
	case OperationSeal:
		if len(payload) != 0 {
			err = ErrCorrupt
		}
	case OperationPutPending:
		if len(stepScratch) == 0 {
			err = ValidatePendingWaveBytes(payload)
			if err == nil && (readDigest(payload[32:64]) != command.KeyDigest ||
				readDigest(payload[64:96]) != command.RequestDigest ||
				readDigest(payload[96:128]) != command.PlanRoot ||
				readDigest(payload[160:192]) != command.SubjectDigest) {
				err = ErrCorrupt
			}
		} else {
			view.pending, err = OpenPendingWaveInto(payload, stepScratch)
			if err == nil && (view.pending.Key() != command.KeyDigest || view.pending.Request() != command.RequestDigest ||
				view.pending.Root() != command.PlanRoot || view.pending.Digest() != command.SubjectDigest) {
				err = ErrCorrupt
			}
		}
	case OperationAdvance:
		view.continuation, err = OpenContinuation(payload)
		if err == nil && (view.continuation.KeyDigest != command.KeyDigest ||
			view.continuation.RequestDigest != command.RequestDigest || view.continuation.PlanRoot != command.PlanRoot ||
			view.continuation.ContinuationDigest != command.SubjectDigest) {
			err = ErrCorrupt
		}
	case OperationComplete:
		view.terminal, err = OpenTerminal(payload)
		if err == nil && (view.terminal.KeyDigest != command.KeyDigest || view.terminal.RequestDigest != command.RequestDigest ||
			view.terminal.PlanRoot != command.PlanRoot || view.terminal.ResultDigest != command.SubjectDigest) {
			err = ErrCorrupt
		}
	case OperationAck:
		view.ack, err = OpenAckRequest(payload)
		if err == nil && AckRequestDigest(view.ack) != command.SubjectDigest {
			err = ErrCorrupt
		}
	case OperationGC:
		view.gc, err = OpenGCRequest(payload)
		if err == nil && view.gc.ExpectedAckDigest != command.SubjectDigest {
			err = ErrCorrupt
		}
	case OperationStagePayloadChunk:
		view.payloadChunk, err = OpenPayloadChunk(payload)
		if err == nil && (view.payloadChunk.KeyDigest != command.KeyDigest ||
			view.payloadChunk.PlanRoot != command.PlanRoot || view.payloadChunk.BuildDigest != command.SubjectDigest) {
			err = ErrCorrupt
		}
	case OperationBeginPayloadBuild, OperationSealPayload:
		view.payloadBuild, err = OpenPayloadBuild(payload)
		wantPhase := PayloadBuildStaging
		if command.Operation == OperationSealPayload {
			wantPhase = PayloadBuildSealed
		}
		if err == nil && (view.payloadBuild.KeyDigest != command.KeyDigest ||
			view.payloadBuild.RequestDigest != command.RequestDigest ||
			view.payloadBuild.PlanRoot != command.PlanRoot ||
			view.payloadBuild.BuildDigest != command.SubjectDigest || view.payloadBuild.Phase != wantPhase) {
			err = ErrCorrupt
		}
	case OperationExpirePlanning:
		view.expiry, err = OpenPlanningExpiryRequest(payload)
		if err == nil && (view.expiry.KeyDigest != command.KeyDigest ||
			view.expiry.PlanBuildID != command.SubjectDigest) {
			err = ErrCorrupt
		}
	case OperationCleanupPayload:
		view.cleanup, err = OpenPayloadCleanupRequest(payload)
		if err == nil && view.cleanup.BuildDigest != command.SubjectDigest {
			err = ErrCorrupt
		}
	case OperationPrepareTerminal:
		view.prepared, err = OpenPreparedTerminal(payload)
		if err == nil && (view.prepared.KeyDigest != command.KeyDigest ||
			view.prepared.RequestDigest != command.RequestDigest ||
			view.prepared.PlanRoot != command.PlanRoot ||
			view.prepared.PreparedDigest != command.SubjectDigest ||
			view.prepared.Revision != command.Revision) {
			err = ErrCorrupt
		}
	case OperationReleaseSchemaPin:
		view.schemaPin, err = OpenSchemaPinRelease(payload)
		wantPhase := SchemaPinReleaseProposal
		if err == nil && (view.schemaPin.KeyDigest != command.KeyDigest ||
			view.schemaPin.RequestDigest != command.RequestDigest ||
			view.schemaPin.PlanRoot != command.PlanRoot ||
			view.schemaPin.RecordDigest != command.SubjectDigest ||
			view.schemaPin.Revision != command.Revision || view.schemaPin.Phase != wantPhase) {
			err = ErrCorrupt
		}
	case OperationRestartPlanning:
		view.restart, err = OpenPlanningRestartRequest(payload)
		if err == nil && (view.restart.KeyDigest != command.KeyDigest ||
			view.restart.NextPlanBuildID != command.SubjectDigest) {
			err = ErrCorrupt
		}
	case OperationCleanupPlanning:
		view.planningCleanup, err = OpenPlanningCleanupRequest(payload)
		if err == nil && view.planningCleanup.PlanBuildID != command.SubjectDigest {
			err = ErrCorrupt
		}
	case OperationAdvanceIssuerHighwater:
		view.issuerAdvance, err = OpenIssuerAdvanceRequest(payload)
		if err == nil && view.issuerAdvance.ExpectedHighwaterDigest != command.SubjectDigest {
			err = ErrCorrupt
		}
	case OperationOpenIssuerLane:
		view.issuerOpen, err = OpenIssuerHighwater(payload)
		if err == nil && (view.issuerOpen.HighwaterDigest != command.SubjectDigest ||
			view.issuerOpen.IssuerDigest != command.KeyDigest ||
			view.issuerOpen.HighwaterDigest != command.RequestDigest ||
			view.issuerOpen.HighwaterDigest != command.PlanRoot ||
			view.issuerOpen.Home != command.Home || view.issuerOpen.Revision != command.Revision ||
			view.issuerOpen.HighwaterSequence != 0 || view.issuerOpen.AdmittedSequence != 0) {
			err = ErrCorrupt
		}
	case OperationRetireExpiredPlanning:
		if len(payload) != RetireExpiredRequestBytes {
			err = ErrCorrupt
		}
	case OperationStageSinglePayload:
		view.singlePayload, err = openSinglePayload(payload)
		if err == nil {
			begin := view.singlePayload.Begin
			if begin.KeyDigest != command.KeyDigest || begin.RequestDigest != command.RequestDigest ||
				begin.PlanRoot != command.PlanRoot || begin.BuildDigest != command.SubjectDigest {
				err = ErrCorrupt
			}
		}
	case OperationCreateAcquireExecutionPin:
		view.createAcquire, err = openCreateAcquire(payload)
		if err == nil {
			head := view.createAcquire.Head
			home, homeErr := Home(head.Key)
			if homeErr != nil || home != command.Home || head.Revision != command.Revision ||
				head.KeyDigest != command.KeyDigest || head.RequestDigest != command.RequestDigest ||
				head.PlanRoot != command.PlanRoot ||
				CreateAcquireDigest(head, view.createAcquire.PinCommand) != command.SubjectDigest {
				err = ErrCorrupt
			}
		}
	case OperationPrepareReleaseComplete:
		view.prepareReleaseComplete, err = openPrepareReleaseComplete(payload)
		if err == nil {
			fused := view.prepareReleaseComplete
			subject, digestErr := PrepareReleaseCompleteDigest(fused.Prepared, fused.Release)
			if digestErr != nil || subject != command.SubjectDigest ||
				fused.Prepared.KeyDigest != command.KeyDigest ||
				fused.Prepared.RequestDigest != command.RequestDigest ||
				fused.Prepared.PlanRoot != command.PlanRoot ||
				fused.Release.KeyDigest != command.KeyDigest ||
				fused.Release.RequestDigest != command.RequestDigest ||
				fused.Release.PlanRoot != command.PlanRoot ||
				fused.Prepared.Revision != command.ExpectedRevision+1 {
				err = ErrCorrupt
			}
		}
	default:
		err = ErrCorrupt
	}
	if err != nil {
		return CommandView{}, ErrCorrupt
	}
	return view, nil
}

// ValidateCommand fully validates a nested lifecycle command without
// materializing pending StepRefs. Apply callers use OpenCommandInto with their
// own scratch when they need the decoded wave.
func ValidateCommand(raw []byte) error {
	_, err := OpenCommandInto(raw, nil)
	return err
}

func validateCommandShape(command Command) error {
	if !command.Operation.Valid() ||
		!nonzeroDigest(command.KeyDigest) || !nonzeroDigest(command.RequestDigest) ||
		!nonzeroDigest(command.PlanRoot) || !nonzeroDigest(command.SubjectDigest) ||
		!nonzeroDigest(command.ExpectedRangeIdentity) || command.Home == (LedgerHome{}) {
		return ErrCorrupt
	}
	if command.Operation == OperationCreate || command.Operation == OperationBeginPayloadBuild ||
		command.Operation == OperationOpenIssuerLane || command.Operation == OperationCreateAcquireExecutionPin {
		if command.ExpectedRevision != 0 || command.Revision != 1 {
			return ErrRevision
		}
	} else if command.Operation == OperationStageSinglePayload {
		if command.ExpectedRevision != 0 || command.Revision != 3 {
			return ErrRevision
		}
	} else if command.Operation == OperationPrepareReleaseComplete {
		if command.ExpectedRevision >= ^uint64(0)-2 || command.Revision != command.ExpectedRevision+3 {
			return ErrRevision
		}
	} else if command.Operation == OperationRetireExpiredPlanning {
		if command.ExpectedRevision >= ^uint64(0)-1 || command.Revision != command.ExpectedRevision+2 {
			return ErrRevision
		}
	} else if !nextRevision(command.ExpectedRevision, command.Revision) {
		return ErrRevision
	}
	if command.Seal && command.Operation != OperationAppendPages {
		return ErrCorrupt
	}
	return nil
}

// SemanticsDigest binds the sole command grammar, operation codes, record
// magics, and byte bounds for build/capability negotiation.
func SemanticsDigest() Digest {
	return semanticsDigestWithPerturb(-1, 0)
}

func semanticsDigestWithPerturb(perturb int, xor uint64) Digest {
	digest, _ := semanticsDigestWithPerturbAndCount(perturb, xor)
	return digest
}

func semanticsDigestWithPerturbAndCount(perturb int, xor uint64) (Digest, int) {
	hash := sha256.New()
	_, _ = hash.Write([]byte("vibedb/request-ledger/semantics\x00"))
	_, _ = hash.Write([]byte("payload-build-command-epoch-u64-reserved288-digest-bound;"))
	_, _ = hash.Write([]byte("schema-release-atomic-local-pin-and-certificate-current-gateway;"))
	_, _ = hash.Write([]byte("open-request-index-every-non-terminal-head-create-inserts-complete-deletes;"))
	_, _ = hash.Write([]byte("restart-admits-planning-expiry-row;resident-inline-plan-once;"))
	_, _ = hash.Write([]byte("retire-cleaned-expired-planning-deletes-head-installs-collected-not-executed-ack-releases-reservation;"))
	_, _ = hash.Write([]byte("fused-single-chunk-payload-build-stage-seal;"))
	_, _ = hash.Write([]byte("fused-inline-create-execution-pin-acquire;fused-prepare-terminal-pin-release-complete;"))
	_, _ = hash.Write([]byte("waves-carry-no-route-pin;"))
	_, _ = hash.Write([]byte("schema-pin-release-reclaims-holder-execution-session;"))
	_, _ = hash.Write([]byte("schema-pin-release-deletes-execution-pin-record;absent-pin-acquire-requires-sealed-head;"))
	_, _ = hash.Write(notExecutedDomain)
	for _, magic := range [...][4]byte{
		commandMagic, headMagic, pageMagic, planMagic, pageBatchMagic,
		pendingWaveMagic, continuationMagic, terminalMagic, ackMagic,
		gcRequestMagic, payloadBuildMagic, payloadChunkMagic,
		payloadCleanupMagic, preparedTerminalMagic, schemaPinReleaseMagic,
		planningExpiryMagic, planningRestartMagic, planningCleanupMagic, planningExpiryIndexMagic,
		readyMagic, principalQuotaMagic,
		issuerHighwaterMagic, issuerSequenceMagic, issuerAdvanceMagic,
	} {
		_, _ = hash.Write(magic[:])
	}
	values := [...]uint64{
		CommandFormat, MaxCommandBytes, MaxLifecyclePayloadBytes,
		MaxInlinePlanBytes, MaxPlanPageBytes, MaxPlanBytes, MaxTargetBytes,
		MaxPendingWaveSteps, MaxPendingWaveRecordBytes, MaxContinuationCursorBytes,
		MaxContinuationObservationBytes, MaxContinuationRecordBytes,
		MaxTerminalResultBytes, AckRequestBytes, AckRecordBytes,
		MaxDynamicWavePayloadBytes, MaxDynamicWavePayloadChunks,
		GCRequestBytes, MaxAckGCDeleteRows,
		PayloadCleanupRequestBytes,
		MaxPreparedTerminalResultBytes, MaxPreparedTerminalRecordBytes,
		MaxSchemaPinReleaseRecordBytes,
		PlanningExpiryRequestBytes, PlanningRestartRequestBytes, PlanningCleanupRequestBytes,
		PlanningExpiryKeyBytes, PlanningExpiryRecordBytes,
		MaxPlanningLeaseSpan, MaxPlanningLeaseDurationNanos, UnmaterializedPlanningLeaseExpiryIndex,
		ReadyStorageKeyBytes, ReadyRecordBytes, PrincipalQuotaKeyBytes, PrincipalQuotaRecordBytes,
		IssuerHighwaterKeyBytes, IssuerHighwaterRecordBytes,
		IssuerSequenceKeyBytes, IssuerSequenceRecordBytes, IssuerAdvanceRequestBytes,
		IssuerSequenceReservationBytes, IssuerHighwaterResidentBytes,
		PreparedTerminalReservationBytes,
		SchemaPinReleaseReservationBytes, ReadyReservationBytes,
		commandHeaderBytes, headHeaderBytes, pageHeaderBytes, planHeaderBytes,
		pageBatchHeaderBytes, pendingWaveHeaderBytes, stepRefBytes,
		continuationHeaderBytes, terminalHeaderBytes, payloadBuildBytes,
		payloadChunkHeaderBytes,
		preparedTerminalHeaderBytes, schemaPinReleaseHeaderBytes,
		uint64(StoragePrefix), uint64(StorageHead), uint64(StoragePlanPage), uint64(StoragePending), uint64(StorageTerminal),
		uint64(StorageAck), uint64(StorageContinuation), uint64(StoragePayloadChunk), uint64(StoragePayloadBuild),
		uint64(StoragePrepared), uint64(StorageSchemaPin),
		FixedStorageKeyBytes, PageStorageKeyBytes, PayloadStorageKeyBytes,
		uint64(ScopeAuthenticated), uint64(ScopeLocalInstall),
		uint64(PhasePlanning), uint64(PhaseExpired), uint64(PhaseSealed), uint64(PhasePrepared),
		uint64(PhaseTerminal), uint64(PhaseAcked),
		uint64(OutcomeCommitted), uint64(OutcomeAborted),
		uint64(PayloadSourcePlan), uint64(PayloadSourceDynamic),
		uint64(PayloadBuildStaging), uint64(PayloadBuildSealed),
		uint64(AckGCCollecting), uint64(AckGCComplete),
		uint64(OperationCreate), uint64(OperationAppendPages), uint64(OperationSeal),
		uint64(OperationPutPending), uint64(OperationAdvance), uint64(OperationComplete),
		uint64(OperationAck), uint64(OperationGC), uint64(OperationStagePayloadChunk),
		uint64(OperationSealPayload), uint64(OperationBeginPayloadBuild),
		uint64(OperationExpirePlanning),
		uint64(OperationCleanupPayload),
		uint64(OperationPrepareTerminal), uint64(OperationReleaseSchemaPin),
		uint64(OperationRestartPlanning), uint64(OperationCleanupPlanning),
		uint64(OperationAdvanceIssuerHighwater),
		uint64(OperationOpenIssuerLane),
		uint64(OperationRetireExpiredPlanning), RetireExpiredRequestBytes,
		uint64(OperationStageSinglePayload),
		uint64(OperationCreateAcquireExecutionPin), uint64(OperationPrepareReleaseComplete),
		uint64(SchemaPinReleaseProposal), uint64(SchemaPinReleased),
		uint64(IssuerSequenceActive), uint64(IssuerSequenceGCComplete),
		uint64(IssuerHighwaterStoragePrefix), uint64(IssuerSequenceStoragePrefix),
		uint64(ReadyStoragePrefix), uint64(PlanningExpiryStoragePrefix), uint64(PrincipalQuotaStoragePrefix),
		uint64(OpenRequestStoragePrefix), OpenRequestKeyBytes, OpenRequestValueBytes,
		uint64(OpenRequestValueMarker), OpenRequestBytes,
		uint64(ReadinessDeriveWave), uint64(ReadinessDispatchPending),
		uint64(ReadinessPlanningExpiry), uint64(ReadinessRestartPlanning),
		uint64(ReadinessDynamicBuild), uint64(ReadinessPayloadCleanup),
		uint64(ReadinessTerminalPrepared), uint64(ReadinessComplete),
	}
	var fixed [8]byte
	for index, value := range values {
		if index == perturb {
			value ^= xor
		}
		binary.LittleEndian.PutUint64(fixed[:], value)
		_, _ = hash.Write(fixed[:])
	}
	var digest Digest
	_ = hash.Sum(digest[:0])
	return digest, len(values)
}
