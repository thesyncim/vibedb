package requestledger

// OperationStageSinglePayload replaces the fixed sequence BeginPayloadBuild,
// StagePayloadChunk and SealPayload that a fault-free wave proposes back to
// back for a payload of one chunk. The payload is the Staging build record at
// revision 1 followed by its only chunk; the command applies as that
// sequence, in order, inside one replicated entry, moves the build from
// absent to revision 3, leaves the same durable records, and returns the
// completion of the last step.

// AppendSinglePayload encodes the fused single-chunk payload: the Staging
// build at revision 1 and its only chunk.
func AppendSinglePayload(dst []byte, build PayloadBuildRecord, chunk PayloadChunkRecord) ([]byte, error) {
	if _, _, err := singlePayloadSteps(build, chunk); err != nil {
		return dst, err
	}
	start := len(dst)
	dst, err := AppendPayloadBuild(dst, build)
	if err != nil {
		return dst[:start], err
	}
	dst, err = AppendPayloadChunk(dst, chunk)
	if err != nil {
		return dst[:start], err
	}
	if len(dst)-start > MaxLifecyclePayloadBytes {
		return dst[:start], ErrTooLarge
	}
	return dst, nil
}

// SinglePayloadView is one decoded fused single-chunk payload with the build
// records of each step it replaces.
type SinglePayloadView struct {
	BeginRaw, ChunkRaw []byte
	Begin, Staged      PayloadBuildRecord
	Sealed             PayloadBuildRecord
	Chunk              PayloadChunkRecord
}

func openSinglePayload(raw []byte) (SinglePayloadView, error) {
	if len(raw) <= payloadBuildBytes {
		return SinglePayloadView{}, ErrCorrupt
	}
	begin, err := OpenPayloadBuild(raw[:payloadBuildBytes])
	if err != nil {
		return SinglePayloadView{}, ErrCorrupt
	}
	chunkRaw := raw[payloadBuildBytes:len(raw):len(raw)]
	chunk, err := OpenPayloadChunk(chunkRaw)
	if err != nil {
		return SinglePayloadView{}, ErrCorrupt
	}
	staged, sealed, err := singlePayloadSteps(begin, chunk)
	if err != nil {
		return SinglePayloadView{}, ErrCorrupt
	}
	return SinglePayloadView{
		BeginRaw: raw[:payloadBuildBytes:payloadBuildBytes], ChunkRaw: chunkRaw,
		Begin: begin, Staged: staged, Sealed: sealed, Chunk: chunk,
	}, nil
}

// singlePayloadSteps derives the staged and sealed build records the
// three-step path would write for a one-chunk payload.
func singlePayloadSteps(begin PayloadBuildRecord, chunk PayloadChunkRecord) (PayloadBuildRecord, PayloadBuildRecord, error) {
	if validatePayloadBuild(begin) != nil || begin.Phase != PayloadBuildStaging || begin.Revision != 1 ||
		begin.ChunkCount != 1 || begin.NextChunkOrdinal != 0 {
		return PayloadBuildRecord{}, PayloadBuildRecord{}, ErrInvalidState
	}
	staged, err := AdvancePayloadBuild(begin, chunk, 2)
	if err != nil {
		return PayloadBuildRecord{}, PayloadBuildRecord{}, err
	}
	sealed, err := SealPayloadBuild(staged, 3)
	if err != nil {
		return PayloadBuildRecord{}, PayloadBuildRecord{}, err
	}
	return staged, sealed, nil
}

// FusedSteps returns the commands a fused operation applies, in order, each
// exactly as the unfused gateway would have proposed it. It returns false for
// any other operation.
func (view CommandView) FusedSteps() ([]CommandView, bool) {
	base := view.Command
	base.Payload, base.Seal = nil, false
	switch view.Operation {
	case OperationStageSinglePayload:
		single := view.singlePayload
		sealedRaw, err := AppendPayloadBuild(nil, single.Sealed)
		if err != nil {
			return nil, false
		}
		begin, stage, seal := base, base, base
		begin.Operation, begin.ExpectedRevision, begin.Revision, begin.Payload =
			OperationBeginPayloadBuild, 0, 1, single.BeginRaw
		stage.Operation, stage.ExpectedRevision, stage.Revision, stage.Payload =
			OperationStagePayloadChunk, 1, 2, single.ChunkRaw
		seal.Operation, seal.ExpectedRevision, seal.Revision, seal.Payload =
			OperationSealPayload, 2, 3, sealedRaw
		return []CommandView{
			{Command: begin, raw: view.raw, payloadBuild: single.Begin},
			{Command: stage, raw: view.raw, payloadChunk: single.Chunk},
			{Command: seal, raw: view.raw, payloadBuild: single.Sealed},
		}, true
	default:
		return nil, false
	}
}

// SinglePayload returns the decoded fused single-chunk payload.
func (view CommandView) SinglePayload() (SinglePayloadView, bool) {
	return view.singlePayload, view.Operation == OperationStageSinglePayload
}
