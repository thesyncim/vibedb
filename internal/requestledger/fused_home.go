package requestledger

import (
	"crypto/sha256"
	"encoding/binary"
)

// Two fused operations fold the ledger-home steps of a request into the
// entries that already carry them. The execution pin lives in the ledger-home
// group, so a ledger entry can apply its transition in the same batch, as
// ReleaseSchemaPin already does for the release.
//
//   - OperationCreateAcquireExecutionPin: Create of a request whose plan is
//     inline (Sealed at Create) and the Acquire of its execution pin. The
//     payload is the Create head template followed by the exact
//     MaxExecutionPinCommandBytes Acquire command. The head moves from absent
//     to revision 1, as for Create; the pin record moves from absent to
//     active. Nothing is written unless both apply.
//   - OperationPrepareReleaseComplete: PrepareTerminal, ReleaseSchemaPin and
//     Complete. The payload is the prepared terminal record, length-prefixed,
//     followed by the schema-pin release proposal; the terminal record is the
//     one Complete would carry, derived at apply from the release proof the
//     same batch installs. The head moves three revisions.

var (
	prepareReleaseCompleteDomain = []byte("vibedb/request-ledger/prepare-release-complete\x00")
	createAcquireDomain          = []byte("vibedb/request-ledger/create-acquire-execution-pin\x00")
)

// CreateAcquireView is one decoded fused Create-and-Acquire payload.
type CreateAcquireView struct {
	HeadRaw, PinCommand []byte
	Head                HeadRecord
}

// AppendCreateAcquire encodes the Create head template and the exact pin
// Acquire command.
func AppendCreateAcquire(dst []byte, head HeadRecord, pinCommand []byte) ([]byte, error) {
	if len(pinCommand) != MaxExecutionPinCommandBytes || head.Phase != PhaseSealed {
		return dst, ErrInvalidState
	}
	start := len(dst)
	dst, err := AppendHead(dst, head)
	if err != nil {
		return dst[:start], err
	}
	dst = append(dst, pinCommand...)
	if len(dst)-start > MaxLifecyclePayloadBytes {
		return dst[:start], ErrTooLarge
	}
	return dst, nil
}

// CreateAcquireDigest binds the Create template's contract and the exact pin
// command one fused Create-and-Acquire carries.
func CreateAcquireDigest(head HeadRecord, pinCommand []byte) Digest {
	const domain = "vibedb/request-ledger/create-acquire-execution-pin\x00"
	var material [len(domain) + 2*sha256.Size]byte
	at := copy(material[:], createAcquireDomain)
	at += copy(material[at:], head.TerminalContractDigest[:])
	pin := sha256.Sum256(pinCommand)
	copy(material[at:], pin[:])
	return Digest(sha256.Sum256(material[:]))
}

func openCreateAcquire(raw []byte) (CreateAcquireView, error) {
	if len(raw) <= MaxExecutionPinCommandBytes {
		return CreateAcquireView{}, ErrCorrupt
	}
	split := len(raw) - MaxExecutionPinCommandBytes
	head, err := OpenHead(raw[:split])
	if err != nil || head.Phase != PhaseSealed || head.Revision != 1 {
		return CreateAcquireView{}, ErrCorrupt
	}
	return CreateAcquireView{
		HeadRaw: raw[:split:split], PinCommand: raw[split:len(raw):len(raw)], Head: head,
	}, nil
}

// PrepareReleaseCompleteView is one decoded fused terminal payload.
type PrepareReleaseCompleteView struct {
	PreparedRaw, ReleaseRaw []byte
	Prepared                PreparedTerminalRecord
	Release                 SchemaPinReleaseRecord
}

// AppendPrepareReleaseComplete encodes the prepared terminal record and the
// schema-pin release proposal the fused terminal command carries.
func AppendPrepareReleaseComplete(dst []byte, prepared PreparedTerminalRecord, release SchemaPinReleaseRecord) ([]byte, error) {
	if _, err := PrepareReleaseCompleteDigest(prepared, release); err != nil {
		return dst, err
	}
	start := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	dst, err := AppendPreparedTerminal(dst, prepared)
	if err != nil {
		return dst[:start], err
	}
	binary.LittleEndian.PutUint32(dst[start:start+4], uint32(len(dst)-start-4))
	dst, err = AppendSchemaPinRelease(dst, release)
	if err != nil {
		return dst[:start], err
	}
	if len(dst)-start > MaxLifecyclePayloadBytes {
		return dst[:start], ErrTooLarge
	}
	return dst, nil
}

// PrepareReleaseCompleteDigest binds the exact prepared record and release
// proposal one fused terminal command carries.
func PrepareReleaseCompleteDigest(prepared PreparedTerminalRecord, release SchemaPinReleaseRecord) (Digest, error) {
	if validatePreparedTerminal(prepared) != nil || validateSchemaPinRelease(release) != nil ||
		release.Phase != SchemaPinReleaseProposal || release.PreparedTerminalDigest != prepared.PreparedDigest ||
		release.Revision != prepared.Revision+1 {
		return Digest{}, ErrCorrupt
	}
	var material [len("vibedb/request-ledger/prepare-release-complete\x00") + 2*sha256.Size]byte
	at := copy(material[:], prepareReleaseCompleteDomain)
	at += copy(material[at:], prepared.PreparedDigest[:])
	copy(material[at:], release.RecordDigest[:])
	return Digest(sha256.Sum256(material[:])), nil
}

func openPrepareReleaseComplete(raw []byte) (PrepareReleaseCompleteView, error) {
	if len(raw) < 4 {
		return PrepareReleaseCompleteView{}, ErrCorrupt
	}
	length := uint64(binary.LittleEndian.Uint32(raw[:4]))
	if length == 0 || length >= uint64(len(raw)-4) {
		return PrepareReleaseCompleteView{}, ErrCorrupt
	}
	split := 4 + int(length)
	prepared, err := OpenPreparedTerminal(raw[4:split])
	if err != nil {
		return PrepareReleaseCompleteView{}, ErrCorrupt
	}
	release, err := OpenSchemaPinRelease(raw[split:])
	if err != nil {
		return PrepareReleaseCompleteView{}, ErrCorrupt
	}
	if _, err = PrepareReleaseCompleteDigest(prepared, release); err != nil {
		return PrepareReleaseCompleteView{}, ErrCorrupt
	}
	return PrepareReleaseCompleteView{
		PreparedRaw: raw[4:split:split], ReleaseRaw: raw[split:len(raw):len(raw)],
		Prepared: prepared, Release: release,
	}, nil
}

// CreateStep returns the Create command a fused Create-and-Acquire replaces,
// exactly as the unfused gateway would have proposed it.
func (view CommandView) CreateStep() (CommandView, bool) {
	if view.Operation != OperationCreateAcquireExecutionPin {
		return CommandView{}, false
	}
	create := view.Command
	create.Operation, create.SubjectDigest, create.Payload = OperationCreate,
		view.createAcquire.Head.TerminalContractDigest, view.createAcquire.HeadRaw
	return CommandView{Command: create, raw: view.raw, head: view.createAcquire.Head}, true
}

// CreateAcquire returns the decoded fused Create-and-Acquire payload.
func (view CommandView) CreateAcquire() (CreateAcquireView, bool) {
	return view.createAcquire, view.Operation == OperationCreateAcquireExecutionPin
}

// PrepareReleaseComplete returns the decoded fused terminal payload.
func (view CommandView) PrepareReleaseComplete() (PrepareReleaseCompleteView, bool) {
	return view.prepareReleaseComplete, view.Operation == OperationPrepareReleaseComplete
}

// TerminalSteps returns the PrepareTerminal and ReleaseSchemaPin commands a
// fused terminal command replaces, exactly as the unfused gateway would have
// proposed them. Complete follows them with the terminal record apply derives.
func (view CommandView) TerminalSteps() (CommandView, CommandView, bool) {
	if view.Operation != OperationPrepareReleaseComplete {
		return CommandView{}, CommandView{}, false
	}
	fused := view.prepareReleaseComplete
	prepare, release := view.Command, view.Command
	prepare.Operation, prepare.ExpectedRevision, prepare.Revision = OperationPrepareTerminal,
		view.ExpectedRevision, view.ExpectedRevision+1
	prepare.SubjectDigest, prepare.Payload = fused.Prepared.PreparedDigest, fused.PreparedRaw
	release.Operation, release.ExpectedRevision, release.Revision = OperationReleaseSchemaPin,
		view.ExpectedRevision+1, view.ExpectedRevision+2
	release.SubjectDigest, release.Payload = fused.Release.RecordDigest, fused.ReleaseRaw
	return CommandView{Command: prepare, raw: view.raw, prepared: fused.Prepared},
		CommandView{Command: release, raw: view.raw, schemaPin: fused.Release}, true
}

// CompleteStep returns the Complete command that carries terminal, as the
// unfused gateway would have proposed it after the fused command's release.
func (view CommandView) CompleteStep(terminal TerminalRecord, terminalRaw []byte) (CommandView, bool) {
	if view.Operation != OperationPrepareReleaseComplete {
		return CommandView{}, false
	}
	complete := view.Command
	complete.Operation, complete.ExpectedRevision, complete.Revision = OperationComplete,
		view.Revision-1, view.Revision
	complete.SubjectDigest, complete.Payload = terminal.ResultDigest, terminalRaw
	return CommandView{Command: complete, raw: view.raw, terminal: terminal}, true
}
