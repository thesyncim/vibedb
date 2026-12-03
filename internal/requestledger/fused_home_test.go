package requestledger

import (
	"bytes"
	"testing"
)

// The fused Create-and-Acquire decodes to exactly the Create it replaces and
// the exact pin command, and binds its subject to both.
func TestCreateAcquireCommandDecodesToItsCreate(t *testing.T) {
	head, _, _ := testHead(t, false)
	if head.Phase != PhaseSealed {
		t.Fatalf("inline head phase %d", head.Phase)
	}
	home, _ := Home(head.Key)
	pin := bytes.Repeat([]byte{0x5c}, MaxExecutionPinCommandBytes)
	payload, err := AppendCreateAcquire(nil, head, pin)
	if err != nil {
		t.Fatal(err)
	}
	command := Command{
		Operation: OperationCreateAcquireExecutionPin, Revision: 1,
		KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
		SubjectDigest: CreateAcquireDigest(head, pin), ExpectedRangeIdentity: testDigest("range"), Home: home,
		Payload: payload,
	}
	raw, err := AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	view, err := OpenCommandInto(raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	fused, ok := view.CreateAcquire()
	if !ok || !bytes.Equal(fused.PinCommand, pin) {
		t.Fatal("pin command did not round trip")
	}
	create, ok := view.CreateStep()
	headRaw, _ := AppendHead(nil, head)
	if !ok || create.Operation != OperationCreate || create.ExpectedRevision != 0 || create.Revision != 1 ||
		create.SubjectDigest != head.TerminalContractDigest || !bytes.Equal(create.Payload, headRaw) {
		t.Fatalf("create step %+v", create.Command)
	}
	if got, ok := create.Head(); !ok || got.KeyDigest != head.KeyDigest {
		t.Fatal("create step head")
	}
	other := bytes.Repeat([]byte{0x5d}, MaxExecutionPinCommandBytes)
	wrong := command
	wrong.SubjectDigest = CreateAcquireDigest(head, other)
	wrongRaw, _ := AppendCommand(nil, wrong)
	if _, err = OpenCommandInto(wrongRaw, nil); err == nil {
		t.Fatal("create-acquire accepted a subject that names another pin command")
	}
	paged := head
	paged.Phase = PhasePlanning
	if _, err = AppendCreateAcquire(nil, paged, pin); err == nil {
		t.Fatal("create-acquire accepted a head that is not sealed at Create")
	}
}

// The fused terminal command decodes to exactly the PrepareTerminal and
// ReleaseSchemaPin it replaces and the Complete that follows them.
func TestPrepareReleaseCompleteDecodesToItsSteps(t *testing.T) {
	head, prepared, released, terminal := terminalFixture(t, false)
	home, _ := Home(head.Key)
	preparedHead := head
	preparedHead.Phase, preparedHead.Revision = PhasePrepared, prepared.Revision
	preparedHead.SchemaPinReleaseCertificateDigest = Digest{}
	intent, err := NewSchemaPinRelease(preparedHead, prepared, prepared.Revision+1, []byte("exact-schema-release-command"))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := AppendPrepareReleaseComplete(nil, prepared, intent)
	if err != nil {
		t.Fatal(err)
	}
	subject, err := PrepareReleaseCompleteDigest(prepared, intent)
	if err != nil {
		t.Fatal(err)
	}
	command := Command{
		Operation: OperationPrepareReleaseComplete, ExpectedRevision: prepared.Revision - 1,
		Revision: prepared.Revision + 2, KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest,
		PlanRoot: head.PlanRoot, SubjectDigest: subject, ExpectedRangeIdentity: testDigest("range"),
		Home: home, Payload: payload,
	}
	raw, err := AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	view, err := OpenCommandInto(raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	prepare, release, ok := view.TerminalSteps()
	preparedRaw, _ := AppendPreparedTerminal(nil, prepared)
	intentRaw, _ := AppendSchemaPinRelease(nil, intent)
	if !ok || prepare.Operation != OperationPrepareTerminal || prepare.ExpectedRevision != prepared.Revision-1 ||
		prepare.Revision != prepared.Revision || prepare.SubjectDigest != prepared.PreparedDigest ||
		!bytes.Equal(prepare.Payload, preparedRaw) {
		t.Fatalf("prepare step %+v", prepare.Command)
	}
	if release.Operation != OperationReleaseSchemaPin || release.ExpectedRevision != prepared.Revision ||
		release.Revision != intent.Revision || release.SubjectDigest != intent.RecordDigest ||
		!bytes.Equal(release.Payload, intentRaw) {
		t.Fatalf("release step %+v", release.Command)
	}
	terminalRaw, _ := AppendTerminal(nil, terminal)
	complete, ok := view.CompleteStep(terminal, terminalRaw)
	if !ok || complete.Operation != OperationComplete || complete.ExpectedRevision != intent.Revision ||
		complete.Revision != command.Revision || complete.SubjectDigest != terminal.ResultDigest {
		t.Fatalf("complete step %+v", complete.Command)
	}
	if got, ok := complete.Terminal(); !ok || got.ResultDigest != terminal.ResultDigest {
		t.Fatal("complete step terminal")
	}
	// The released record is not a proposal: the fused command carries only
	// what its gateway can know before the release applies.
	if _, err = AppendPrepareReleaseComplete(nil, prepared, released); err == nil {
		t.Fatal("fused terminal accepted a release that already carries its proof")
	}
	wrong := command
	wrong.SubjectDigest[0] ^= 1
	wrongRaw, _ := AppendCommand(nil, wrong)
	if _, err = OpenCommandInto(wrongRaw, nil); err == nil {
		t.Fatal("fused terminal accepted a subject that does not bind its records")
	}
}
