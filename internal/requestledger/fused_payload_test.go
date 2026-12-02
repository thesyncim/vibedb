package requestledger

import (
	"bytes"
	"testing"
)

// The fused single-chunk command decodes to exactly the three commands it
// replaces, refuses a multi-chunk build, and binds its subject to the build.
func TestSinglePayloadCommandDecodesToItsThreeSteps(t *testing.T) {
	head, _, _ := testHead(t, false)
	home, _ := Home(head.Key)
	exact := []byte("one chunk of dynamic wave payload")
	accumulator, err := NewPayloadRootAccumulator(head.KeyDigest, uint64(len(exact)))
	if err != nil {
		t.Fatal(err)
	}
	if err = accumulator.Append(exact); err != nil {
		t.Fatal(err)
	}
	root, err := accumulator.Root()
	if err != nil {
		t.Fatal(err)
	}
	build, err := NewPayloadBuild(head, root, uint64(len(exact)), 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	chunk, err := NewPayloadChunk(build, exact)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := AppendSinglePayload(nil, build, chunk)
	if err != nil {
		t.Fatal(err)
	}
	command := Command{
		Operation: OperationStageSinglePayload, ExpectedRevision: 0, Revision: 3,
		KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
		SubjectDigest: build.BuildDigest, ExpectedRangeIdentity: testDigest("range"), Home: home,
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
	steps, ok := view.FusedSteps()
	if !ok || len(steps) != 3 {
		t.Fatalf("steps = %d, %t", len(steps), ok)
	}
	staged, _ := AdvancePayloadBuild(build, chunk, 2)
	sealed, _ := SealPayloadBuild(staged, 3)
	beginRaw, _ := AppendPayloadBuild(nil, build)
	chunkRaw, _ := AppendPayloadChunk(nil, chunk)
	sealedRaw, _ := AppendPayloadBuild(nil, sealed)
	for index, want := range []struct {
		operation          Operation
		expected, revision uint64
		payload            []byte
	}{
		{OperationBeginPayloadBuild, 0, 1, beginRaw},
		{OperationStagePayloadChunk, 1, 2, chunkRaw},
		{OperationSealPayload, 2, 3, sealedRaw},
	} {
		step := steps[index]
		if step.Operation != want.operation || step.ExpectedRevision != want.expected ||
			step.Revision != want.revision || !bytes.Equal(step.Payload, want.payload) ||
			step.SubjectDigest != build.BuildDigest || step.KeyDigest != head.KeyDigest {
			t.Fatalf("step %d = %+v", index, step.Command)
		}
	}
	wrong := command
	wrong.SubjectDigest[0] ^= 1
	wrongRaw, _ := AppendCommand(nil, wrong)
	if _, err = OpenCommandInto(wrongRaw, nil); err == nil {
		t.Fatal("single payload accepted a subject that is not its build")
	}
	twoChunks, err := NewPayloadBuild(head, root, MaxPlanPageBytes+1, 2, 1)
	if err == nil {
		if _, err = AppendSinglePayload(nil, twoChunks, chunk); err == nil {
			t.Fatal("single payload accepted a two-chunk build")
		}
	}
}

// The fused release-and-cleanup command decodes to the release and the
// cleanup it replaces and binds its subject to both records.
func TestReleaseCleanupCommandDecodesToItsTwoSteps(t *testing.T) {
	head, _, _ := testHead(t, false)
	home, _ := Home(head.Key)
	acquired := testAcquiredRoutePin(t, head)
	releasing, err := BeginRoutePinRelease(acquired, acquired.Revision+1, []byte("exact-release-command"))
	if err != nil {
		t.Fatal(err)
	}
	released, err := RecordVerifiedRoutePinReleased(releasing, releasing.Revision+1, []byte("exact-release-completion"))
	if err != nil {
		t.Fatal(err)
	}
	request := PayloadCleanupRequest{BuildDigest: testDigest("build"), MaxRows: MaxAckGCDeleteRows, MaxBytes: 1 << 20}
	payload, err := AppendReleaseCleanup(nil, released, request)
	if err != nil {
		t.Fatal(err)
	}
	subject, err := ReleaseCleanupDigest(released, request)
	if err != nil {
		t.Fatal(err)
	}
	command := Command{
		Operation: OperationReleaseRoutePinCleanupPayload, ExpectedRevision: 8, Revision: 10,
		KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
		SubjectDigest: subject, ExpectedRangeIdentity: testDigest("range"), Home: home, Payload: payload,
	}
	raw, err := AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	view, err := OpenCommandInto(raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	steps, ok := view.FusedSteps()
	routeRaw, _ := AppendRoutePin(nil, released)
	requestRaw, _ := AppendPayloadCleanupRequest(nil, request)
	if !ok || len(steps) != 2 ||
		steps[0].Operation != OperationRecordRoutePinReleased || steps[0].ExpectedRevision != 8 ||
		steps[0].Revision != 9 || steps[0].SubjectDigest != released.RecordDigest ||
		!bytes.Equal(steps[0].Payload, routeRaw) ||
		steps[1].Operation != OperationCleanupPayload || steps[1].ExpectedRevision != 9 ||
		steps[1].Revision != 10 || steps[1].SubjectDigest != request.BuildDigest ||
		!bytes.Equal(steps[1].Payload, requestRaw) {
		t.Fatalf("steps = %+v", steps)
	}
	other := request
	other.MaxRows--
	otherSubject, _ := ReleaseCleanupDigest(released, other)
	if otherSubject == subject {
		t.Fatal("release-and-cleanup subject omits the cleanup budget")
	}
	if _, err = AppendReleaseCleanup(nil, releasing, request); err == nil {
		t.Fatal("release-and-cleanup accepted a route pin that is not released")
	}
}
