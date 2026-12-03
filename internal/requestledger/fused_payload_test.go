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
