package replication

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
)

func testExecutionPinNested(t testing.TB) []byte {
	t.Helper()
	digest := func(seed byte) executionpin.Digest {
		var value executionpin.Digest
		value[0], value[31] = seed, seed^0xff
		return value
	}
	id := func(seed byte) executionpin.ID {
		var value executionpin.ID
		value[0], value[15] = seed, seed^0xff
		return value
	}
	binding := executionpin.Binding{
		RequestKey: testExecutionPinRequestKey(1), RequestDigest: digest(2),
		CatalogGeneration:    3,
		SchemaManifestDigest: digest(5), TransactionManifestDigest: digest(6),
		TargetAuthorityRoot: digest(7), TargetCount: 8,
		ExecutionContractDigest: digest(9), LedgerHomeGroup: id(10),
	}
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := executionpin.AppendCommand(nil, executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: id(11), AuthorityGeneration: 12,
		NextController: id(10), NextControllerEpoch: 11, NextLeaseExpiry: 12,
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestExecutionPinCommandKindAuthorityAndNestedBytesAreFrozen(t *testing.T) {
	if CommandExecutionPin != 10 || commandWireExecutionPin != 10 ||
		CommandAuthorityExecutionSession != 5 || validCommandAuthorityClass(commandAuthorityRetired3) {
		t.Fatalf("frozen assignments kind=%d wire=%d authority=%d",
			CommandExecutionPin, commandWireExecutionPin, CommandAuthorityExecutionSession)
	}
	command := testCommand()
	command.Kind = CommandExecutionPin
	command.AuthorityClass = CommandAuthorityExecutionSession
	command.Transaction = nil
	command.Batches = nil
	command.ExecutionPin = testExecutionPinNested(t)
	encoded, err := AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	view, err := OpenCommand(encoded)
	if err != nil || view.Kind() != CommandExecutionPin ||
		view.AuthorityClass != CommandAuthorityExecutionSession ||
		!bytes.Equal(view.ExecutionPinBytes(), command.ExecutionPin) ||
		view.RelationCount() != 0 || view.MutationCount() != 0 {
		t.Fatalf("execution-pin view = %+v, %v", view, err)
	}
	opened, err := view.OpenExecutionPin()
	if err != nil || opened.Operation != executionpin.OperationAcquire {
		t.Fatalf("nested = %+v, %v", opened, err)
	}
	authorityDigest, ok := ExecutionPinAuthorityDigest(view)
	if !ok || authorityDigest == (Digest{}) {
		t.Fatalf("execution-pin authority digest = %x,%v", authorityDigest, ok)
	}
	ordinaryBytes, ordinaryErr := AppendCommand(nil, testCommand())
	if ordinaryErr != nil {
		t.Fatal(ordinaryErr)
	}
	ordinary, ordinaryErr := OpenCommand(ordinaryBytes)
	if ordinaryErr != nil {
		t.Fatal(ordinaryErr)
	}
	if _, ok = ExecutionPinAuthorityDigest(ordinary); ok {
		t.Fatal("ordinary data command exposed an execution-pin authority digest")
	}
	wrong := command
	wrong.AuthorityClass = CommandAuthorityTopology
	if _, err := AppendCommand(nil, wrong); err == nil {
		t.Fatal("topology authority encoded an execution-pin command")
	}
	wrong = command
	wrong.Kind = CommandMutationBatch
	if _, err := AppendCommand(nil, wrong); err == nil {
		t.Fatal("ordinary mutation encoded a hidden execution-pin body")
	}
	// The retired class codes 3, 4 and 7 are refused on both sides of the
	// codec: they cannot be encoded, and a correctly sealed envelope naming
	// one does not decode, for an execution-pin command or any other kind.
	for _, class := range []CommandAuthorityClass{commandAuthorityRetired3, 4, 7} {
		wrong = command
		wrong.AuthorityClass = class
		if _, err := AppendCommand(nil, wrong); err == nil {
			t.Fatalf("retired authority class %d encoded an execution-pin command", class)
		}
		for _, raw := range [][]byte{encoded, ordinaryBytes} {
			retired := append([]byte(nil), raw...)
			retired[11] = byte(class)
			sealEnvelope(retired)
			if _, err := OpenCommand(retired); err == nil {
				t.Fatalf("a sealed command naming retired authority class %d decoded", class)
			}
		}
	}

	// A pin binding must name a canonical request key: executionpin checks
	// only that the opaque bytes are nonzero, so admission decodes them.
	nested, err := executionpin.OpenCommand(command.ExecutionPin)
	if err != nil {
		t.Fatal(err)
	}
	nested.Binding.RequestKey[0] = 0x7f // not a valid ScopeKind
	nested.PinID, err = executionpin.DerivePinID(nested.Binding)
	if err != nil {
		t.Fatal(err)
	}
	opaque, err := executionpin.AppendCommand(nil, nested)
	if err != nil {
		t.Fatal(err)
	}
	wrong = command
	wrong.ExecutionPin = opaque
	if _, err := AppendCommand(nil, wrong); err == nil {
		t.Fatal("execution-pin command with an undecodable request key encoded")
	}
	if _, err := openExecutionPinCommand(opaque); err == nil {
		t.Fatal("command open admitted an undecodable request key")
	}
	if _, err := openExecutionPinCommand(command.ExecutionPin); err != nil {
		t.Fatalf("command open refused a canonical request key: %v", err)
	}
}
