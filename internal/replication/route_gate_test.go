package replication

import (
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/routegate"
)

func testRouteGateDrain(t testing.TB) []byte {
	t.Helper()
	gate, err := routegate.AppendCommand(nil, routegate.Command{
		Operation: routegate.OperationBeginExclusive, Epoch: 9,
		Identity: routegate.Identity(sha256.Sum256([]byte("drain"))),
		Binding:  routegate.Binding(sha256.Sum256([]byte("plan"))),
	})
	if err != nil {
		t.Fatal(err)
	}
	return gate
}

func TestRouteGateCommandRoundTripAndZeroAllocation(t *testing.T) {
	gateBytes := testRouteGateDrain(t)
	gate, err := routegate.OpenCommand(gateBytes)
	if err != nil {
		t.Fatal(err)
	}
	command := testCommand()
	command.Kind, command.AuthorityClass = CommandRouteGate, CommandAuthorityTopology
	command.Batches = nil
	command.RouteGate = gateBytes
	first, err := AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	storage := make([]byte, 0, len(first))
	encoded, err := AppendCommand(storage[:0], command)
	if err != nil {
		t.Fatal(err)
	}
	view, err := OpenCommand(encoded)
	if err != nil || view.Kind() != CommandRouteGate {
		t.Fatalf("OpenCommand = %d, %v", view.Kind(), err)
	}
	opened, err := view.OpenRouteGate()
	if err != nil || opened != gate {
		t.Fatalf("OpenRouteGate = %+v, %v", opened, err)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		bytes, appendErr := AppendCommand(storage[:0], command)
		if appendErr != nil {
			panic(appendErr)
		}
		openedView, openErr := OpenCommand(bytes)
		if openErr != nil {
			panic(openErr)
		}
		if _, openErr = openedView.OpenRouteGate(); openErr != nil {
			panic(openErr)
		}
	}); allocs != 0 {
		t.Fatalf("Append/Open route-gate allocations = %v", allocs)
	}
}

func TestRouteGateCommandRequiresTopologyAuthority(t *testing.T) {
	command := testCommand()
	command.Kind, command.Batches = CommandRouteGate, nil
	command.RouteGate = testRouteGateDrain(t)
	for _, class := range []CommandAuthorityClass{
		CommandAuthorityData, CommandAuthorityMembershipStableData,
		CommandAuthorityRequestLedger, CommandAuthorityExecutionPin, CommandAuthorityExecutionSession,
	} {
		command.AuthorityClass = class
		if _, err := AppendCommand(nil, command); err == nil {
			t.Fatalf("route-gate command admitted under authority class %d", class)
		}
	}
	command.AuthorityClass = CommandAuthorityTopology
	if _, err := AppendCommand(nil, command); err != nil {
		t.Fatalf("route-gate command under topology authority: %v", err)
	}
}

func TestMaxRouteGateCommandBytesMatchesActualCodec(t *testing.T) {
	command := testCommand()
	command.Kind, command.Batches, command.AuthorityClass = CommandRouteGate, nil, CommandAuthorityTopology
	command.Tenant = []byte(strings.Repeat("t", MaxIdentityBytes))
	command.Distribution = strings.Repeat("d", MaxIdentityBytes)
	command.Shard = strings.Repeat("s", MaxIdentityBytes)
	command.RouteGate = testRouteGateDrain(t)
	encoded, err := AppendCommand(nil, command)
	if err != nil || len(encoded) != MaxRouteGateCommandBytes ||
		MaxRouteGateCommandBytes != 1113 {
		t.Fatalf("max route-gate command = %d/%d, %v", len(encoded), MaxRouteGateCommandBytes, err)
	}
}
