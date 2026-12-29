package gatewayruntime

import (
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// A node keeps the catalog generation it registered at while DDL moves the
// catalog on. A frontend with a session still open can be drained then too.
func TestDrainIdentityMatchesNodeRecord(t *testing.T) {
	profiles, _ := runtimeControlTLSFixture(t, []serviceauthz.Entry{
		{Node: rafttransport.NodeID{11}, Capabilities: serviceauthz.AllCapabilities},
	})
	profile := profiles[0]
	node := frontendParticipantWireRecord(profile)
	node.CatalogGeneration = 1
	runtime := &Runtime{config: Config{TLSProfile: profile}, frontend: newFrontendAdmission(FrontendDrainIdentity{}, false, false)}
	runtime.frontend.tokens.put(serviceauthz.FrontendConnToken{1}, frontendTokenEntry{
		state: frontendTokenState{scope: serviceauthz.FrontendScopePostgreSQL, eligible: true},
	})
	identity := frontendDrainIdentityOf(node, 9)
	runtime.SetFrontendDrainIdentity(identity)
	if ack := runtime.BeginFrontendDrain(); ack.Identity != identity {
		t.Fatalf("drain began as %+v, want %+v", ack.Identity, identity)
	}
	if _, ok := runtime.buildFrontendContinuationGrant(node); !ok {
		t.Fatal("no grant for the open session")
	}
	if !runtime.syncFrontendDrainFromDirectory([]gateway.NodeRecord{node}, 9) ||
		runtime.FrontendDrainStatus().Identity != identity {
		t.Fatal("the directory gives the frontend another identity")
	}
}
