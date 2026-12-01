package gatewayruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

type recordingIssuers struct {
	fail  bool
	opens []replication.ID128
	// onDisk observes the lane file at each open.
	onDisk func()
}

func (issuers *recordingIssuers) OpenIssuerLane(
	_ context.Context, _ serviceauthz.Authority, open gateway.ReplicatedIssuerOpen,
) (gateway.ReplicatedIssuerLaneGrant, error) {
	if issuers.onDisk != nil {
		issuers.onDisk()
	}
	issuers.opens = append(issuers.opens, open.Installation)
	if issuers.fail {
		return gateway.ReplicatedIssuerLaneGrant{}, gateway.ErrDurableRequestUnavailable
	}
	return gateway.ReplicatedIssuerLaneGrant{
		Installation: open.Installation, Epoch: open.Epoch, Scope: requestledger.ScopeAuthenticated,
		Principal: requestledger.PrincipalID{1}, TenantDigest: requestledger.Digest{2},
		Lane: requestledger.IssuerLane{open.Installation[0], 1},
	}, nil
}

// The lane identities are on disk before any grant is opened; a failed open
// and a restart reopen the same installations, so neither mints a grant.
func TestInteractiveLaneStorePersistsBeforeOpenAndReopensTheSameLanes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.interactive-lanes")
	authority := serviceauthz.Authority{Node: [16]byte{7}, Generation: 1}
	store, err := openInteractiveLaneStore(path, authority, 3)
	if err != nil {
		t.Fatal(err)
	}
	issuers := &recordingIssuers{fail: true, onDisk: func() {
		if _, statErr := os.Stat(path); statErr != nil {
			t.Fatalf("a grant was opened before the lane file was written: %v", statErr)
		}
	}}
	open := store.opener(issuers)
	if _, err := open(t.Context(), 1); !errors.Is(err, gateway.ErrDurableRequestUnavailable) {
		t.Fatalf("failed open err=%v", err)
	}
	issuers.fail = false
	identity, err := open(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if identity.RequestSecret == ([32]byte{}) || identity.IssuerEpoch != 1 {
		t.Fatalf("lane identity %+v", identity)
	}
	if _, err := open(t.Context(), 3); err == nil {
		t.Fatal("a slot outside the pool opened")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	restarted, err := openInteractiveLaneStore(path, authority, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	again, err := restarted.opener(issuers)(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if again != identity {
		t.Fatalf("restart changed the lane: %+v != %+v", again, identity)
	}
	if len(issuers.opens) != 3 || issuers.opens[0] != issuers.opens[1] || issuers.opens[1] != issuers.opens[2] {
		t.Fatalf("open attempts used installations %v, want one installation", issuers.opens)
	}

	if _, err := openInteractiveLaneStore(path, authority, 3); err == nil {
		t.Fatal("a second process opened the same lane file")
	}
	if _, err := openInteractiveLaneStore(filepath.Join(t.TempDir(), "x"), serviceauthz.Authority{}, 3); err == nil {
		t.Fatal("an invalid authority opened a lane file")
	}
}
