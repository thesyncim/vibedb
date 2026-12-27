package gatewayruntime

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/rebalanceexec"
)

type oneReplicaMovePass struct {
	cancel context.CancelFunc
	calls  int
}

func (runner *oneReplicaMovePass) RunPass(context.Context) (rebalanceexec.ControllerPass, error) {
	runner.calls++
	if runner.cancel != nil {
		runner.cancel()
	}
	return rebalanceexec.ControllerPass{Discovered: 3, Moves: 2, Advanced: 1}, nil
}

func TestRunReplicaMoveControllerUsesReplicatedPass(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	checkReplicaControllerPass(t, ctx, &oneReplicaHealthRevisionPass{}, &oneReplicaHealthPass{}, &oneReplicaMovePass{cancel: cancel})
}

func TestNewGatewayReplicaMoveControllerRejectsMissingAuthorities(t *testing.T) {
	controller, err := newGatewayReplicaMoveController(nil, nil, gatewayReplicaMoveControls{})
	if controller != nil || !errors.Is(err, rebalanceexec.ErrControllerConfig) {
		t.Fatalf("controller=%v err=%v", controller, err)
	}
}
