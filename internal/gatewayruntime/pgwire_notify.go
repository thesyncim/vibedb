package gatewayruntime

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

type gatewayControlNotifyTransport struct {
	localNode        rafttransport.NodeID
	opener           *gatewayClusterControlOpener
	controlDirectory *gateway.ReplicatedControlDirectory
	readDeadline     rafttransport.DeadlineFunc
	writeDeadline    rafttransport.DeadlineFunc
}

var _ gateway.NotificationPeerTransport = (*gatewayControlNotifyTransport)(nil)

func newGatewayControlNotifyTransport(runtime *Runtime) *gatewayControlNotifyTransport {
	if runtime == nil || runtime.clusterControlOpener == nil || runtime.replicaControlManifest == nil {
		return nil
	}
	return &gatewayControlNotifyTransport{
		localNode:        runtime.replicaControlManifest.Local.Member.Node,
		opener:           runtime.clusterControlOpener,
		controlDirectory: runtime.controlDirectory,
		readDeadline:     runtime.controlReadDeadline,
		writeDeadline:    runtime.controlWriteDeadline,
	}
}

func (t *gatewayControlNotifyTransport) PeerIDs() []string {
	if t == nil || t.opener == nil {
		return nil
	}
	var nodes []rafttransport.NodeID
	if t.controlDirectory != nil {
		live := controlDirectoryGatewayEndpoints(t.controlDirectory)
		if len(live) > 0 {
			seen := make(map[rafttransport.NodeID]struct{}, len(live))
			for _, ep := range live {
				if ep.Member.Node == (rafttransport.NodeID{}) || ep.Member.Node == t.localNode {
					continue
				}
				if _, dup := seen[ep.Member.Node]; dup {
					continue
				}
				seen[ep.Member.Node] = struct{}{}
				nodes = append(nodes, ep.Member.Node)
			}
			slices.SortFunc(nodes, func(a, b rafttransport.NodeID) int {
				for i := range a {
					if a[i] < b[i] {
						return -1
					}
					if a[i] > b[i] {
						return 1
					}
				}
				return 0
			})
		}
	}
	if len(nodes) == 0 {
		nodes = t.opener.peerNodes(t.localNode)
	}
	if len(nodes) == 0 {
		return nil
	}
	out := make([]string, len(nodes))
	for i, node := range nodes {
		out[i] = hex.EncodeToString(node[:])
	}
	return out
}

func (t *gatewayControlNotifyTransport) SendBatch(
	ctx context.Context,
	peerID string,
	batch []pgwire.NotificationEvent,
) error {
	if t == nil || t.opener == nil {
		return errGatewayReplicaControl
	}
	var node rafttransport.NodeID
	if len(peerID) != hex.EncodedLen(len(node)) {
		return fmt.Errorf("%w: invalid peer node id %q", errGatewayReplicaControl, peerID)
	}
	if _, err := hex.Decode(node[:], []byte(peerID)); err != nil {
		return fmt.Errorf("%w: decode peer node id: %v", errGatewayReplicaControl, err)
	}
	conn, err := t.opener.OpenGatewayControl(ctx, node)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	if err := setConnDeadline(ctx, conn.SetWriteDeadline, t.writeDeadline); err != nil {
		return err
	}
	if err := gateway.WriteNotificationBatch(conn, batch); err != nil {
		return err
	}
	if err := setConnDeadline(ctx, conn.SetReadDeadline, t.readDeadline); err != nil {
		return err
	}
	return gateway.ReadNotificationAck(conn)
}

func setConnDeadline(
	ctx context.Context,
	setter func(time.Time) error,
	fallback rafttransport.DeadlineFunc,
) error {
	var deadline time.Time
	if ctx != nil {
		if d, ok := ctx.Deadline(); ok {
			deadline = d
		}
	}
	if fallback != nil {
		if fb := fallback(); !fb.IsZero() && (deadline.IsZero() || fb.Before(deadline)) {
			deadline = fb
		}
	}
	if deadline.IsZero() {
		deadline = time.Now().Add(gateway.DefaultNotifyPeerSendTimeout)
	}
	return setter(deadline)
}

func (runtime *Runtime) openClusterNotificationBus(logf func(string, ...any)) pgwire.NotificationBroker {
	if runtime == nil {
		return nil
	}
	if runtime.config.NotificationBus != nil {
		return runtime.config.NotificationBus
	}
	transport := newGatewayControlNotifyTransport(runtime)
	if transport == nil {
		return nil
	}
	bus := gateway.NewClusterNotificationBus(gateway.ClusterNotificationBusOptions{
		PeerTransport: transport,
		OnPeerError: func(peerID string, err error) {
			if logf != nil && !errors.Is(err, context.Canceled) {
				logf("gateway: cluster notify fanout to %s failed: %v", peerID, err)
			}
		},
	})
	runtime.notifyBus.Store(bus)
	return bus
}

func (runtime *Runtime) serveClusterNotifyConnection(
	ctx context.Context,
	connection rafttransport.PeerConnection,
) error {
	if runtime == nil || ctx == nil || connection == nil {
		return gateway.ErrNotificationWireCorrupt
	}
	binding := rafttransport.Binding(connection)
	if binding.Identity.Node == (rafttransport.NodeID{}) ||
		runtime.config.Authorization == nil ||
		runtime.config.Authorization.Check(binding.Identity.Node, serviceauthz.CapabilityTopology) != serviceauthz.DecisionAllow {
		return errFrontendParticipantAuth
	}
	runtime.controlRosterMu.RLock()
	_, inRoster := runtime.controlRoster[binding.Identity.Node]
	runtime.controlRosterMu.RUnlock()
	if !inRoster {
		return errFrontendParticipantAuth
	}
	if runtime.serviceDirectory != nil {
		peer := serviceauthz.AuthenticatedPeer{
			Identity:  binding.Identity,
			KeyDigest: binding.ServiceKeyDigest,
		}
		if runtime.serviceDirectory.CheckGatewayPeer(peer) != serviceauthz.DecisionAllow {
			return errFrontendParticipantAuth
		}
	}
	if runtime.controlReadDeadline != nil {
		if deadline := runtime.controlReadDeadline(); !deadline.IsZero() {
			if err := connection.SetReadDeadline(deadline); err != nil {
				return err
			}
		}
	}
	events, err := gateway.ReadNotificationBatch(connection)
	if err != nil {
		return err
	}
	if bus := runtime.notifyBus.Load(); bus != nil {
		_ = bus.DeliverRemoteBatch(events)
	}
	if runtime.controlWriteDeadline != nil {
		if deadline := runtime.controlWriteDeadline(); !deadline.IsZero() {
			if err := connection.SetWriteDeadline(deadline); err != nil {
				return err
			}
		}
	}
	return gateway.WriteNotificationAck(connection)
}
