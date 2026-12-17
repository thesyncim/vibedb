package main

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/frontenddrain"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicaaction"
	"github.com/thesyncim/vibedb/internal/replicacontrol"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicemetrics"
	"github.com/thesyncim/vibedb/internal/shardcontrol"
	"github.com/thesyncim/vibedb/internal/snapshottransfer"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	publicshardcontrol "github.com/thesyncim/vibedb/shardcontrol"
	"github.com/thesyncim/vibedb/shardservice"
)

// Both startup paths use this discriminator inventory. Handlers resolve live
// groups themselves, so starting without a group never removes a service needed
// after adoption. Optional deployment services remain explicit named fields.
type rf3ControlServices struct {
	receiptLookup                                                            shardcontrol.Handler
	membership, observation, metrics, capacity, preparation, enrollment      shardcontrol.Handler
	backup, source, action, split, schema, schemaBuild                       shardcontrol.Handler
	planObservation, admission, tail, terminal, childPrepare, restoreServing shardcontrol.Handler
	nodeInfo, nodeControl, bootstrap, preparedAck, canonicalSource           shardcontrol.Handler
	sourceOwner                                                              shardcontrol.Handler
}

func (services rf3ControlServices) mux() (*shardcontrol.Mux, error) {
	if services.membership == nil || services.observation == nil || services.metrics == nil {
		return nil, shardcontrol.ErrMux
	}
	routes := make([]shardcontrol.Route, 0, shardcontrol.MaxRoutes)
	add := func(discriminator [shardcontrol.DiscriminatorBytes]byte, handler shardcontrol.Handler) {
		if handler != nil {
			routes = append(routes, shardcontrol.Route{Discriminator: discriminator, Handler: handler})
		}
	}
	add(receiptLookupMagic, services.receiptLookup)
	add(shardservice.MembershipGrantRequestDiscriminator(), services.membership)
	add(replicacontrol.RequestDiscriminator(), rf3SingleRequestObservationHandler{inner: services.observation})
	add(servicemetrics.RequestDiscriminator(), services.metrics)
	add(replicacontrol.CapacityRequestDiscriminator(), services.capacity)
	add(nodecontrol.PreparationSourceRequestDiscriminator(), services.preparation)
	add(rafttransport.EnrollmentRequestDiscriminator(), services.enrollment)
	if services.backup != nil {
		add(clusterbackup.LiveRequestDiscriminator(), rf3CloseAfterRequestHandler{inner: services.backup})
		add(clusterbackup.ConsistentLiveRequestDiscriminator(), rf3CloseAfterRequestHandler{inner: services.backup})
		add(clusterbackup.ClockProbeRequestDiscriminator(), rf3CloseAfterRequestHandler{inner: services.backup})
	}
	add(snapshottransfer.SourceControlRequestDiscriminator(), services.source)
	add(replicaaction.RequestDiscriminator(), services.action)
	add(publicshardcontrol.RequestDiscriminator(), services.split)
	add(schemainstall.RequestDiscriminator(), services.schema)
	add(schemainstall.BuildRequestDiscriminator(), services.schemaBuild)
	add(schemainstall.BuildResumeRequestDiscriminator(), services.schemaBuild)
	add(schemainstall.BuildShadowRequestDiscriminator(), services.schemaBuild)
	add(schemainstall.DiscardShadowRequestDiscriminator(), services.schemaBuild)
	add(splitcontroller.PlanObservationRequestDiscriminator(), services.planObservation)
	add(splitcontroller.PlanAdmissionRequestDiscriminator(), services.admission)
	add(splitcontroller.TailStreamRequestDiscriminator(), services.tail)
	add(splitcontroller.TerminalRetirementRequestDiscriminator(), services.terminal)
	add(splitcontroller.SourceOwnerRestoreRequestDiscriminator(), services.sourceOwner)
	add(splitcontroller.ChildPrepareRequestDiscriminator(), services.childPrepare)
	add(shardservice.RestoreServingRequestDiscriminator(), services.restoreServing)
	add(nodecontrol.NodeInfoRequestDiscriminator(), services.nodeInfo)
	add(nodecontrol.RequestDiscriminator(), services.nodeControl)
	add(snapshottransfer.BootstrapRequestDiscriminator(), services.bootstrap)
	add(frontenddrain.PreparedAckDiscriminator, services.preparedAck)
	add(frontenddrain.PreparedAckCutReadDiscriminator, services.canonicalSource)
	return shardcontrol.New(routes...)
}

func newRF3ReplicaActionControl(journal replicaaction.Journal, owner replicaaction.Owner,
	registry *rafttransport.StaticRegistry, policy *serviceauthz.Policy, deadline rafttransport.DeadlineFunc,
	profile *rafttransport.PeerTLS, retired func(context.Context, replicaaction.Request) error,
) (*replicaaction.Service, error) {
	if registry == nil || policy == nil {
		return nil, replicaaction.ErrControl
	}
	return replicaaction.NewService(replicaaction.Options{
		Journal: journal, Owner: owner,
		RetirementProof: rf3ReplicaRetirementProof(registry, profile, deadline), Retired: retired,
		Authorize: func(identity rafttransport.PeerIdentity, request replicaaction.Request) bool {
			if identity.TrustDomain != registry.TrustDomain() || policy.Check(identity.Node, serviceauthz.CapabilityMembership) != serviceauthz.DecisionAllow {
				return false
			}
			local, err := registry.LocalMember(request.Fence.Group)
			if err == nil && request.Fence.MemberID == local {
				return true
			}
			// A fenced source is deliberately omitted from runtime/transport
			// admission on restart. Only its durable retirement tombstone for
			// the identical request identity may answer a retry.
			if request.Kind != replicaaction.SourceRetirement {
				return false
			}
			record, readErr := journal.ReadReplicaAction(context.Background(), request.Operation, request.Kind)
			return readErr == nil && replicaaction.RetirementTombstoneAnswers(record, request)
		},
		ReadDeadline: deadline, WriteDeadline: deadline, MaxConcurrent: 32,
	})
}

const rf3ControlIdleTimeout = 90 * time.Second

// serveRF3ControlStream reuses one mutually authenticated shard-control mTLS
// stream across sequential RPCs until the peer closes cleanly, idleTimeout
// elapses, ctx cancels, or a request fails.
func serveRF3ControlStream(
	ctx context.Context,
	mux *shardcontrol.Mux,
	connection rafttransport.PeerConnection,
	idleTimeout time.Duration,
) error {
	if mux == nil || ctx == nil || connection == nil {
		if connection != nil {
			_ = connection.Close()
		}
		return shardcontrol.ErrMux
	}
	defer connection.Close()
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()

	if idleTimeout <= 0 {
		idleTimeout = rf3ControlIdleTimeout
	}

	var closeAfter atomic.Bool
	streamCtx := context.WithValue(ctx, rf3ControlCloseAfterKey{}, &closeAfter)
	var first [1]byte
	reqConn := &rf3PrefixKeepAliveControlConn{PeerConnection: connection}
	dispatch := shardcontrol.NewStreamDispatch(reqConn)
	for requestIndex := 0; ; requestIndex++ {
		if ctx.Err() != nil {
			return nil
		}
		if err := connection.SetDeadline(time.Time{}); err != nil {
			if requestIndex > 0 || errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return errors.Join(shardcontrol.ErrMux, err)
		}
		waitTimeout := idleTimeout
		if requestIndex == 0 && shardcontrol.DefaultDiscriminatorTimeout < waitTimeout {
			waitTimeout = shardcontrol.DefaultDiscriminatorTimeout
		}
		deadline := time.Now().Add(waitTimeout)
		if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
			deadline = ctxDeadline
		}
		if err := connection.SetReadDeadline(deadline); err != nil {
			if requestIndex > 0 || errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return errors.Join(shardcontrol.ErrMux, err)
		}
		if _, err := io.ReadFull(connection, first[:]); err != nil {
			var netErr net.Error
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) ||
				errors.Is(err, io.ErrClosedPipe) || ctx.Err() != nil ||
				(requestIndex > 0 && errors.As(err, &netErr) && netErr.Timeout()) {
				return nil
			}
			if requestIndex == 0 {
				return errors.Join(shardcontrol.ErrMux, err)
			}
			return err
		}
		reqConn.first, reqConn.used = first[0], false
		if err := dispatch.Serve(streamCtx, mux); err != nil {
			return err
		}
		if closeAfter.Load() {
			return nil
		}
	}
}

// rf3KeepAliveControlConn prevents per-request handlers' defer Close() from
// tearing down a persistent authenticated shard-control stream. The outer
// serveRF3ControlStream owns actual connection closure and ctx cancellation.
type rf3KeepAliveControlConn struct {
	rafttransport.PeerConnection
}

func (*rf3KeepAliveControlConn) Close() error { return nil }

// rf3PrefixKeepAliveControlConn replays the first discriminator byte peeked
// during idle keep-alive waiting before reading the remaining bytes from the
// underlying authenticated stream.
type rf3PrefixKeepAliveControlConn struct {
	rafttransport.PeerConnection
	first byte
	used  bool
}

func (c *rf3PrefixKeepAliveControlConn) Read(dst []byte) (int, error) {
	if !c.used && len(dst) != 0 {
		dst[0] = c.first
		c.used = true
		return 1, nil
	}
	return c.PeerConnection.Read(dst)
}

func (*rf3PrefixKeepAliveControlConn) Close() error { return nil }

// rf3SingleRequestObservationHandler bounds each replicacontrol.Service.Serve
// dispatch to one request/response exchange so HealthOnly requests return
// cleanly to serveRF3ControlStream and allow arbitrary subsequent shard-control
// discriminators (including more HealthOnly probes) on the same mTLS stream.
type rf3SingleRequestObservationHandler struct {
	inner shardcontrol.Handler
}

func (h rf3SingleRequestObservationHandler) Serve(ctx context.Context, conn rafttransport.PeerConnection) error {
	return h.inner.Serve(ctx, &rf3SingleRequestObservationConn{PeerConnection: conn})
}

type rf3SingleRequestObservationConn struct {
	rafttransport.PeerConnection
	wrote atomic.Bool
}

func (c *rf3SingleRequestObservationConn) Write(p []byte) (int, error) {
	n, err := c.PeerConnection.Write(p)
	if n > 0 {
		c.wrote.Store(true)
	}
	return n, err
}

func (c *rf3SingleRequestObservationConn) Read(p []byte) (int, error) {
	if c.wrote.Load() {
		return 0, io.EOF
	}
	return c.PeerConnection.Read(p)
}

type rf3ControlCloseAfterKey struct{}

// rf3CloseAfterRequestHandler marks the enclosing serveRF3ControlStream to
// close the underlying mTLS connection immediately after this request returns.
// Protocols such as clusterbackup.LiveClient.Export rely on server EOF to
// confirm there are no trailing bytes after the streamed artifact.
type rf3CloseAfterRequestHandler struct {
	inner shardcontrol.Handler
}

func (h rf3CloseAfterRequestHandler) Serve(ctx context.Context, conn rafttransport.PeerConnection) error {
	if flag, ok := ctx.Value(rf3ControlCloseAfterKey{}).(*atomic.Bool); ok && flag != nil {
		flag.Store(true)
	}
	return h.inner.Serve(ctx, conn)
}
