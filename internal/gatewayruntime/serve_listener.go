package gatewayruntime

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/serviceerrors"
	"github.com/thesyncim/vibedb/internal/servicetls"
)

type repeatedFlag []string

func (values *repeatedFlag) String() string { return strings.Join(*values, ",") }
func (values *repeatedFlag) Set(value string) error {
	if value == "" || len(*values) >= servicetls.AbsoluteMaxIdentities {
		return servicetls.ErrInvalidProfile
	}
	*values = append(*values, value)
	return nil
}

func nonCanceledError(err error, shutdownCause ...error) error {
	return serviceerrors.Without(err, append(shutdownCause, context.Canceled)...)
}

// requireLoopbackListen keeps the explicitly selected unauthenticated
// development protocol from becoming a remotely reachable query endpoint.
func requireLoopbackListen(address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("listen address %q is invalid: %w", address, err)
	}
	if host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("listen address %q must be loopback; remote unauthenticated serving is refused", address)
	}
	return nil
}

// serveGatewayDurableData accepts plaintext loopback connections until
// cancellation. Admission drain keeps existing sessions alive.
func serveGatewayDurableData(
	ctx context.Context,
	listener net.Listener,
	exec *gateway.Executor,
	data nativeDataReader,
	durable durableRequestService,
	logf func(string, ...any),
) error {
	ctx, cancel := context.WithCancel(ctx)
	recoverGatewayAtStart(ctx, exec, logf)
	// Closing the listener when ctx is done unblocks a blocked Accept, so a
	// signal shuts the loop down without a poll.
	stopListener := context.AfterFunc(ctx, func() { _ = listener.Close() })

	var wg sync.WaitGroup
	defer func() {
		cancel()
		_ = listener.Close()
		wg.Wait()
		stopListener()
	}()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, errFrontendAdmissionDrained) {
				// Frontend drain closes admission but deliberately leaves the
				// serving context alive. Keep existing native sessions running;
				// the normal runtime drain will cancel this context and join them.
				<-ctx.Done()
				return nil
			}
			return err
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			handleConnPolicyDurable(ctx, conn, exec, data, durable, logf, nil)
		}()
	}
}

// recoverGatewayAtStart runs the one startup recovery pass of the legacy
// journal path in the foreground, before the gateway serves. Later
// recovery is driven by conflicts (gateway.Executor.noteLegacyConflict);
// there is no recovery loop.
func recoverGatewayAtStart(
	ctx context.Context,
	exec *gateway.Executor,
	logf func(string, ...any),
) {
	exec.RecoverAtStart(ctx, func(results []gateway.RecoveryResult, err error) {
		if err != nil {
			logf("gateway: transaction recovery: %v", err)
		}
		if len(results) != 0 {
			logf("gateway: transaction recovery resolved %d coordinator(s)", len(results))
		}
	})
}

func serveAuthenticatedGatewayDurableData(
	ctx context.Context,
	listener net.Listener,
	exec *gateway.Executor,
	data nativeDataReader,
	durable durableRequestService,
	capability *gateway.ClientTLS,
	limits gateway.ClientTLSLimits,
	logf func(string, ...any),
) error {
	ctx, cancel := context.WithCancel(ctx)
	recoverGatewayAtStart(ctx, exec, logf)
	defer cancel()
	servingListener := &gatewayCancellationListener{Listener: listener, ctx: ctx, cancel: cancel}
	err := capability.ServeAuthorizedClients(ctx, servingListener, limits,
		func(ctx context.Context, connection net.Conn) {
			handleConnPolicyDurable(ctx, connection, exec, data, durable, logf,
				func(required serviceauthz.Capability) bool {
					return capability.Authorize(ctx, required, nil) == serviceauthz.DecisionAllow
				})
		})
	if errors.Is(err, errFrontendAdmissionDrained) {
		// servicetls waits its accepted workers before returning the sentinel.
		// Do not cancel their context here: an admitted frontend session remains
		// valid until it finishes or the owning Runtime.Drain is requested.
		<-ctx.Done()
		err = nil
	}
	return errors.Join(servingListener.acceptErr, nonCanceledError(err, context.Cause(ctx)))
}

// The TLS server joins accepted streams when Accept returns. A failed
// listener must first cancel those streams so an idle or stalled client cannot
// keep shutdown waiting forever. Preserve the original listener failure even
// though the resulting cancellation is an expected drain signal.
type gatewayCancellationListener struct {
	net.Listener
	ctx       context.Context
	cancel    context.CancelFunc
	acceptErr error
}

func (listener *gatewayCancellationListener) Accept() (net.Conn, error) {
	conn, err := listener.Listener.Accept()
	if errors.Is(err, errFrontendAdmissionDrained) {
		return conn, err
	}
	if err != nil && listener.ctx.Err() == nil {
		listener.acceptErr = err
		listener.cancel()
	}
	return conn, err
}
