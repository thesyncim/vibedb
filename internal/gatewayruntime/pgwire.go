package gatewayruntime

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"net"
	"runtime"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/pgdump"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/bytemap"
)

// AllowedPGCapabilities is the closed set of SQL-facing capabilities a
// PostgreSQL SCRAM user may be granted. Control-plane capabilities (membership,
// topology, backup, restore) are never granted through pgwire.
const AllowedPGCapabilities = serviceauthz.CapabilityDataRead |
	serviceauthz.CapabilityDataWrite |
	serviceauthz.CapabilitySchema

const (
	defaultPGDatabase       = "vibedb"
	defaultPGMaxConnections = 16
	maxPGMaxConnections     = 4096
	alpnPostgreSQL          = "postgresql"
)

// clonePGTLSConfigWithALPN clones cfg and advertises ALPN "postgresql"
// (including on configs returned dynamically by GetConfigForClient) so direct
// TLS startup (PostgreSQL 17/18 sslnegotiation=direct) negotiates cleanly
// without mutating the caller's tls.Config.
func clonePGTLSConfigWithALPN(cfg *tls.Config) *tls.Config {
	cloned := ensurePGALPN(cfg.Clone())
	if prev := cloned.GetConfigForClient; prev != nil {
		cloned.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			c, err := prev(hello)
			if err != nil || c == nil {
				return c, err
			}
			return ensurePGALPN(c.Clone()), nil
		}
	}
	return cloned
}

func ensurePGALPN(cfg *tls.Config) *tls.Config {
	if !slices.Contains(cfg.NextProtos, alpnPostgreSQL) {
		cfg.NextProtos = append(slices.Clone(cfg.NextProtos), alpnPostgreSQL)
	}
	return cfg
}

// PGUserCredential binds one PostgreSQL SCRAM-SHA-256 user to a verifier and
// an explicit least-privilege SQL capability subset.
type PGUserCredential struct {
	User         string
	Verifier     pgwire.Verifier
	Capabilities serviceauthz.Capability
}

// PGEndpointOptions configures the gateway's PostgreSQL listener.
//
// Security contract:
//   - When Users is empty (dev loopback mode), the listener is strictly
//     confined to loopback (127.0.0.1 / ::1), uses Trust auth for user "local",
//     and grants the gateway's internal SQL authority.
//   - When Users is non-empty, SCRAM-SHA-256 authentication and per-user
//     capability enforcement are active.
//   - Binding a non-loopback address REQUIRES both TLSConfig != nil (with
//     RequireTLS unconditionally enforced) AND len(Users) > 0; plaintext or
//     Trust auth on a non-loopback address fails closed.
type PGEndpointOptions struct {
	JobAuthority *gateway.ReplicatedCatalogAuthority
	// JobSettle lets a DDL queued behind a failed predecessor on its table
	// settle that predecessor inline (see dbjob.Registry.Settle).
	JobSettle                       dbjob.Settle
	Address                         string
	TLSConfig                       *tls.Config
	Users                           []PGUserCredential
	Database                        string
	MaxConnections                  int
	IdleInTransactionSessionTimeout time.Duration
	StatementTimeout                time.Duration
	DistributedTxn                  *distributedtxn.InteractiveCoordinator
	ExtensionStore                  gateway.DistributedExtensionStore
	StatsStore                      gateway.DistributedStatisticsStore
	NotificationBus                 pgwire.NotificationBroker
	RBACStore                       sqldriver.RBACStore
	// RBACPublish publishes role catalog changes through the DDL owner
	// on a cluster gateway.
	RBACPublish func(context.Context, serviceauthz.Authority, uint64, []byte) error
	// CatalogObjectPublish publishes view and statistics changes through
	// the DDL owner on a cluster gateway.
	CatalogObjectPublish func(context.Context, serviceauthz.Authority, string, []gateway.CatalogObjectChange) error
	DDLBatch             func(context.Context, serviceauthz.Authority, uint64, []string) error
}

func validatePGEndpointOptions(opts PGEndpointOptions) error {
	if opts.Address == "" {
		return nil
	}
	loopbackErr := requireLoopbackListen(opts.Address)
	if loopbackErr != nil {
		if opts.TLSConfig == nil {
			return fmt.Errorf("non-loopback PostgreSQL listener requires TLSConfig")
		}
		if len(opts.Users) == 0 {
			return fmt.Errorf("non-loopback PostgreSQL listener requires SCRAM Users")
		}
	}
	if opts.MaxConnections < 0 || opts.MaxConnections > maxPGMaxConnections {
		return fmt.Errorf("PostgreSQL MaxConnections %d out of range [0,%d]", opts.MaxConnections, maxPGMaxConnections)
	}
	if opts.IdleInTransactionSessionTimeout < 0 {
		return fmt.Errorf("PostgreSQL IdleInTransactionSessionTimeout %v must be >= 0", opts.IdleInTransactionSessionTimeout)
	}
	if opts.StatementTimeout < 0 {
		return fmt.Errorf("PostgreSQL StatementTimeout %v must be >= 0", opts.StatementTimeout)
	}
	var seen bytemap.Set
	if len(opts.Users) > 0 {
		seen.Reserve(len(opts.Users))
	}
	for i, u := range opts.Users {
		if u.User == "" {
			return fmt.Errorf("PostgreSQL user %d has empty username", i)
		}
		if !seen.AddString(u.User) {
			return fmt.Errorf("duplicate PostgreSQL user %q", u.User)
		}
		if !u.Verifier.Valid() {
			return fmt.Errorf("PostgreSQL user %q has invalid SCRAM verifier", u.User)
		}
		if u.Capabilities == 0 || u.Capabilities&^AllowedPGCapabilities != 0 {
			return fmt.Errorf("PostgreSQL user %q capabilities 0x%x outside allowed SQL set", u.User, uint64(u.Capabilities))
		}
	}
	return nil
}

func preparePGServer(
	ctx context.Context,
	opts PGEndpointOptions,
	executor *gateway.Executor,
	authority serviceauthz.Authority,
	write func(context.Context, serviceauthz.Authority, gateway.Query) (*gateway.Result, error),
	ddl ...func(context.Context, serviceauthz.Authority, string) error,
) (*pgwire.Server, error) {
	if err := validatePGEndpointOptions(opts); err != nil {
		return nil, err
	}
	database := opts.Database
	if database == "" {
		database = defaultPGDatabase
	}
	maxConns := opts.MaxConnections
	if maxConns == 0 {
		maxConns = defaultPGMaxConnections
	}

	backend := &gateway.PostgreSQLBackend{
		Executor:             executor,
		Write:                write,
		DDLBatch:             opts.DDLBatch,
		DistributedTxn:       opts.DistributedTxn,
		ExtensionStore:       opts.ExtensionStore,
		StatsStore:           opts.StatsStore,
		NotificationBus:      opts.NotificationBus,
		RBACStore:            opts.RBACStore,
		RBACPublish:          opts.RBACPublish,
		CatalogObjectPublish: opts.CatalogObjectPublish,
	}
	backend.UseSchemaJobs(opts.JobAuthority, opts.JobSettle)
	if len(ddl) == 1 {
		backend.DDL = ddl[0]
	}

	pgOpts := pgwire.Options{
		Database:                        database,
		MaxConnections:                  maxConns,
		IdleInTransactionSessionTimeout: opts.IdleInTransactionSessionTimeout,
		StatementTimeout:                opts.StatementTimeout,
		MaxResultRows:                   pgwire.UnlimitedResults,
		MaxResultBytes:                  pgwire.UnlimitedResults,
		UseIOUringReactor:               true,
		PinReactorCores:                 runtime.GOMAXPROCS(0) >= 2,
	}
	configurePGTLS(&pgOpts, opts.TLSConfig)

	if len(opts.Users) > 0 {
		var userIndex bytemap.Table[uint32]
		userIndex.Reserve(len(opts.Users))
		users := make([]PGUserCredential, len(opts.Users))
		for i, u := range opts.Users {
			users[i] = u
			userIndex.PutString(u.User, uint32(i))
		}
		staticLookup := func(user string) (pgwire.Verifier, bool) {
			idx, ok := userIndex.GetString(user)
			if !ok {
				return pgwire.Verifier{}, false
			}
			return users[idx].Verifier, true
		}
		pgOpts.Auth = pgwire.SCRAM(backend.SCRAMVerifierLookupWithFallback(staticLookup))
		backend.AuthorizeCapabilities = func(identity pgwire.SessionIdentity) (serviceauthz.Authority, serviceauthz.Capability, error) {
			if identity.Database != database {
				return serviceauthz.Authority{}, 0, gateway.ErrReplicatedUnauthorized
			}
			if idx, ok := userIndex.GetString(identity.User); ok {
				return authority, users[idx].Capabilities, nil
			}
			if backend.HasLoginRole(ctx, identity.User) {
				return authority, AllowedPGCapabilities, nil
			}
			return serviceauthz.Authority{}, 0, gateway.ErrReplicatedUnauthorized
		}
	} else {
		pgOpts.Auth = pgwire.Trust()
		backend.Authorize = func(identity pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			if identity.User != "local" || identity.Database != database {
				return serviceauthz.Authority{}, gateway.ErrReplicatedUnauthorized
			}
			return authority, nil
		}
	}

	return pgwire.NewServerWithBackend(backend, pgOpts)
}

// Exercise the same session startup and SQL path clients will use, keeping
// the promotion candidate unreachable over TCP until the ownership decision.
func checkPrivatePG(ctx context.Context, server *pgwire.Server, opts PGEndpointOptions) error {
	if opts.TLSConfig != nil || len(opts.Users) != 0 {
		return errors.New("private promotion requires a local PostgreSQL endpoint")
	}
	client, peer := net.Pipe()
	defer client.Close()
	stop := context.AfterFunc(ctx, func() { client.Close() })
	defer stop()
	if err := client.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		peer.Close()
		return err
	}
	done := make(chan struct{})
	go func() { defer close(done); server.ServeConn(peer) }()
	database := opts.Database
	if database == "" {
		database = defaultPGDatabase
	}
	err := pgdump.PingLocal(client, "local", database)
	client.Close()
	select {
	case <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func servePGServer(ctx context.Context, server *pgwire.Server, opts PGEndpointOptions, logf func(string, ...any), frontend *frontendAdmission, reserved *promotionPort) (*pgwire.Server, error) {
	database := opts.Database
	if database == "" {
		database = defaultPGDatabase
	}
	var lns []net.Listener
	var err error
	if reserved != nil {
		ln, listenErr := reserved.listen()
		if listenErr == nil {
			lns = []net.Listener{ln}
		}
		err = listenErr
	} else {
		if _, port, splitErr := net.SplitHostPort(opts.Address); splitErr == nil && port != "0" {
			if shards := server.ReactorShardCount(); shards > 0 {
				lns, err = pgwire.ListenReusePort("tcp", opts.Address, shards)
				if err != nil {
					lns = nil
				}
			}
		}
		if len(lns) == 0 {
			var ln net.Listener
			ln, err = net.Listen("tcp", opts.Address)
			if err == nil {
				lns = []net.Listener{ln}
			}
		}
	}
	if err != nil {
		_ = server.Close()
		return nil, err
	}
	if frontend != nil {
		for i, ln := range lns {
			lns[i] = &frontendPGAdmissionListener{Listener: ln, frontend: frontend}
		}
	}
	listenAddr := lns[0].Addr()
	go func() { <-ctx.Done(); _ = server.Close() }()
	go func() {
		var serveErr error
		if len(lns) > 1 {
			serveErr = server.ServeListeners(lns)
		} else {
			serveErr = server.Serve(lns[0])
		}
		if serveErr != nil && ctx.Err() == nil &&
			!errors.Is(serveErr, pgwire.ErrServerDraining) {
			logf("gateway: PostgreSQL stopped: %v", serveErr)
		}
	}()
	if len(opts.Users) > 0 {
		logf("gateway: authenticated PostgreSQL RF3 endpoint %s (tls=%v, scram_users=%d, database=%s)",
			listenAddr, opts.TLSConfig != nil, len(opts.Users), database)
	} else {
		logf("gateway: local PostgreSQL RF3 endpoint %s (user local, database %s; durable auto-commit writes)",
			listenAddr, database)
	}
	return server, nil
}
