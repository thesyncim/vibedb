package gatewayruntime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

// committedRefresh returns refresh for the end of a statement whose catalog
// change is committed. A node that does not confirm cannot undo the change, so
// it does not fail the statement: the periodic refresh keeps retrying it. The
// refresh installs the service directory, not the schema. A gateway that
// misses a table reads the catalog again, and a shard refuses a schema
// generation it has replaced.
func committedRefresh(refresh func(context.Context) error, logf func(string, ...any)) func(context.Context) error {
	if refresh == nil {
		return nil
	}
	return func(ctx context.Context) error {
		if err := refresh(ctx); err != nil && logf != nil {
			logf("gatewayruntime: a committed change is not confirmed on every node yet: %v", err)
		}
		return nil
	}
}

func newGatewayDevDDLWithBatch(socket string, authority *gateway.ReplicatedCatalogAuthority,
	schema *gatewaySchemaDDLRuntime,
	registerSource func(*gateway.Snapshot, gatewaySplitSource) error,
	refreshDirectory func(context.Context) error,
	loggers ...func(string, ...any),
) (
	func(context.Context, serviceauthz.Authority, string) error,
	func(context.Context, serviceauthz.Authority, uint64, []string) error,
	func(context.Context, serviceauthz.Authority, uint64, []byte) error,
	func(context.Context, serviceauthz.Authority, string, []gateway.CatalogObjectChange) error,
) {
	var logf func(string, ...any)
	if len(loggers) == 1 {
		logf = loggers[0]
	}
	refreshDirectory = committedRefresh(refreshDirectory, logf)
	var mu sync.Mutex
	transport := &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	client := &http.Client{Transport: transport, Timeout: 2 * time.Minute}

	dropTableCleanup := func(ctx context.Context, tableName, text string) {
		cleanupCtx, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancelCleanup()
		request, requestErr := http.NewRequestWithContext(cleanupCtx, http.MethodPost, "http://dev/drop-table", strings.NewReader(text))
		if requestErr != nil {
			fmt.Fprintf(os.Stderr, "committed DROP TABLE cleanup deferred table=%q: %v\n", tableName, requestErr)
			return
		}
		response, requestErr := client.Do(request)
		if requestErr != nil {
			fmt.Fprintf(os.Stderr, "committed DROP TABLE cleanup deferred table=%q: %v\n", tableName, requestErr)
			return
		}
		defer response.Body.Close()
		raw, readErr := io.ReadAll(io.LimitReader(response.Body, (4<<20)+1))
		if readErr != nil {
			fmt.Fprintf(os.Stderr, "committed DROP TABLE cleanup response unreadable table=%q: %v\n", tableName, readErr)
			return
		}
		if response.StatusCode != http.StatusNoContent {
			fmt.Fprintf(os.Stderr, "committed DROP TABLE cleanup deferred table=%q status=%s: %s\n",
				tableName, response.Status, strings.TrimSpace(string(raw)))
			return
		}
		if authority != nil {
			if confirmErr := authority.ConfirmProvisionedTableRetirement(cleanupCtx, tableName); confirmErr != nil {
				fmt.Fprintf(os.Stderr, "committed DROP TABLE cleanup confirmation deferred table=%q: %v\n",
					tableName, confirmErr)
			}
		}
	}

	provisionCreateTable := func(ctx context.Context, text string, create *sqlast.CreateTableStmt) (*gateway.Snapshot, error) {
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://dev/create-table", strings.NewReader(text))
		if err != nil {
			return nil, err
		}
		response, err := client.Do(request)
		if err != nil {
			return nil, err
		}
		defer response.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(response.Body, (4<<20)+1))
		if err != nil {
			return nil, err
		}
		if response.StatusCode == http.StatusInsufficientStorage {
			// The provisioner refused before writing anything: a node is at
			// its disk hard reserve. Report it as INSERT is reported (53100).
			return nil, fmt.Errorf("%w: CREATE TABLE refused: %s", resourceguard.ErrDiskHardReserve,
				strings.TrimSpace(string(raw)))
		}
		if response.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("DDL provisioning failed: %s", strings.TrimSpace(string(raw)))
		}
		addition, source, err := openGatewayDDLProvision(raw)
		if err != nil {
			return nil, err
		}
		declarations := addition.ReplicatedTableDeclarations()
		if len(declarations) != 1 || declarations[0].Table != create.Table {
			return nil, gateway.ErrInvalidCatalog
		}
		if source != nil {
			if registerSource == nil {
				return nil, errGatewayHotSplitSourceRegistration
			}
			if err := registerSource(addition, *source); err != nil {
				return nil, err
			}
		}
		return addition, nil
	}

	runSingle := func(ctx context.Context, principal serviceauthz.Authority, text string) (failure error) {
		var err error
		if ctx, err = serviceauthz.WithAuthority(ctx, principal); err != nil {
			return err
		}
		tree, err := sqlast.ParseStatement(text)
		if err != nil {
			return err
		}
		if tree.CreateExtension != nil || tree.DropExtension != nil {
			// Enabled extensions are catalog state: one conditional catalog
			// publication, then the same directory fence CREATE TABLE uses
			// so the generation reaches every node before success.
			mu.Lock()
			defer mu.Unlock()
			if err = gateway.ApplyExtensionDDL(ctx, authority, tree); err != nil {
				return err
			}
			if refreshDirectory == nil {
				return errGatewayControlDirectory
			}
			return refreshDirectory(ctx)
		}
		if tree.CreatePropertyGraph != nil || tree.DropPropertyGraph != nil {
			mu.Lock()
			defer mu.Unlock()
			if err = gateway.ApplyPropertyGraphDDL(ctx, authority, tree); err != nil {
				return err
			}
			if refreshDirectory == nil {
				return errGatewayControlDirectory
			}
			return refreshDirectory(ctx)
		}
		if tree.DropTable != nil {
			if schema == nil {
				return sqlast.NewFeatureNotSupportedError(text, 0, "distributed table retirement is unavailable")
			}
			current, readErr := authority.Read(ctx)
			if readErr != nil {
				return readErr
			}
			if _, isGraph := current.PropertyGraph(tree.DropTable.Table); isGraph {
				return fmt.Errorf("%w: %q is a property graph, not a table", sqldriver.ErrWrongObjectType, tree.DropTable.Table)
			}
			if dep := current.DependentPropertyGraph(tree.DropTable.Table); dep != "" {
				if !tree.DropTable.Cascade {
					return fmt.Errorf("%w: table %q is required by property graph %q; drop the property graph or use DROP TABLE ... CASCADE", sqldriver.ErrDependentObjects, tree.DropTable.Table, dep)
				}
				if err = gateway.DropPropertyGraphsForTable(ctx, authority, tree.DropTable.Table); err != nil {
					return err
				}
				if refreshDirectory != nil {
					if err = refreshDirectory(ctx); err != nil {
						return err
					}
				}
			}
			if err = schema.DropTable(ctx, tree.DropTable.Table, tree.DropTable.IfExists); err != nil {
				return err
			}
			dropTableCleanup(ctx, tree.DropTable.Table, text)
			// The table's ANALYZE statistics go with it. CREATE TABLE of
			// the name deletes any that a failure here leaves behind.
			if authority == nil {
				return nil
			}
			if statsErr := gateway.DropCatalogTableStatistics(ctx, authority, tree.DropTable.Table); statsErr != nil {
				fmt.Fprintf(os.Stderr, "committed DROP TABLE statistics removal deferred table=%q: %v\n",
					tree.DropTable.Table, statsErr)
			}
			return nil
		}
		if tree.CreateTable == nil {
			if schema == nil {
				return sqlast.NewFeatureNotSupportedError(text, 0, "distributed schema rollout is unavailable")
			}
			return schema.Execute(ctx, text)
		}
		defer func(statement context.Context) {
			if unansweredAttempt(statement, failure) {
				// The table does not exist, and the statement itself did
				// not time out.
				failure = errors.Join(gateway.ErrControlPeerUnreachable, failure)
			}
		}(ctx)
		mu.Lock()
		defer mu.Unlock()
		ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		current, err := authority.Read(ctx)
		if err != nil {
			return err
		}
		if _, exists := current.Placement(tree.CreateTable.Table); exists {
			if tree.CreateTable.IfNotExists {
				if refreshDirectory == nil {
					return errGatewayControlDirectory
				}
				return refreshDirectory(ctx)
			}
			return fmt.Errorf("%w: %s", sqldriver.ErrTableExists, tree.CreateTable.Table)
		}
		if _, isGraph := current.PropertyGraph(tree.CreateTable.Table); isGraph {
			return fmt.Errorf("%w: relation %q is a property graph", sqldriver.ErrTableExists, tree.CreateTable.Table)
		}
		if err := gateway.ValidateClusterCreateTableForeignKeys(current, tree.CreateTable); err != nil {
			return err
		}
		if err := gateway.PrepareCatalogTable(ctx, authority, tree.CreateTable.Table); err != nil {
			return err
		}
		if err := gateway.SealSchemaJob(ctx); err != nil {
			return err
		}
		addition, err := provisionCreateTable(ctx, text, tree.CreateTable)
		if err != nil {
			return err
		}
		if schema != nil {
			lane, err := schema.enterPublication(ctx)
			if err != nil {
				return err
			}
			defer lane.leave()
		}
		if err := registerGatewayDevTable(ctx, func(ctx context.Context) error {
			return authority.RegisterProvisionedTable(ctx, addition)
		}, loggers...); err != nil {
			return err
		}
		if refreshDirectory == nil {
			return errGatewayControlDirectory
		}
		return refreshDirectory(ctx)
	}

	runBatch := func(ctx context.Context, principal serviceauthz.Authority, expectedCatalogGen uint64, statements []string) error {
		var err error
		if ctx, err = serviceauthz.WithAuthority(ctx, principal); err != nil {
			return err
		}
		effective, _, err := gateway.CoalesceClusterDDLBatch(statements)
		if err != nil {
			return err
		}
		if len(effective) == 0 {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()

		// Preflight catalog-generation CAS conflict check before executing any step.
		if expectedCatalogGen != 0 && authority != nil {
			current, readErr := authority.Read(ctx)
			if readErr != nil {
				return readErr
			}
			if current.Generation() != expectedCatalogGen {
				return fmt.Errorf("%w: catalog generation advanced from %d to %d", sqldriver.ErrTransactionConflict, expectedCatalogGen, current.Generation())
			}
		}

		parsed := make([]*sqlast.Statement, len(effective))
		for i, text := range effective {
			tree, pErr := sqlast.ParseStatement(text)
			if pErr != nil {
				return pErr
			}
			parsed[i] = tree
		}

		var createdTables []string
		compensate := func() {
			if len(createdTables) == 0 || schema == nil {
				return
			}
			compCtx, cancelComp := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancelComp()
			for i := len(createdTables) - 1; i >= 0; i-- {
				tbl := createdTables[i]
				dropSQL := `DROP TABLE IF EXISTS "` + strings.ReplaceAll(tbl, `"`, `""`) + `"`
				if dropErr := schema.DropTable(compCtx, tbl, true); dropErr == nil {
					dropTableCleanup(compCtx, tbl, dropSQL)
				}
			}
		}

		for i := 0; i < len(effective); {
			tree := parsed[i]
			if tree.CreateTable != nil {
				// Group consecutive CREATE TABLE statements into ONE atomic
				// RegisterProvisionedTableBatch catalog publication!
				j := i
				for j < len(effective) && parsed[j].CreateTable != nil {
					j++
				}
				current, readErr := authority.Read(ctx)
				if readErr != nil {
					compensate()
					return readErr
				}
				var additions []*gateway.Snapshot
				var batchNames []string
				for k := i; k < j; k++ {
					ct := parsed[k].CreateTable
					if _, exists := current.Placement(ct.Table); exists {
						if ct.IfNotExists {
							continue
						}
						compensate()
						return fmt.Errorf("%w: %s", sqldriver.ErrTableExists, ct.Table)
					}
					if _, isGraph := current.PropertyGraph(ct.Table); isGraph {
						compensate()
						return fmt.Errorf("%w: relation %q is a property graph", sqldriver.ErrTableExists, ct.Table)
					}
					if err := gateway.ValidateClusterCreateTableForeignKeys(current, ct); err != nil {
						compensate()
						return err
					}
					addition, provErr := provisionCreateTable(ctx, effective[k], ct)
					if provErr != nil {
						compensate()
						return provErr
					}
					additions = append(additions, addition)
					batchNames = append(batchNames, ct.Table)
				}
				if len(additions) > 0 {
					stepExpectedGen := uint64(0)
					if i == 0 {
						stepExpectedGen = expectedCatalogGen
					}
					if regErr := registerGatewayDevTable(ctx, func(ctx context.Context) error {
						if schema != nil {
							lane, err := schema.enterPublication(ctx)
							if err != nil {
								return err
							}
							defer lane.leave()
						}
						return authority.RegisterProvisionedTableBatch(ctx, stepExpectedGen, additions)
					}, loggers...); regErr != nil {
						compensate()
						return regErr
					}
					createdTables = append(createdTables, batchNames...)
				}
				if refreshDirectory != nil {
					// Its error is always nil, see committedRefresh.
					_ = refreshDirectory(ctx)
				}
				i = j
				continue
			}

			if tree.DropTable != nil {
				if schema == nil {
					compensate()
					return sqlast.NewFeatureNotSupportedError(effective[i], 0, "distributed table retirement is unavailable")
				}
				current, readErr := authority.Read(ctx)
				if readErr != nil {
					compensate()
					return readErr
				}
				if _, isGraph := current.PropertyGraph(tree.DropTable.Table); isGraph {
					compensate()
					return fmt.Errorf("%w: %q is a property graph, not a table", sqldriver.ErrWrongObjectType, tree.DropTable.Table)
				}
				if dep := current.DependentPropertyGraph(tree.DropTable.Table); dep != "" {
					if !tree.DropTable.Cascade {
						compensate()
						return fmt.Errorf("%w: table %q is required by property graph %q; drop the property graph or use DROP TABLE ... CASCADE", sqldriver.ErrDependentObjects, tree.DropTable.Table, dep)
					}
					if err := gateway.DropPropertyGraphsForTable(ctx, authority, tree.DropTable.Table); err != nil {
						compensate()
						return err
					}
				}
				if err := schema.DropTable(ctx, tree.DropTable.Table, tree.DropTable.IfExists); err != nil {
					compensate()
					return err
				}
				dropTableCleanup(ctx, tree.DropTable.Table, effective[i])
				i++
				continue
			}

			if schema == nil {
				compensate()
				return sqlast.NewFeatureNotSupportedError(effective[i], 0, "distributed schema rollout is unavailable")
			}
			if err := schema.Execute(ctx, effective[i]); err != nil {
				compensate()
				return err
			}
			i++
		}
		if refreshDirectory != nil {
			return refreshDirectory(ctx)
		}
		return nil
	}

	// Roles and grants are catalog state the issuing gateway evaluated
	// against the authoritative role catalog; the owner sequences the
	// compare-and-swap and fences the new generation like other DDL.
	runRBAC := func(ctx context.Context, principal serviceauthz.Authority, expected uint64, payload []byte) error {
		var err error
		if ctx, err = serviceauthz.WithAuthority(ctx, principal); err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		if schema != nil {
			lane, laneErr := schema.enterPublication(ctx)
			if laneErr != nil {
				return laneErr
			}
			defer lane.leave()
		}
		if err = gateway.ApplyRBACCatalogChange(ctx, authority, expected, payload); err != nil {
			return err
		}
		if refreshDirectory == nil {
			return errGatewayControlDirectory
		}
		return refreshDirectory(ctx)
	}

	// Views and ANALYZE statistics are catalog objects the issuing gateway
	// computed; the owner sequences them like role catalog changes.
	runObjects := func(ctx context.Context, principal serviceauthz.Authority, kind string, changes []gateway.CatalogObjectChange) error {
		var err error
		if ctx, err = serviceauthz.WithAuthority(ctx, principal); err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		if schema != nil {
			lane, laneErr := schema.enterPublication(ctx)
			if laneErr != nil {
				return laneErr
			}
			defer lane.leave()
		}
		if err = gateway.ApplyCatalogObjectChanges(ctx, authority, kind, changes); err != nil {
			return err
		}
		if refreshDirectory == nil {
			return errGatewayControlDirectory
		}
		return refreshDirectory(ctx)
	}

	return runSingle, runBatch, runRBAC, runObjects
}

// openGatewayDDLProvision selects the explicit bundle grammar when the
// supervisor returned one. A response carrying bundle marker fields is never
// retried through the legacy fragment decoder after a bundle validation error.
func openGatewayDDLProvision(raw []byte) (*gateway.Snapshot, *gatewaySplitSource, error) {
	catalogRaw, sourceRaw, bundleErr := gateway.OpenReplicatedTableProvisionBundle(raw)
	if bundleErr == nil {
		addition, err := gateway.OpenReplicatedTableProvision(catalogRaw)
		if err != nil {
			return nil, nil, err
		}
		source, err := openGatewayProvisionedSplitSource(sourceRaw)
		if err != nil {
			return nil, nil, err
		}
		return addition, &source, nil
	}
	var marker struct {
		Format      *uint16 `json:"format"`
		Catalog     *string `json:"catalog"`
		SplitSource *string `json:"split_source"`
	}
	if vibejson.Unmarshal(raw, &marker) == nil &&
		(marker.Format != nil || marker.Catalog != nil || marker.SplitSource != nil) {
		return nil, nil, bundleErr
	}
	addition, err := gateway.OpenReplicatedTableProvision(raw)
	return addition, nil, err
}

// unansweredAttempt reports an attempt that ended on its own limit while ctx
// goes on, as when it asks a node that is frozen. Such an attempt wrote
// nothing: a publication that may have been sent reports
// ErrReplicatedCatalogPending instead.
func unansweredAttempt(ctx context.Context, err error) bool {
	return errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil &&
		!errors.Is(err, gateway.ErrReplicatedCatalogPending) &&
		!errors.Is(err, gateway.ErrReplicatedUnauthorized) &&
		!errors.Is(err, gateway.ErrReplicatedRoute)
}

// Both online CREATE and restart wait for an authenticated serving fence.
// Retry only election/read-index transients, within the caller's deadline;
// malformed schemas and deterministic refusals must never become busy loops.
func registerGatewayDevTable(ctx context.Context, register func(context.Context) error, loggers ...func(string, ...any)) error {
	return registerGatewayTableWithDelay(ctx, register, 100*time.Millisecond, loggers...)
}

// A newly attached voter usually elects its leader within a few local
// round trips. Retry promptly at first, then back off for partitions.
func registerGatewayTableWithDelay(ctx context.Context, register func(context.Context) error, delay time.Duration, loggers ...func(string, ...any)) error {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	reported := false
	var last error // tells an unknown outcome from a plain timeout
	for {
		if err := ctx.Err(); err != nil {
			return errors.Join(last, err)
		}
		err := register(ctx)
		last = err
		if err == nil {
			return nil
		}
		retryable := gateway.IsReplicatedReadRetryable(err) || unansweredAttempt(ctx, err)
		if !reported && len(loggers) == 1 && loggers[0] != nil {
			// Report bounded categories once. Do not emit SQL, manifest bytes,
			// identities, endpoints, or the possibly large joined error text.
			var refusal *gateway.ReplicatedRefusalError
			code := -1
			if errors.As(err, &refusal) && refusal != nil {
				code = int(refusal.Code)
			}
			loggers[0]("gateway: table registration pending retryable=%t refusal=%d leader=%t read_behind=%t invalid_route=%t stale_fence=%t unauthorized=%t buffer_bound=%t catalog_pending=%t",
				retryable, code, errors.Is(err, gateway.ErrReplicatedLeader), errors.Is(err, gateway.ErrReplicatedReadBehind),
				errors.Is(err, gateway.ErrReplicatedRoute), errors.Is(err, raftservice.ErrServingFence),
				errors.Is(err, gateway.ErrReplicatedUnauthorized), errors.Is(err, gateway.ErrReplicatedReadBufferBound),
				errors.Is(err, gateway.ErrReplicatedCatalogPending))
			reported = true
		}
		if !retryable {
			return err
		}
		if timer == nil {
			timer = time.NewTimer(delay)
		} else {
			timer.Reset(delay)
		}
		delay = min(2*delay, 100*time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(err, ctx.Err())
		}
	}
}
