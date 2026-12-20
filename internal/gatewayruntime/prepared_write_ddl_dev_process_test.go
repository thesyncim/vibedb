//go:build linux

package gatewayruntime

import (
	"bufio"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/loopbackport"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicetls"
	vibejson "github.com/thesyncim/vibejson"
)

// preparedWriteDDLFixture is a development cluster with ddl_left and
// ddl_right in two replica groups, and the qualification fault armed that
// parks one two-group durable write at its coordinator decision.
type preparedWriteDDLFixture struct {
	ctx      context.Context
	pgListen string
	metrics  []string
	fault    string
	parked   string
	sql      net.Conn
	left     gateway.ReplicatedRoute
	right    gateway.ReplicatedRoute
	gates    *gateway.ReplicatedExecutor
	gateCtx  context.Context
	wire     *hotMutationWireClient
	issuer   gateway.ReplicatedIssuerReference
}

type preparedWriteDDLWireOutcome struct {
	response []byte
	err      error
}

type preparedWriteDDLOutcome struct {
	result ddlWireResult
	err    error
}

func newPreparedWriteDDLFixture(t *testing.T) *preparedWriteDDLFixture {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "vdb-ptd-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	vibedbBinary, shardBinary := buildDevClusterBinaries(t, root)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	t.Cleanup(cancel)
	f := &preparedWriteDDLFixture{ctx: ctx, fault: filepath.Join(root, "fault"), metrics: make([]string, 3)}
	f.parked = filepath.Join(f.fault, "parked")
	if err := os.Mkdir(f.fault, 0o700); err != nil {
		t.Fatal(err)
	}
	reservedPorts, err := loopbackport.ReserveN(1 + len(f.metrics))
	if err != nil {
		t.Fatal(err)
	}
	f.pgListen = reservedPorts[0]
	copy(f.metrics, reservedPorts[1:])
	state := filepath.Join(root, "state")
	process := &rf3testfixture.ExternalProcess{Binary: vibedbBinary,
		Args: []string{"cluster", "dev", "--root", state, "--pg-listen", f.pgListen,
			"--metrics-http-listens", strings.Join(f.metrics, ","), "--diagnostics-on-exit",
			"--shard-binary", shardBinary},
		Env: append(os.Environ(), "VIBEDB_QUALIFICATION_ABANDON_DECISION="+f.fault)}
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// The supervisor gives its children ten seconds to stop before
		// emitting their diagnostics. Let it finish even after a child exits.
		stopCtx, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if err := process.Stop(stopCtx); err != nil {
			t.Errorf("process cleanup: %v", err)
		}
		if t.Failed() {
			t.Logf("development cluster diagnostics:\n%s", process.Diagnostics())
		}
	})
	// A parked request waits for its release whatever its deadline; release
	// it before the cluster is stopped so every node can exit.
	t.Cleanup(func() {
		_ = os.Remove(filepath.Join(f.fault, "arm"))
		_ = os.Remove(f.parked)
	})
	if err := process.WaitReady(ctx, "VibeDB development RF3 physical cluster ready:"); err != nil {
		t.Fatalf("cluster readiness: %v\n%s", err, process.Diagnostics())
	}
	f.sql = openDDLWire(t, ctx, f.pgListen)
	t.Cleanup(func() { _ = f.sql.Close() })
	f.expect(t, f.sql, "CREATE TABLE ddl_left (id TEXT PRIMARY KEY, v INTEGER NOT NULL)", "CREATE TABLE")
	f.expect(t, f.sql, "CREATE TABLE ddl_right (id TEXT PRIMARY KEY, v INTEGER NOT NULL)", "CREATE TABLE")
	f.expect(t, f.sql, "INSERT INTO ddl_left (id,v) VALUES ('pre-1',1),('pre-2',2)", "INSERT 0 2")
	f.expect(t, f.sql, "INSERT INTO ddl_right (id,v) VALUES ('pre-1',1),('pre-2',2)", "INSERT 0 2")

	raw, err := os.ReadFile(filepath.Join(state, "cluster.vibejson"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest devHotProcessManifest
	if err := vibejson.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	profile, err := servicetls.LoadProfile(manifest.GatewayCertificate, manifest.GatewayKey,
		manifest.Roots, "1.3.6.1.4.1.32473.1.1", time.Now)
	if err != nil {
		t.Fatal(err)
	}
	clientProfile, err := servicetls.LoadProfile(manifest.ClientCertificate, manifest.ClientKey,
		manifest.Roots, "1.3.6.1.4.1.32473.1.1", time.Now)
	if err != nil {
		t.Fatal(err)
	}
	var gatewayNode rafttransport.NodeID
	if decoded, decodeErr := hex.DecodeString(manifest.GatewayNode); decodeErr != nil || len(decoded) != len(gatewayNode) {
		t.Fatalf("gateway node=%q err=%v", manifest.GatewayNode, decodeErr)
	} else {
		copy(gatewayNode[:], decoded)
	}
	genesis, err := gateway.LoadSnapshot(manifest.CatalogPath)
	if err != nil {
		t.Fatal(err)
	}
	authority, closeAuthority := hotMutationCatalogAuthority(t, profile, genesis,
		filepath.Join(root, "catalog-observer-session"), 1)
	t.Cleanup(closeAuthority)
	catalog, err := authority.Read(ctx)
	if err != nil {
		t.Fatalf("read live catalog: %v", err)
	}
	routeOf := func(table string) gateway.ReplicatedRoute {
		t.Helper()
		placement, found := catalog.Placement(table)
		if !found {
			t.Fatalf("%s placement missing", table)
		}
		var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
		route, ok := catalog.ResolveReplicatedRoute(placement.Distribution, "all", replicas[:0])
		if !ok {
			t.Fatalf("%s route missing", table)
		}
		return route
	}
	f.left, f.right = routeOf("ddl_left"), routeOf("ddl_right")
	if f.left.Group == f.right.Group {
		t.Fatal("the two tables share one replica group")
	}
	gateClient := durableRF3ExternalReplicatedClient(t, profile)
	t.Cleanup(func() { _ = gateClient.Close() })
	if f.gates, err = gateway.NewReplicatedExecutor(gateClient, 8, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if f.gateCtx, err = serviceauthz.WithAuthority(ctx, serviceauthz.Authority{
		Node: profile.LocalIdentity().Node, Generation: f.right.Command.ActivePolicyGeneration}); err != nil {
		t.Fatal(err)
	}
	connection := hotMutationDialGateway(t, clientProfile, gatewayNode, manifest.ClientEndpoint)
	f.wire = &hotMutationWireClient{connection: connection, reader: bufio.NewReader(connection)}
	f.issuer = f.wire.openIssuer(t)
	return f
}

func (f *preparedWriteDDLFixture) expect(t *testing.T, connection net.Conn, statement, tag string) {
	t.Helper()
	if result := ddlWireQuery(t, connection, statement, false); result.code != "" || result.tag != tag {
		t.Fatalf("%s: %+v", statement, result)
	}
}

func (f *preparedWriteDDLFixture) count(t *testing.T, statement string) int {
	t.Helper()
	result := ddlWireQuery(t, f.sql, statement, false)
	if result.code != "" || len(result.rows) != 1 || len(result.rows[0]) != 1 {
		t.Fatalf("%s: %+v", statement, result)
	}
	value, err := strconv.Atoi(result.rows[0][0])
	if err != nil {
		t.Fatalf("%s: %+v", statement, result)
	}
	return value
}

func (f *preparedWriteDDLFixture) gate(t *testing.T, route gateway.ReplicatedRoute) routegate.Status {
	t.Helper()
	observed, err := f.gates.ReadRouteGate(f.gateCtx, route, 1)
	if err != nil {
		t.Fatalf("read route gate %x: %v", route.Group.GroupID[:4], err)
	}
	return observed.Status
}

// waitFor polls an observable condition; the deadline only bounds failure.
func (f *preparedWriteDDLFixture) waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for !done() {
		if time.Now().After(deadline) || f.ctx.Err() != nil {
			t.Fatalf("%s: not observed", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// park writes ('abandoned',41) to ddl_left and ('abandoned',42) to ddl_right
// as one durable request and returns once every target has prepared and the
// request is held at its coordinator decision.
func (f *preparedWriteDDLFixture) park(t *testing.T) <-chan preparedWriteDDLWireOutcome {
	t.Helper()
	if err := os.WriteFile(filepath.Join(f.fault, "arm"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	request := hotMutationRequest(t, f.issuer, 1, []serveStatement{
		{SQL: "INSERT INTO ddl_left (id,v) VALUES ('abandoned',41)"},
		{SQL: "INSERT INTO ddl_right (id,v) VALUES ('abandoned',42)"},
	})
	done := make(chan preparedWriteDDLWireOutcome, 1)
	go func() {
		response, _, err := f.wire.roundTripUntilObserved(t, request, time.Now().Add(3*time.Minute))
		done <- preparedWriteDDLWireOutcome{response, err}
	}()
	f.waitFor(t, "the two-group write parked at its decision", func() bool {
		select {
		case outcome := <-done:
			t.Fatalf("the two-group write returned before its decision: %s %v", outcome.response, outcome.err)
		default:
		}
		_, err := os.Stat(f.parked)
		return err == nil
	})
	return done
}

// release abandons the parked write before its decision; only recovery can
// settle it afterwards. Its client never sees an outcome.
func (f *preparedWriteDDLFixture) release(t *testing.T, done <-chan preparedWriteDDLWireOutcome) {
	t.Helper()
	if err := os.Remove(f.parked); err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-done:
		if outcome.err != nil {
			t.Fatalf("abandoned write transport: %v", outcome.err)
		}
		if response := durableRF3ExternalExecResponse(t, outcome.response); response.Committed || response.OK {
			t.Fatalf("abandoned write reported an outcome: %s", outcome.response)
		}
	case <-f.ctx.Done():
		t.Fatal("abandoned write did not return")
	}
}

// ddl issues statement on its own connection and returns its outcome
// channel.
func (f *preparedWriteDDLFixture) ddl(t *testing.T, statement string) <-chan preparedWriteDDLOutcome {
	t.Helper()
	connection := openDDLWire(t, f.ctx, f.pgListen)
	t.Cleanup(func() { _ = connection.Close() })
	done := make(chan preparedWriteDDLOutcome, 1)
	go func() {
		result, err := ddlWireQueryResult(connection, statement, true)
		done <- preparedWriteDDLOutcome{result, err}
	}()
	return done
}

// TestPostgreSQLDevAddColumnWaitsForAbandonedPreparedWrite runs a real online
// ALTER TABLE ... ADD COLUMN of ddl_right on the development cluster while a
// two-group durable write is prepared on ddl_left and ddl_right, and two-table
// transaction blocks on ddl_left and ddl_other commit throughout. The write is
// then abandoned before its decision (VIBEDB_QUALIFICATION_ABANDON_DECISION).
// The ALTER does not complete while the write is prepared. Its online shadow
// copy reads committed rows only, so it is built past the intent; the ALTER
// then takes the schema route gate, whose drain stays pending behind the held
// transaction. It completes once the recovery driver has settled the
// abandoned write, whose release the shadow's change capture carries, and
// every row reads consistently with the schema it was written under.
//
// The blocks do not write ddl_right: a write that reaches the altered group
// after its drain activates fails the ALTER's schema build.
func TestPostgreSQLDevAddColumnWaitsForAbandonedPreparedWrite(t *testing.T) {
	f := newPreparedWriteDDLFixture(t)
	f.expect(t, f.sql, "CREATE TABLE ddl_other (id TEXT PRIMARY KEY, v INTEGER NOT NULL)", "CREATE TABLE")

	// Two-table blocks run on their own connection before, during and after
	// the schema change.
	var blocksMu sync.Mutex
	var blocks []preparedWriteDDLBlock
	committedBlocks := func() int {
		blocksMu.Lock()
		defer blocksMu.Unlock()
		count := 0
		for _, block := range blocks {
			if block.committed {
				count++
			}
		}
		return count
	}
	stopBlocks := make(chan struct{})
	blocksDone := make(chan error, 1)
	blockConnection := openDDLWire(t, f.ctx, f.pgListen)
	defer blockConnection.Close()
	go func() {
		blocksDone <- func() error {
			for ordinal := 0; ; ordinal++ {
				select {
				case <-stopBlocks:
					return nil
				default:
				}
				block := preparedWriteDDLBlock{id: fmt.Sprintf("blk-%04d", ordinal)}
				for _, statement := range []string{"BEGIN",
					fmt.Sprintf("INSERT INTO ddl_left (id,v) VALUES ('%s',%d)", block.id, ordinal),
					fmt.Sprintf("INSERT INTO ddl_other (id,v) VALUES ('%s',%d)", block.id, ordinal),
					"COMMIT"} {
					result, err := ddlWireQueryResult(blockConnection, statement, false)
					if err != nil {
						return fmt.Errorf("block %s %q: %w", block.id, statement, err)
					}
					if result.code != "" {
						block.code, block.message = result.code, result.message
						if statement != "COMMIT" {
							if _, err := ddlWireQueryResult(blockConnection, "ROLLBACK", false); err != nil {
								return fmt.Errorf("block %s rollback: %w", block.id, err)
							}
						}
						break
					}
					block.committed = statement == "COMMIT" && result.tag == "COMMIT"
				}
				blocksMu.Lock()
				blocks = append(blocks, block)
				blocksMu.Unlock()
			}
		}()
	}()
	blocksStopped := false
	stop := func() {
		t.Helper()
		if blocksStopped {
			return
		}
		blocksStopped = true
		close(stopBlocks)
		if err := <-blocksDone; err != nil {
			t.Fatal(err)
		}
	}
	defer stop()
	f.waitFor(t, "a committed two-table block", func() bool { return committedBlocks() != 0 })

	abandonedDone := f.park(t)
	// An autocommit write to the altered table lands under the old schema.
	f.expect(t, f.sql, "INSERT INTO ddl_right (id,v) VALUES ('during-1',7)", "INSERT 0 1")
	ddlDone := f.ddl(t, "ALTER TABLE ddl_right ADD COLUMN note TEXT")
	stillPrepared := func() {
		t.Helper()
		select {
		case outcome := <-abandonedDone:
			t.Fatalf("the parked write returned before it was released: %s %v", outcome.response, outcome.err)
		case outcome := <-ddlDone:
			t.Fatalf("ALTER returned while the write was prepared: %+v err=%v", outcome.result, outcome.err)
		default:
		}
	}

	// The parked write is the only transaction on ddl_right. The ALTER's
	// drain waits behind it; hold it while 200 blocks commit on the other two
	// groups and see the ALTER still waiting.
	f.waitFor(t, "the ALTER's drain pending behind the prepared write", func() bool {
		stillPrepared()
		return f.gate(t, f.right).Drain.State == routegate.DrainPending
	})
	alterBlocks := committedBlocks()
	f.waitFor(t, "two-table blocks committing alongside the waiting ALTER", func() bool {
		stillPrepared()
		return committedBlocks() >= alterBlocks+200
	})
	if status := f.gate(t, f.right); status.HeldTransactions != 1 || status.Drain.State != routegate.DrainPending {
		t.Fatalf("ddl_right gate while the write is prepared: %+v", status)
	}
	if status := f.gate(t, f.left); status.HeldTransactions == 0 {
		t.Fatalf("ddl_left gate while the write is prepared: %+v", status)
	}
	stillPrepared()

	resolvedBefore := preparedWriteDDLResolved(t, f.metrics)
	f.release(t, abandonedDone)
	var ddl preparedWriteDDLOutcome
	select {
	case ddl = <-ddlDone:
	case <-f.ctx.Done():
		t.Fatalf("ALTER did not complete after the write was abandoned; gate=%+v", f.gate(t, f.right))
	}
	if ddl.err != nil || ddl.result.code != "" || ddl.result.tag != "ALTER TABLE" {
		t.Fatalf("ALTER: %+v err=%v", ddl.result, ddl.err)
	}
	f.waitFor(t, "the recovery driver to report the settled write", func() bool {
		return preparedWriteDDLResolved(t, f.metrics) > resolvedBefore
	})
	// The blocks ran through the schema change.
	afterBlocks := committedBlocks()
	f.waitFor(t, "two-table blocks committing after the ALTER", func() bool {
		return committedBlocks() > afterBlocks
	})
	stop()

	f.expect(t, f.sql, "INSERT INTO ddl_right (id,v,note) VALUES ('post-1',5,'after')", "INSERT 0 1")
	f.expect(t, f.sql, "INSERT INTO ddl_right (id,v) VALUES ('post-2',6)", "INSERT 0 1")
	// Recovery committed the abandoned write in both groups, with its values.
	if got := f.count(t, "SELECT COUNT(*) FROM ddl_left WHERE id='abandoned' AND v=41"); got != 1 {
		t.Fatalf("abandoned write in ddl_left: %d", got)
	}
	if got := f.count(t, "SELECT COUNT(*) FROM ddl_right WHERE id='abandoned' AND v=42"); got != 1 {
		t.Fatalf("abandoned write in ddl_right: %d", got)
	}
	// Rows written before activation, the recovered write among them, read
	// the new column as NULL; rows written after it read what they wrote.
	for _, id := range []string{"pre-1", "pre-2", "during-1", "abandoned", "post-2"} {
		if got := f.count(t, fmt.Sprintf("SELECT COUNT(*) FROM ddl_right WHERE id='%s' AND note IS NULL", id)); got != 1 {
			t.Fatalf("ddl_right %s with a NULL note: %d", id, got)
		}
	}
	if got := f.count(t, "SELECT COUNT(*) FROM ddl_right WHERE id='post-1' AND note='after' AND v=5"); got != 1 {
		t.Fatalf("post-activation row with its note: %d", got)
	}
	// Every block is atomic across both groups: a committed block is in both,
	// a 40001 block in neither, any other outcome in both or neither.
	committed, refused, other := 0, 0, 0
	for _, block := range blocks {
		inLeft := f.count(t, fmt.Sprintf("SELECT COUNT(*) FROM ddl_left WHERE id='%s'", block.id))
		inOther := f.count(t, fmt.Sprintf("SELECT COUNT(*) FROM ddl_other WHERE id='%s'", block.id))
		switch {
		case block.committed:
			committed++
			if inLeft != 1 || inOther != 1 {
				t.Fatalf("committed block %s ddl_left=%d ddl_other=%d", block.id, inLeft, inOther)
			}
		case block.code == "40001":
			refused++
			if inLeft != 0 || inOther != 0 {
				t.Fatalf("refused block %s ddl_left=%d ddl_other=%d", block.id, inLeft, inOther)
			}
		default:
			other++
			if inLeft != inOther {
				t.Fatalf("block %s (%s %s) is torn: ddl_left=%d ddl_other=%d", block.id, block.code, block.message, inLeft, inOther)
			}
			if block.code != "40003" {
				t.Errorf("block %s failed with %s: %s", block.id, block.code, block.message)
			}
		}
	}
	t.Logf("two-table blocks: committed=%d refused_40001=%d other=%d", committed, refused, other)
}

// TestPostgreSQLDevDropTableDrainWaitsForAbandonedPreparedWrite runs DROP
// TABLE ddl_right while a two-group durable write is prepared on ddl_left and
// ddl_right and then abandoned before its decision. DROP TABLE takes the
// schema route gate with no shadow copy before it, so the prepared write
// holds the drain itself: the gate reads Pending with a held transaction,
// and the DROP returns only once the recovery driver has settled the write
// and released the hold. Meanwhile ddl_left still admits writes, and each
// write to ddl_right is refused before proposal: it waits out its
// pre-admission window and then fails with 40001, never 40003, because every
// invocation of its identity was refused and nothing was admitted.
func TestPostgreSQLDevDropTableDrainWaitsForAbandonedPreparedWrite(t *testing.T) {
	f := newPreparedWriteDDLFixture(t)
	abandonedDone := f.park(t)
	if status := f.gate(t, f.right); status.HeldTransactions != 1 || status.Drain.State != routegate.DrainNone {
		t.Fatalf("ddl_right gate with the write prepared: %+v", status)
	}
	ddlDone := f.ddl(t, "DROP TABLE ddl_right")
	stillPrepared := func() {
		t.Helper()
		select {
		case outcome := <-abandonedDone:
			t.Fatalf("the parked write returned before it was released: %s %v", outcome.response, outcome.err)
		case outcome := <-ddlDone:
			t.Fatalf("DROP returned while the write was prepared: %+v err=%v", outcome.result, outcome.err)
		default:
		}
	}
	var pending routegate.Status
	f.waitFor(t, "the drain pending behind the prepared write", func() bool {
		stillPrepared()
		pending = f.gate(t, f.right)
		return pending.Drain.State == routegate.DrainPending
	})
	if pending.HeldTransactions != 1 {
		t.Fatalf("pending drain without the prepared write: %+v", pending)
	}

	// The drained group refuses new writes with 40001; the other group
	// admits them.
	if result := ddlWireQuery(t, f.sql, "INSERT INTO ddl_right (id,v) VALUES ('during-1',7)", false); result.code != "40001" {
		t.Fatalf("autocommit write to the drained group: %+v", result)
	}
	f.expect(t, f.sql, "INSERT INTO ddl_left (id,v) VALUES ('during-left',8)", "INSERT 0 1")
	blockCode := ""
	for _, statement := range []string{"BEGIN",
		"INSERT INTO ddl_left (id,v) VALUES ('during-blk',9)",
		"INSERT INTO ddl_right (id,v) VALUES ('during-blk',9)", "COMMIT"} {
		result := ddlWireQuery(t, f.sql, statement, false)
		if result.code != "" {
			blockCode = result.code
			if statement != "COMMIT" {
				ddlWireQuery(t, f.sql, "ROLLBACK", false)
			}
			if result.code != "40001" {
				t.Fatalf("two-table block %q during the drain: %+v", statement, result)
			}
			break
		}
	}
	if blockCode != "40001" {
		t.Fatal("two-table block committed through a pending drain")
	}
	if status := f.gate(t, f.right); status.Drain.State != routegate.DrainPending || status.HeldTransactions != 1 {
		t.Fatalf("drain no longer held by the prepared write: %+v", status)
	}
	stillPrepared()

	resolvedBefore := preparedWriteDDLResolved(t, f.metrics)
	f.release(t, abandonedDone)
	var ddl preparedWriteDDLOutcome
	select {
	case ddl = <-ddlDone:
	case <-f.ctx.Done():
		t.Fatalf("DROP did not complete after the write was abandoned; gate=%+v", f.gate(t, f.right))
	}
	if ddl.err != nil || ddl.result.code != "" || ddl.result.tag != "DROP TABLE" {
		t.Fatalf("DROP: %+v err=%v", ddl.result, ddl.err)
	}
	f.waitFor(t, "the recovery driver to report the settled write", func() bool {
		return preparedWriteDDLResolved(t, f.metrics) > resolvedBefore
	})

	// Recovery committed the write: its ddl_left row is present. The refused
	// writes are absent, and retried now, the ddl_left block commits while a
	// write to the dropped table names no table.
	if got := f.count(t, "SELECT COUNT(*) FROM ddl_left WHERE id='abandoned' AND v=41"); got != 1 {
		t.Fatalf("abandoned write in ddl_left: %d", got)
	}
	if got := f.count(t, "SELECT COUNT(*) FROM ddl_left WHERE id='during-blk'"); got != 0 {
		t.Fatalf("refused block in ddl_left: %d", got)
	}
	if result := ddlWireQuery(t, f.sql, "INSERT INTO ddl_right (id,v) VALUES ('during-1',7)", false); result.code != "42P01" {
		t.Fatalf("write to the dropped table: %+v", result)
	}
	f.expect(t, f.sql, "INSERT INTO ddl_left (id,v) VALUES ('during-blk',9)", "INSERT 0 1")
}

// TestPostgreSQLDevTimedOutOnlineDDLLeavesNoShadow times out an online ALTER
// TABLE of ddl_right while its drain waits behind a prepared two-group write.
// The ALTER had built its shadow and sealed its job, so the job is past the
// point where its own statement discards the shadow; the job's cleanup token
// must still settle it, and release the drain that became active once the
// write settled. The second ALTER of the same table settles the first job
// inline (no monitor tick) and succeeds instead of failing its shadow build on
// the retained shadow or its gate on the leftover drain.
func TestPostgreSQLDevTimedOutOnlineDDLLeavesNoShadow(t *testing.T) {
	f := newPreparedWriteDDLFixture(t)
	abandonedDone := f.park(t)
	connection := openDDLWire(t, f.ctx, f.pgListen)
	defer connection.Close()
	f.expect(t, connection, "SET statement_timeout = '8s'", "SET")
	result := ddlWireQuery(t, connection, "ALTER TABLE ddl_right ADD COLUMN note TEXT", false)
	if result.code == "" {
		t.Fatalf("ALTER completed while its drain waited behind a prepared write: %+v", result)
	}
	t.Logf("timed-out ALTER: %s %s", result.code, result.message)
	f.expect(t, connection, "SET statement_timeout = 0", "SET")

	resolvedBefore := preparedWriteDDLResolved(t, f.metrics)
	f.release(t, abandonedDone)
	f.waitFor(t, "the recovery driver to report the settled write", func() bool {
		return preparedWriteDDLResolved(t, f.metrics) > resolvedBefore
	})
	second := ddlWireQuery(t, connection, "ALTER TABLE ddl_right ADD COLUMN note2 TEXT", false)
	if second.code != "" || second.tag != "ALTER TABLE" {
		t.Fatalf("second ALTER of the table: %+v", second)
	}
	f.expect(t, connection, "INSERT INTO ddl_right (id,v,note2) VALUES ('post-2',6,'y')", "INSERT 0 1")
	if got := f.count(t, "SELECT COUNT(*) FROM ddl_right WHERE id='abandoned' AND v=42 AND note2 IS NULL"); got != 1 {
		t.Fatalf("abandoned write in ddl_right: %d", got)
	}
}

// preparedWriteDDLResolved sums every gateway's count of requests the
// recovery driver brought to a terminal outcome.
func preparedWriteDDLResolved(t *testing.T, endpoints []string) uint64 {
	t.Helper()
	var total uint64
	for _, endpoint := range endpoints {
		response, err := http.Get("http://" + endpoint + "/metrics")
		if err != nil {
			t.Fatalf("scrape %s: %v", endpoint, err)
		}
		body, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil || response.StatusCode != http.StatusOK {
			t.Fatalf("scrape %s: status=%d err=%v", endpoint, response.StatusCode, err)
		}
		for _, line := range strings.Split(string(body), "\n") {
			if !strings.HasPrefix(line, "vibedb_txn_recovery_resolved_total{") {
				continue
			}
			value, err := strconv.ParseUint(line[strings.LastIndexByte(line, ' ')+1:], 10, 64)
			if err != nil {
				t.Fatalf("metric line %q: %v", line, err)
			}
			total += value
		}
	}
	return total
}

// preparedWriteDDLBlock is one background two-table transaction block and
// what its client saw.
type preparedWriteDDLBlock struct {
	id        string
	committed bool
	code      string
	message   string
}
