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

// preparedWriteDDLBlock is one background two-table transaction block and
// what its client saw.
type preparedWriteDDLBlock struct {
	id        string
	committed bool
	code      string
	message   string
}

// TestPostgreSQLDevAddColumnWaitsForAbandonedPreparedWrite runs a real online
// ALTER TABLE ... ADD COLUMN of ddl_right on the development cluster while a
// two-group durable write is prepared on ddl_left and ddl_right, and two-table
// transaction blocks on ddl_left and ddl_other commit throughout. The write is
// then abandoned before its decision (VIBEDB_QUALIFICATION_ABANDON_DECISION).
// The ALTER does not complete while the write is prepared: its online shadow
// copy, which runs before the schema route gate is taken, is refused while
// the group holds a transaction intent, so the gate stays undrained. It
// completes once the recovery driver has settled the abandoned write, and
// every row reads consistently with the schema it was written under.
//
// The blocks do not write ddl_right: a write that reaches the altered group
// after its drain activates fails the ALTER's schema build.
func TestPostgreSQLDevAddColumnWaitsForAbandonedPreparedWrite(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "vdb-ptd-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	bin := filepath.Join(root, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, command := range []string{"vibedb", "vibedb-shard", "vibedb-gateway"} {
		replicaProcessBuild(t, t.Context(), filepath.Join(bin, command), "./cmd/"+command)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	fault := filepath.Join(root, "fault")
	if err := os.Mkdir(fault, 0o700); err != nil {
		t.Fatal(err)
	}
	parked := filepath.Join(fault, "parked")
	pgListen, err := loopbackport.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	metrics := make([]string, 3)
	for index := range metrics {
		if metrics[index], err = loopbackport.Reserve(); err != nil {
			t.Fatal(err)
		}
	}
	state := filepath.Join(root, "state")
	process := &rf3testfixture.ExternalProcess{Binary: filepath.Join(bin, "vibedb"),
		Args: []string{"cluster", "dev", "--root", state, "--pg-listen", pgListen,
			"--metrics-http-listens", strings.Join(metrics, ","), "--diagnostics-on-exit",
			"--shard-binary", filepath.Join(bin, "vibedb-shard"),
			"--gateway-binary", filepath.Join(bin, "vibedb-gateway")},
		Env: append(os.Environ(), "VIBEDB_QUALIFICATION_ABANDON_DECISION="+fault)}
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		replicaProcessStop(t, process)
		if t.Failed() {
			t.Logf("development cluster diagnostics:\n%s", process.Diagnostics())
		}
	})
	// A parked request waits for its release whatever its deadline; release
	// it before the cluster is stopped so every node can exit.
	t.Cleanup(func() {
		_ = os.Remove(filepath.Join(fault, "arm"))
		_ = os.Remove(parked)
	})
	if err := process.WaitReady(ctx, "VibeDB development RF3 physical cluster ready:"); err != nil {
		t.Fatalf("cluster readiness: %v\n%s", err, process.Diagnostics())
	}

	sql := openDDLWire(t, ctx, pgListen)
	defer sql.Close()
	expect := func(connection net.Conn, statement, tag string) {
		t.Helper()
		if result := ddlWireQuery(t, connection, statement, false); result.code != "" || result.tag != tag {
			t.Fatalf("%s: %+v", statement, result)
		}
	}
	expect(sql, "CREATE TABLE ddl_left (id TEXT PRIMARY KEY, v INTEGER NOT NULL)", "CREATE TABLE")
	expect(sql, "CREATE TABLE ddl_right (id TEXT PRIMARY KEY, v INTEGER NOT NULL)", "CREATE TABLE")
	expect(sql, "INSERT INTO ddl_left (id,v) VALUES ('pre-1',1),('pre-2',2)", "INSERT 0 2")
	expect(sql, "INSERT INTO ddl_right (id,v) VALUES ('pre-1',1),('pre-2',2)", "INSERT 0 2")
	expect(sql, "CREATE TABLE ddl_other (id TEXT PRIMARY KEY, v INTEGER NOT NULL)", "CREATE TABLE")
	// An unobstructed ALTER of a quiet table bounds how long the ALTER below
	// must be seen waiting before its wait is attributed to the prepared write.
	baselineStarted := time.Now()
	expect(sql, "ALTER TABLE ddl_other ADD COLUMN tag TEXT", "ALTER TABLE")
	baseline := time.Since(baselineStarted)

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
	defer closeAuthority()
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
	left, right := routeOf("ddl_left"), routeOf("ddl_right")
	if left.Group == right.Group {
		t.Fatal("the two tables share one replica group")
	}
	gateClient := durableRF3ExternalReplicatedClient(t, profile)
	defer gateClient.Close()
	gates, err := gateway.NewReplicatedExecutor(gateClient, 8, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	gateCtx, err := serviceauthz.WithAuthority(ctx, serviceauthz.Authority{
		Node: profile.LocalIdentity().Node, Generation: right.Command.ActivePolicyGeneration})
	if err != nil {
		t.Fatal(err)
	}
	readGate := func(route gateway.ReplicatedRoute) routegate.Status {
		t.Helper()
		observed, err := gates.ReadRouteGate(gateCtx, route, 1)
		if err != nil {
			t.Fatalf("read route gate %x: %v", route.Group.GroupID[:4], err)
		}
		return observed.Status
	}
	// waitFor polls an observable condition; the deadline only bounds failure.
	waitFor := func(what string, limit time.Duration, done func() bool) {
		t.Helper()
		deadline := time.Now().Add(limit)
		for !done() {
			if time.Now().After(deadline) || ctx.Err() != nil {
				t.Fatalf("%s: not observed within %s", what, limit)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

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
	blockConnection := openDDLWire(t, ctx, pgListen)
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
	waitFor("a committed two-table block", 30*time.Second, func() bool { return committedBlocks() != 0 })

	// Prepare the two-group durable write and hold it at its decision.
	connection := hotMutationDialGateway(t, clientProfile, gatewayNode, manifest.ClientEndpoint)
	wire := &hotMutationWireClient{connection: connection, reader: bufio.NewReader(connection)}
	reference := wire.openIssuer(t)
	if err := os.WriteFile(filepath.Join(fault, "arm"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	abandoned := hotMutationRequest(t, reference, 1, []serveStatement{
		{SQL: "INSERT INTO ddl_left (id,v) VALUES ('abandoned',41)"},
		{SQL: "INSERT INTO ddl_right (id,v) VALUES ('abandoned',42)"},
	})
	type wireOutcome struct {
		response []byte
		err      error
	}
	abandonedDone := make(chan wireOutcome, 1)
	go func() {
		response, _, err := wire.roundTripUntilObserved(t, abandoned, time.Now().Add(3*time.Minute))
		abandonedDone <- wireOutcome{response, err}
	}()
	waitFor("the two-group write parked at its decision", time.Minute, func() bool {
		select {
		case outcome := <-abandonedDone:
			t.Fatalf("the two-group write returned before its decision: %s %v", outcome.response, outcome.err)
		default:
		}
		_, err := os.Stat(parked)
		return err == nil
	})

	ddlConnection := openDDLWire(t, ctx, pgListen)
	defer ddlConnection.Close()
	type ddlOutcome struct {
		result ddlWireResult
		err    error
		at     time.Time
	}
	ddlDone := make(chan ddlOutcome, 1)
	ddlStarted := time.Now()
	go func() {
		result, err := ddlWireQueryResult(ddlConnection, "ALTER TABLE ddl_right ADD COLUMN note TEXT", true)
		ddlDone <- ddlOutcome{result, err, time.Now()}
	}()
	stillPrepared := func() {
		t.Helper()
		select {
		case outcome := <-abandonedDone:
			t.Fatalf("the parked write returned before it was released: %s %v", outcome.response, outcome.err)
		case outcome := <-ddlDone:
			t.Fatalf("ALTER returned %s after it was issued, while the write was prepared: %+v err=%v",
				outcome.at.Sub(ddlStarted), outcome.result, outcome.err)
		default:
		}
	}

	// An autocommit write to the altered table lands under the old schema.
	expect(sql, "INSERT INTO ddl_right (id,v) VALUES ('during-1',7)", "INSERT 0 1")
	// The parked write is the only transaction on ddl_right: hold it while
	// blocks keep committing on the other two groups, for several times as
	// long as the unobstructed ALTER took, and see the ALTER still waiting
	// with the gate undrained.
	alterBlocks := committedBlocks()
	waitFor("two-table blocks committing alongside the waiting ALTER", 2*time.Minute, func() bool {
		stillPrepared()
		return committedBlocks() >= alterBlocks+100 && time.Since(ddlStarted) > 5*baseline
	})
	if status := readGate(right); status.HeldTransactions != 1 || status.Drain.State != routegate.DrainNone {
		t.Fatalf("ddl_right gate while the write is prepared: %+v", status)
	}
	if status := readGate(left); status.HeldTransactions == 0 {
		t.Fatalf("ddl_left gate while the write is prepared: %+v", status)
	}
	stillPrepared()
	t.Logf("ALTER still waiting %s after it was issued (unobstructed ALTER: %s); %d blocks committed alongside it",
		time.Since(ddlStarted).Round(time.Millisecond), baseline.Round(time.Millisecond), committedBlocks()-alterBlocks)

	// Abandon the write before its decision: only recovery settles it now.
	resolvedBefore := preparedWriteDDLResolved(t, metrics)
	released := time.Now()
	if err := os.Remove(parked); err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-abandonedDone:
		if outcome.err != nil {
			t.Fatalf("abandoned write transport: %v", outcome.err)
		}
		if response := durableRF3ExternalExecResponse(t, outcome.response); response.Committed || response.OK {
			t.Fatalf("abandoned write reported an outcome: %s", outcome.response)
		}
	case <-ctx.Done():
		t.Fatal("abandoned write did not return")
	}
	var ddl ddlOutcome
	select {
	case ddl = <-ddlDone:
	case <-ctx.Done():
		t.Fatalf("ALTER did not complete after the write was abandoned; gate=%+v", readGate(right))
	}
	if ddl.err != nil || ddl.result.code != "" || ddl.result.tag != "ALTER TABLE" {
		t.Fatalf("ALTER: %+v err=%v", ddl.result, ddl.err)
	}
	t.Logf("ALTER completed %s after the write was abandoned (%s after it was issued)",
		ddl.at.Sub(released).Round(time.Millisecond), ddl.at.Sub(ddlStarted).Round(time.Millisecond))
	waitFor("the recovery driver to report the settled write", time.Minute, func() bool {
		return preparedWriteDDLResolved(t, metrics) > resolvedBefore
	})
	// The blocks ran through the schema change.
	afterBlocks := committedBlocks()
	waitFor("two-table blocks committing after the ALTER", time.Minute, func() bool {
		return committedBlocks() > afterBlocks
	})
	stop()

	expect(sql, "INSERT INTO ddl_right (id,v,note) VALUES ('post-1',5,'after')", "INSERT 0 1")
	expect(sql, "INSERT INTO ddl_right (id,v) VALUES ('post-2',6)", "INSERT 0 1")
	count := func(statement string) int {
		t.Helper()
		result := ddlWireQuery(t, sql, statement, false)
		if result.code != "" || len(result.rows) != 1 || len(result.rows[0]) != 1 {
			t.Fatalf("%s: %+v", statement, result)
		}
		value, err := strconv.Atoi(result.rows[0][0])
		if err != nil {
			t.Fatalf("%s: %+v", statement, result)
		}
		return value
	}
	// Recovery committed the abandoned write in both groups, with its values.
	if got := count("SELECT COUNT(*) FROM ddl_left WHERE id='abandoned' AND v=41"); got != 1 {
		t.Fatalf("abandoned write in ddl_left: %d", got)
	}
	if got := count("SELECT COUNT(*) FROM ddl_right WHERE id='abandoned' AND v=42"); got != 1 {
		t.Fatalf("abandoned write in ddl_right: %d", got)
	}
	// Rows written before activation, the recovered write among them, read
	// the new column as NULL; rows written after it read what they wrote.
	for _, id := range []string{"pre-1", "pre-2", "during-1", "abandoned", "post-2"} {
		if got := count(fmt.Sprintf("SELECT COUNT(*) FROM ddl_right WHERE id='%s' AND note IS NULL", id)); got != 1 {
			t.Fatalf("ddl_right %s with a NULL note: %d", id, got)
		}
	}
	if got := count("SELECT COUNT(*) FROM ddl_right WHERE id='post-1' AND note='after' AND v=5"); got != 1 {
		t.Fatalf("post-activation row with its note: %d", got)
	}
	// Every block is atomic across both groups: a committed block is in both,
	// a 40001 block in neither, any other outcome in both or neither.
	committed, refused, other := 0, 0, 0
	for _, block := range blocks {
		inLeft := count(fmt.Sprintf("SELECT COUNT(*) FROM ddl_left WHERE id='%s'", block.id))
		inRight := count(fmt.Sprintf("SELECT COUNT(*) FROM ddl_other WHERE id='%s'", block.id))
		switch {
		case block.committed:
			committed++
			if inLeft != 1 || inRight != 1 {
				t.Fatalf("committed block %s ddl_left=%d ddl_other=%d", block.id, inLeft, inRight)
			}
		case block.code == "40001":
			refused++
			if inLeft != 0 || inRight != 0 {
				t.Fatalf("refused block %s ddl_left=%d ddl_other=%d", block.id, inLeft, inRight)
			}
		default:
			other++
			if inLeft != inRight {
				t.Fatalf("block %s (%s %s) is torn: ddl_left=%d ddl_other=%d", block.id, block.code, block.message, inLeft, inRight)
			}
			if block.code != "40003" {
				t.Errorf("block %s failed with %s: %s", block.id, block.code, block.message)
			}
		}
	}
	t.Logf("two-table blocks: committed=%d refused_40001=%d other=%d", committed, refused, other)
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
