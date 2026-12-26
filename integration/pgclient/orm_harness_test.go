package pgclient_test

import (
	"bufio"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type ormEndpointKind string

const (
	ormEndpointEmbedded   ormEndpointKind = "embedded"
	ormEndpointClusterRF3 ormEndpointKind = "cluster-rf3"
)

type ormStatus string

const (
	ormStatusPass     ormStatus = "PASS"
	ormStatusKnownGap ormStatus = "KNOWN-GAP"
)

type ormCapabilityEntry struct {
	ORM        string
	Category   string
	Capability string
	Endpoint   ormEndpointKind
	Status     ormStatus
	SQL        string
	Expected   string
	Actual     string
}

type ormScorecard struct {
	mu      sync.Mutex
	entries []ormCapabilityEntry
}

var globalORMScorecard = &ormScorecard{}

func (s *ormScorecard) record(e ormCapabilityEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.entries {
		cur := &s.entries[i]
		if cur.ORM == e.ORM && cur.Category == e.Category && cur.Capability == e.Capability && cur.Endpoint == e.Endpoint {
			*cur = e
			return
		}
	}
	s.entries = append(s.entries, e)
}

func (s *ormScorecard) pass(orm, category, capability string, ep ormEndpointKind, sqlText string) {
	s.record(ormCapabilityEntry{
		ORM:        orm,
		Category:   category,
		Capability: capability,
		Endpoint:   ep,
		Status:     ormStatusPass,
		SQL:        compactSQL(sqlText),
	})
}

func (s *ormScorecard) knownGap(t *testing.T, orm, category, capability string, ep ormEndpointKind, sqlText, expected, actual string) {
	t.Helper()
	compact := compactSQL(sqlText)
	s.record(ormCapabilityEntry{
		ORM:        orm,
		Category:   category,
		Capability: capability,
		Endpoint:   ep,
		Status:     ormStatusKnownGap,
		SQL:        compact,
		Expected:   expected,
		Actual:     actual,
	})
	t.Skipf("KNOWN GAP [%s | %s | %s / %s]: expected=%s | actual=%s | SQL=%s",
		orm, ep, category, capability, expected, actual, compact)
}

func (s *ormScorecard) snapshot(ormFilter string) []ormCapabilityEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ormCapabilityEntry, 0, len(s.entries))
	for _, e := range s.entries {
		if ormFilter != "" && e.ORM != ormFilter {
			continue
		}
		out = append(out, e)
	}
	return out
}

func (s *ormScorecard) formatReport(ormFilter string) string {
	entries := s.snapshot(ormFilter)
	if len(entries) == 0 {
		return "(no ORM qualification entries recorded)"
	}

	type rowKey struct {
		orm, category, capability string
	}
	var order []rowKey
	byKey := make(map[rowKey]map[ormEndpointKind]ormCapabilityEntry)

	for _, e := range entries {
		k := rowKey{orm: e.ORM, category: e.Category, capability: e.Capability}
		if _, ok := byKey[k]; !ok {
			order = append(order, k)
			byKey[k] = make(map[ormEndpointKind]ormCapabilityEntry, 2)
		}
		byKey[k][e.Endpoint] = e
	}

	var b strings.Builder
	title := "ORM Compatibility Qualification Scorecard (All ORMs)"
	if ormFilter != "" {
		title = fmt.Sprintf("ORM Compatibility Qualification Scorecard (%s)", ormFilter)
	}
	fmt.Fprintf(&b, "\n=== %s ===\n", title)
	fmt.Fprintf(&b, "| %-10s | %-24s | %-38s | %-10s | %-11s |\n",
		"ORM", "Category", "Capability", "Embedded", "Cluster-RF3")
	fmt.Fprintf(&b, "|%s|%s|%s|%s|%s|\n",
		strings.Repeat("-", 12),
		strings.Repeat("-", 26),
		strings.Repeat("-", 40),
		strings.Repeat("-", 12),
		strings.Repeat("-", 13))

	var embPass, embGap, clsPass, clsGap int
	var gaps []ormCapabilityEntry
	countStatus := func(m map[ormEndpointKind]ormCapabilityEntry, kind ormEndpointKind, pass, gap *int) string {
		e, ok := m[kind]
		if !ok {
			return "NOT-RUN"
		}
		switch e.Status {
		case ormStatusPass:
			*pass++
		case ormStatusKnownGap:
			*gap++
			gaps = append(gaps, e)
		}
		return string(e.Status)
	}
	for _, k := range order {
		m := byKey[k]
		embStatus := countStatus(m, ormEndpointEmbedded, &embPass, &embGap)
		clsStatus := countStatus(m, ormEndpointClusterRF3, &clsPass, &clsGap)
		fmt.Fprintf(&b, "| %-10s | %-24s | %-38s | %-10s | %-11s |\n",
			k.orm, truncateCell(k.category, 24), truncateCell(k.capability, 38), embStatus, clsStatus)
	}

	fmt.Fprintf(&b, "\nTotals: Embedded PASS=%d KNOWN-GAP=%d | Cluster-RF3 PASS=%d KNOWN-GAP=%d\n",
		embPass, embGap, clsPass, clsGap)

	if len(gaps) > 0 {
		fmt.Fprintf(&b, "\n--- Known Gaps Detail (%d) ---\n", len(gaps))
		for i, g := range gaps {
			fmt.Fprintf(&b, "%d. [%s | %s] %s / %s\n   SQL:      %s\n   Expected: %s\n   Actual:   %s\n",
				i+1, g.ORM, g.Endpoint, g.Category, g.Capability, g.SQL, g.Expected, g.Actual)
		}
	}
	return b.String()
}

func truncateCell(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	if maxLen <= 3 {
		return s[:maxLen]
	}
	return s[:maxLen-3] + "..."
}

func compactSQL(sqlText string) string {
	fields := strings.Fields(sqlText)
	return strings.Join(fields, " ")
}

// unquoteWireText normalizes a string returned by VibeDB when a parameterized
// query falls back to OID 114 (JSON) despite vibedb.typed_results = on.
// Dedicated WireTyping tests explicitly check raw unquoted native OID 25.
func unquoteWireText(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return s[1 : len(s)-1]
	}
	return s
}

type ormEndpoint struct {
	kind      ormEndpointKind
	dsn       string
	isCluster bool
	log       *processLog
}

func (ep *ormEndpoint) connectPGX(t *testing.T, ctx context.Context) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, ep.dsn)
	if err != nil {
		t.Fatalf("[%s] pgx.Connect: %v", ep.kind, err)
	}
	t.Cleanup(func() {
		_ = conn.Close(context.Background())
	})
	return conn
}

func (ep *ormEndpoint) connectPGXTyped(t *testing.T, ctx context.Context) *pgx.Conn {
	t.Helper()
	conn := ep.connectPGX(t, ctx)
	if _, err := conn.Exec(ctx, `SET vibedb.typed_results = on`); err != nil {
		t.Fatalf("[%s] SET vibedb.typed_results = on: %v", ep.kind, err)
	}
	return conn
}

func (ep *ormEndpoint) openStdSQL(t *testing.T, ctx context.Context, driverName string) *stdsql.DB {
	t.Helper()
	db, err := stdsql.Open(driverName, ep.dsn)
	if err != nil {
		t.Fatalf("[%s] sql.Open(%s): %v", ep.kind, driverName, err)
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	t.Cleanup(func() {
		_ = db.Close()
	})
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("[%s] sql.DB(%s) ping: %v", ep.kind, driverName, err)
	}
	return db
}

func runORMAgainstEndpoints(t *testing.T, suiteName string, fn func(t *testing.T, ep *ormEndpoint)) {
	t.Helper()
	t.Run("Embedded", func(t *testing.T) {
		db := openCatalog(t, filepath.Join(t.TempDir(), strings.ToLower(suiteName)+".vdb"))
		_, dsn := serveCatalog(t, db)
		ep := &ormEndpoint{
			kind:      ormEndpointEmbedded,
			dsn:       dsn,
			isCluster: false,
		}
		fn(t, ep)
	})
	t.Run("ClusterRF3", func(t *testing.T) {
		if os.Getenv("VIBEDB_TEST_CLUSTER_PGX") != "1" {
			t.Skip("set VIBEDB_TEST_CLUSTER_PGX=1 to run ORM qualification against live RF3 cluster")
		}
		dsn, log := acquireSharedORMCluster(t)
		ep := &ormEndpoint{
			kind:      ormEndpointClusterRF3,
			dsn:       dsn,
			isCluster: true,
			log:       log,
		}
		t.Cleanup(func() {
			if t.Failed() && log != nil {
				t.Logf("shared RF3 cluster log:\n%s", log.String())
			}
		})
		fn(t, ep)
	})
}

func formatPGError(err error) string {
	if err == nil {
		return "<nil>"
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		if pgErr.Detail != "" {
			return fmt.Sprintf("SQLSTATE %s: %s (detail: %s)", pgErr.Code, pgErr.Message, pgErr.Detail)
		}
		return fmt.Sprintf("SQLSTATE %s: %s", pgErr.Code, pgErr.Message)
	}
	return err.Error()
}

func isPGErrorCode(err error, codes ...string) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	for _, c := range codes {
		if pgErr.Code == c {
			return true
		}
	}
	return false
}

// scanAllRows closes rows on every path and returns the first scan or
// iteration error.
func scanAllRows(rows pgx.Rows, fn func(pgx.Rows) error) error {
	defer rows.Close()
	for rows.Next() {
		if err := fn(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

// sharedORMClusterManager compiles the RF3 cluster binaries once and keeps one
// live 3-node RF3 `vibedb cluster dev` instance running across all TestORM*
// suites in a single `go test` invocation.
type sharedORMClusterManager struct {
	prefix    string
	extraArgs []string
	multi     bool
	peers     []string
	mu        sync.Mutex
	started   bool
	initErr   error
	dsn       string
	log       *processLog
	root      string
	cmd       *exec.Cmd
}

var sharedORMCluster = &sharedORMClusterManager{}

func acquireSharedORMCluster(t testing.TB) (string, *processLog) {
	t.Helper()
	sharedORMCluster.mu.Lock()
	defer sharedORMCluster.mu.Unlock()
	if !sharedORMCluster.started {
		sharedORMCluster.started = true
		sharedORMCluster.initErr = sharedORMCluster.startLocked()
	}
	if sharedORMCluster.initErr != nil {
		t.Fatalf("start shared RF3 ORM cluster: %v", sharedORMCluster.initErr)
	}
	return sharedORMCluster.dsn, sharedORMCluster.log
}

func (m *sharedORMClusterManager) startLocked() (retErr error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Keep the cluster root short for Unix domain sockets.
	prefix := m.prefix
	if prefix == "" {
		prefix = "vdb-orm-"
	}
	root, err := os.MkdirTemp("/tmp", prefix)
	if err != nil {
		return err
	}
	m.root = root
	defer func() {
		if retErr != nil {
			m.stopLocked()
		}
	}()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o700); err != nil {
		return err
	}
	repository, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		return err
	}
	for _, command := range []string{"vibedb", "vibedb-shard", "vibedb-gateway"} {
		build := exec.CommandContext(ctx, "go", "build", "-trimpath", "-o", filepath.Join(bin, command), "./cmd/"+command)
		build.Dir = repository
		if out, err := build.CombinedOutput(); err != nil {
			return fmt.Errorf("build %s: %w\n%s", command, err, out)
		}
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	listeners := []net.Listener{listener}
	closeListeners := func() {
		for _, l := range listeners {
			_ = l.Close()
		}
		listeners = nil
	}
	defer closeListeners()

	address := listener.Addr().String()
	pgArgs := []string{"--pg-listen", address}
	if m.multi {
		addresses := []string{address}
		for range 2 {
			peer, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				return err
			}
			listeners = append(listeners, peer)
			addresses = append(addresses, peer.Addr().String())
			m.peers = append(m.peers, fmt.Sprintf("postgres://local@%s/vibedb?sslmode=disable", peer.Addr().String()))
		}
		pgArgs = []string{"--pg-listens", strings.Join(addresses, ",")}
	}
	closeListeners()

	clusterArgs := []string{"cluster", "dev", "--root", filepath.Join(root, "state")}
	clusterArgs = append(clusterArgs, pgArgs...)
	clusterArgs = append(clusterArgs, m.extraArgs...)
	cluster := exec.Command(filepath.Join(bin, "vibedb"), clusterArgs...)
	output, err := cluster.StdoutPipe()
	if err != nil {
		return err
	}
	cluster.Stderr = cluster.Stdout
	if err := cluster.Start(); err != nil {
		return err
	}
	m.cmd = cluster

	log := &processLog{}
	m.log = log
	ready := make(chan struct{})
	go func() {
		scanner := bufio.NewScanner(output)
		signalled := false
		for scanner.Scan() {
			line := scanner.Text()
			log.add(line)
			if !signalled && strings.Contains(line, "VibeDB development RF3 physical cluster ready:") {
				signalled = true
				close(ready)
			}
		}
	}()

	select {
	case <-ready:
	case <-ctx.Done():
		return fmt.Errorf("cluster did not become ready:\n%s", log.String())
	}
	m.dsn = fmt.Sprintf("postgres://local@%s/vibedb?sslmode=disable", address)
	return nil
}

func (m *sharedORMClusterManager) stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stopLocked()
}

func (m *sharedORMClusterManager) stopLocked() {
	if m.cmd != nil && m.cmd.Process != nil {
		_ = m.cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() { _ = m.cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			_ = m.cmd.Process.Kill()
			<-done
		}
		m.cmd = nil
	}
	if m.root != "" {
		_ = os.RemoveAll(m.root)
		m.root = ""
	}
}

func TestMain(m *testing.M) {
	code := m.Run()
	sharedORMCluster.stop()
	os.Exit(code)
}

func TestSchemaJobsAcrossGateways(t *testing.T) {
	if os.Getenv("VIBEDB_TEST_CLUSTER_PGX") != "1" {
		t.Skip("requires live RF3")
	}
	m := sharedORMClusterManager{multi: true}
	t.Cleanup(m.stop)
	if err := m.startLocked(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	open := func(dsn string) *pgx.Conn {
		return (&ormEndpoint{kind: ormEndpointClusterRF3, dsn: dsn}).connectPGXTyped(t, ctx)
	}
	owner, writer, observer := open(m.dsn), open(m.peers[0]), open(m.peers[1])
	if _, err := owner.Exec(ctx, "CREATE TABLE job_shared (id BIGINT PRIMARY KEY, score BIGINT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Exec(ctx, "CREATE INDEX by_shared_score ON job_shared (score)"); err != nil {
		t.Fatal(err)
	}
	var first string
	for _, conn := range []*pgx.Conn{observer, owner, writer} {
		var id, state string
		if err := conn.QueryRow(ctx, "SELECT id, state FROM vibedb_jobs WHERE operation = 'CREATE INDEX'").Scan(&id, &state); err != nil {
			t.Fatal(err)
		}
		if state != "succeeded" || id == "" || first != "" && id != first {
			t.Fatalf("id=%s state=%s first=%s", id, state, first)
		}
		first = id
	}
}
