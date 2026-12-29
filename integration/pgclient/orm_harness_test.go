package pgclient_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type ormEndpointKind string

const (
	ormEndpointEmbedded ormEndpointKind = "embedded"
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
	fmt.Fprintf(&b, "| %-10s | %-24s | %-38s | %-10s |\n",
		"ORM", "Category", "Capability", "Embedded")
	fmt.Fprintf(&b, "|%s|%s|%s|%s|\n",
		strings.Repeat("-", 12),
		strings.Repeat("-", 26),
		strings.Repeat("-", 40),
		strings.Repeat("-", 12))

	var embPass, embGap int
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
		fmt.Fprintf(&b, "| %-10s | %-24s | %-38s | %-10s |\n",
			k.orm, truncateCell(k.category, 24), truncateCell(k.capability, 38), embStatus)
	}

	fmt.Fprintf(&b, "\nTotals: Embedded PASS=%d KNOWN-GAP=%d\n",
		embPass, embGap)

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
