package complexpgcompare

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"time"
)

// Scale controls the deterministic multi-tenant dataset size.
type Scale struct {
	Accounts    int
	Entities    int
	Memberships int
	Tenants     int
	Seed        int64
}

// DefaultScale provides a realistic multi-tenant graph that seeds quickly
// while exercising B-tree, GIN tsvector/jsonb, semi-join, CTE, and LATERAL plans.
func DefaultScale() Scale {
	return Scale{
		Accounts:    600,
		Entities:    2000,
		Memberships: 8000,
		Tenants:     2,
		Seed:        20261223,
	}
}

// QueryPattern describes one complex multi-tenant read pattern evaluated
// identically on PostgreSQL and VibeDB.
type QueryPattern struct {
	Name string
	SQL  string
}

// Patterns returns the five complex multi-tenant query patterns (with both
// rare and common search terms for the cross-table OR pattern).
func Patterns() []QueryPattern {
	return []QueryPattern{
		{
			Name: "p1_cross_table_or_rare",
			SQL: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND (
    e.title_tsv @@ to_tsquery('simple', 'rareterm01')
    OR EXISTS (
      SELECT 1
      FROM memberships m
      JOIN accounts a
        ON a.tenant_id = m.tenant_id AND a.account_id = m.account_id
      WHERE m.tenant_id = e.tenant_id
        AND m.entity_id = e.entity_id
        AND m.deleted_at IS NULL
        AND a.name_tsv @@ to_tsquery('simple', 'rareacct01')
    )
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 30`,
		},
		{
			Name: "p1_cross_table_or_common",
			SQL: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND (
    e.title_tsv @@ to_tsquery('simple', 'alpha')
    OR EXISTS (
      SELECT 1
      FROM memberships m
      JOIN accounts a
        ON a.tenant_id = m.tenant_id AND a.account_id = m.account_id
      WHERE m.tenant_id = e.tenant_id
        AND m.entity_id = e.entity_id
        AND m.deleted_at IS NULL
        AND a.name_tsv @@ to_tsquery('simple', 'person')
    )
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 30`,
		},
		{
			Name: "p2_semi_join_attrs",
			SQL: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND e.disabled IS NOT true
  AND e.hidden IS NOT true
  AND e.attrs @> '{"tier":"gold"}'::jsonb
  AND EXISTS (
    SELECT 1
    FROM memberships m
    WHERE m.tenant_id = e.tenant_id
      AND m.entity_id = e.entity_id
      AND m.account_id = 'acct-00010'
      AND m.deleted_at IS NULL
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 30`,
		},
		{
			Name: "p3_materialized_cte_lateral",
			SQL: `WITH filtered AS MATERIALIZED (
  SELECT
    e.tenant_id,
    e.entity_id,
    e.kind,
    ROW_NUMBER() OVER (
      ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
    ) AS _row_order
  FROM entities e
  WHERE e.tenant_id = 1
    AND e.deleted_at IS NULL
    AND EXISTS (
      SELECT 1
      FROM memberships m
      WHERE m.tenant_id = e.tenant_id
        AND m.entity_id = e.entity_id
        AND m.account_id = 'acct-00010'
        AND m.deleted_at IS NULL
    )
  ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
  LIMIT 30
)
SELECT f.entity_id, a.account_id
FROM filtered f
JOIN LATERAL (
  SELECT m.account_id
  FROM memberships m
  WHERE m.tenant_id = f.tenant_id
    AND m.entity_id = f.entity_id
    AND m.deleted_at IS NULL
  ORDER BY m.account_id ASC
  LIMIT 1
) a ON true
ORDER BY f._row_order`,
		},
		{
			Name: "p4_multi_member_intersection",
			SQL: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND NOT (e.attrs ? 'suppressed_reason')
  AND EXISTS (
    SELECT 1
    FROM memberships m
    WHERE m.tenant_id = e.tenant_id
      AND m.entity_id = e.entity_id
      AND m.account_id = 'acct-00001'
      AND m.deleted_at IS NULL
  )
  AND EXISTS (
    SELECT 1
    FROM memberships m
    WHERE m.tenant_id = e.tenant_id
      AND m.entity_id = e.entity_id
      AND m.account_id = 'acct-00002'
      AND m.deleted_at IS NULL
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 30`,
		},
		{
			Name: "p5_disjunctive_public_jsonb",
			SQL: `SELECT e.entity_id
FROM entities e
WHERE e.tenant_id = 1
  AND e.deleted_at IS NULL
  AND e.attrs @> '{"region":"eu"}'::jsonb
  AND (
    e.is_public = true
    OR EXISTS (
      SELECT 1
      FROM memberships m
      WHERE m.tenant_id = e.tenant_id
        AND m.entity_id = e.entity_id
        AND m.account_id = 'acct-00010'
        AND m.deleted_at IS NULL
    )
  )
ORDER BY GREATEST(e.last_event_at, e.created_at) DESC NULLS LAST, e.entity_id ASC
LIMIT 30 OFFSET 30`,
		},
	}
}

// SchemaStatements returns the base DDL for accounts, entities, and memberships.
func SchemaStatements() []string {
	return []string{
		`CREATE TABLE accounts (
			tenant_id integer NOT NULL,
			account_id text NOT NULL,
			name text NOT NULL,
			name_tsv tsvector NOT NULL,
			PRIMARY KEY (tenant_id, account_id)
		)`,
		`CREATE TABLE entities (
			tenant_id integer NOT NULL,
			entity_id text NOT NULL,
			kind text NOT NULL,
			title text NOT NULL,
			title_tsv tsvector NOT NULL,
			attrs jsonb NOT NULL,
			disabled boolean NOT NULL DEFAULT false,
			hidden boolean NOT NULL DEFAULT false,
			is_public boolean NOT NULL DEFAULT false,
			deleted_at bigint,
			last_event_at bigint,
			created_at bigint NOT NULL,
			PRIMARY KEY (tenant_id, entity_id)
		)`,
		`CREATE TABLE memberships (
			tenant_id integer NOT NULL,
			entity_id text NOT NULL,
			account_id text NOT NULL,
			deleted_at bigint,
			PRIMARY KEY (tenant_id, entity_id, account_id)
		)`,
	}
}

// IndexStatements returns production-grade B-tree and GIN index definitions.
func IndexStatements() []string {
	return []string{
		`CREATE INDEX idx_accounts_name_tsv ON accounts USING gin (name_tsv)`,
		`CREATE INDEX idx_entities_title_tsv ON entities USING gin (title_tsv)`,
		`CREATE INDEX idx_entities_attrs ON entities USING gin (attrs)`,
		`CREATE INDEX idx_entities_sort ON entities (tenant_id, kind, last_event_at, created_at)`,
		`CREATE INDEX idx_memberships_account ON memberships (tenant_id, account_id, entity_id)`,
		`CREATE INDEX idx_memberships_entity ON memberships (tenant_id, entity_id)`,
	}
}

// Seed generates deterministic multi-row INSERT batches matching s and loads
// them via client, then creates indexes and runs ANALYZE.
func Seed(client *SimpleClient, s Scale) (indexWarnings []string, err error) {
	if s.Tenants <= 0 {
		s.Tenants = 1
	}
	for _, stmt := range SchemaStatements() {
		if err := client.Exec(stmt); err != nil {
			return nil, fmt.Errorf("schema: %w", err)
		}
	}

	rng := rand.New(rand.NewSource(s.Seed))
	const batch = 100
	var b strings.Builder

	// Accounts
	for base := 0; base < s.Accounts; base += batch {
		end := min(base+batch, s.Accounts)
		b.Reset()
		b.WriteString("INSERT INTO accounts (tenant_id, account_id, name, name_tsv) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			tenant := 1 + (i % s.Tenants)
			if i < 32 {
				tenant = 1
			}
			tag := "person"
			if i%5 == 0 {
				tag = "team"
			}
			if i == 17 || i == 117 {
				tag = "rareacct01"
			}
			name := fmt.Sprintf("%s-%04d", tag, i)
			fmt.Fprintf(&b, "(%d,'acct-%05d','%s',to_tsvector('simple','%s'))",
				tenant, i, name, tag+" member")
		}
		if err := client.Exec(b.String()); err != nil {
			return nil, fmt.Errorf("seed accounts: %w", err)
		}
	}

	// Entities
	kinds := [4]string{"group", "direct", "topic", "project"}
	tiers := [3]string{"free", "silver", "gold"}
	regions := [3]string{"us", "eu", "apac"}
	words := [4]string{"alpha", "beta", "gamma", "delta"}
	baseTS := int64(1700000000000)

	for base := 0; base < s.Entities; base += batch {
		end := min(base+batch, s.Entities)
		b.Reset()
		b.WriteString("INSERT INTO entities (tenant_id, entity_id, kind, title, title_tsv, attrs, disabled, hidden, is_public, deleted_at, last_event_at, created_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			tenant := 1 + (i % s.Tenants)
			if i%3 != 0 {
				tenant = 1
			}
			kind := kinds[i%len(kinds)]
			w := words[rng.Intn(len(words))]
			if i%400 == 1 {
				w = "rareterm01"
			}
			tier := tiers[i%len(tiers)]
			region := regions[(i/3)%len(regions)]
			suppressed := ""
			if i%7 == 0 {
				suppressed = `,"suppressed_reason":"muted"`
			}
			attrs := fmt.Sprintf(`{"tier":"%s","region":"%s"%s}`, tier, region, suppressed)
			disabled := i%19 == 0
			hidden := i%23 == 0
			isPublic := i%5 == 0
			deletedSQL := "NULL"
			if i%29 == 0 {
				deletedSQL = fmt.Sprintf("%d", baseTS+int64(i)*1000)
			}
			created := baseTS + int64(i)*1000
			lastEventSQL := "NULL"
			if i%4 != 0 {
				lastEventSQL = fmt.Sprintf("%d", created+int64(rng.Intn(500000)))
			}
			fmt.Fprintf(&b, "(%d,'ent-%06d','%s','%s %d',to_tsvector('simple','%s %s'),'%s'::jsonb,%t,%t,%t,%s,%s,%d)",
				tenant, i, kind, w, i, w, kind, attrs, disabled, hidden, isPublic, deletedSQL, lastEventSQL, created)
		}
		if err := client.Exec(b.String()); err != nil {
			return nil, fmt.Errorf("seed entities: %w", err)
		}
	}

	// Memberships (deduplicated per (tenant, entity, account))
	type mKey struct {
		tenant int
		entity int
		acct   int
	}
	seen := make(map[mKey]struct{}, s.Memberships)
	rows := make([]mKey, 0, s.Memberships)
	addMembership := func(tenant, entity, acct int) {
		if len(rows) >= s.Memberships {
			return
		}
		k := mKey{tenant: tenant, entity: entity, acct: acct}
		if _, dup := seen[k]; dup {
			return
		}
		seen[k] = struct{}{}
		rows = append(rows, k)
	}

	// Guarantee rich tenant-1 overlap for acct-00001, acct-00002, acct-00010, and rareacct01 (17).
	for e := 0; e < s.Entities && len(rows) < s.Memberships; e++ {
		tenant := 1 + (e % s.Tenants)
		if e%3 != 0 {
			tenant = 1
		}
		if tenant != 1 {
			continue
		}
		if e%4 == 0 {
			addMembership(1, e, 10)
		}
		if e%5 == 0 {
			addMembership(1, e, 1)
			addMembership(1, e, 2)
		}
		if e == 11 || e == 23 || e == 55 {
			addMembership(1, e, 17)
		}
	}
	for len(rows) < s.Memberships {
		e := rng.Intn(s.Entities)
		tenant := 1 + (e % s.Tenants)
		if e%3 != 0 {
			tenant = 1
		}
		a := rng.Intn(s.Accounts)
		addMembership(tenant, e, a)
	}

	for base := 0; base < len(rows); base += batch {
		end := min(base+batch, len(rows))
		b.Reset()
		b.WriteString("INSERT INTO memberships (tenant_id, entity_id, account_id, deleted_at) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			m := rows[i]
			del := "NULL"
			if i%31 == 0 {
				del = fmt.Sprintf("%d", baseTS+int64(i)*100)
			}
			fmt.Fprintf(&b, "(%d,'ent-%06d','acct-%05d',%s)", m.tenant, m.entity, m.acct, del)
		}
		if err := client.Exec(b.String()); err != nil {
			return nil, fmt.Errorf("seed memberships: %w", err)
		}
	}

	for _, idxSQL := range IndexStatements() {
		if err := client.Exec(idxSQL); err != nil {
			indexWarnings = append(indexWarnings, fmt.Sprintf("%s -> %v", idxSQL, err))
		}
	}
	for _, tbl := range []string{"accounts", "entities", "memberships"} {
		if err := client.Exec("ANALYZE " + tbl); err != nil {
			indexWarnings = append(indexWarnings, fmt.Sprintf("ANALYZE %s -> %v", tbl, err))
		}
	}
	return indexWarnings, nil
}

// ParityError reports a row-count or row-content mismatch between servers.
type ParityError struct {
	Pattern string
	Reason  string
}

func (e *ParityError) Error() string {
	return fmt.Sprintf("parity mismatch on %s: %s", e.Pattern, e.Reason)
}

// CheckParity verifies exact ordered row equality between PostgreSQL and VibeDB.
func CheckParity(pattern string, want, got [][]string) error {
	if len(want) != len(got) {
		return &ParityError{
			Pattern: pattern,
			Reason:  fmt.Sprintf("row count postgres=%d vibedb=%d", len(want), len(got)),
		}
	}
	for i := range want {
		if !slices.Equal(want[i], got[i]) {
			return &ParityError{
				Pattern: pattern,
				Reason:  fmt.Sprintf("row %d postgres=%v vibedb=%v", i, want[i], got[i]),
			}
		}
	}
	return nil
}

// LatencySummary reports distribution percentiles in milliseconds.
type LatencySummary struct {
	MinMS  float64
	P50MS  float64
	P95MS  float64
	MeanMS float64
}

// SummarizeDurations computes min/p50/p95/mean in milliseconds.
func SummarizeDurations(durs []time.Duration) LatencySummary {
	if len(durs) == 0 {
		return LatencySummary{}
	}
	ms := make([]float64, len(durs))
	var sum float64
	for i, d := range durs {
		v := float64(d) / float64(time.Millisecond)
		ms[i] = v
		sum += v
	}
	slices.Sort(ms)
	p50 := ms[len(ms)/2]
	p95Idx := int(math.Ceil(float64(len(ms))*0.95)) - 1
	if p95Idx < 0 {
		p95Idx = 0
	}
	if p95Idx >= len(ms) {
		p95Idx = len(ms) - 1
	}
	return LatencySummary{
		MinMS:  ms[0],
		P50MS:  p50,
		P95MS:  ms[p95Idx],
		MeanMS: sum / float64(len(ms)),
	}
}

// HostLoadAvg returns the current host load average string for benchmark context.
func HostLoadAvg() string {
	if runtime.GOOS == "darwin" {
		out, err := exec.Command("sysctl", "-n", "vm.loadavg").Output()
		if err == nil {
			return strings.TrimSpace(string(out))
		}
	}
	out, err := exec.Command("uptime").Output()
	if err == nil {
		return strings.TrimSpace(string(out))
	}
	return "unavailable"
}

// SimpleClient is a minimal PGv3 simple-query TCP client returning decoded
// text row values so parity and timing run identically on PostgreSQL and VibeDB.
type SimpleClient struct {
	conn net.Conn
	br   *bufio.Reader
	buf  []byte
	hdr  [5]byte
	msg  []byte
}

// DialSimple connects to a PGv3 server over TCP using trust authentication.
func DialSimple(addr, user, database string, timeout time.Duration) (*SimpleClient, error) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c := &SimpleClient{
		conn: conn,
		br:   bufio.NewReaderSize(conn, 64*1024),
		buf:  make([]byte, 0, 4096),
		msg:  make([]byte, 0, 4096),
	}
	if err := c.startup(user, database); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}

// Close sends Terminate ('X') and closes the connection.
func (c *SimpleClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	_, _ = c.conn.Write([]byte{'X', 0, 0, 0, 4})
	err := c.conn.Close()
	c.conn = nil
	return err
}

func (c *SimpleClient) startup(user, database string) error {
	if user == "" {
		user = "postgres"
	}
	if database == "" {
		database = "postgres"
	}
	p := c.buf[:0]
	p = binary.BigEndian.AppendUint32(p, 0)
	p = binary.BigEndian.AppendUint32(p, 196608)
	p = append(p, "user\x00"...)
	p = append(p, user...)
	p = append(p, 0)
	p = append(p, "database\x00"...)
	p = append(p, database...)
	p = append(p, 0)
	p = append(p, "client_encoding\x00UTF8\x00\x00"...)
	binary.BigEndian.PutUint32(p[0:4], uint32(len(p)))
	c.buf = p
	if _, err := c.conn.Write(p); err != nil {
		return err
	}
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			return err
		}
		switch typ {
		case 'R':
			if len(body) < 4 || binary.BigEndian.Uint32(body[0:4]) != 0 {
				return errors.New("complexpgcompare: server requires non-trust auth")
			}
		case 'Z':
			return nil
		case 'E':
			return parseSimpleErr(body)
		}
	}
}

// Exec runs a simple query and discards result rows.
func (c *SimpleClient) Exec(sql string) error {
	_, err := c.QueryRows(sql)
	return err
}

// QueryRows executes sql using the PGv3 simple query protocol and returns all
// decoded text rows (NULL represented as "<NULL>").
func (c *SimpleClient) QueryRows(sql string) ([][]string, error) {
	p := c.buf[:0]
	p = append(p, 'Q')
	p = binary.BigEndian.AppendUint32(p, uint32(len(sql)+5))
	p = append(p, sql...)
	p = append(p, 0)
	c.buf = p
	if _, err := c.conn.Write(p); err != nil {
		return nil, err
	}
	var rows [][]string
	var firstErr error
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			return nil, err
		}
		switch typ {
		case 'D':
			if len(body) < 2 {
				return nil, errors.New("complexpgcompare: truncated DataRow")
			}
			cols := int(binary.BigEndian.Uint16(body[0:2]))
			pos := 2
			row := make([]string, cols)
			for i := range cols {
				if pos+4 > len(body) {
					return nil, errors.New("complexpgcompare: truncated DataRow column")
				}
				n := int32(binary.BigEndian.Uint32(body[pos : pos+4]))
				pos += 4
				if n < 0 {
					row[i] = "<NULL>"
					continue
				}
				if pos+int(n) > len(body) {
					return nil, errors.New("complexpgcompare: truncated DataRow value")
				}
				row[i] = string(body[pos : pos+int(n)])
				pos += int(n)
			}
			rows = append(rows, row)
		case 'E':
			if firstErr == nil {
				firstErr = parseSimpleErr(body)
			}
		case 'Z':
			if firstErr != nil {
				return nil, firstErr
			}
			return rows, nil
		}
	}
}

func (c *SimpleClient) readMsg() (byte, []byte, error) {
	if _, err := io.ReadFull(c.br, c.hdr[:]); err != nil {
		return 0, nil, err
	}
	typ := c.hdr[0]
	n := int(binary.BigEndian.Uint32(c.hdr[1:5])) - 4
	if n < 0 {
		return 0, nil, fmt.Errorf("complexpgcompare: invalid message length %d", n)
	}
	if cap(c.msg) < n {
		c.msg = make([]byte, n)
	} else {
		c.msg = c.msg[:n]
	}
	if n > 0 {
		if _, err := io.ReadFull(c.br, c.msg); err != nil {
			return 0, nil, err
		}
	}
	return typ, c.msg, nil
}

func parseSimpleErr(body []byte) error {
	var code, msg string
	for len(body) > 0 {
		kind := body[0]
		body = body[1:]
		if kind == 0 {
			break
		}
		end := 0
		for end < len(body) && body[end] != 0 {
			end++
		}
		val := string(body[:end])
		if end < len(body) {
			body = body[end+1:]
		} else {
			body = nil
		}
		switch kind {
		case 'C':
			code = val
		case 'M':
			msg = val
		}
	}
	if code != "" {
		return fmt.Errorf("postgres %s: %s", code, msg)
	}
	return fmt.Errorf("postgres error: %s", msg)
}
