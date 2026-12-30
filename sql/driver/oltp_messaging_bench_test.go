package driver

import (
	"bufio"
	"bytes"
	stdsql "database/sql"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	oltpSQLite3Bin      = "/usr/bin/sqlite3"
	oltpSQLite3Sentinel = "__OLTP_END__"
)

type oltpScale struct {
	name    string
	tenants int
	users   int
	rooms   int
	members int
	msgs    int
	zipf    bool
}

var (
	oltpScaleSmall = oltpScale{
		name:    "SmallOLTP",
		tenants: 2,
		users:   120,
		rooms:   500,
		members: 2500,
		msgs:    5000,
		zipf:    false,
	}
	oltpScaleMediumZipf = oltpScale{
		name:    "MediumZipfOLTP",
		tenants: 2,
		users:   600,
		rooms:   5000,
		members: 25000,
		msgs:    50000,
		zipf:    true,
	}
)

var oltpSchemaDDL = []string{
	`CREATE TABLE users (tenant_id INT NOT NULL, user_id INT NOT NULL, name TEXT NOT NULL, created_at INT NOT NULL, PRIMARY KEY (tenant_id, user_id))`,
	`CREATE TABLE rooms (tenant_id INT NOT NULL, room_id INT NOT NULL, kind TEXT NOT NULL, created_at INT NOT NULL, updated_at INT NOT NULL, last_message_at INT NOT NULL, deleted_at INT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY (tenant_id, room_id))`,
	`CREATE TABLE room_members (tenant_id INT NOT NULL, room_id INT NOT NULL, user_id INT NOT NULL, role TEXT NOT NULL, muted_before INT NOT NULL, last_read_at INT NOT NULL, hidden INT NOT NULL, archived INT NOT NULL, created_at INT NOT NULL, PRIMARY KEY (tenant_id, room_id, user_id))`,
	`CREATE TABLE messages (tenant_id INT NOT NULL, room_id INT NOT NULL, message_id INT NOT NULL, user_id INT NOT NULL, body TEXT NOT NULL, created_at INT NOT NULL, deleted_at INT NOT NULL, parent_id INT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY (tenant_id, room_id, message_id))`,
	`CREATE TABLE reactions (tenant_id INT NOT NULL, message_id INT NOT NULL, user_id INT NOT NULL, kind TEXT NOT NULL, created_at INT NOT NULL, PRIMARY KEY (tenant_id, message_id, user_id, kind))`,
	`CREATE TABLE blocks (tenant_id INT NOT NULL, blocker_id INT NOT NULL, blocked_id INT NOT NULL, pair_key TEXT NOT NULL, created_at INT NOT NULL, PRIMARY KEY (tenant_id, blocker_id, blocked_id))`,
}

var oltpIndexDDL = []string{
	`CREATE INDEX idx_rm_tenant_user_room ON room_members (tenant_id, user_id, room_id)`,
	`CREATE INDEX idx_rooms_tenant_last_msg ON rooms (tenant_id, deleted_at, last_message_at DESC, room_id DESC)`,
	`CREATE INDEX idx_msgs_tenant_room_created ON messages (tenant_id, room_id, deleted_at, created_at DESC, message_id DESC)`,
}

type oltpQuerySpec struct {
	name      string
	sql       string
	sqliteSQL string
}

func (q oltpQuerySpec) sqliteQuery() string {
	if q.sqliteSQL != "" {
		return q.sqliteSQL
	}
	return q.sql
}

func oltpQueries(sc oltpScale) []oltpQuerySpec {
	roomA, roomB, roomC := 1, 2, 3
	if sc.rooms >= 20 {
		roomB, roomC = 5, 11
	}
	return []oltpQuerySpec{
		{
			name: "QueryRooms",
			sql: `SELECT r.room_id, r.kind, r.last_message_at, r.payload ` +
				`FROM rooms r JOIN room_members m ON r.tenant_id = m.tenant_id AND r.room_id = m.room_id ` +
				`WHERE r.tenant_id = 1 AND m.user_id = 1 AND r.deleted_at = 0 AND m.hidden = 0 AND m.archived = 0 ` +
				`ORDER BY r.last_message_at DESC, r.room_id DESC LIMIT 20`,
		},
		{
			name: "QueryRoomsOR",
			sql: `SELECT r.room_id, r.kind, r.last_message_at ` +
				`FROM rooms r JOIN room_members m ON r.tenant_id = m.tenant_id AND r.room_id = m.room_id ` +
				`WHERE r.tenant_id = 1 AND m.user_id = 1 AND r.deleted_at = 0 AND (m.hidden = 0 OR r.kind = 'support' OR m.muted_before > 1000) ` +
				`ORDER BY r.last_message_at DESC, r.room_id DESC LIMIT 20`,
		},
		{
			name: "QueryRoomsWithLatestMessages",
			sql: fmt.Sprintf(
				`(SELECT room_id, message_id, created_at FROM messages WHERE tenant_id = 1 AND room_id = %d AND deleted_at = 0 ORDER BY created_at DESC, message_id DESC LIMIT 5) `+
					`UNION ALL (SELECT room_id, message_id, created_at FROM messages WHERE tenant_id = 1 AND room_id = %d AND deleted_at = 0 ORDER BY created_at DESC, message_id DESC LIMIT 5) `+
					`UNION ALL (SELECT room_id, message_id, created_at FROM messages WHERE tenant_id = 1 AND room_id = %d AND deleted_at = 0 ORDER BY created_at DESC, message_id DESC LIMIT 5)`,
				roomA, roomB, roomC,
			),
			sqliteSQL: fmt.Sprintf(
				`SELECT * FROM (SELECT room_id, message_id, created_at FROM messages WHERE tenant_id = 1 AND room_id = %d AND deleted_at = 0 ORDER BY created_at DESC, message_id DESC LIMIT 5) `+
					`UNION ALL SELECT * FROM (SELECT room_id, message_id, created_at FROM messages WHERE tenant_id = 1 AND room_id = %d AND deleted_at = 0 ORDER BY created_at DESC, message_id DESC LIMIT 5) `+
					`UNION ALL SELECT * FROM (SELECT room_id, message_id, created_at FROM messages WHERE tenant_id = 1 AND room_id = %d AND deleted_at = 0 ORDER BY created_at DESC, message_id DESC LIMIT 5)`,
				roomA, roomB, roomC,
			),
		},
		{
			name: "UnreadCounts",
			sql: `SELECT msg.room_id, COUNT(*) AS unread ` +
				`FROM room_members m JOIN messages msg ON m.tenant_id = msg.tenant_id AND m.room_id = msg.room_id ` +
				`WHERE m.tenant_id = 1 AND m.user_id = 1 AND msg.deleted_at = 0 AND msg.created_at > m.last_read_at ` +
				`GROUP BY msg.room_id ORDER BY msg.room_id ASC`,
		},
	}
}

func zipfPick(i, limit int, skew float64) int {
	if limit <= 1 {
		return 1
	}
	u := float64((uint64(i)*2654435761)&0xffff) / 65536.0
	if u < 1e-6 {
		u = 1e-6
	}
	rank := int(math.Pow(u, skew) * float64(limit))
	if rank < 0 {
		rank = 0
	}
	if rank >= limit {
		rank = limit - 1
	}
	return rank + 1
}

func oltpRoomForRow(sc oltpScale, i int) int {
	if sc.zipf {
		return zipfPick(i, sc.rooms, 2.2)
	}
	return (i % sc.rooms) + 1
}

func oltpUserForMember(sc oltpScale, i int) int {
	if i < 200 {
		return 1
	}
	if sc.zipf {
		return zipfPick(i+17, sc.users, 1.8)
	}
	return (i % sc.users) + 1
}

func buildOLTPSeedSQL(sc oltpScale) []string {
	stmts := make([]string, 0, sc.users+sc.rooms+sc.members+sc.msgs+64)
	for u := 1; u <= sc.users; u++ {
		stmts = append(stmts, fmt.Sprintf(
			`INSERT INTO users (tenant_id, user_id, name, created_at) VALUES (1, %d, 'user_%d', %d)`,
			u, u, 1000+u,
		))
	}
	kinds := [4]string{"direct", "group", "support", "broadcast"}
	for r := 1; r <= sc.rooms; r++ {
		deleted := 0
		if r%37 == 0 {
			deleted = 50000 + r
		}
		lastMsg := 10000 + r*3
		payload := fmt.Sprintf(`{"topic":"room-%d","meta":{"tier":%d,"tags":["a","b"]}}`, r, r%4)
		stmts = append(stmts, fmt.Sprintf(
			`INSERT INTO rooms (tenant_id, room_id, kind, created_at, updated_at, last_message_at, deleted_at, payload) VALUES (1, %d, '%s', %d, %d, %d, %d, '%s')`,
			r, kinds[r%4], 1000+r, lastMsg, lastMsg, deleted, payload,
		))
	}
	seenMember := make(map[[2]int]struct{}, sc.members)
	for i := 0; i < sc.members; i++ {
		r := (i % sc.rooms) + 1
		if i >= sc.rooms {
			r = oltpRoomForRow(sc, i)
		}
		u := oltpUserForMember(sc, i)
		for {
			key := [2]int{r, u}
			if _, dup := seenMember[key]; !dup {
				seenMember[key] = struct{}{}
				break
			}
			u = (u % sc.users) + 1
		}
		role := "member"
		if i%10 == 0 {
			role = "admin"
		}
		hidden, archived, muted := 0, 0, 0
		if i%9 == 0 {
			hidden = 1
		}
		if i%13 == 0 {
			archived = 1
		}
		if i%7 == 0 {
			muted = 2000
		}
		lastRead := 10000 + (i%20)*100
		stmts = append(stmts, fmt.Sprintf(
			`INSERT INTO room_members (tenant_id, room_id, user_id, role, muted_before, last_read_at, hidden, archived, created_at) VALUES (1, %d, %d, '%s', %d, %d, %d, %d, %d)`,
			r, u, role, muted, lastRead, hidden, archived, 2000+i,
		))
	}
	for m := 1; m <= sc.msgs; m++ {
		r := m % sc.rooms
		if r == 0 {
			r = sc.rooms
		}
		if m > 150 {
			r = oltpRoomForRow(sc, m)
		} else if m <= 60 {
			r = [3]int{1, 5, 11}[m%3]
			if r > sc.rooms {
				r = 1
			}
		}
		u := (m % sc.users) + 1
		deleted := 0
		if m%41 == 0 {
			deleted = 60000 + m
		}
		created := 10000 + m*2
		payload := fmt.Sprintf(`{"lang":"en","len":%d}`, 12+m%80)
		stmts = append(stmts, fmt.Sprintf(
			`INSERT INTO messages (tenant_id, room_id, message_id, user_id, body, created_at, deleted_at, parent_id, payload) VALUES (1, %d, %d, %d, 'hello message %d', %d, %d, 0, '%s')`,
			r, m, u, m, created, deleted, payload,
		))
	}
	for b := 1; b <= 20; b++ {
		stmts = append(stmts, fmt.Sprintf(
			`INSERT INTO blocks (tenant_id, blocker_id, blocked_id, pair_key, created_at) VALUES (1, %d, %d, '%d:%d', %d)`,
			b, b+1, b, b+1, 3000+b,
		))
	}
	return stmts
}

func seedOLTPVibeDB(tb testing.TB, sc oltpScale, indexed bool) *stdsql.DB {
	tb.Helper()
	db, err := stdsql.Open("vibedb", ":memory:")
	if err != nil {
		tb.Fatal(err)
	}
	for _, ddl := range oltpSchemaDDL {
		if _, err := db.Exec(ddl); err != nil {
			_ = db.Close()
			tb.Fatalf("vibedb ddl %q: %v", ddl, err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		_ = db.Close()
		tb.Fatal(err)
	}
	for _, stmt := range buildOLTPSeedSQL(sc) {
		if _, err := tx.Exec(stmt); err != nil {
			_ = tx.Rollback()
			_ = db.Close()
			tb.Fatalf("vibedb seed %q: %v", stmt, err)
		}
	}
	if err := tx.Commit(); err != nil {
		_ = db.Close()
		tb.Fatal(err)
	}
	if indexed {
		for _, idx := range oltpIndexDDL {
			if _, err := db.Exec(idx); err != nil {
				_ = db.Close()
				tb.Fatalf("vibedb index %q: %v", idx, err)
			}
		}
	}
	return db
}

func seedOLTPVibeDBDurable(tb testing.TB, sc oltpScale, indexed bool) *stdsql.DB {
	tb.Helper()
	dbPath := filepath.Join(tb.TempDir(), "oltp_vibedb")
	db, err := stdsql.Open("vibedb", dbPath)
	if err != nil {
		tb.Fatal(err)
	}
	for _, ddl := range oltpSchemaDDL {
		if _, err := db.Exec(ddl); err != nil {
			_ = db.Close()
			tb.Fatalf("vibedb durable ddl %q: %v", ddl, err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		_ = db.Close()
		tb.Fatal(err)
	}
	for _, stmt := range buildOLTPSeedSQL(sc) {
		if _, err := tx.Exec(stmt); err != nil {
			_ = tx.Rollback()
			_ = db.Close()
			tb.Fatalf("vibedb durable seed %q: %v", stmt, err)
		}
	}
	if err := tx.Commit(); err != nil {
		_ = db.Close()
		tb.Fatal(err)
	}
	if indexed {
		for _, idx := range oltpIndexDDL {
			if _, err := db.Exec(idx); err != nil {
				_ = db.Close()
				tb.Fatalf("vibedb durable index %q: %v", idx, err)
			}
		}
		if _, err := db.Exec("ANALYZE"); err != nil {
			_ = db.Close()
			tb.Fatalf("vibedb durable ANALYZE: %v", err)
		}
	}
	return db
}

func seedOLTPSQLite3(tb testing.TB, sc oltpScale, indexed bool) string {
	tb.Helper()
	if _, err := os.Stat(oltpSQLite3Bin); err != nil {
		tb.Skipf("sqlite3 not found at %s: %v", oltpSQLite3Bin, err)
	}
	dbPath := filepath.Join(tb.TempDir(), "oltp_bench.sqlite3")
	var sb strings.Builder
	sb.WriteString("PRAGMA journal_mode=OFF;\nPRAGMA synchronous=OFF;\nBEGIN;\n")
	for _, ddl := range oltpSchemaDDL {
		sb.WriteString(ddl)
		sb.WriteString(";\n")
	}
	for _, stmt := range buildOLTPSeedSQL(sc) {
		sb.WriteString(stmt)
		sb.WriteString(";\n")
	}
	sb.WriteString("COMMIT;\n")
	if indexed {
		sb.WriteString("BEGIN;\n")
		for _, idx := range oltpIndexDDL {
			sb.WriteString(idx)
			sb.WriteString(";\n")
		}
		sb.WriteString("COMMIT;\nANALYZE;\n")
	}
	sb.WriteString("PRAGMA journal_mode=WAL;\nPRAGMA synchronous=NORMAL;\n")
	cmd := exec.Command(oltpSQLite3Bin, dbPath)
	cmd.Stdin = strings.NewReader(sb.String())
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		tb.Fatalf("sqlite3 seed failed: %v\n%s", err, stderr.String())
	}
	return dbPath
}

type oltpSQLiteSession struct {
	cmd    *exec.Cmd
	stdin  *bufio.Writer
	stdout *bufio.Reader
}

func openOLTPSQLiteSession(tb testing.TB, dbPath string) *oltpSQLiteSession {
	tb.Helper()
	cmd := exec.Command(oltpSQLite3Bin, "-batch", "-noheader", "-separator", "\t", dbPath)
	inPipe, err := cmd.StdinPipe()
	if err != nil {
		tb.Fatal(err)
	}
	outPipe, err := cmd.StdoutPipe()
	if err != nil {
		tb.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		tb.Fatal(err)
	}
	s := &oltpSQLiteSession{
		cmd:    cmd,
		stdin:  bufio.NewWriterSize(inPipe, 64*1024),
		stdout: bufio.NewReaderSize(outPipe, 64*1024),
	}
	if _, err := s.execLines("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA temp_store=MEMORY; PRAGMA cache_size=-65536;"); err != nil {
		tb.Fatal(err)
	}
	return s
}

func (s *oltpSQLiteSession) execLines(sql string) ([]string, error) {
	if _, err := s.stdin.WriteString(sql); err != nil {
		return nil, err
	}
	if _, err := s.stdin.WriteString("\nSELECT '" + oltpSQLite3Sentinel + "';\n"); err != nil {
		return nil, err
	}
	if err := s.stdin.Flush(); err != nil {
		return nil, err
	}
	var lines []string
	for {
		line, err := s.stdout.ReadString('\n')
		if err != nil {
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == oltpSQLite3Sentinel {
			return lines, nil
		}
		lines = append(lines, line)
	}
}

func (s *oltpSQLiteSession) close() {
	_, _ = s.stdin.WriteString(".quit\n")
	_ = s.stdin.Flush()
	_ = s.cmd.Wait()
}

func queryVibeDBStrings(tb testing.TB, db *stdsql.DB, q string) []string {
	tb.Helper()
	rows, err := db.Query(q)
	if err != nil {
		tb.Fatalf("query %q: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		tb.Fatal(err)
	}
	vals := make([]stdsql.RawBytes, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	var out []string
	var sb strings.Builder
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			tb.Fatal(err)
		}
		sb.Reset()
		for i, v := range vals {
			if i > 0 {
				sb.WriteByte('\t')
			}
			sb.Write(v)
		}
		out = append(out, sb.String())
	}
	if err := rows.Err(); err != nil {
		tb.Fatal(err)
	}
	return out
}

func TestOLTPMessagingParityWithSQLite3(t *testing.T) {
	for _, sc := range []oltpScale{oltpScaleSmall, oltpScaleMediumZipf} {
		t.Run(sc.name, func(t *testing.T) {
			dbUnidx := seedOLTPVibeDB(t, sc, false)
			defer func() { _ = dbUnidx.Close() }()
			dbIdx := seedOLTPVibeDB(t, sc, true)
			defer func() { _ = dbIdx.Close() }()
			dbDur := seedOLTPVibeDBDurable(t, sc, true)
			defer func() { _ = dbDur.Close() }()
			sqPath := seedOLTPSQLite3(t, sc, true)
			sq := openOLTPSQLiteSession(t, sqPath)
			defer sq.close()

			for _, q := range oltpQueries(sc) {
				t.Run(q.name, func(t *testing.T) {
					want, err := sq.execLines(q.sqliteQuery() + ";")
					if err != nil {
						t.Fatalf("sqlite3 %s: %v", q.name, err)
					}
					gotDur := queryVibeDBStrings(t, dbDur, q.sql)
					if !slices.Equal(gotDur, want) {
						t.Fatalf("%s durable indexed mismatch:\n got=%d rows %v\nwant=%d rows %v",
							q.name, len(gotDur), gotDur[:min(3, len(gotDur))], len(want), want[:min(3, len(want))])
					}
					if sc.name == oltpScaleSmall.name {
						gotUnidx := queryVibeDBStrings(t, dbUnidx, q.sql)
						gotIdx := queryVibeDBStrings(t, dbIdx, q.sql)
						if !slices.Equal(gotUnidx, want) {
							t.Fatalf("%s unindexed mismatch:\n got=%d rows %v\nwant=%d rows %v",
								q.name, len(gotUnidx), gotUnidx[:min(3, len(gotUnidx))], len(want), want[:min(3, len(want))])
						}
						if !slices.Equal(gotIdx, want) {
							t.Fatalf("%s indexed mismatch:\n got=%d rows %v\nwant=%d rows %v",
								q.name, len(gotIdx), gotIdx[:min(3, len(gotIdx))], len(want), want[:min(3, len(want))])
						}
					}
				})
			}
		})
	}
}

func TestOLTPMessagingExplain(t *testing.T) {
	sc := oltpScaleSmall
	dbMem := seedOLTPVibeDB(t, sc, true)
	defer func() { _ = dbMem.Close() }()
	dbDur := seedOLTPVibeDBDurable(t, sc, true)
	defer func() { _ = dbDur.Close() }()
	for _, q := range oltpQueries(sc) {
		memPlan := strings.Join(queryVibeDBStrings(t, dbMem, "EXPLAIN "+q.sql), "\n")
		durPlan := strings.Join(queryVibeDBStrings(t, dbDur, "EXPLAIN "+q.sql), "\n")
		t.Logf("=== EXPLAIN %s (mem indexed) ===\n%s", q.name, memPlan)
		t.Logf("=== EXPLAIN %s (durable indexed) ===\n%s", q.name, durPlan)
		if (q.name == "QueryRooms" || q.name == "QueryRoomsOR") && !strings.Contains(durPlan, `"left":"m.tenant_id","right":"r.tenant_id"`) {
			t.Fatalf("%s durable indexed expected join driven from room_members (m) into rooms (r), got: %s", q.name, durPlan)
		}
	}
}

func TestOLTPMessagingZeroLeaks(t *testing.T) {
	runtime.GC()
	before := runtime.NumGoroutine()
	sc := oltpScaleSmall
	for _, db := range []*stdsql.DB{seedOLTPVibeDB(t, sc, true), seedOLTPVibeDBDurable(t, sc, true)} {
		for _, q := range oltpQueries(sc) {
			_ = queryVibeDBStrings(t, db, q.sql)
		}
		if _, err := db.Exec(`INSERT INTO messages (tenant_id, room_id, message_id, user_id, body, created_at, deleted_at, parent_id, payload) VALUES (1, 1, 999999, 1, 'leak check', 999999, 0, 0, '{"k":1}')`); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for range 20 {
		runtime.GC()
		if runtime.NumGoroutine() <= before {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Fatalf("goroutine leak detected: before=%d after=%d", before, after)
	}
}

func reportPercentiles(b *testing.B, samples []time.Duration, totalRows int64) {
	if len(samples) == 0 {
		return
	}
	slices.Sort(samples)
	p50 := samples[len(samples)*50/100]
	p95 := samples[len(samples)*95/100]
	var total time.Duration
	for _, d := range samples {
		total += d
	}
	rowsPerSec := 0.0
	if total > 0 {
		rowsPerSec = float64(totalRows) / total.Seconds()
	}
	b.ReportMetric(float64(p50.Nanoseconds())/1000.0, "p50_us")
	b.ReportMetric(float64(p95.Nanoseconds())/1000.0, "p95_us")
	b.ReportMetric(rowsPerSec, "rows/s")
}

func BenchmarkOLTPMessaging(b *testing.B) {
	for _, sc := range []oltpScale{oltpScaleSmall, oltpScaleMediumZipf} {
		b.Run(sc.name, func(b *testing.B) {
			dbUnidx := seedOLTPVibeDB(b, sc, false)
			defer func() { _ = dbUnidx.Close() }()
			dbIdx := seedOLTPVibeDB(b, sc, true)
			defer func() { _ = dbIdx.Close() }()
			dbDur := seedOLTPVibeDBDurable(b, sc, true)
			defer func() { _ = dbDur.Close() }()
			sqPath := seedOLTPSQLite3(b, sc, true)
			sq := openOLTPSQLiteSession(b, sqPath)
			defer sq.close()

			for _, q := range oltpQueries(sc) {
				b.Run(q.name+"/VibeDB_Mem_Unindexed", func(b *testing.B) {
					benchVibeDBQuery(b, dbUnidx, q.sql)
				})
				b.Run(q.name+"/VibeDB_Mem_Indexed", func(b *testing.B) {
					benchVibeDBQuery(b, dbIdx, q.sql)
				})
				b.Run(q.name+"/VibeDB_Durable_Indexed", func(b *testing.B) {
					benchVibeDBQuery(b, dbDur, q.sql)
				})
				b.Run(q.name+"/SQLite3_Indexed", func(b *testing.B) {
					samples := make([]time.Duration, 0, b.N)
					var totalRows int64
					b.ResetTimer()
					for range b.N {
						start := time.Now()
						lines, err := sq.execLines(q.sqliteQuery() + ";")
						samples = append(samples, time.Since(start))
						if err != nil {
							b.Fatal(err)
						}
						totalRows += int64(len(lines))
					}
					b.StopTimer()
					reportPercentiles(b, samples, totalRows)
				})
			}

			// Single-row OLTP write: SendMessage (prepared statement for fair comparison)
			vibeMemSeq := sc.msgs + 10000
			vibeDurSeq := sc.msgs + 10000
			sqSeq := sc.msgs + 10000
			benchSingleInsert := func(b *testing.B, db *stdsql.DB, seq *int) {
				stmt, err := db.Prepare(`INSERT INTO messages (tenant_id, room_id, message_id, user_id, body, created_at, deleted_at, parent_id, payload) VALUES (1, 1, $1, 1, 'bench msg', $2, 0, 0, '{"k":1}')`)
				if err != nil {
					b.Fatal(err)
				}
				defer func() { _ = stmt.Close() }()
				samples := make([]time.Duration, 0, b.N)
				b.ResetTimer()
				for range b.N {
					*seq++
					id := *seq
					start := time.Now()
					if _, err := stmt.Exec(id, 200000+id); err != nil {
						b.Fatal(err)
					}
					samples = append(samples, time.Since(start))
				}
				b.StopTimer()
				reportPercentiles(b, samples, int64(b.N))
			}
			b.Run("SendMessage/VibeDB_Mem_Indexed", func(b *testing.B) { benchSingleInsert(b, dbIdx, &vibeMemSeq) })
			b.Run("SendMessage/VibeDB_Durable_Indexed", func(b *testing.B) { benchSingleInsert(b, dbDur, &vibeDurSeq) })
			b.Run("SendMessage/SQLite3_Indexed", func(b *testing.B) {
				samples := make([]time.Duration, 0, b.N)
				b.ResetTimer()
				for range b.N {
					sqSeq++
					id := sqSeq
					sql := fmt.Sprintf(`INSERT INTO messages (tenant_id, room_id, message_id, user_id, body, created_at, deleted_at, parent_id, payload) VALUES (1, 1, %d, 1, 'bench msg', %d, 0, 0, '{"k":1}');`, id, 200000+id)
					start := time.Now()
					if _, err := sq.execLines(sql); err != nil {
						b.Fatal(err)
					}
					samples = append(samples, time.Since(start))
				}
				b.StopTimer()
				reportPercentiles(b, samples, int64(b.N))
			})

			// Batched OLTP write: SendMessageBatch (20 rows per tx, prepared statement)
			benchBatchInsert := func(b *testing.B, db *stdsql.DB, seq *int) {
				stmt, err := db.Prepare(`INSERT INTO messages (tenant_id, room_id, message_id, user_id, body, created_at, deleted_at, parent_id, payload) VALUES (1, 1, $1, 1, 'batch msg', $2, 0, 0, '{"k":1}')`)
				if err != nil {
					b.Fatal(err)
				}
				defer func() { _ = stmt.Close() }()
				samples := make([]time.Duration, 0, b.N)
				b.ResetTimer()
				for range b.N {
					start := time.Now()
					tx, err := db.Begin()
					if err != nil {
						b.Fatal(err)
					}
					txStmt := tx.Stmt(stmt)
					for range 20 {
						*seq++
						id := *seq
						if _, err := txStmt.Exec(id, 300000+id); err != nil {
							_ = txStmt.Close()
							_ = tx.Rollback()
							b.Fatal(err)
						}
					}
					_ = txStmt.Close()
					if err := tx.Commit(); err != nil {
						b.Fatal(err)
					}
					samples = append(samples, time.Since(start))
				}
				b.StopTimer()
				reportPercentiles(b, samples, int64(b.N*20))
			}
			b.Run("SendMessageBatch20/VibeDB_Mem_Indexed", func(b *testing.B) { benchBatchInsert(b, dbIdx, &vibeMemSeq) })
			b.Run("SendMessageBatch20/VibeDB_Durable_Indexed", func(b *testing.B) { benchBatchInsert(b, dbDur, &vibeDurSeq) })
			b.Run("SendMessageBatch20/SQLite3_Indexed", func(b *testing.B) {
				samples := make([]time.Duration, 0, b.N)
				b.ResetTimer()
				for range b.N {
					var sb strings.Builder
					sb.WriteString("BEGIN;\n")
					for range 20 {
						sqSeq++
						id := sqSeq
						fmt.Fprintf(&sb, "INSERT INTO messages (tenant_id, room_id, message_id, user_id, body, created_at, deleted_at, parent_id, payload) VALUES (1, 1, %d, 1, 'batch msg', %d, 0, 0, '{\"k\":1}');\n", id, 300000+id)
					}
					sb.WriteString("COMMIT;")
					start := time.Now()
					if _, err := sq.execLines(sb.String()); err != nil {
						b.Fatal(err)
					}
					samples = append(samples, time.Since(start))
				}
				b.StopTimer()
				reportPercentiles(b, samples, int64(b.N*20))
			})
		})
	}
}

func benchVibeDBQuery(b *testing.B, db *stdsql.DB, q string) {
	stmt, err := db.Prepare(q)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = stmt.Close() }()
	// Warm once to capture column count.
	r0, err := stmt.Query()
	if err != nil {
		b.Fatal(err)
	}
	cols, err := r0.Columns()
	if err != nil {
		_ = r0.Close()
		b.Fatal(err)
	}
	_ = r0.Close()
	vals := make([]stdsql.RawBytes, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	samples := make([]time.Duration, 0, b.N)
	var totalRows int64
	b.ResetTimer()
	for range b.N {
		start := time.Now()
		rows, err := stmt.Query()
		if err != nil {
			b.Fatal(err)
		}
		for rows.Next() {
			if err := rows.Scan(ptrs...); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			totalRows++
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			b.Fatal(err)
		}
		_ = rows.Close()
		samples = append(samples, time.Since(start))
	}
	b.StopTimer()
	reportPercentiles(b, samples, totalRows)
}
