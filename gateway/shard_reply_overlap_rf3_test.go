package gateway

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// replyOverlap sends a scan's shard requests one at a time and holds each reply
// back until the next shard's has arrived. A statement that scans shards in
// parallel then reads one shard's reply after another shard's.
type replyOverlap struct {
	on       atomic.Bool
	overlaps atomic.Int64
	request  sync.Mutex
	arrived  chan struct{} // closed by the next reply, guarded by request
}

func (o *replyOverlap) hook(answered bool) {
	if !o.on.Load() {
		return
	}
	if !answered {
		o.request.Lock()
		return
	}
	if o.arrived != nil {
		close(o.arrived)
	}
	next := make(chan struct{})
	o.arrived = next
	o.request.Unlock()
	select {
	case <-next:
		o.overlaps.Add(1)
	case <-time.After(60 * time.Millisecond):
	}
}

// Every statement that reads several shards in parallel must see each shard's
// own answer, however the replies overlap.
func TestLiveRF3OverlappingShardReplies(t *testing.T) {
	h := newLiveRF3ParityHarness(t)
	_, data, executor, participants, _, _ := h.openGateway(t)
	overlap := &replyOverlap{}
	participants.scanHook = overlap.hook
	overlapping := wireMergeGateway(t, h.userAuth, data, executor, participants, 10*time.Second)
	plain := openMergeGateway(t, h, 10*time.Second)
	writer := openSQLDiagnosticWireSession(t, plain.server)

	left, right := h.leftIDs, h.rightIDs
	seed := fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'left0', 10), (%d, '%s', 'left1', 11), (%d, '%s', 'right0', 20), (%d, '%s', 'right1', 21)`,
		left[0], h.leftEmails[0], left[1], h.leftEmails[1], right[0], h.rightEmails[0], right[1], h.rightEmails[1])
	const seeded = `[[left0 10] [left1 11] [right0 20] [right1 21]]`
	for _, test := range []struct{ name, sql, answer, rows string }{
		{"select", `SELECT name FROM users WHERE score > 10 ORDER BY name`, `[[left1] [right0] [right1]]`, seeded},
		{"count", `SELECT count(*) FROM users`, `[[4]]`, seeded},
		{"group", `SELECT name, sum(score) FROM users GROUP BY name ORDER BY name`, seeded, seeded},
		{"distinct", `SELECT count(DISTINCT score) FROM users`, `[[4]]`, seeded},
		{"update", `UPDATE users SET score = score + 1`, ``, `[[left0 11] [left1 12] [right0 21] [right1 22]]`},
		{"update where", `UPDATE users SET score = score + 1 WHERE score >= 11`, ``, `[[left0 10] [left1 12] [right0 21] [right1 22]]`},
		{"update keys", fmt.Sprintf(`UPDATE users SET score = score + 1 WHERE id IN (%d, %d)`, left[0], right[0]), ``, `[[left0 11] [left1 11] [right0 21] [right1 21]]`},
		{"delete", `DELETE FROM users WHERE score IN (10, 21)`, ``, `[[left1 11] [right0 20]]`},
		{"merge", `MERGE INTO users u USING (VALUES (10), (21)) s(score) ON u.score = s.score WHEN MATCHED THEN UPDATE SET score = u.score + 100`, ``, `[[left0 110] [left1 11] [right0 20] [right1 121]]`},
		{"merge keys", fmt.Sprintf(`MERGE INTO users u USING (VALUES (%d), (%d)) s(id) ON u.id = s.id WHEN MATCHED THEN UPDATE SET score = u.score + 100`, left[0], right[1]), ``, `[[left0 110] [left1 11] [right0 20] [right1 121]]`},
		// One shard has no rows, so a mixed-up reply looks like an empty table.
		{"update left rows", `UPDATE users SET score = score + 1`, ``, `[[left0 11] [left1 12]]`},
		{"update right rows", `UPDATE users SET score = score + 1`, ``, `[[right0 21] [right1 22]]`},
		{"delete left rows", `DELETE FROM users WHERE score IN (10, 21)`, ``, `[[left1 11]]`},
		{"delete right rows", `DELETE FROM users WHERE score IN (10, 21)`, ``, `[[right0 20]]`},
		{"insert duplicate key", fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'dup', 1), (%d, '%s', 'dup', 1)`, left[1], h.leftEmails[2], right[2], h.rightEmails[2]), `23505`, seeded},
		{"insert duplicate email", fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'dup', 1), (%d, '%s', 'dup', 1)`, left[2], h.leftEmails[2], right[2], h.leftEmails[1]), `23505`, seeded},
	} {
		for _, block := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/block=%t", test.name, block), func(t *testing.T) {
				wireRequireOK(t, writer.query(t, `DELETE FROM users`), 'I')
				wireRequireOK(t, writer.query(t, seed), 'I')
				if strings.HasSuffix(test.name, "left rows") {
					wireRequireOK(t, writer.query(t, `DELETE FROM users WHERE score >= 20`), 'I')
				} else if strings.HasSuffix(test.name, "right rows") {
					wireRequireOK(t, writer.query(t, `DELETE FROM users WHERE score < 20`), 'I')
				}
				session := openSQLDiagnosticWireSession(t, overlapping.server)
				if block {
					wireRequireOK(t, session.query(t, `BEGIN`), 'T')
				}
				overlap.overlaps.Store(0)
				overlap.on.Store(true)
				got := session.query(t, test.sql)
				overlap.on.Store(false)
				unquoted := func(rows string) string { return strings.ReplaceAll(rows, `"`, "") }
				answer := ""
				if len(got['E']) != 0 {
					answer = wireErrorSQLState(t, got)
				} else if strings.HasPrefix(test.sql, `SELECT`) {
					answer = unquoted(fmt.Sprint(wireRows(t, got)))
				}
				if answer != test.answer {
					t.Errorf("answered %q, want %q: %q", answer, test.answer, got['E'])
				}
				if block {
					if done := session.query(t, `COMMIT`); len(done['E']) != 0 {
						t.Errorf("COMMIT: %q", done['E'])
					}
				}
				if got := unquoted(plain.rows(t, `SELECT name, score FROM users ORDER BY name`)); got != test.rows {
					t.Errorf("stored %s, want %s", got, test.rows)
				}
				t.Logf("%d overlapping replies", overlap.overlaps.Load())
			})
		}
	}
}
