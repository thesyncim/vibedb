package gateway

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/shardservice"
)

// overlapClient runs shard calls one at a time and holds each reply back
// until the next call has finished. A statement that reads shards in parallel
// then reads one shard's reply after another shard's has arrived.
type overlapClient struct {
	*AuthenticatedReplicatedClient
	on       atomic.Bool
	overlaps atomic.Int64
	calls    sync.Mutex
	finished chan struct{} // closed by the next call to finish, guarded by calls
}

func (c *overlapClient) DoReplicatedCall(
	ctx context.Context, endpoint ReplicatedEndpoint, call *shardservice.ReplicatedCall,
) (*shardservice.ReplicatedReply, error) {
	if !c.on.Load() {
		return c.AuthenticatedReplicatedClient.DoReplicatedCall(ctx, endpoint, call)
	}
	c.calls.Lock()
	reply, err := c.AuthenticatedReplicatedClient.DoReplicatedCall(ctx, endpoint, call)
	if c.finished != nil {
		close(c.finished)
	}
	next := make(chan struct{})
	c.finished = next
	c.calls.Unlock()
	select {
	case <-next:
		c.overlaps.Add(1)
	case <-time.After(60 * time.Millisecond):
	}
	return reply, err
}

// Every statement that reads several shards in parallel must see each shard's
// own answer, however the replies overlap.
func TestLiveRF3OverlappingShardReplies(t *testing.T) {
	h := newLiveRF3ParityHarness(t)
	_, data, executor, participants, _, _ := h.openGateway(t)
	client := &overlapClient{AuthenticatedReplicatedClient: data.client.(*AuthenticatedReplicatedClient)}
	data.client = client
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
		{"insert duplicate key", fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'dup', 1), (%d, '%s', 'dup', 1)`, left[1], h.leftEmails[2], right[2], h.rightEmails[2]), `23505`, seeded},
		{"insert duplicate email", fmt.Sprintf(`INSERT INTO users (id, email, name, score) VALUES (%d, '%s', 'dup', 1), (%d, '%s', 'dup', 1)`, left[2], h.leftEmails[2], right[2], h.leftEmails[1]), `23505`, seeded},
	} {
		for _, block := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/block=%t", test.name, block), func(t *testing.T) {
				wireRequireOK(t, writer.query(t, `DELETE FROM users`), 'I')
				wireRequireOK(t, writer.query(t, seed), 'I')
				session := openSQLDiagnosticWireSession(t, overlapping.server)
				if block {
					wireRequireOK(t, session.query(t, `BEGIN`), 'T')
				}
				client.overlaps.Store(0)
				client.on.Store(true)
				got := session.query(t, test.sql)
				client.on.Store(false)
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
				t.Logf("%d overlapping replies", client.overlaps.Load())
			})
		}
	}
}
