package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// A scatter read pages every shard's rows through shard cursors: with a
// page far smaller than the result, every shape returns exactly the rows it
// returns in one reply, and no cursor outlives its statement.
func TestReplicatedSQLCursorPagesScatterReads(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	const rows = 600
	seedCursorRows(t, h, rows)
	shapes := []string{
		`SELECT id, n, v FROM messages`,
		`SELECT id FROM messages WHERE n % 5 = 2`,
		`SELECT id, n FROM messages ORDER BY n DESC, id`,
		`SELECT id FROM messages ORDER BY id LIMIT 33 OFFSET 7`,
		`SELECT count(*), sum(n) FROM messages`,
	}
	ctx, err := serviceauthz.WithAuthority(t.Context(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	query := func(shape string) [][]string {
		t.Helper()
		res, err := h.executor.Query(ctx, Query{SQL: shape, Class: ClassBatch})
		if err != nil {
			t.Fatalf("%s: %v", shape, err)
		}
		out := make([][]string, len(res.Rows))
		for i, row := range res.Rows {
			for _, cell := range row {
				out[i] = append(out[i], string(cell.Bytes))
			}
		}
		return out
	}
	want := make([][][]string, len(shapes))
	for i, shape := range shapes {
		want[i] = query(shape)
	}
	if len(want[0]) != rows {
		t.Fatalf("baseline rows = %d, want %d", len(want[0]), rows)
	}
	saved := shardPageBytes
	shardPageBytes = 512
	t.Cleanup(func() { shardPageBytes = saved })
	for i, shape := range shapes {
		got := query(shape)
		w := want[i]
		if !strings.Contains(shape, "ORDER BY") {
			got, w = sortedRows(got), sortedRows(w)
		}
		if !slices.EqualFunc(got, w, slices.Equal[[]string]) {
			t.Fatalf("%s: paged result differs: got %d rows, want %d", shape, len(got), len(w))
		}
	}
	var pages uint64
	for _, g := range []*liveRF3ShardGroup{h.left, h.right} {
		for _, server := range g.servers {
			pages += server.SQLCursorPages()
			if n := server.SQLCursorCount(); n != 0 {
				t.Fatalf("shard %s kept %d cursors after its statements finished", g.shard, n)
			}
		}
	}
	if pages < 100 {
		t.Fatalf("served %d continuation pages; the reads did not page", pages)
	}
}

func sortedRows(rows [][]string) [][]string {
	out := slices.Clone(rows)
	slices.SortFunc(out, func(a, b []string) int { return slices.Compare(a, b) })
	return out
}

func seedCursorRows(t *testing.T, h *liveRF3MultiShardHarness, rows int) {
	t.Helper()
	for _, g := range []*liveRF3ShardGroup{h.left, h.right} {
		for _, server := range g.servers {
			server.SetSQLCursorWholeReply(512)
		}
	}
	s := openSQLDiagnosticWireSession(t, h.server)
	pad := strings.Repeat("p", 64)
	for base := 0; base < rows; base += 100 {
		var b strings.Builder
		b.WriteString("INSERT INTO messages (id, n, v) VALUES ")
		for i := base; i < min(base+100, rows); i++ {
			if i > base {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "('c-%04d', %d, '%s%d')", i, i%37, pad, i)
		}
		wireRequireOK(t, s.query(t, b.String()), 'I')
	}
}

// A replica that stops while it holds a cursor loses it. The next page
// fails cleanly, and since no row has left the gateway, the statement
// restarts on the surviving replicas and returns every row once.
func TestReplicatedSQLCursorReplicaLossRestartsStatement(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	const rows = 400
	seedCursorRows(t, h, rows)
	ctx, err := serviceauthz.WithAuthority(t.Context(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	saved := shardPageBytes
	shardPageBytes = 512
	var once sync.Once
	stopped := false
	sqlCursorStepHook = func(member uint64) {
		once.Do(func() {
			stopped = true
			for _, g := range []*liveRF3ShardGroup{h.left, h.right} {
				g.stopMember[member-1]()
			}
		})
	}
	t.Cleanup(func() { shardPageBytes, sqlCursorStepHook = saved, nil })
	res, err := h.executor.Query(ctx, Query{SQL: `SELECT id FROM messages`, Class: ClassBatch})
	if err != nil {
		t.Fatal(err)
	}
	if !stopped {
		t.Fatal("no cursor step ran")
	}
	seen := make(map[string]bool, rows)
	for _, row := range res.Rows {
		id := string(row[0].Bytes)
		if seen[id] {
			t.Fatalf("row %s returned twice", id)
		}
		seen[id] = true
	}
	if len(seen) != rows || res.Retries == 0 {
		t.Fatalf("rows=%d retries=%d, want %d rows after a restart", len(seen), res.Retries, rows)
	}
}

// work_mem and temp_file_limit travel with a cursor Open: a sort that must
// spill past a tiny temp_file_limit fails with PostgreSQL's 53400, and the
// same sort runs when the limit is lifted.
func TestReplicatedSQLCursorCarriesSessionSpillLimits(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	seedCursorRows(t, h, 600)
	ctx, err := serviceauthz.WithAuthority(t.Context(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	q := Query{SQL: `SELECT id, v FROM messages ORDER BY v DESC`, Class: ClassBatch}
	profile := h.executor.profileFor(ClassBatch)
	profile.WorkMemBytes, profile.TempFileLimitBytes = 64<<10, 1024
	_, err = h.executor.queryWithProfile(ctx, q, profile)
	var coded interface{ SQLState() string }
	if !errors.As(err, &coded) || coded.SQLState() != "53400" || !strings.Contains(err.Error(), "temp_file_limit") {
		t.Fatalf("spill past temp_file_limit = %v, want 53400", err)
	}
	profile.TempFileLimitBytes = -1
	res, err := h.executor.queryWithProfile(ctx, q, profile)
	if err != nil || len(res.Rows) != 600 {
		t.Fatalf("unlimited spill: %v rows, %v", res, err)
	}
}

// A frame refusal happens before the shard can decode the cursor ID. The
// gateway still knows the ID and pin, and must close the parked read.
type refuseCursorFrame struct {
	ReplicatedRoundTripper
	steps    atomic.Int32
	bothOpen chan struct{}
}

func (c *refuseCursorFrame) DoReplicatedCall(ctx context.Context, endpoint ReplicatedEndpoint, call *shardservice.ReplicatedCall) (*shardservice.ReplicatedReply, error) {
	if call.SQL != nil && call.SQL.Cursor.Op == shardservice.SQLCursorNext {
		// Both Open replies must have reached the gateway before either
		// refusal cancels the fanout. An Open lost in transit has no ID
		// to close and is covered by the unattended-expiry test.
		if c.steps.Add(1) == 2 {
			close(c.bothOpen)
		}
		select {
		case <-c.bothOpen:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return &shardservice.ReplicatedReply{Response: shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedRefusal, Refusal: shardservice.ReplicatedRefusalFrameBudget,
		}}, nil
	}
	return doRemoteReplicatedCall(ctx, c.ReplicatedRoundTripper, endpoint, call)
}

func TestReplicatedSQLCursorFrameRefusalClosesPin(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	seedCursorRows(t, h, 100)
	ctx, err := serviceauthz.WithAuthority(t.Context(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	saved := shardPageBytes
	shardPageBytes = 512
	t.Cleanup(func() { shardPageBytes = saved })
	client := &refuseCursorFrame{ReplicatedRoundTripper: h.replicated.client, bothOpen: make(chan struct{})}
	replicated, err := NewReplicatedExecutor(client, 3, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	exec := NewExecutor(&ReplicatedSQLTransport{Executor: replicated}, h.holder, Options{})
	_, err = exec.Query(ctx, Query{SQL: "SELECT id, v FROM messages", Class: ClassBatch})
	if !errors.Is(err, ErrReplicatedFrameBudget) || client.steps.Load() != 2 {
		t.Fatalf("Next calls=%d, want one per shard and a frame refusal, got %v", client.steps.Load(), err)
	}
	for _, g := range []*liveRF3ShardGroup{h.left, h.right} {
		for _, server := range g.servers {
			if n := server.SQLCursorCount(); n != 0 {
				t.Fatalf("shard %s kept %d cursors after frame refusal", g.shard, n)
			}
		}
	}
}
