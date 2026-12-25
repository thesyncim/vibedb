package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// requireNoSQLCursors fails if a shard keeps a cursor. A read that another
// shard's error canceled may still be producing its page.
func requireNoSQLCursors(t *testing.T, h *liveRF3MultiShardHarness) {
	t.Helper()
	for _, g := range []*liveRF3ShardGroup{h.left, h.right} {
		for _, server := range g.servers {
			for deadline := time.Now().Add(5 * time.Second); server.SQLCursorCount() != 0; time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("shard %s kept %d cursors", g.shard, server.SQLCursorCount())
				}
			}
		}
	}
}

// A statement that fails after its first rows left the gateway reports the
// shard's own error, and one canceled between pages reports the cancellation.
// Neither leaves a cursor on a shard, and the rows already read stay intact.
func TestReplicatedSQLStreamFailsAfterRows(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	const rows = 4000
	seedCursorRows(t, h, rows)
	savedPage, savedBatch := shardPageBytes, sqlStreamBatchRows
	shardPageBytes, sqlStreamBatchRows = 512, 10
	t.Cleanup(func() { shardPageBytes, sqlStreamBatchRows = savedPage, savedBatch })
	for _, tc := range []struct {
		name, sql string
		cancel    bool
	}{
		{"error", `SELECT id, v, 1 / (CASE WHEN id = 'c-3999' THEN 0 ELSE 1 END) FROM messages`, false},
		{"cancel", `SELECT id, n FROM messages`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctx, err := serviceauthz.WithAuthority(ctx, h.userAuth)
			if err != nil {
				t.Fatal(err)
			}
			res, err := h.executor.Query(withSQLStreamRequest(ctx), Query{SQL: tc.sql, Class: ClassBatch})
			if err != nil || res.stream == nil {
				t.Fatalf("open: %+v, %v", res, err)
			}
			read := 0
			for {
				batch, ok, nextErr := res.stream.NextBatch()
				if nextErr != nil {
					err = nextErr
					break
				}
				if !ok {
					break
				}
				for batch.Next() {
					read++
				}
				if tc.cancel {
					cancel()
				}
			}
			_ = res.stream.Close()
			if read == 0 || read >= rows {
				t.Fatalf("read %d rows before the failure", read)
			}
			var coded interface{ SQLState() string }
			if tc.cancel {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled stream = %v", err)
				}
			} else if !errors.As(err, &coded) || coded.SQLState() != "22012" {
				t.Fatalf("failed stream = %v, want 22012", err)
			}
			requireNoSQLCursors(t, h)
		})
	}
}

// corruptReply flips one bit in the rows of every SQL reply.
type corruptReply struct{ ReplicatedRoundTripper }

func (c corruptReply) DoReplicated(ctx context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	response, err := c.ReplicatedRoundTripper.DoReplicated(ctx, endpoint, request)
	if err == nil && response.Kind == shardservice.ReplicatedQueryResult && len(response.Value) > 60 {
		response.Value[len(response.Value)/2] ^= 1
	}
	return response, err
}

// A reply whose rows were damaged on the way is refused as a whole.
func TestReplicatedSQLRefusesCorruptReply(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	seedCursorRows(t, h, 100)
	ctx, err := serviceauthz.WithAuthority(t.Context(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	replicated, err := NewReplicatedExecutor(corruptReply{h.replicated.client}, 3, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	exec := NewExecutor(&ReplicatedSQLTransport{Executor: replicated}, h.holder, Options{})
	res, err := exec.Query(ctx, Query{SQL: "SELECT id, v FROM messages", Class: ClassBatch})
	if err == nil {
		t.Fatalf("a corrupt reply returned %d rows", res.Rows.Len())
	}
	t.Log(err)
	requireNoSQLCursors(t, h)
}

// A client that cancels a read which streams from shard cursors ends only
// that statement: the session's next one starts on a live context.
func TestReplicatedSQLStreamCancelEndsOnlyItsStatement(t *testing.T) {
	s := nodeMemorySession()
	for range 2 {
		ctx, err := s.beginStatement(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := ctx.Err(); err != nil {
			t.Fatalf("the statement starts canceled: %v", err)
		}
		stream := &cursorStream{session: s, stop: context.AfterFunc(ctx, func() {}), cancel: func() {}}
		s.Cancel()
		if ctx.Err() == nil {
			t.Fatal("the cancel did not reach the statement")
		}
		for range 2 {
			if err := stream.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if s.stmtCtxActive {
			t.Fatal("the closed stream left its statement open")
		}
	}
}
