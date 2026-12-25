package shardservice

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

// BenchmarkPointReply is the cost of the one-row reply of a point read: the
// shard's encode, the gateway's decode, and the decode into a workspace.
func BenchmarkPointReply(b *testing.B) {
	for _, step := range pointReplySteps(b) {
		b.Run(step.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				step.run()
			}
		})
	}
}

// A one-row reply is all fixed cost, so its allocations do not grow with the
// columns, but for the owned names of a materialized one.
func TestPointReplyAllocs(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("the race detector drops pooled values")
	}
	for _, step := range pointReplySteps(t) {
		if got := alloctest.PerRun(200, step.run); got > step.allocs {
			t.Errorf("%s: %v allocs, want at most %v", step.name, got, step.allocs)
		}
	}
}

type pointReplyStep struct {
	name   string
	allocs float64
	run    func()
}

func pointReplySteps(b testing.TB) []pointReplyStep {
	b.Helper()
	docs := new(store.Segment)
	if _, err := docs.Append([]byte(`{"id":7,"qty":3,"status":"shipped","price":19.50,"at":"2024-03-01T09:00:00Z","note":"alpha bravo"}`)); err != nil {
		b.Fatal(err)
	}
	statement, err := query.PrepareStatement(`SELECT id, qty, status, price, at, note FROM docs`)
	if err != nil {
		b.Fatal(err)
	}
	names := statement.Columns()
	var exec query.Exec
	b.Cleanup(exec.Release)
	source := query.FromSegment(docs)
	run := func() query.Cursor {
		cursor, err := statement.RunInto(&exec, source, nil)
		if err != nil {
			b.Fatal(err)
		}
		return cursor
	}
	frame, err := encodeSQLReadCursor(run(), names, MaxReplicatedSQLResultBytes, nil)
	if err != nil {
		b.Fatal(err)
	}
	cursor := run()
	check := func(err error) {
		if err != nil {
			b.Fatal(err)
		}
	}
	var ws ResponseDecodeWorkspace
	return []pointReplyStep{
		{"encode", 1, func() {
			_, err := encodeSQLReadCursor(cursor, names, MaxReplicatedSQLResultBytes, nil)
			check(err)
		}},
		// The reply, its columns, the column headers, the cells and the text
		// of the decimal.
		{"decode", 5, func() {
			_, err := DecodeReplicatedSQLResponseInto(frame, nil)
			check(err)
		}},
		{"decode-workspace", 0, func() {
			_, err := DecodeReplicatedSQLResponseInto(frame, &ws)
			check(err)
		}},
		{"materialize", 12, func() {
			_, err := materializeSQLReadCursor(cursor, names, MaxReplicatedSQLResultBytes, nil)
			check(err)
		}},
	}
}
