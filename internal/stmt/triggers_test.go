package stmt

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	ast "github.com/thesyncim/vibedb/sql"
)

type traceTable struct{ name string }

type traceEngine struct {
	calls []string
	quiet bool
	fail  error
}

var traceEvents = map[ast.TriggerEvent]string{ast.TriggerInsert: "insert", ast.TriggerUpdate: "update", ast.TriggerDelete: "delete"}

func (e *traceEngine) FireStatement(_ context.Context, t *traceTable, slot int, event ast.TriggerEvent, after bool) error {
	if !e.quiet {
		when := "before"
		if after {
			when = "after"
		}
		e.calls = append(e.calls, fmt.Sprintf("%s %s %d", when, traceEvents[event], slot))
	}
	return e.fail
}

func (e *traceEngine) FireRow(_ context.Context, _ *traceTable, slot int, event ast.TriggerEvent, doc, old []byte) error {
	if !e.quiet {
		e.calls = append(e.calls, fmt.Sprintf("row %s %d %s>%s", traceEvents[event], slot, old, doc))
	}
	return nil
}

func (e *traceEngine) want(t *testing.T, want ...string) {
	t.Helper()
	if !slices.Equal(e.calls, want) {
		t.Fatalf("calls\n got %q\nwant %q", e.calls, want)
	}
	e.calls = nil
}

// The order PostgreSQL 16 fires a three-action MERGE and an upsert in, with
// the rows read back from the statement's log.
func TestTriggersOrder(t *testing.T) {
	ctx := t.Context()
	e := new(traceEngine)
	merge := &Triggers[traceTable]{Table: &traceTable{"t"}, Engine: e}
	merge.Add(ast.TriggerInsert, true)
	merge.Add(ast.TriggerUpdate, true)
	merge.Add(ast.TriggerDelete, true)
	log := &Log{Readers: []After{merge}}
	defer log.Close()
	var c tableaccess.Changes
	c.Update([]byte("1"), []byte("a"), []byte("1"), []byte("b"))
	c.Delete([]byte("2"), []byte("c"))
	c.Insert([]byte("9"), []byte("d"))
	if err := errors.Join(merge.Before(ctx), log.Changed(ctx, &c)); err != nil {
		t.Fatal(err)
	}
	e.want(t, "before insert 0", "before update 1", "before delete 2")
	if err := log.Done(ctx); err != nil {
		t.Fatal(err)
	}
	e.want(t, "row update 1 a>b", "row delete 2 c>", "row insert 0 >d", "after delete 2", "after update 1", "after insert 0")

	// An event without statement triggers is skipped, its rows are not.
	upsert := &Triggers[traceTable]{Engine: e}
	upsert.Add(ast.TriggerInsert, false)
	upsert.Add(ast.TriggerUpdate, true)
	if err := errors.Join(upsert.Before(ctx), upsert.Row(ctx, ast.TriggerInsert, []byte("n"), nil), upsert.Done(ctx)); err != nil {
		t.Fatal(err)
	}
	e.want(t, "before update 1", "row insert 0 >n", "after update 1")
}

func TestRowStream(t *testing.T) {
	ctx := t.Context()
	e := new(traceEngine)
	var r RowStream[traceTable]
	r.Engine = e
	r.Add(ast.TriggerInsert, true)
	if err := errors.Join(r.Start(ctx), r.Start(ctx)); err != nil {
		t.Fatal(err)
	}
	e.want(t, "before insert 0")
	for range 2 {
		if err := r.End(ctx); err != nil {
			t.Fatal(err)
		}
	}
	e.want(t, "after insert 0", "before insert 0", "after insert 0")
	e.fail = errors.New("refused")
	if err := r.End(ctx); err != e.fail {
		t.Fatalf("End = %v", err)
	}
	e.want(t, "before insert 0")
}

func TestEnterTrigger(t *testing.T) {
	depth := 0
	for range maxTriggerDepth {
		if err := EnterTrigger(&depth); err != nil {
			t.Fatal(err)
		}
	}
	if err := EnterTrigger(&depth); err != ErrTriggerDepth || depth != maxTriggerDepth {
		t.Fatalf("err %v at depth %d", err, depth)
	}
}

func TestTriggersAllocateNothing(t *testing.T) {
	ctx := t.Context()
	e := &traceEngine{quiet: true}
	table := new(traceTable)
	var c tableaccess.Changes
	key, doc := []byte("k"), []byte("{}")
	if n := testing.AllocsPerRun(100, func() {
		d := Triggers[traceTable]{Table: table, Engine: e}
		d.Add(ast.TriggerUpdate, true)
		c.Reset()
		c.Update(key, doc, key, doc)
		if d.Before(ctx) != nil || d.Changed(ctx, &c) != nil || d.Done(ctx) != nil {
			t.Fatal("trigger failed")
		}
	}); n != 0 {
		t.Fatalf("%v allocations", n)
	}
}
