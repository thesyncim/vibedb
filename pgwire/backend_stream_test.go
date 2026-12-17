package pgwire

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

type testBatchStream struct{ calls, closed int }

func (s *testBatchStream) NextBatch() (query.Cursor, bool, error) {
	s.calls++
	if s.calls == 2 {
		return query.Cursor{}, false, context.Canceled
	}
	return query.NewTextCursor("n", "one"), true, nil
}
func (s *testBatchStream) Close() error { s.closed++; return nil }

func TestBackendRowsStream(t *testing.T) {
	var r BackendRows
	var first testBatchStream
	if err := r.SetStream(&first); err == nil {
		t.Fatal("streaming must be explicit")
	}
	r.AllowStreaming(true)
	if err := r.SetStream(&first); err != nil || first.calls != 0 {
		t.Fatal("read ahead at open", err)
	}
	if !r.Next() || first.calls != 1 {
		t.Fatal("missing first row")
	}
	if err := r.Close(); err != nil || first.calls != 1 || first.closed != 1 {
		t.Fatal("early close", err)
	}
	var second testBatchStream
	if err := r.SetStream(&second); err != nil {
		t.Fatal(err)
	}
	if !r.Next() || r.Next() || r.Next() || second.calls != 2 {
		t.Fatal("unexpected retry")
	}
	if err := r.Close(); !errors.Is(err, context.Canceled) {
		t.Fatal("lost late error", err)
	}
	if err := r.Close(); err != nil || second.closed != 1 {
		t.Fatal("double close", err)
	}
}
