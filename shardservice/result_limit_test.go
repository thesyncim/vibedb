package shardservice

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

// Every reply the shard encoder admits passes the receiver's checks, up to the
// bound on values before encoding and no further.
func TestSQLReplyWindowMatchesReceiver(t *testing.T) {
	// Four long labels share a dictionary, so only the window binds.
	labels := func(i int) string { return fmt.Sprintf(`{"id":%d,"label":"%01000d"}`, i, i%4) }
	for _, tc := range []struct {
		rows int
		fits bool
	}{{3_000, true}, {5_000, true}, {7_500, true}, {9_000, false}} {
		var docs store.Segment
		for i := range tc.rows {
			if _, err := docs.Append([]byte(labels(i))); err != nil {
				t.Fatal(err)
			}
		}
		statement, err := query.PrepareStatement(`SELECT id, label FROM docs`)
		if err != nil {
			t.Fatal(err)
		}
		var exec query.Exec
		cursor, err := statement.RunInto(&exec, query.FromSegment(&docs), nil)
		if err != nil {
			t.Fatal(err)
		}
		frame, err := encodeSQLReadCursor(cursor, statement.Columns(), MaxReplicatedSQLResultBytes, nil)
		exec.Release()
		if !tc.fits {
			if !errors.Is(err, errSQLReadFrameBound) {
				t.Fatalf("%d rows: %v, want the frame bound", tc.rows, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%d rows: %v", tc.rows, err)
		}
		response, err := DecodeReplicatedSQLResponseInto(frame, nil)
		if err != nil {
			t.Fatalf("%d rows in %d bytes: %v", tc.rows, len(frame), err)
		}
		if response.Rows.Len() != tc.rows || !replicatedSemanticSQLResultValid(response) {
			t.Fatalf("%d rows in %d bytes, payload %d: the receiver refuses them", tc.rows, len(frame), response.Rows.PayloadBytes())
		}
	}
	// A NULL takes a bit in the frame, so many of them are a small reply.
	rows := colwire.NewRows(1, 1_200_000)
	for range 1_200_000 {
		rows.AppendRow(query.NullCell())
	}
	var encoded bytes.Buffer
	if err := EncodeResponse(&encoded, RowsResponse([]Column{{Name: "id"}}, rows)); err != nil {
		t.Fatal(err)
	}
	response, err := DecodeReplicatedSQLResponseInto(encoded.Bytes(), nil)
	if err != nil || encoded.Len() > MaxReplicatedSQLResultBytes || !replicatedSemanticSQLResultValid(response) {
		t.Fatalf("NULL rows in %d bytes: %v", encoded.Len(), err)
	}
}
