package shardservice

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"runtime"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

// Every reply the shard encoder admits passes the receiver's checks, up to the
// bound on values before encoding and no further.
func TestSQLReplyWindowMatchesReceiver(t *testing.T) {
	// Four long labels share a dictionary, so only the window binds.
	labels := func(i int) string { return fmt.Sprintf(`{"id":%d,"label":"%01000d"}`, i, i%4) }
	// Text without a repeated value compresses by symbols instead.
	notes := func(i int) string {
		return fmt.Sprintf(`{"id":%d,"label":"%s%x"}`, i, strings.Repeat("left at the front desk ", 43), i*7919)
	}
	for _, tc := range []struct {
		rows int
		fits bool
		doc  func(int) string
	}{{3_000, true, labels}, {5_000, true, labels}, {7_500, true, labels}, {9_000, false, labels},
		{5_000, true, notes}, {7_500, true, notes}, {9_000, false, notes}} {
		var docs store.Segment
		for i := range tc.rows {
			if _, err := docs.Append([]byte(tc.doc(i))); err != nil {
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

// A reply holds no more rows than its request asked for, and no more cells
// than its values could take, however few bytes it claims them in.
func TestReplyRowsAreBounded(t *testing.T) {
	reply := func(columns, rows int) []byte {
		names := make([]Column, columns)
		for i := range names {
			names[i].Name = "c"
		}
		// Two rows of NULLs whose count is replaced.
		enc := colwire.NewEncoder(columns, colwire.Options{})
		for range 2 {
			for c := range columns {
				enc.AppendNull(c)
			}
			enc.EndRow()
		}
		stream := enc.AppendBatch(nil)
		body := binary.AppendUvarint(nil, uint64(rows))
		body = append(body, stream[9:]...) // after the header and the count
		batch := binary.LittleEndian.AppendUint32(nil, uint32(len(body)))
		batch = binary.LittleEndian.AppendUint32(batch, crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli)))
		batch = append(batch, body...)
		frame, err := beginCursorFrame(names)
		if err != nil {
			t.Fatal(err)
		}
		frame = binary.BigEndian.AppendUint32(frame, uint32(len(batch)))
		frame, err = finishCursorFrame(append(frame, batch...), hlc.Timestamp{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		return frame
	}
	const window = resultWindowFactor * MaxReplicatedSQLResultBytes
	for _, tc := range []struct {
		columns, rows int
		asked         uint64
		fits          bool
	}{
		{1, 1000, 1000, true},
		{1, 1001, 1000, false},
		{1, 100_000, 0, true},
		{1, window + 1, 0, false},
		{64, window/64 + 1, 0, false},
		{1, 1 << 30, 0, false},
	} {
		frame := reply(tc.columns, tc.rows)
		if len(frame) > 2000 {
			t.Fatalf("%d bytes", len(frame))
		}
		before := memoryAllocated()
		response, err := DecodeReplicatedSQLResponseUpTo(frame, tc.asked, nil)
		spent := memoryAllocated() - before
		if (err == nil) != tc.fits || err == nil && response.Rows.Len() != tc.rows {
			t.Errorf("%+v: %v", tc, err)
		}
		if err != nil && spent > 1<<20 {
			t.Errorf("%+v: allocated %d bytes before refusing", tc, spent)
		}
		if _, err := DecodeResponseUpTo(bytes.NewReader(frame), tc.asked); tc.asked != 0 && (err == nil) != tc.fits {
			t.Errorf("%+v: stream: %v", tc, err)
		}
	}
}

func memoryAllocated() uint64 {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.TotalAlloc
}
