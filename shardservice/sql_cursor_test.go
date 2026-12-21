package shardservice

import (
	"bytes"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// Expiry follows progress, not age: a cursor that keeps serving pages never
// expires, an idle one is closed by the next registry access, and a cursor
// serving a page is never closed underneath it.
func TestSQLCursorRegistryExpiresOnLackOfProgress(t *testing.T) {
	now := time.Unix(1000, 0)
	r := &sqlCursorRegistry{idle: time.Second, now: func() time.Time { return now }}
	auth := serviceauthz.Authority{Node: [16]byte{1}, Generation: 1}
	request := &ReplicatedRequest{}
	open := func(sql string) *sqlCursor {
		c := &sqlCursor{authority: auth, sql: sql}
		r.register(c)
		r.finish(c, true)
		return c
	}
	steady, idle, serving := open("a"), open("b"), open("c")
	step := func(c *sqlCursor) *ShardRequest {
		return &ShardRequest{Authority: auth, SQL: c.sql, Cursor: SQLCursorRequest{Op: SQLCursorNext, PageBytes: 1, ID: c.id}}
	}
	got, err := r.acquire(request, step(serving))
	if err != nil || got != serving {
		t.Fatalf("acquire serving = %v, %v", got, err)
	}
	for range 5 {
		now = now.Add(600 * time.Millisecond)
		c, err := r.acquire(request, step(steady))
		if err != nil || c != steady {
			t.Fatalf("steady cursor lost after %v: %v", now.Sub(time.Unix(1000, 0)), err)
		}
		r.finish(c, true)
	}
	if c, _ := r.acquire(request, step(idle)); c != nil {
		t.Fatal("idle cursor survived its idle window")
	}
	if _, ok := r.byID[serving.id]; !ok {
		t.Fatal("a cursor serving a page was expired")
	}
	if c, err := r.acquire(request, step(serving)); c != nil || err != errSQLCursorBusy {
		t.Fatalf("second claim of a busy cursor = %v, %v", c, err)
	}
	r.finish(serving, false)
	if r.Len() != 1 {
		t.Fatalf("open cursors = %d, want 1", r.Len())
	}
}

// A step names its cursor by ID, but the shard also checks the principal
// and statement that opened it.
func TestSQLCursorRegistryRefusesForeignSteps(t *testing.T) {
	r := &sqlCursorRegistry{}
	auth := serviceauthz.Authority{Node: [16]byte{1}, Generation: 1}
	c := &sqlCursor{authority: auth, sql: "SELECT 1"}
	r.register(c)
	r.finish(c, true)
	request := &ReplicatedRequest{}
	for _, step := range []*ShardRequest{
		{Authority: serviceauthz.Authority{Node: [16]byte{2}, Generation: 1}, SQL: "SELECT 1"},
		{Authority: auth, SQL: "SELECT 2"},
	} {
		step.Cursor = SQLCursorRequest{Op: SQLCursorNext, PageBytes: 1, ID: c.id}
		if got, err := r.acquire(request, step); got != nil || err != nil {
			t.Fatalf("foreign step claimed the cursor: %v, %v", got, err)
		}
	}
	if got, _ := r.acquire(request, &ShardRequest{Authority: auth, SQL: "SELECT 1",
		Cursor: SQLCursorRequest{Op: SQLCursorNext, PageBytes: 1, ID: c.id}}); got != c {
		t.Fatal("owner lost its cursor")
	}
}

func TestSQLCursorRequestWire(t *testing.T) {
	req := &ShardRequest{SQL: "SELECT 1", ExecutionMode: ExecutionReadOnly,
		Cursor: SQLCursorRequest{Op: SQLCursorNext, PageBytes: 4096, ID: 77}}
	if err := ValidateRequest(req); err != nil {
		t.Fatal(err)
	}
	req.ExecutionMode = ExecutionReadWrite
	if err := ValidateRequest(req); err == nil {
		t.Fatal("a cursor step on a write was admitted")
	}
	req.ExecutionMode = ExecutionReadOnly
	req.Cursor.ID = 0
	if err := ValidateRequest(req); err == nil {
		t.Fatal("a Next without a cursor ID was admitted")
	}
}

func TestSQLCursorFramesRoundTrip(t *testing.T) {
	req := &ShardRequest{SQL: "SELECT 1", ExecutionMode: ExecutionReadOnly,
		Cursor: SQLCursorRequest{Op: SQLCursorNext, PageBytes: 4096, ID: 77}}
	var b bytes.Buffer
	if err := EncodeRequest(&b, req); err != nil {
		t.Fatal(err)
	}
	if size, err := RequestFrameBytes(req); err != nil || size != b.Len() {
		t.Fatalf("frame size %d (%v), encoded %d", size, err, b.Len())
	}
	back, err := DecodeRequest(&b)
	if err != nil || back.Cursor != req.Cursor {
		t.Fatalf("decoded %+v, %v", back, err)
	}
	open := &ShardRequest{SQL: "SELECT 1", ExecutionMode: ExecutionReadOnly,
		Cursor: SQLCursorRequest{Op: SQLCursorOpen, PageBytes: 4096, WorkMemBytes: -1, TempFileLimitBytes: 1 << 20}}
	b.Reset()
	if err := EncodeRequest(&b, open); err != nil {
		t.Fatal(err)
	}
	if size, err := RequestFrameBytes(open); err != nil || size != b.Len() {
		t.Fatalf("open frame size %d (%v), encoded %d", size, err, b.Len())
	}
	if back, err := DecodeRequest(&b); err != nil || back.Cursor != open.Cursor {
		t.Fatalf("decoded open %+v, %v", back, err)
	}
	req.Cursor.WorkMemBytes = 1
	if err := ValidateRequest(req); err == nil {
		t.Fatal("a Next carrying session limits was admitted")
	}
	req.Cursor.WorkMemBytes = 0
	resp := &ShardResponse{Kind: ResponseRows, Columns: []Column{{Name: "a", TypeOID: pgOIDJSON}},
		Rows: [][]Cell{{{Bytes: []byte("1")}}}, CursorID: 99}
	b.Reset()
	if err := EncodeResponse(&b, resp); err != nil {
		t.Fatal(err)
	}
	if replicatedSQLResponseFits(resp, b.Len()-1) {
		t.Fatalf("size accounting admits less than the %d-byte frame", b.Len())
	}
	if !replicatedSQLResponseFits(resp, b.Len()+sqlRowsFixedBytes+rowColumnReserve+8) {
		t.Fatalf("size accounting refuses the %d-byte frame", b.Len())
	}
	got, err := DecodeResponse(&b)
	if err != nil || got.CursorID != 99 || len(got.JSONRows()) != 1 {
		t.Fatalf("decoded %+v, %v", got, err)
	}
}
