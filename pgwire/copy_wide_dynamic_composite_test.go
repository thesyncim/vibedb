package pgwire

import (
	"encoding/binary"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestPGWireWideCopyDynamicAndArrays(t *testing.T) {
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "pg_wide_dyn.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	srv, err := NewServer(db, Options{Database: "test", Auth: Trust()})
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, srv)
	c.startup(map[string]string{"user": "postgres", "database": "test"})

	execWireMust(t, c, `CREATE TABLE events (
		id BIGINT PRIMARY KEY,
		entity_id UUID NOT NULL,
		created_at TIMESTAMPTZ NOT NULL,
		attrs JSONB,
		tags TEXT[],
		nums INT[],
		refs UUID[]
	) USING columnar`)

	const totalRows = 10_005
	tagVals := []string{
		`{core,beta}`,
		`{}`,
		`{"a,b","c\\"d"}`,
		`{NULL,x}`,
		`\N`,
	}
	numVals := []string{`{1,2,3}`, `{}`, `{NULL,-5}`, `[10,20]`, `\N`}

	var buf strings.Builder
	for i := 1; i <= totalRows; i++ {
		uid := fmt.Sprintf("550e8400-e29b-41d4-a716-%012x", i)
		attrs := fmt.Sprintf(`{"k":"v%d","n":%d}`, i%4, i%5)
		if i%5 == 0 {
			attrs = `\N`
		}
		tag := tagVals[i%len(tagVals)]
		num := numVals[i%len(numVals)]
		ref := `{550e8400-e29b-41d4-a716-446655440001}`
		if i%5 == 0 {
			ref = `\N`
		}
		fmt.Fprintf(&buf, "%d\t%s\t2026-01-15 12:34:56+00\t%s\t%s\t%s\t%s\n",
			i, uid, attrs, tag, num, ref)
	}
	buf.WriteString("\\.\n")

	done := copyWireData(t, c, `COPY events (id, entity_id, created_at, attrs, tags, nums, refs) FROM STDIN`, buf.String())
	if tag := copyCommandTag(t, done); tag != fmt.Sprintf("COPY %d", totalRows) {
		t.Fatalf("COPY tag = %q, want COPY %d", tag, totalRows)
	}

	if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events`); got != fmt.Sprintf("%d", totalRows) {
		t.Fatalf("COUNT(*) = %s, want %d", got, totalRows)
	}
	if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events WHERE attrs @> '{"n":3}'::jsonb`); got != "2001" {
		t.Fatalf("attrs @> n=3 count = %s, want 2001", got)
	}
	if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events WHERE tags && ARRAY['core']`); got != "2001" {
		t.Fatalf("tags && core count = %s, want 2001", got)
	}
	if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events WHERE tags && ARRAY['c"d']`); got != "2001" {
		t.Fatalf("tags && c\"d count = %s, want 2001", got)
	}
	if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events WHERE nums && ARRAY[10]`); got != "2001" {
		t.Fatalf("nums && 10 count = %s, want 2001", got)
	}
	if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events WHERE refs && ARRAY['550e8400-e29b-41d4-a716-446655440001']`); got != "8004" {
		t.Fatalf("refs && count = %s, want 8004", got)
	}

	// Invalid JSON rolls back atomically.
	errResp := copyWireData(t, c, `COPY events (id, entity_id, created_at, attrs, tags, nums, refs) FROM STDIN`,
		"99999\t550e8400-e29b-41d4-a716-000000000001\t2026-01-15 12:34:56+00\t{bad\t{}\t{}\t{}\n\\.\n",
	)
	var sawErr bool
	for _, m := range errResp {
		if m.tag == msgErrorResponse {
			sawErr = true
		}
	}
	if !sawErr {
		t.Fatalf("expected error response for invalid JSON in wide COPY")
	}
	if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM events`); got != fmt.Sprintf("%d", totalRows) {
		t.Fatalf("post-error COUNT(*) = %s, want %d", got, totalRows)
	}
}

func TestPGWireWideCopyBinaryJSONB(t *testing.T) {
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "pg_wide_bin.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	srv, err := NewServer(db, Options{Database: "test", Auth: Trust()})
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, srv)
	c.startup(map[string]string{"user": "postgres", "database": "test"})

	execWireMust(t, c, `CREATE TABLE docs (id BIGINT PRIMARY KEY, attrs JSONB) USING columnar`)

	var stream, scratch []byte
	stream = appendCopyBinaryHeader(stream)
	var fc [2]byte
	binary.BigEndian.PutUint16(fc[:], 2)
	for i := int64(1); i <= 5; i++ {
		stream = append(stream, fc[:]...)
		stream, scratch, err = appendCopyBinaryCell(stream, scratch, query.Int64Cell(i), copyBinInt8)
		if err != nil {
			t.Fatal(err)
		}
		stream, scratch, err = appendCopyBinaryCell(stream, scratch, query.JSONValueCell([]byte(fmt.Sprintf(`{"n":%d}`, i))), copyBinJSONB)
		if err != nil {
			t.Fatal(err)
		}
	}
	stream = appendCopyBinaryTrailer(stream)

	c.send(msgQuery, append([]byte(`COPY docs (id, attrs) FROM STDIN WITH (FORMAT binary)`), 0))
	resp := c.recv()
	if resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q (%s)", resp.tag, string(resp.body))
	}
	c.send(msgCopyData, stream)
	c.send(msgCopyDone, nil)
	done := c.until(msgReadyForQuery)
	if tag := copyCommandTag(t, done); tag != "COPY 5" {
		t.Fatalf("COPY tag = %q, want COPY 5", tag)
	}
	if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM docs WHERE attrs @> '{"n":3}'::jsonb`); got != "1" {
		t.Fatalf("binary JSONB @> count = %s, want 1", got)
	}
}

func TestPGWireWideCopyCompositePK(t *testing.T) {
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "pg_wide_comp.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	srv, err := NewServer(db, Options{Database: "test", Auth: Trust()})
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, srv)
	c.startup(map[string]string{"user": "postgres", "database": "test"})

	execWireMust(t, c, `CREATE TABLE memberships (
		tenant_id INT NOT NULL,
		group_id UUID NOT NULL,
		entity_id UUID NOT NULL,
		role TEXT NOT NULL,
		PRIMARY KEY (tenant_id, group_id, entity_id)
	) USING columnar`)

	const totalRows = 10_000
	var buf strings.Builder
	for i := 0; i < totalRows; i++ {
		fmt.Fprintf(&buf, "%d\t11111111-1111-4111-8111-%012X\t22222222-2222-4222-8222-%012x\tr%d\n",
			i%5+1, i/100, i, i%3)
	}
	buf.WriteString("\\.\n")

	done := copyWireData(t, c, `COPY memberships (tenant_id, group_id, entity_id, role) FROM STDIN`, buf.String())
	if tag := copyCommandTag(t, done); tag != fmt.Sprintf("COPY %d", totalRows) {
		t.Fatalf("COPY tag = %q, want COPY %d", tag, totalRows)
	}
	if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM memberships`); got != fmt.Sprintf("%d", totalRows) {
		t.Fatalf("COUNT(*) = %s, want %d", got, totalRows)
	}

	// Duplicate composite PK returns SQLSTATE 23505 and rolls back cleanly.
	dupResp := copyWireData(t, c, `COPY memberships (tenant_id, group_id, entity_id, role) FROM STDIN`,
		"1\t11111111-1111-4111-8111-000000000000\t22222222-2222-4222-8222-000000000000\tdup\n"+
			"9\t11111111-1111-4111-8111-000000000099\t22222222-2222-4222-8222-000000000099\tnew\n"+
			"\\.\n",
	)
	var dupCode string
	for _, m := range dupResp {
		if m.tag == msgErrorResponse {
			dupCode = errorFields(m.body)['C']
		}
	}
	if dupCode != "23505" {
		t.Fatalf("dup SQLSTATE = %q, want 23505", dupCode)
	}
	if got := queryWireSingleInt(t, c, `SELECT COUNT(*) FROM memberships`); got != fmt.Sprintf("%d", totalRows) {
		t.Fatalf("post-dup COUNT(*) = %s, want %d", got, totalRows)
	}
}
