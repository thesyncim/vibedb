package pgwire

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

func TestPGWireCopyFromStdinAndToStdout(t *testing.T) {
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "copy.vdb"))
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

	msgs := c.query(`CREATE TABLE items (id TEXT PRIMARY KEY, name TEXT, qty INTEGER, active BOOLEAN)`)
	for _, m := range msgs {
		if m.tag == msgErrorResponse {
			t.Fatalf("CREATE TABLE failed: %s", string(m.body))
		}
	}

	// 1. COPY FROM STDIN (text format with NULL and escapes)
	c.send(msgQuery, append([]byte(`COPY items (id, name, qty, active) FROM STDIN`), 0))
	resp := c.recv()
	if resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse ('G'), got %q (%s)", resp.tag, string(resp.body))
	}
	c.send(msgCopyData, []byte("a\thello\\tworld\t10\tt\n"))
	c.send(msgCopyData, []byte("b\t\\N\t20\tf\n"))
	c.send(msgCopyData, []byte("\\.\n"))
	c.send(msgCopyDone, nil)
	doneMsgs := c.until(msgReadyForQuery)
	if tag := copyCommandTag(t, doneMsgs); tag != "COPY 2" {
		t.Fatalf("COPY FROM STDIN tag = %q, want %q", tag, "COPY 2")
	}

	// 2. COPY FROM STDIN (CSV with HEADER)
	c.send(msgQuery, append([]byte(`COPY items (id, name, qty, active) FROM STDIN WITH (FORMAT csv, HEADER true)`), 0))
	resp = c.recv()
	if resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse for CSV, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte("id,name,qty,active\n"))
	c.send(msgCopyData, []byte("c,\"gamma, inc\",30,true\n"))
	c.send(msgCopyDone, nil)
	doneMsgs = c.until(msgReadyForQuery)
	if tag := copyCommandTag(t, doneMsgs); tag != "COPY 1" {
		t.Fatalf("COPY CSV tag = %q, want %q", tag, "COPY 1")
	}

	// 3. COPY TO STDOUT (text format)
	outMsgs := c.query(`COPY (SELECT id, name, qty, active FROM items ORDER BY id) TO STDOUT`)
	var outText strings.Builder
	sawOutResp, sawOutDone := false, false
	for _, m := range outMsgs {
		switch m.tag {
		case msgErrorResponse:
			t.Fatalf("COPY TO STDOUT error: %s", string(m.body))
		case msgCopyOutResponse:
			sawOutResp = true
		case msgCopyData:
			outText.Write(m.body)
		case msgCopyDone:
			sawOutDone = true
		}
	}
	if !sawOutResp || !sawOutDone {
		t.Fatalf("missing CopyOut framing: resp=%v done=%v", sawOutResp, sawOutDone)
	}
	if tag := copyCommandTag(t, outMsgs); tag != "COPY 3" {
		t.Fatalf("COPY TO STDOUT tag = %q, want %q", tag, "COPY 3")
	}
	wantText := "a\thello\\tworld\t10\tt\nb\t\\N\t20\tf\nc\tgamma, inc\t30\tt\n"
	if outText.String() != wantText {
		t.Fatalf("COPY TO STDOUT text =\n%q\nwant:\n%q", outText.String(), wantText)
	}

	// 4. COPY TO STDOUT (CSV with HEADER)
	csvMsgs := c.query(`COPY (SELECT id, name, qty FROM items ORDER BY id) TO STDOUT WITH (FORMAT csv, HEADER true)`)
	var outCSV strings.Builder
	for _, m := range csvMsgs {
		if m.tag == msgErrorResponse {
			t.Fatalf("COPY CSV TO STDOUT error: %s", string(m.body))
		}
		if m.tag == msgCopyData {
			outCSV.Write(m.body)
		}
	}
	wantCSV := "id,name,qty\na,hello\tworld,10\nb,,20\nc,\"gamma, inc\",30\n"
	if outCSV.String() != wantCSV {
		t.Fatalf("COPY CSV TO STDOUT =\n%q\nwant:\n%q", outCSV.String(), wantCSV)
	}

	// 5. CopyFail aborts atomically
	c.send(msgQuery, append([]byte(`COPY items (id, name, qty, active) FROM STDIN`), 0))
	resp = c.recv()
	if resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse for CopyFail, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte("d\tshould_rollback\t40\tt\n"))
	c.send(msgCopyFail, append([]byte("client aborted"), 0))
	failMsgs := c.until(msgReadyForQuery)
	sawErr := false
	for _, m := range failMsgs {
		if m.tag == msgErrorResponse {
			sawErr = true
		}
	}
	if !sawErr {
		t.Fatalf("expected error on CopyFail, got %+v", failMsgs)
	}
	// Verify 'd' was rolled back
	checkMsgs := c.query(`SELECT id FROM items WHERE id = 'd'`)
	rows := 0
	for _, m := range checkMsgs {
		if m.tag == msgDataRow {
			rows++
		}
	}
	if rows != 0 {
		t.Fatalf("expected CopyFail row to roll back, got %d rows", rows)
	}
}

func copyCommandTag(t *testing.T, msgs []backendMessage) string {
	t.Helper()
	for _, m := range msgs {
		if m.tag == msgErrorResponse {
			t.Fatalf("unexpected error: %s", string(m.body))
		}
		if m.tag == msgCommandComplete {
			return strings.TrimRight(string(m.body), "\x00")
		}
	}
	return ""
}

func TestCopyTextEscapesCustomDelimiterAndNull(t *testing.T) {
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "copy_text.vdb"))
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

	if msgs := c.query(`CREATE TABLE t (id TEXT PRIMARY KEY, val TEXT, n NUMBER, flag BOOLEAN)`); has(msgs, msgErrorResponse) {
		t.Fatalf("CREATE TABLE failed: %s", formatError(find(t, msgs, msgErrorResponse).body))
	}

	// COPY FROM with custom delimiter '|', custom NULL 'NULL', HEADER, escapes (\b,\f,\n,\r,\t,\v,\\, octal \101, hex \x42, escaped delimiter \|), CRLF, and split chunks.
	c.send(msgQuery, append([]byte(`COPY t (id, val, n, flag) FROM STDIN WITH (FORMAT text, DELIMITER '|', NULL 'NULL', HEADER true)`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte("id|val|n|flag\r\n"))
	c.send(msgCopyData, []byte(`r1|a\bb\fc\nd\re\tf\vg\\h\|i\101\x42|3.5|YES`+"\r\n"))
	// Split a single row across two CopyData chunks.
	c.send(msgCopyData, []byte("r2|NU"))
	c.send(msgCopyData, []byte("LL|42|off\n"))
	// Literal escaped \N when NULL is 'NULL' and literal NULL via \NULL (not NULL).
	c.send(msgCopyData, []byte(`r3|\NULL|-12.25|0`+"\n"))
	c.send(msgCopyData, []byte("\\.\n"))
	c.send(msgCopyDone, nil)
	doneMsgs := c.until(msgReadyForQuery)
	if tag := copyCommandTag(t, doneMsgs); tag != "COPY 3" {
		t.Fatalf("tag = %q, want COPY 3", tag)
	}

	// COPY TO STDOUT with custom delimiter '|', custom NULL 'NULL', HEADER.
	outMsgs := c.query(`COPY (SELECT id, val, n, flag FROM t ORDER BY id) TO STDOUT WITH (FORMAT text, DELIMITER '|', NULL 'NULL', HEADER true)`)
	var out strings.Builder
	for _, m := range outMsgs {
		if m.tag == msgErrorResponse {
			t.Fatalf("COPY TO error: %s", formatError(m.body))
		}
		if m.tag == msgCopyData {
			out.Write(m.body)
		}
	}
	want := "id|val|n|flag\n" +
		`r1|a\bb\fc\nd\re\tf\vg\\h\|iAB|3.5|t` + "\n" +
		"r2|NULL|42|f\n" +
		"r3|NULL|-12.25|f\n"
	if out.String() != want {
		t.Fatalf("COPY TO text =\n%q\nwant:\n%q", out.String(), want)
	}
}

func TestCopyCSVQuotingNewlinesForceNullAndCustomQuote(t *testing.T) {
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "copy_csv.vdb"))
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

	if msgs := c.query(`CREATE TABLE csvt (id TEXT PRIMARY KEY, a TEXT, b TEXT)`); has(msgs, msgErrorResponse) {
		t.Fatalf("CREATE TABLE failed: %s", formatError(find(t, msgs, msgErrorResponse).body))
	}

	// Test:
	// - doubled quotes ""
	// - embedded delimiter and embedded newline split across CopyData chunks
	// - quoted empty string "" is NOT NULL by default, unless FORCE_NULL
	// - unquoted empty string is NULL by default, unless FORCE_NOT_NULL
	c.send(msgQuery, append([]byte(`COPY csvt (id, a, b) FROM STDIN WITH (FORMAT csv, HEADER true, FORCE_NULL (a), FORCE_NOT_NULL (b))`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte("id,a,b\n"))
	// Row 1: doubled quotes + embedded newline split across chunks.
	c.send(msgCopyData, []byte("1,\"line1\n"))
	c.send(msgCopyData, []byte("line2, \"\"quoted\"\"\",\"val\"\"b\"\n"))
	// Row 2: a is quoted empty "" -> FORCE_NULL makes it NULL; b is unquoted empty -> FORCE_NOT_NULL makes it "".
	c.send(msgCopyData, []byte("2,\"\",\n"))
	c.send(msgCopyDone, nil)
	doneMsgs := c.until(msgReadyForQuery)
	if tag := copyCommandTag(t, doneMsgs); tag != "COPY 2" {
		t.Fatalf("tag = %q, want COPY 2", tag)
	}

	// Verify via SQL SELECT: row 2 has a IS NULL and b = ''.
	nullRows := rowsOf(t, c.query(`SELECT id FROM csvt WHERE a IS NULL AND b = ''`))
	if len(nullRows) != 1 || string(nullRows[0][0]) != `"2"` {
		t.Fatalf("FORCE_NULL / FORCE_NOT_NULL check failed: %q", nullRows)
	}

	// Export with custom QUOTE '''' and ESCAPE '\' and NULL 'NIL'.
	outMsgs := c.query(`COPY (SELECT id, a, b FROM csvt ORDER BY id) TO STDOUT WITH (FORMAT csv, QUOTE '''', ESCAPE '\', NULL 'NIL')`)
	var out strings.Builder
	for _, m := range outMsgs {
		if m.tag == msgErrorResponse {
			t.Fatalf("COPY TO CSV error: %s", formatError(m.body))
		}
		if m.tag == msgCopyData {
			out.Write(m.body)
		}
	}
	want := "1,'line1\nline2, \"quoted\"',val\"b\n2,NIL,\n"
	if out.String() != want {
		t.Fatalf("COPY TO custom CSV =\n%q\nwant:\n%q", out.String(), want)
	}
}

func TestCopyJSONDocumentRoundTripAndValidation(t *testing.T) {
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "copy_json.vdb"))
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

	if msgs := c.query(`CREATE TABLE docs (id TEXT PRIMARY KEY)`); has(msgs, msgErrorResponse) {
		t.Fatalf("CREATE TABLE failed: %s", formatError(find(t, msgs, msgErrorResponse).body))
	}

	// COPY FROM CSV into "$doc" with JSON objects & arrays.
	c.send(msgQuery, append([]byte(`COPY docs ("$doc") FROM STDIN WITH (FORMAT csv)`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte(`"{""id"":""d1"",""tags"":[1,2,3],""meta"":{""ok"":true}}"`+"\n"))
	c.send(msgCopyDone, nil)
	doneMsgs := c.until(msgReadyForQuery)
	if tag := copyCommandTag(t, doneMsgs); tag != "COPY 1" {
		t.Fatalf("tag = %q, want COPY 1", tag)
	}

	// COPY TO CSV of "$doc" should quote the JSON object cleanly.
	outMsgs := c.query(`COPY (SELECT "$doc" FROM docs ORDER BY id) TO STDOUT WITH (FORMAT csv)`)
	var out strings.Builder
	for _, m := range outMsgs {
		if m.tag == msgErrorResponse {
			t.Fatalf("COPY TO JSON CSV error: %s", formatError(m.body))
		}
		if m.tag == msgCopyData {
			out.Write(m.body)
		}
	}
	// Parse the exported CSV line back and verify it is valid JSON with expected fields.
	var p copyLineParser
	cmd := &copyCommand{format: copyFormatCSV, delimiter: ',', quote: '"', escape: '"'}
	line := strings.TrimSuffix(out.String(), "\n")
	if err := p.parseLine([]byte(line), cmd, nil, nil); err != nil {
		t.Fatalf("parse exported JSON CSV: %v", err)
	}
	if len(p.fields) != 1 {
		t.Fatalf("expected 1 field, got %d", len(p.fields))
	}
	if err := vibejson.Validate(p.fields[0].data); err != nil {
		t.Fatalf("exported JSON invalid: %v (%q)", err, p.fields[0].data)
	}

	// Unit test convertCopyFieldSlot on OBJECT/ARRAY columns (valid + invalid JSON).
	var slot copyValueSlot
	objCol := sqldriver.ColumnInfo{Types: sqlast.TypeObject}
	val, err := convertCopyFieldSlot([]byte(`{"k":[1,true,"x"]}`), objCol, &slot)
	if err != nil {
		t.Fatalf("valid JSON object rejected: %v", err)
	}
	rawVal, ok := val.(vibejson.RawValue)
	if !ok || string(rawVal.Src) != `{"k":[1,true,"x"]}` {
		t.Fatalf("unexpected RawValue: %#v", val)
	}
	if _, err := convertCopyFieldSlot([]byte(`{"k":invalid}`), objCol, &slot); err == nil {
		t.Fatal("expected error for invalid JSON object")
	}
}

func TestCopyCSVParseErrors(t *testing.T) {
	cmd := &copyCommand{format: copyFormatCSV, delimiter: ',', quote: '"', escape: '"'}
	var p copyLineParser
	for _, bad := range []string{
		`"unterminated`,
		`a,"b"x,c`,
		`a,b"c,d`,
	} {
		if err := p.parseLine([]byte(bad), cmd, nil, nil); err == nil {
			t.Errorf("expected error for invalid CSV %q", bad)
		}
	}
	// Trailing lone backslash in TEXT mode must be rejected.
	textCmd := &copyCommand{format: copyFormatText, delimiter: '\t', nullStr: `\N`}
	if err := p.parseLine([]byte("a\tb\\"), textCmd, nil, nil); err == nil {
		t.Error("expected error for trailing lone backslash in TEXT mode")
	}
}

func TestCopyOptionValidationAndBoundaries(t *testing.T) {
	for _, badSQL := range []string{
		`COPY t FROM STDIN WITH (FORMAT text, DELIMITER '\')`,
		`COPY t FROM STDIN WITH (FORMAT text, DELIMITER E'\n')`,
		`COPY t FROM STDIN WITH (FORMAT text, DELIMITER E'\r')`,
		`COPY t FROM STDIN WITH (FORMAT csv, DELIMITER ',', QUOTE ',')`,
		`COPY t FROM STDIN WITH (FORMAT csv, DELIMITER ',', ESCAPE ',')`,
		`COPY t FROM STDIN WITH (FORMAT csv, QUOTE E'\n')`,
		`COPY t FROM STDIN WITH (FORMAT csv, ESCAPE E'\r')`,
		`COPY t FROM STDIN WITH (FORMAT csv, NULL 'a,b')`,
		`COPY t FROM STDIN WITH (FORMAT text, NULL E'a\nb')`,
	} {
		if _, err := parseCopyCommand(badSQL); err == nil {
			t.Errorf("parseCopyCommand(%q) unexpectedly succeeded", badSQL)
		}
	}

	// Verify 64-bit integer boundaries and non-finite float rejection (32-bit safe).
	var slot copyValueSlot
	intCol := sqldriver.ColumnInfo{Types: sqlast.TypeInteger}
	for _, want := range []int64{int64(math.MinInt64), 0, int64(math.MaxInt64)} {
		raw := []byte(strconv.FormatInt(want, 10))
		v, err := convertCopyFieldSlot(raw, intCol, &slot)
		if err != nil {
			t.Fatalf("convertCopyFieldSlot(%d): %v", want, err)
		}
		if got := *v.(*int64); got != want {
			t.Fatalf("got %d, want %d", got, want)
		}
	}
	numCol := sqldriver.ColumnInfo{Types: sqlast.TypeNumber}
	for _, badNum := range []string{"NaN", "Inf", "+Inf", "-Inf", "Infinity"} {
		if _, err := convertCopyFieldSlot([]byte(badNum), numCol, &slot); err == nil {
			t.Errorf("expected error for non-finite number %q", badNum)
		}
	}
}

func TestCopyCSVEdgeCasesChunkBoundariesForceWildcardAndSingleColNull(t *testing.T) {
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "copy_csv_edge.vdb"))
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

	// 1. Single-column CSV empty line must produce 1 field (NULL by default, "" under FORCE_NOT_NULL)
	//    rather than being silently dropped.
	var p copyLineParser
	csvCmd := &copyCommand{format: copyFormatCSV, delimiter: ',', quote: '"', escape: '"', nullStr: ""}
	if err := p.parseLine([]byte(""), csvCmd, nil, nil); err != nil {
		t.Fatalf("parseLine empty CSV: %v", err)
	}
	if len(p.fields) != 1 || !p.fields[0].isNull {
		t.Fatalf("empty CSV line = %+v, want 1 NULL field", p.fields)
	}
	if err := p.parseLine([]byte(""), csvCmd, nil, []bool{true}); err != nil {
		t.Fatalf("parseLine empty CSV FORCE_NOT_NULL: %v", err)
	}
	if len(p.fields) != 1 || p.fields[0].isNull || len(p.fields[0].data) != 0 {
		t.Fatalf("empty CSV line FORCE_NOT_NULL = %+v, want 1 empty non-NULL field", p.fields)
	}
	if msgs := c.query(`CREATE TABLE solo (id TEXT PRIMARY KEY)`); has(msgs, msgErrorResponse) {
		t.Fatalf("CREATE TABLE solo failed: %s", formatError(find(t, msgs, msgErrorResponse).body))
	}
	c.send(msgQuery, append([]byte(`COPY solo (id) FROM STDIN WITH (FORMAT csv, FORCE_NOT_NULL (id))`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte("first\n\nlast\n"))
	c.send(msgCopyDone, nil)
	if tag := copyCommandTag(t, c.until(msgReadyForQuery)); tag != "COPY 3" {
		t.Fatalf("single-col CSV tag = %q, want COPY 3", tag)
	}
	emptyID := rowsOf(t, c.query(`SELECT id FROM solo WHERE id = ''`))
	if len(emptyID) != 1 {
		t.Fatalf("expected 1 empty-string row in solo, got %d", len(emptyID))
	}

	// 2. Multi-column CSV: chunk boundaries right after closing quote, multi-line header,
	//    FORCE_NULL *, FORCE_NOT_NULL *, and legacy FORCE NOT NULL.
	if msgs := c.query(`CREATE TABLE edge (id TEXT PRIMARY KEY, a TEXT, b TEXT)`); has(msgs, msgErrorResponse) {
		t.Fatalf("CREATE TABLE edge failed: %s", formatError(find(t, msgs, msgErrorResponse).body))
	}
	c.send(msgQuery, append([]byte(`COPY edge (id, a, b) FROM STDIN WITH (FORMAT csv, HEADER true, FORCE_NULL *)`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q", resp.tag)
	}
	// Multi-line quoted header.
	c.send(msgCopyData, []byte("\"id\ncol\",a,b\n"))
	// Chunk splits right after closing quote before delimiter, and right after closing quote before doubled quote.
	c.send(msgCopyData, []byte(`1,"abc"`))
	c.send(msgCopyData, []byte(`,"def"`))
	c.send(msgCopyData, []byte("\n"))
	c.send(msgCopyData, []byte(`2,"foo"`))
	c.send(msgCopyData, []byte(`"bar",""`)) // "" in col b becomes NULL via FORCE_NULL *; no trailing \n before CopyDone
	c.send(msgCopyDone, nil)
	if tag := copyCommandTag(t, c.until(msgReadyForQuery)); tag != "COPY 2" {
		t.Fatalf("chunked CSV tag = %q, want COPY 2", tag)
	}
	r2 := rowsOf(t, c.query(`SELECT a FROM edge WHERE id = '2' AND b IS NULL`))
	if len(r2) != 1 || string(r2[0][0]) != `"foo\"bar"` {
		t.Fatalf("row 2 check failed: %q", r2)
	}

	// 3. Legacy CSV FORCE NOT NULL syntax + trailing delimiter.
	c.send(msgQuery, append([]byte(`COPY edge (id, a, b) FROM STDIN CSV FORCE NOT NULL a, b`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte("3,,\n"))
	c.send(msgCopyDone, nil)
	if tag := copyCommandTag(t, c.until(msgReadyForQuery)); tag != "COPY 1" {
		t.Fatalf("legacy FORCE NOT NULL tag = %q, want COPY 1", tag)
	}
	r3 := rowsOf(t, c.query(`SELECT id FROM edge WHERE id = '3' AND a = '' AND b = ''`))
	if len(r3) != 1 {
		t.Fatalf("legacy FORCE NOT NULL check failed: %q", r3)
	}

	// 4. Multi-column CSV empty line must return error (22P04), not silently skip.
	c.send(msgQuery, append([]byte(`COPY edge (id, a, b) FROM STDIN WITH (FORMAT csv)`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte("\n"))
	c.send(msgCopyDone, nil)
	errMsgs := c.until(msgReadyForQuery)
	if !has(errMsgs, msgErrorResponse) {
		t.Fatalf("expected error for blank line in 3-col CSV, got %+v", errMsgs)
	}
}

func TestCopyFromStdinBatchedMultiSizeTextAndCSV(t *testing.T) {
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "copy_batched.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	srv, err := NewServer(db, Options{Database: "test", Auth: Trust()})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "postgres", "database": "test"})

	requireWireOK(t, c.query(`CREATE TABLE batch_items (
		id TEXT PRIMARY KEY,
		name TEXT,
		qty INTEGER DEFAULT 99,
		score DOUBLE PRECISION,
		active BOOLEAN,
		meta OBJECT,
		tags ARRAY
	)`))

	// Exercise boundary sizes around batchRows=64: 1, 2, 63, 64, 65, 130, 500.
	sizes := []int{1, 2, 63, 64, 65, 130, 500}
	for _, format := range []string{"text", "csv"} {
		for _, n := range sizes {
			t.Run(fmt.Sprintf("%s/n=%d", format, n), func(t *testing.T) {
				requireWireOK(t, c.query(`DROP TABLE batch_items`))
				requireWireOK(t, c.query(`CREATE TABLE batch_items (
					id TEXT PRIMARY KEY,
					name TEXT,
					qty INTEGER DEFAULT 99,
					score DOUBLE PRECISION,
					active BOOLEAN,
					meta OBJECT,
					tags ARRAY
				)`))
				if n > 64 {
					requireWireOK(t, c.query(`SET vibedb.copy_chunk_rows = 64`))
				} else {
					requireWireOK(t, c.query(`SET vibedb.copy_chunk_rows = 0`))
				}

				var copySQL string
				var data strings.Builder
				if format == "text" {
					// Omit qty so DEFAULT 99 is applied on every row.
					copySQL = `COPY batch_items (id, name, score, active, meta, tags) FROM STDIN`
					for i := 0; i < n; i++ {
						if i%7 == 0 {
							fmt.Fprintf(&data, "t-%04d\t\\N\t%.2f\tf\t{\"k\":%d}\t[%d]\n", i, float64(i)+0.5, i, i)
						} else {
							fmt.Fprintf(&data, "t-%04d\tname\\t%d\t%.2f\tt\t{\"k\":%d}\t[%d,%d]\n", i, i, float64(i)+0.25, i, i, i+1)
						}
					}
					data.WriteString("\\.\n")
				} else {
					copySQL = `COPY batch_items (id, name, score, active, meta, tags) FROM STDIN WITH (FORMAT csv, HEADER true)`
					data.WriteString("id,name,score,active,meta,tags\n")
					for i := 0; i < n; i++ {
						if i%7 == 0 {
							fmt.Fprintf(&data, "c-%04d,,%.2f,false,\"{\"\"k\"\":%d}\",\"[%d]\"\n", i, float64(i)+0.5, i, i)
						} else {
							fmt.Fprintf(&data, "c-%04d,\"name, %d\",%.2f,true,\"{\"\"k\"\":%d}\",\"[%d,%d]\"\n", i, i, float64(i)+0.25, i, i, i+1)
						}
					}
				}

				c.send(msgQuery, append([]byte(copySQL), 0))
				if resp := c.recv(); resp.tag != msgCopyInResponse {
					t.Fatalf("expected CopyInResponse, got %q", resp.tag)
				}
				// Send in multiple chunks to verify arena safety across CopyData messages.
				raw := []byte(data.String())
				for off := 0; off < len(raw); {
					end := min(off+512, len(raw))
					c.send(msgCopyData, raw[off:end])
					off = end
				}
				c.send(msgCopyDone, nil)
				doneMsgs := c.until(msgReadyForQuery)
				wantTag := fmt.Sprintf("COPY %d", n)
				if tag := copyCommandTag(t, doneMsgs); tag != wantTag {
					t.Fatalf("tag = %q, want %q", tag, wantTag)
				}

				cntRows := rowsOf(t, c.query(`SELECT COUNT(*) FROM batch_items`))
				if len(cntRows) != 1 || string(cntRows[0][0]) != strconv.Itoa(n) {
					t.Fatalf("COUNT(*) = %q, want %d", cntRows, n)
				}
				// Spot-check first and last rows (including DEFAULT qty=99 and NULL handling).
				firstID := fmt.Sprintf("%c-%04d", format[0], 0)
				r0 := rowsOf(t, c.query(fmt.Sprintf(`SELECT name, qty, active FROM batch_items WHERE id = '%s'`, firstID)))
				if len(r0) != 1 || r0[0][0] != nil || string(r0[0][1]) != "99" || string(r0[0][2]) != "false" {
					t.Fatalf("first row = %q, want [nil 99 false]", r0)
				}
				lastIdx := n - 1
				if lastIdx > 0 && lastIdx%7 != 0 {
					lastID := fmt.Sprintf("%c-%04d", format[0], lastIdx)
					rLast := rowsOf(t, c.query(fmt.Sprintf(`SELECT qty, active FROM batch_items WHERE id = '%s'`, lastID)))
					if len(rLast) != 1 || string(rLast[0][0]) != "99" || string(rLast[0][1]) != "true" {
						t.Fatalf("last row = %q, want [99 true]", rLast)
					}
				}
			})
		}
	}
}

func TestCopyFromStdinBatchedForeignKeysAndExactLineDiagnostics(t *testing.T) {
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "copy_fk_diag.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	srv, err := NewServer(db, Options{Database: "test", Auth: Trust()})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "postgres", "database": "test"})

	requireWireOK(t, c.query(`CREATE TABLE parents (id INTEGER PRIMARY KEY, label TEXT)`))
	requireWireOK(t, c.query(`CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES parents(id), tag TEXT DEFAULT 'def')`))
	requireWireOK(t, c.query(`INSERT INTO parents (id, label) VALUES (1, 'p1'), (2, 'p2')`))

	runCopyExpectErr := func(copySQL, payload, wantCode, wantWhere string) {
		t.Helper()
		c.send(msgQuery, append([]byte(copySQL), 0))
		if resp := c.recv(); resp.tag != msgCopyInResponse {
			t.Fatalf("expected CopyInResponse, got %q", resp.tag)
		}
		c.send(msgCopyData, []byte(payload))
		c.send(msgCopyDone, nil)
		msgs := c.until(msgReadyForQuery)
		errMsg := find(t, msgs, msgErrorResponse)
		fields := errorFields(errMsg.body)
		if fields['C'] != wantCode {
			t.Fatalf("SQLSTATE = %q, want %q (msg=%q where=%q)", fields['C'], wantCode, fields['M'], fields['W'])
		}
		if fields['W'] != wantWhere {
			t.Fatalf("ErrorResponse Where ('W') = %q, want %q (msg=%q)", fields['W'], wantWhere, fields['M'])
		}
	}

	// 1. Mid-batch FK violation on line 37 of a 50-row batch -> 23503, exact line 37, 0 rows committed.
	var fkData strings.Builder
	for i := 1; i <= 50; i++ {
		pid := 1
		if i == 37 {
			pid = 999 // missing parent
		}
		fmt.Fprintf(&fkData, "%d\t%d\n", i, pid)
	}
	runCopyExpectErr(`COPY children (id, parent_id) FROM STDIN`, fkData.String(), sqlstateForeignKeyViolation, "COPY children, line 37")
	if cnt := rowsOf(t, c.query(`SELECT COUNT(*) FROM children`)); len(cnt) != 1 || string(cnt[0][0]) != "0" {
		t.Fatalf("failed FK COPY committed rows: %q", cnt)
	}

	// 2. Mid-batch duplicate PK on line 25 (no header) -> 23505, exact line 25, 0 rows committed.
	var dupData strings.Builder
	for i := 1; i <= 40; i++ {
		id := i
		if i == 25 {
			id = 5 // duplicates line 5
		}
		fmt.Fprintf(&dupData, "%d\t1\n", id)
	}
	runCopyExpectErr(`COPY children (id, parent_id) FROM STDIN`, dupData.String(), sqlstateUniqueViolation, "COPY children, line 25")
	if cnt := rowsOf(t, c.query(`SELECT COUNT(*) FROM children`)); len(cnt) != 1 || string(cnt[0][0]) != "0" {
		t.Fatalf("failed dup COPY committed rows: %q", cnt)
	}

	// 3. Mid-batch duplicate PK with CSV HEADER true on line 26 -> 23505, exact line 26.
	var dupCSV strings.Builder
	dupCSV.WriteString("id,parent_id\n")
	for i := 1; i <= 40; i++ {
		id := i
		if i == 25 {
			id = 5
		}
		fmt.Fprintf(&dupCSV, "%d,1\n", id)
	}
	runCopyExpectErr(`COPY children (id, parent_id) FROM STDIN WITH (FORMAT csv, HEADER true)`, dupCSV.String(), sqlstateUniqueViolation, "COPY children, line 26")

	// 4. Mid-batch malformed integer on line 19 -> 22P02, exact line 19, 0 rows committed.
	var badTypeData strings.Builder
	for i := 1; i <= 30; i++ {
		if i == 19 {
			badTypeData.WriteString("not_an_int\t1\n")
		} else {
			fmt.Fprintf(&badTypeData, "%d\t1\n", i)
		}
	}
	runCopyExpectErr(`COPY children (id, parent_id) FROM STDIN`, badTypeData.String(), sqlstateInvalidTextRepresentation, `COPY children, line 19, column id: "not_an_int"`)

	// 5. Explicit BEGIN + SAVEPOINT + failing batched COPY (line 15) + ROLLBACK TO + COMMIT.
	requireWireOK(t, c.query(`BEGIN`))
	requireWireOK(t, c.query(`INSERT INTO children (id, parent_id, tag) VALUES (1000, 1, 'before_sp')`))
	requireWireOK(t, c.query(`SAVEPOINT sp1`))
	var txFailData strings.Builder
	for i := 1; i <= 25; i++ {
		id := i
		if i == 15 {
			id = 1000 // duplicates pre-savepoint row
		}
		fmt.Fprintf(&txFailData, "%d\t2\n", id)
	}
	runCopyExpectErr(`COPY children (id, parent_id) FROM STDIN`, txFailData.String(), sqlstateUniqueViolation, "COPY children, line 15")
	// Transaction must be in failed state until ROLLBACK TO sp1.
	if errMsgs := c.query(`SELECT 1`); !has(errMsgs, msgErrorResponse) || errorFields(find(t, errMsgs, msgErrorResponse).body)['C'] != sqlstateFailedTransaction {
		t.Fatalf("expected 25P02 after failed COPY inside BEGIN, got %+v", errMsgs)
	}
	requireWireOK(t, c.query(`ROLLBACK TO SAVEPOINT sp1`))
	requireWireOK(t, c.query(`COMMIT`))

	// Only the pre-savepoint row (1000) may have committed; zero COPY prefix rows may leak.
	afterRows := rowsOf(t, c.query(`SELECT id, tag FROM children ORDER BY id`))
	if len(afterRows) != 1 || string(afterRows[0][0]) != "1000" || string(afterRows[0][1]) != `"before_sp"` {
		t.Fatalf("after ROLLBACK TO + COMMIT rows = %q, want [[1000 \"before_sp\"]]", afterRows)
	}

	// 6. Valid 50-row batched COPY with FK + DEFAULT succeeds.
	var okData strings.Builder
	for i := 1; i <= 50; i++ {
		fmt.Fprintf(&okData, "%d\t%d\n", i, (i%2)+1)
	}
	c.send(msgQuery, append([]byte(`COPY children (id, parent_id) FROM STDIN`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte(okData.String()))
	c.send(msgCopyDone, nil)
	if tag := copyCommandTag(t, c.until(msgReadyForQuery)); tag != "COPY 50" {
		t.Fatalf("valid FK batch tag = %q, want COPY 50", tag)
	}
	if defRows := rowsOf(t, c.query(`SELECT COUNT(*) FROM children WHERE tag = 'def'`)); len(defRows) != 1 || string(defRows[0][0]) != "50" {
		t.Fatalf("expected 50 rows with default tag 'def', got %q", defRows)
	}
}

func TestCopyToStdoutCoalescedFramesParity(t *testing.T) {
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "copy_out_coalesce.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	srv, err := NewServer(db, Options{Database: "test", Auth: Trust()})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "postgres", "database": "test"})
	requireWireOK(t, c.query(`CREATE TABLE out_items (id TEXT PRIMARY KEY, name TEXT, qty INTEGER)`))
	requireWireOK(t, c.query(`SET vibedb.copy_chunk_rows = 64`))

	const totalRows = 1500
	var inData, wantText, wantCSV strings.Builder
	wantCSV.WriteString("id,name,qty\n")
	for i := 0; i < totalRows; i++ {
		fmt.Fprintf(&inData, "id-%05d\titem-%05d\t%d\n", i, i, i*2)
		fmt.Fprintf(&wantText, "id-%05d\titem-%05d\t%d\n", i, i, i*2)
		fmt.Fprintf(&wantCSV, "id-%05d,item-%05d,%d\n", i, i, i*2)
	}
	c.send(msgQuery, append([]byte(`COPY out_items (id, name, qty) FROM STDIN`), 0))
	if resp := c.recv(); resp.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q", resp.tag)
	}
	c.send(msgCopyData, []byte(inData.String()))
	c.send(msgCopyDone, nil)
	if tag := copyCommandTag(t, c.until(msgReadyForQuery)); tag != fmt.Sprintf("COPY %d", totalRows) {
		t.Fatalf("seed COPY tag = %q", tag)
	}

	// TEXT COPY TO STDOUT: verify exact output and coalesced frame count (far fewer than 1500 frames).
	textMsgs := c.query(`COPY (SELECT id, name, qty FROM out_items ORDER BY id) TO STDOUT`)
	var gotText strings.Builder
	textFrames := 0
	for _, m := range textMsgs {
		if m.tag == msgErrorResponse {
			t.Fatalf("COPY TO STDOUT error: %s", formatError(m.body))
		}
		if m.tag == msgCopyData {
			textFrames++
			gotText.Write(m.body)
		}
	}
	if gotText.String() != wantText.String() {
		t.Fatalf("COPY TO STDOUT text mismatch (got %d bytes, want %d bytes)", gotText.Len(), wantText.Len())
	}
	if textFrames == 0 || textFrames > 20 {
		t.Fatalf("COPY TO STDOUT text frame count = %d, want coalesced frames in [1, 20] for %d rows", textFrames, totalRows)
	}
	if tag := copyCommandTag(t, textMsgs); tag != fmt.Sprintf("COPY %d", totalRows) {
		t.Fatalf("COPY TO STDOUT text tag = %q", tag)
	}

	// CSV + HEADER COPY TO STDOUT: verify exact parity and coalescing.
	csvMsgs := c.query(`COPY (SELECT id, name, qty FROM out_items ORDER BY id) TO STDOUT WITH (FORMAT csv, HEADER true)`)
	var gotCSV strings.Builder
	csvFrames := 0
	for _, m := range csvMsgs {
		if m.tag == msgErrorResponse {
			t.Fatalf("COPY TO STDOUT csv error: %s", formatError(m.body))
		}
		if m.tag == msgCopyData {
			csvFrames++
			gotCSV.Write(m.body)
		}
	}
	if gotCSV.String() != wantCSV.String() {
		t.Fatalf("COPY TO STDOUT csv mismatch (got %d bytes, want %d bytes)", gotCSV.Len(), wantCSV.Len())
	}
	if csvFrames == 0 || csvFrames > 20 {
		t.Fatalf("COPY TO STDOUT csv frame count = %d, want coalesced frames in [1, 20] for %d rows", csvFrames, totalRows)
	}
}

type triggerCopyWriter struct {
	writes   int
	triggerN int
	onWrite  func() error
}

func (w *triggerCopyWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == w.triggerN && w.onWrite != nil {
		if err := w.onWrite(); err != nil {
			return 0, err
		}
	}
	return len(p), nil
}

type largeCopyOutSession struct {
	BackendSession
	result *query.Result
}

func (s *largeCopyOutSession) Prepare(ctx context.Context, sql string) (BackendStatement, error) {
	if strings.Contains(sql, "FROM big") {
		return &largeCopyOutStmt{result: s.result}, nil
	}
	return s.BackendSession.Prepare(ctx, sql)
}

func (s *largeCopyOutSession) Tables(ctx context.Context) ([]sqldriver.TableInfo, error) {
	if s.BackendSession == nil {
		return nil, nil
	}
	return s.BackendSession.Tables(ctx)
}

type largeCopyOutStmt struct {
	result *query.Result
}

func (s *largeCopyOutStmt) Kind() sqlast.Kind                                        { return sqlast.KindSelect }
func (s *largeCopyOutStmt) ReturnsRows() bool                                        { return true }
func (s *largeCopyOutStmt) NumParams() int                                           { return 0 }
func (s *largeCopyOutStmt) ParamKind(int) sqldriver.ParamKind                        { return sqldriver.ParamInvalid }
func (s *largeCopyOutStmt) ParamPosition(int) int                                    { return -1 }
func (s *largeCopyOutStmt) Columns() []string                                        { return []string{"id", "payload"} }
func (s *largeCopyOutStmt) AppendSchema(d []query.OutputColumn) []query.OutputColumn { return d }
func (s *largeCopyOutStmt) Exec(context.Context, []any) (sqldriver.Result, error) {
	return sqldriver.Result{}, errors.New("not supported")
}
func (s *largeCopyOutStmt) QueryInto(_ context.Context, _ []any, dst *BackendRows) error {
	cur, err := query.NewResultCursor(s.result)
	if err != nil {
		return err
	}
	return dst.SetMaterialized(cur, nil)
}
func (s *largeCopyOutStmt) Close() error { return nil }

func TestCopyToStdoutPromptCancelAndClosedClientAbort(t *testing.T) {
	// Build a 100,000-row materialized result (~4 MiB of COPY output) so
	// spinning to completion would flush >100 frames; verify both cancellation
	// (pg_cancel_backend / queryCancel) and closed client pipe abort promptly
	// after the first few frames.
	const totalRows = 100000
	idCell, err := query.ParseJSONCell([]byte("12345"))
	if err != nil {
		t.Fatal(err)
	}
	payloadCell, err := query.ParseJSONCell([]byte(`"` + strings.Repeat("x", 32) + `"`))
	if err != nil {
		t.Fatal(err)
	}
	idCells := make([]query.Cell, totalRows)
	payloadCells := make([]query.Cell, totalRows)
	for i := 0; i < totalRows; i++ {
		idCells[i] = idCell
		payloadCells[i] = payloadCell
	}
	res := &query.Result{
		RowCount: totalRows,
		Columns: []query.ResultColumn{
			{Header: "id", Cells: idCells},
			{Header: "payload", Cells: payloadCells},
		},
	}

	cmd, err := parseCopyCommand(`COPY (SELECT id, payload FROM big) TO STDOUT`)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("query_cancel_aborts_promptly", func(t *testing.T) {
		var writeCount atomic.Int64
		var sess *session
		tw := &triggerCopyWriter{
			triggerN: 2,
			onWrite: func() error {
				sess.queryCancel.Cancel()
				return nil
			},
		}
		countingWriter := funcWriter(func(p []byte) (int, error) {
			writeCount.Add(1)
			return tw.Write(p)
		})
		sess = &session{
			sql: &largeCopyOutSession{result: res},
			w:   newWriter(countingWriter, 32<<10),
		}
		err := sess.executeCopyToStdout(cmd)
		var pg *pgError
		if !errors.As(err, &pg) || pg.code != sqlstateQueryCanceled {
			t.Fatalf("executeCopyToStdout cancel err = %v, want SQLSTATE %s", err, sqlstateQueryCanceled)
		}
		if writes := writeCount.Load(); writes > 5 {
			t.Fatalf("COPY TO STDOUT performed %d writes after cancel at write 2, want prompt abort (<=5)", writes)
		}
	})

	t.Run("closed_client_pipe_aborts_promptly", func(t *testing.T) {
		var writeCount atomic.Int64
		tw := &triggerCopyWriter{
			triggerN: 2,
			onWrite: func() error {
				return io.ErrClosedPipe
			},
		}
		countingWriter := funcWriter(func(p []byte) (int, error) {
			writeCount.Add(1)
			return tw.Write(p)
		})
		sess := &session{
			sql: &largeCopyOutSession{result: res},
			w:   newWriter(countingWriter, 32<<10),
		}
		err := sess.executeCopyToStdout(cmd)
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("executeCopyToStdout closed pipe err = %v, want io.ErrClosedPipe", err)
		}
		if writes := writeCount.Load(); writes != 2 {
			t.Fatalf("COPY TO STDOUT performed %d writes after closed pipe at write 2, want 2", writes)
		}
	})

	t.Run("pg_cancel_backend_end_to_end", func(t *testing.T) {
		// Wire-level test: client 1 invokes COPY TO STDOUT on a large result and
		// pauses reading after CopyOutResponse so server write blocks; client 2
		// cancels client 1 via SELECT pg_cancel_backend(pid), then client 1
		// drains and observes ErrorResponse(57014) followed by a healthy session.
		db := testDatabase(t, "big", nil)
		baseBackend := embeddedBackend{database: db}
		srv, err := NewServerWithBackend(
			backendFunc(func(ctx context.Context, id SessionIdentity) (BackendSession, error) {
				inner, err := baseBackend.NewSession(ctx, id)
				if err != nil {
					return nil, err
				}
				return &largeCopyOutSession{BackendSession: inner, result: res}, nil
			}),
			Options{Database: "test", Auth: Trust()},
		)
		if err != nil {
			t.Fatal(err)
		}
		defer srv.Close()

		c1 := dial(t, srv)
		c1.startup(map[string]string{"user": "postgres", "database": "test"})
		c2 := dial(t, srv)
		c2.startup(map[string]string{"user": "postgres", "database": "test"})

		c1.send(msgQuery, append([]byte(`COPY (SELECT id, payload FROM big) TO STDOUT`), 0))
		resp := c1.recv()
		if resp.tag != msgCopyOutResponse {
			t.Fatalf("expected CopyOutResponse, got %q", resp.tag)
		}

		// Cancel client 1 via SQL pg_cancel_backend(pid) from client 2.
		cancelMsgs := c2.query(fmt.Sprintf(`SELECT pg_cancel_backend(%d)`, c1.pid))
		requireWireOK(t, cancelMsgs)

		// Drain client 1 until ReadyForQuery: must receive 57014 (not all 100k rows!).
		var frames int
		var sawCancelErr bool
		for {
			m := c1.recv()
			switch m.tag {
			case msgCopyData:
				frames++
			case msgErrorResponse:
				if code := errorFields(m.body)['C']; code == sqlstateQueryCanceled {
					sawCancelErr = true
				} else {
					t.Fatalf("unexpected error code %q: %s", code, formatError(m.body))
				}
			case msgReadyForQuery:
				goto done
			}
		}
	done:
		if !sawCancelErr {
			t.Fatalf("expected SQLSTATE 57014 ErrorResponse after pg_cancel_backend (saw %d CopyData frames)", frames)
		}
		if frames > 30 {
			t.Fatalf("saw %d CopyData frames before cancel took effect, want prompt abort", frames)
		}
		// Session remains usable after canceled COPY TO STDOUT.
		requireWireOK(t, c1.query(`SELECT 1`))
	})
}

type funcWriter func([]byte) (int, error)

func (f funcWriter) Write(p []byte) (int, error) { return f(p) }

type backendFunc func(context.Context, SessionIdentity) (BackendSession, error)

func (f backendFunc) NewSession(ctx context.Context, id SessionIdentity) (BackendSession, error) {
	return f(ctx, id)
}

func TestCatalogDiscoveryShapesLoadedWithVibeJSON(t *testing.T) {
	shapes := loadDiscoveryShapes()
	if len(shapes) == 0 {
		t.Fatal("discoveryShapes is empty")
	}
	for i, s := range shapes {
		if s.Name == "" || s.SQL == "" || len(s.Columns) == 0 || len(s.tokens) == 0 {
			t.Fatalf("shape[%d] incomplete: name=%q cols=%d tokens=%d", i, s.Name, len(s.Columns), len(s.tokens))
		}
	}
}

func BenchmarkCopyFromText(b *testing.B) {
	cmd := &copyCommand{format: copyFormatText, delimiter: '\t', nullStr: `\N`}
	cols := []sqldriver.ColumnInfo{
		{Types: sqlast.TypeString},
		{Types: sqlast.TypeString},
		{Types: sqlast.TypeInteger},
		{Types: sqlast.TypeNumber},
		{Types: sqlast.TypeBool},
	}
	line := []byte("user-000123\thello\\tworld\\nnext\t42\t99.95\tt")
	var p copyLineParser
	p.fields = make([]copyField, 0, len(cols))
	slots := make([]copyValueSlot, len(cols))
	args := make([]any, len(cols))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.parseLine(line, cmd, nil, nil); err != nil {
			b.Fatal(err)
		}
		for j, f := range p.fields {
			if f.isNull {
				args[j] = nil
				continue
			}
			v, err := convertCopyFieldSlot(f.data, cols[j], &slots[j])
			if err != nil {
				b.Fatal(err)
			}
			args[j] = v
		}
	}
}

func BenchmarkCopyFromCSV(b *testing.B) {
	cmd := &copyCommand{format: copyFormatCSV, delimiter: ',', quote: '"', escape: '"', nullStr: ""}
	cols := []sqldriver.ColumnInfo{
		{Types: sqlast.TypeString},
		{Types: sqlast.TypeString},
		{Types: sqlast.TypeInteger},
		{Types: sqlast.TypeNumber},
		{Types: sqlast.TypeBool},
	}
	line := []byte(`user-000123,"gamma, ""inc""",42,99.95,true`)
	var p copyLineParser
	p.fields = make([]copyField, 0, len(cols))
	slots := make([]copyValueSlot, len(cols))
	args := make([]any, len(cols))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.parseLine(line, cmd, nil, nil); err != nil {
			b.Fatal(err)
		}
		for j, f := range p.fields {
			if f.isNull {
				args[j] = nil
				continue
			}
			v, err := convertCopyFieldSlot(f.data, cols[j], &slots[j])
			if err != nil {
				b.Fatal(err)
			}
			args[j] = v
		}
	}
}

func BenchmarkCopyToText(b *testing.B) {
	db, err := sqldriver.Open(filepath.Join(b.TempDir(), "bench_copy_text.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	ctx := b.Context()
	rawSess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer rawSess.Close()
	sess := &embeddedSession{rawSess}
	for _, ddl := range []string{
		`CREATE TABLE t (id TEXT PRIMARY KEY, name TEXT, qty INTEGER, active BOOLEAN)`,
		`INSERT INTO t (id, name, qty, active) VALUES ('a', 'hello	world', 42, true)`,
	} {
		s, err := sess.Prepare(ctx, ddl)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := s.Exec(ctx, nil); err != nil {
			s.Close()
			b.Fatal(err)
		}
		s.Close()
	}
	stmt, err := sess.Prepare(ctx, `SELECT id, name, qty, active FROM t`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	var rows BackendRows
	if err := stmt.QueryInto(ctx, nil, &rows); err != nil {
		b.Fatal(err)
	}
	if !rows.Next() {
		b.Fatal("expected 1 row")
	}
	cells := []query.Cell{rows.Cell(0), rows.Cell(1), rows.Cell(2), rows.Cell(3)}
	defer rows.Close()

	cmd := &copyCommand{format: copyFormatText, delimiter: '\t', nullStr: `\N`}
	lineBuf := make([]byte, 0, 256)
	cellScratch := make([]byte, 0, 64)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lineBuf = lineBuf[:0]
		for j, cell := range cells {
			if j > 0 {
				lineBuf = append(lineBuf, cmd.delimiter)
			}
			lineBuf, cellScratch = appendCopyCell(lineBuf, cellScratch, cell, cmd)
		}
		lineBuf = append(lineBuf, '\n')
	}
}

func BenchmarkCopyToCSV(b *testing.B) {
	db, err := sqldriver.Open(filepath.Join(b.TempDir(), "bench_copy_csv.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	ctx := b.Context()
	rawSess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer rawSess.Close()
	sess := &embeddedSession{rawSess}
	for _, ddl := range []string{
		`CREATE TABLE t (id TEXT PRIMARY KEY, name TEXT, qty INTEGER, active BOOLEAN)`,
		`INSERT INTO t (id, name, qty, active) VALUES ('a', 'gamma, "inc"', 42, true)`,
	} {
		s, err := sess.Prepare(ctx, ddl)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := s.Exec(ctx, nil); err != nil {
			s.Close()
			b.Fatal(err)
		}
		s.Close()
	}
	stmt, err := sess.Prepare(ctx, `SELECT id, name, qty, active FROM t`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	var rows BackendRows
	if err := stmt.QueryInto(ctx, nil, &rows); err != nil {
		b.Fatal(err)
	}
	if !rows.Next() {
		b.Fatal("expected 1 row")
	}
	cells := []query.Cell{rows.Cell(0), rows.Cell(1), rows.Cell(2), rows.Cell(3)}
	defer rows.Close()

	cmd := &copyCommand{format: copyFormatCSV, delimiter: ',', quote: '"', escape: '"', nullStr: ""}
	lineBuf := make([]byte, 0, 256)
	cellScratch := make([]byte, 0, 64)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lineBuf = lineBuf[:0]
		for j, cell := range cells {
			if j > 0 {
				lineBuf = append(lineBuf, cmd.delimiter)
			}
			lineBuf, cellScratch = appendCopyCell(lineBuf, cellScratch, cell, cmd)
		}
		lineBuf = append(lineBuf, '\n')
	}
}

func TestCopyFromJobCancelAndProgress(t *testing.T) {
	server := newTestServer(t, Options{})
	c := dial(t, server)
	c.startup(map[string]string{"user": "alice", "database": "appdb"})
	inspector := dial(t, server)
	inspector.startup(map[string]string{"user": "alice", "database": "appdb"})
	commandTagOf(t, c.query("CREATE TABLE import_rows (id TEXT PRIMARY KEY, score INTEGER)"))
	begin := func() {
		c.send(msgQuery, append([]byte("COPY import_rows (id,score) FROM STDIN WITH (FORMAT csv)"), 0))
		if m := c.recv(); m.tag != msgCopyInResponse {
			t.Fatalf("copy start: %s", m.body)
		}
		c.send(msgCopyData, []byte("a,1\nb,2\n"))
	}
	begin()
	rows := rowsOf(t, inspector.query("SELECT id, state FROM vibedb_jobs WHERE kind = 'import'"))
	if len(rows) != 1 || string(rows[0][1]) != "running" {
		t.Fatalf("active jobs=%s", rows)
	}
	cancel := rowsOf(t, inspector.query("SELECT vibedb_cancel_job("+string(rows[0][0])+")"))
	if len(cancel) != 1 || string(cancel[0][0]) != "t" {
		t.Fatalf("cancel=%s", cancel)
	}
	c.send(msgCopyDone, nil)
	c.until(msgReadyForQuery)
	if rows := rowsOf(t, inspector.query("SELECT id FROM import_rows")); len(rows) != 0 {
		t.Fatalf("cancel leaked rows %s", rows)
	}
	begin()
	c.send(msgCopyDone, nil)
	if tag := copyCommandTag(t, c.until(msgReadyForQuery)); tag != "COPY 2" {
		t.Fatalf("retry=%s", tag)
	}
	rows = rowsOf(t, inspector.query("SELECT state, progress FROM vibedb_jobs WHERE kind = 'import' ORDER BY state"))
	if len(rows) != 2 || string(rows[0][0]) != "cancelled" || string(rows[1][0]) != "succeeded" || string(rows[1][1]) != "2" {
		t.Fatalf("history=%s", rows)
	}
}

func TestCopyFromStdinMemoryAndTempBulk(t *testing.T) {
	t.Run("memory_db", func(t *testing.T) {
		session := sqldriver.NewMemorySession()
		srv, err := NewServerWithBackend(NewSessionBackend(
			func(context.Context, SessionIdentity) (*sqldriver.Session, error) { return session, nil }),
			Options{Database: "test", Auth: Trust()},
		)
		if err != nil {
			t.Fatal(err)
		}
		defer srv.Close()
		c := dial(t, srv)
		c.startup(map[string]string{"user": "postgres", "database": "test"})

		for _, m := range c.query(`CREATE TABLE mem_items (id BIGINT PRIMARY KEY, tag TEXT NOT NULL)`) {
			if m.tag == msgErrorResponse {
				t.Fatalf("CREATE TABLE failed: %s", m.body)
			}
		}
		// Successful COPY on OpenMemory.
		c.send(msgQuery, append([]byte(`COPY mem_items (id, tag) FROM STDIN`), 0))
		if m := c.recv(); m.tag != msgCopyInResponse {
			t.Fatalf("expected CopyInResponse, got %q: %s", m.tag, m.body)
		}
		c.send(msgCopyData, []byte("1\talpha\n2\tbeta\n"))
		c.send(msgCopyDone, nil)
		if tag := copyCommandTag(t, c.until(msgReadyForQuery)); tag != "COPY 2" {
			t.Fatalf("COPY tag = %q, want COPY 2", tag)
		}
		// Failing COPY rolls back atomically (no partial prefix left behind).
		c.send(msgQuery, append([]byte(`COPY mem_items (id, tag) FROM STDIN`), 0))
		if m := c.recv(); m.tag != msgCopyInResponse {
			t.Fatalf("expected CopyInResponse, got %q: %s", m.tag, m.body)
		}
		c.send(msgCopyData, []byte("3\tgamma\n2\tdup\n"))
		c.send(msgCopyDone, nil)
		errMsgs := c.until(msgReadyForQuery)
		sawErr := false
		for _, m := range errMsgs {
			if m.tag == msgErrorResponse {
				sawErr = true
			}
		}
		if !sawErr {
			t.Fatalf("expected ErrorResponse on duplicate PK, got %v", errMsgs)
		}
		rows := rowsOf(t, c.query(`SELECT COUNT(*) FROM mem_items`))
		if len(rows) != 1 || string(rows[0][0]) != "2" {
			t.Fatalf("after failed COPY count = %s, want 2", rows)
		}
	})

	t.Run("durable_pg_temp", func(t *testing.T) {
		db, err := sqldriver.Open(filepath.Join(t.TempDir(), "temp_copy.vdb"))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		srv, err := NewServer(db, Options{Database: "test", Auth: Trust()})
		if err != nil {
			t.Fatal(err)
		}
		defer srv.Close()
		c := dial(t, srv)
		c.startup(map[string]string{"user": "postgres", "database": "test"})

		for _, m := range c.query(`CREATE TEMP TABLE tmp_items (id BIGINT PRIMARY KEY, tag TEXT NOT NULL)`) {
			if m.tag == msgErrorResponse {
				t.Fatalf("CREATE TEMP TABLE failed: %s", m.body)
			}
		}
		c.send(msgQuery, append([]byte(`COPY pg_temp.tmp_items (id, tag) FROM STDIN`), 0))
		if m := c.recv(); m.tag != msgCopyInResponse {
			t.Fatalf("expected CopyInResponse, got %q: %s", m.tag, m.body)
		}
		c.send(msgCopyData, []byte("1\talpha\n2\tbeta\n3\tgamma\n"))
		c.send(msgCopyDone, nil)
		if tag := copyCommandTag(t, c.until(msgReadyForQuery)); tag != "COPY 3" {
			t.Fatalf("COPY tag = %q, want COPY 3", tag)
		}
		rows := rowsOf(t, c.query(`SELECT COUNT(*) FROM pg_temp.tmp_items`))
		if len(rows) != 1 || string(rows[0][0]) != "3" {
			t.Fatalf("pg_temp count = %s, want 3", rows)
		}
	})
}

func TestCopyFromBinaryChunkRollback(t *testing.T) {
	c := connect(t)
	requireWireOK(t, c.query(`CREATE TABLE chunks (id BIGINT PRIMARY KEY)`))
	requireWireOK(t, c.query(`SET vibedb.copy_chunk_rows = 2`))
	c.send(msgQuery, append([]byte(`COPY chunks (id) FROM STDIN (FORMAT BINARY)`), 0))
	if msg := c.recv(); msg.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q: %s", msg.tag, msg.body)
	}

	// Both INSERTs have run by the time CopyFail arrives. Only the first
	// chunk, committed when the third row arrived, should survive.
	data := appendCopyBinaryHeader(nil)
	for id := uint64(1); id <= 4; id++ {
		data = binary.BigEndian.AppendUint16(data, 1)
		data = binary.BigEndian.AppendUint32(data, 8)
		data = binary.BigEndian.AppendUint64(data, id)
	}
	c.send(msgCopyData, data[:7])
	c.send(msgCopyData, nil)
	c.send(msgFlush, nil)
	c.send(msgSync, nil)
	c.send(msgCopyData, appendCopyBinaryTrailer(data[7:]))
	c.send(msgCopyFail, []byte("client aborted\x00"))
	expectError(t, c.until(msgReadyForQuery), sqlstateQueryCanceled)
	rows := rowsOf(t, c.query(`SELECT id FROM chunks ORDER BY id`))
	if len(rows) != 2 || string(rows[0][0]) != "1" || string(rows[1][0]) != "2" {
		t.Fatalf("committed rows = %q, want 1 and 2", rows)
	}
}

func TestCopySyntaxErrorPreservesPosition(t *testing.T) {
	c := connect(t)
	msgs := c.query(`copy (select * from test1) from stdin;`)
	fields := errorFields(find(t, msgs, msgErrorResponse).body)
	if fields['C'] != sqlstateSyntaxError {
		t.Fatalf("SQLSTATE = %q, want %q", fields['C'], sqlstateSyntaxError)
	}
	if fields['P'] != "28" {
		t.Fatalf("Position = %q, want \"28\" (fields: %v)", fields['P'], fields)
	}
}
