//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"strings"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func hasPGErrorFrame(wire []byte) bool {
	for i := 0; i+5 <= len(wire); {
		tag := wire[i]
		n := int(binary.BigEndian.Uint32(wire[i+1 : i+5]))
		if n < 4 || i+1+n > len(wire) {
			return false
		}
		if tag == msgErrorResponse {
			return true
		}
		i += 1 + n
	}
	return false
}

func unnamedFramesBinary(query string, oids []int32, formats []int16, rawParams [][]byte) []byte {
	body := append([]byte{0}, query...)
	body = binary.BigEndian.AppendUint16(append(body, 0), uint16(len(oids)))
	for _, oid := range oids {
		body = binary.BigEndian.AppendUint32(body, uint32(oid))
	}
	bind := []byte{0, 0} // portal "", stmt ""
	bind = binary.BigEndian.AppendUint16(bind, uint16(len(formats)))
	for _, f := range formats {
		bind = binary.BigEndian.AppendUint16(bind, uint16(f))
	}
	bind = binary.BigEndian.AppendUint16(bind, uint16(len(rawParams)))
	for _, p := range rawParams {
		if p == nil {
			bind = binary.BigEndian.AppendUint32(bind, 0xffffffff)
		} else {
			bind = append(binary.BigEndian.AppendUint32(bind, uint32(len(p))), p...)
		}
	}
	out := appendPGMsg(nil, msgParse, body)
	out = appendPGMsg(out, msgBind, append(bind, 0, 0))
	out = appendPGMsg(out, msgDescribe, []byte{targetPortal, 0})
	out = appendPGMsg(out, msgExecute, []byte{0, 0, 0, 0, 0})
	return appendPGMsg(out, msgSync, nil)
}

func TestRound5WireMetaDoesNotPoisonAndPreservesParamOIDs(t *testing.T) {
	_, srv := setupHighDistinctPGWireDB(t)
	s, conn := newFusedTestSession(t, srv, true)

	const q = "SELECT id, balance FROM accounts WHERE id = $1"

	// (a) Invalid Parse declaring oidBool for BIGINT PK returns 42804 and must
	// not poison Server.wireMeta for a subsequent pipelined Parse+Bind+Execute+Sync.
	badFrames := unnamedFrames(q, []int32{oidBool}, "true")
	badOut := runSessionBytes(t, s, conn, badFrames)
	if !bytes.Contains(badOut, []byte(sqlstateDatatypeMismatch)) && !bytes.Contains(badOut, []byte(sqlstateUndefinedFunction)) {
		t.Fatalf("expected 42804 or 42883 for oidBool on BIGINT PK, got %q", badOut)
	}
	badMeta := srv.wireMeta.get(s.database, s.publishedCatalogEpoch(), s.typedResults, false, q, []int32{oidBool})
	if badMeta != nil {
		t.Fatalf("invalid Parse poisoned wireMeta cache: %+v", badMeta)
	}
	goodFrames := unnamedFrames(q, nil, "1")
	goodOut := runSessionBytes(t, s, conn, goodFrames)
	if !bytes.Contains(goodOut, []byte("SELECT 1")) || hasPGErrorFrame(goodOut) {
		t.Fatalf("subsequent valid query failed after rejected Parse: %q", goodOut)
	}

	// (b) Valid typed Parse declaring oidInt4 must preserve meta.paramOIDs on L2
	// wireMeta hit across Describe, binary int4 fast path, and text overflow -> 22003.
	int4Warm := unnamedFrames(q, []int32{oidInt4}, "2")
	warmOut := runSessionBytes(t, s, conn, int4Warm)
	if !bytes.Contains(warmOut, []byte("SELECT 1")) || hasPGErrorFrame(warmOut) {
		t.Fatalf("warmup oidInt4 failed: %q", warmOut)
	}
	cached := srv.wireMeta.get(s.database, s.publishedCatalogEpoch(), s.typedResults, false, q, []int32{oidInt4})
	if cached == nil {
		t.Fatal("expected cached wireMeta for oidInt4 query")
	}
	if len(cached.paramOIDs) != 1 || cached.paramOIDs[0] != oidInt4 {
		t.Fatalf("cached.paramOIDs = %v, want [%d]", cached.paramOIDs, oidInt4)
	}

	// Fresh session: verify Describe, binary int4 inline path, and text overflow -> 22003.
	s2, conn2 := newFusedTestSession(t, srv, true)

	// Binary int4 fast path (id = 3).
	var b3 [4]byte
	binary.BigEndian.PutUint32(b3[:], 3)
	binFrames := unnamedFramesBinary(q, []int32{oidInt4}, []int16{formatBinary}, [][]byte{b3[:]})
	var scratch [512]byte
	out, pos := s2.drainInlineFrames(binFrames, scratch[:0])
	if pos != len(binFrames) || !bytes.Contains(out, []byte("30")) || !bytes.Contains(out, []byte("SELECT 1")) {
		t.Fatalf("inline binary int4 BES failed: pos=%d/%d out=%q", pos, len(binFrames), out)
	}

	// Standalone Describe(S, "") reports declared oidInt4.
	descMsg := appendPGMsg(nil, msgDescribe, []byte{targetStatement, 0})
	descMsg = appendPGMsg(descMsg, msgSync, nil)
	descOut := runSessionBytes(t, s2, conn2, descMsg)
	if !bytes.Contains(descOut, []byte{msgParameterDesc}) {
		t.Fatalf("Describe missing ParameterDescription: %q", descOut)
	}
	// Find ParameterDescription frame and assert OID == oidInt4.
	pIdx := bytes.IndexByte(descOut, msgParameterDesc)
	if pIdx < 0 || pIdx+11 > len(descOut) {
		t.Fatalf("malformed ParameterDescription: %q", descOut)
	}
	gotOID := int32(binary.BigEndian.Uint32(descOut[pIdx+7 : pIdx+11]))
	if gotOID != oidInt4 {
		t.Fatalf("Describe param OID = %d, want %d", gotOID, oidInt4)
	}

	// Text overflow "9999999999" with declared oidInt4 must decline inline and return 22003.
	ovfFrames := unnamedFrames(q, []int32{oidInt4}, "9999999999")
	if _, ovfPos, handled := s2.tryInlineSharedParseBindExec(ovfFrames, scratch[:0]); handled || ovfPos != 0 {
		t.Fatalf("expected inline decline for oidInt4 overflow, got handled=%v pos=%d", handled, ovfPos)
	}
	ovfOut := runSessionBytes(t, s2, conn2, ovfFrames)
	if !bytes.Contains(ovfOut, []byte(sqlstateNumericValueOutOfRange)) {
		t.Fatalf("expected 22003 for oidInt4 text overflow, got %q", ovfOut)
	}
}

func TestRound5InlineSharedStrictIntAndClearsWireParams(t *testing.T) {
	db, srv := setupHighDistinctPGWireDB(t)
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	if _, err := sess.Exec(ctx, `CREATE TABLE i4_items (id INT PRIMARY KEY, val BIGINT) USING columnar`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO i4_items (id, val) VALUES (1, 100)`); err != nil {
		t.Fatal(err)
	}

	s, conn := newFusedTestSession(t, srv, true)
	const q = "SELECT id, val FROM i4_items WHERE id = $1"
	warm := unnamedFrames(q, nil, "1")
	if out := runSessionBytes(t, s, conn, warm); !bytes.Contains(out, []byte("SELECT 1")) {
		t.Fatalf("warmup failed: %q", out)
	}

	// Fresh session exercises tryInlineSharedParseBindExec with declaredOID == 0.
	s2, conn2 := newFusedTestSession(t, srv, true)
	var scratch [512]byte

	// (a) Out-of-range text int4 with declaredOID == 0 declines to full fallback -> 22003.
	ovf := unnamedFrames(q, nil, "9999999999")
	if _, _, handled := s2.tryInlineSharedParseBindExec(ovf, scratch[:0]); handled {
		t.Fatal("expected inline decline for out-of-range int4 with declaredOID=0")
	}
	ovfOut := runSessionBytes(t, s2, conn2, ovf)
	if !bytes.Contains(ovfOut, []byte(sqlstateNumericValueOutOfRange)) {
		t.Fatalf("expected 22003 for int4 overflow with declaredOID=0, got %q", ovfOut)
	}

	// (b) Mismatched binary length for inferred oidInt4 and binary param with no
	// declared or inferred OID must both decline inline.
	var b2 [2]byte
	binary.BigEndian.PutUint16(b2[:], 1)
	binWrongLen := unnamedFramesBinary(q, nil, []int16{formatBinary}, [][]byte{b2[:]})
	if _, _, handled := s2.tryInlineSharedParseBindExec(binWrongLen, scratch[:0]); handled {
		t.Fatal("expected inline decline for 2-byte binary param against inferred oidInt4")
	}
	const qAcct = "SELECT id, balance FROM accounts WHERE id = $1"
	if out := runSessionBytes(t, s, conn, unnamedFrames(qAcct, nil, "1")); !bytes.Contains(out, []byte("SELECT 1")) {
		t.Fatalf("accounts warmup failed: %q", out)
	}
	var b4 [4]byte
	binary.BigEndian.PutUint32(b4[:], 1)
	binUntyped := unnamedFramesBinary(qAcct, nil, []int16{formatBinary}, [][]byte{b4[:]})
	if _, _, handled := s2.tryInlineSharedParseBindExec(binUntyped, scratch[:0]); handled {
		t.Fatal("expected inline decline for binary param with declaredOID=0 and no inferred OID")
	}

	// (c) !allInt fallback path must clear s.fusedFlusher.wireParams so borrowed
	// bindBody slices are never retained.
	const qc = "SELECT val FROM comp_items WHERE tenant = $1 AND u1 = $2 AND u2 = $3"
	u1 := "00000000-0000-4000-8000-000000000001"
	u2 := "11111111-1111-4000-8000-000000000001"
	compFrames := unnamedFrames(qc, nil, "1", u1, u2)
	if out := runSessionBytes(t, s, conn, compFrames); !bytes.Contains(out, []byte("val-1")) {
		t.Fatalf("comp warmup failed: %q", out)
	}
	if out, pos, handled := s2.tryInlineSharedParseBindExec(compFrames, scratch[:0]); !handled || pos != len(compFrames) || !bytes.Contains(out, []byte("val-1")) {
		t.Fatalf("comp inline failed: handled=%v pos=%d/%d out=%q", handled, pos, len(compFrames), out)
	}
	for i := range sqldriver.DirectWireMaxParams {
		if s2.fusedFlusher.wireParams[i].Raw != nil {
			t.Fatalf("wireParams[%d].Raw was retained after inline fallback", i)
		}
	}
}

func TestRound5SavepointCaseFoldingAndQuoting(t *testing.T) {
	c := connectSQLCatalog(t)
	requireWireOK(t, c.query(`CREATE TABLE docs (id STRING PRIMARY KEY)`))

	// Unquoted folds ASCII letters to lowercase.
	assertReadyStatus(t, requireQueryReady(t, c, `BEGIN`), statusInTx)
	assertReadyStatus(t, requireQueryReady(t, c, `SAVEPOINT Sp1`), statusInTx)
	assertReadyStatus(t, requireQueryReady(t, c, `ROLLBACK TO sp1`), statusInTx)
	assertReadyStatus(t, requireQueryReady(t, c, `RELEASE SP1`), statusInTx)

	// Quoted preserves case: "Sp1" does NOT match unquoted sp1.
	assertReadyStatus(t, requireQueryReady(t, c, `SAVEPOINT "Sp1"`), statusInTx)
	miss := c.query(`ROLLBACK TO sp1`)
	if !has(miss, msgErrorResponse) {
		t.Fatalf("expected ROLLBACK TO sp1 to fail for quoted \"Sp1\", got %v", miss)
	}
	assertReadyStatus(t, requireQueryReady(t, c, `ROLLBACK TO "Sp1"`), statusInTx)
	assertReadyStatus(t, requireQueryReady(t, c, `RELEASE "Sp1"`), statusInTx)

	// Escaped quote inside double-quoted savepoint name.
	assertReadyStatus(t, requireQueryReady(t, c, `SAVEPOINT "a""b"`), statusInTx)
	assertReadyStatus(t, requireQueryReady(t, c, `RELEASE "a""b"`), statusInTx)

	// Empty quoted savepoint name rejected.
	empty := c.query(`SAVEPOINT ""`)
	if !has(empty, msgErrorResponse) {
		t.Fatalf("expected SAVEPOINT \"\" to fail, got %v", empty)
	}
	assertReadyStatus(t, c.query(`ROLLBACK`), statusIdle)
}

func TestRound5SavepointNotifyCaseSensitivity(t *testing.T) {
	c := connectSQLCatalog(t)
	assertReadyStatus(t, requireQueryReady(t, c, `BEGIN`), statusInTx)
	assertReadyStatus(t, requireQueryReady(t, c, `SAVEPOINT "Sp1"`), statusInTx)
	assertReadyStatus(t, requireQueryReady(t, c, `NOTIFY chan_a, 'keep'`), statusInTx)
	// Unquoted sp1 must not match quoted "Sp1".
	miss := c.query(`ROLLBACK TO sp1`)
	if !has(miss, msgErrorResponse) {
		t.Fatalf("expected ROLLBACK TO sp1 to miss quoted \"Sp1\"")
	}
	assertReadyStatus(t, requireQueryReady(t, c, `ROLLBACK TO "Sp1"`), statusInTx)
	assertReadyStatus(t, requireQueryReady(t, c, `COMMIT`), statusIdle)
}

func TestRound5NotifyValidatesChannelWithPayload(t *testing.T) {
	longCh := strings.Repeat("c", 64)
	if _, err := parseNotifyCancelable("NOTIFY "+longCh+", 'hello'", nil); err == nil {
		t.Fatal("expected error for 64-byte channel on NOTIFY with payload")
	}
	if _, err := parseNotifyCancelable("NOTIFY "+longCh, nil); err == nil {
		t.Fatal("expected error for 64-byte channel on NOTIFY without payload")
	}
	if _, err := parseNotifyCancelable("NOTIFY valid_ch, 'hello'", nil); err != nil {
		t.Fatalf("expected valid NOTIFY to succeed, got %v", err)
	}
}
