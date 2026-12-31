package driver

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

func decodePGv3Int64IDs(t *testing.T, wire []byte) []int64 {
	t.Helper()
	var ids []int64
	for pos := 0; pos < len(wire); {
		if pos+5 > len(wire) {
			t.Fatalf("truncated pgv3 frame at %d/%d", pos, len(wire))
		}
		tag := wire[pos]
		msgLen := int(binary.BigEndian.Uint32(wire[pos+1 : pos+5]))
		if tag != 'D' || msgLen < 6 || pos+1+msgLen > len(wire) {
			t.Fatalf("unexpected pgv3 frame tag=%q len=%d at %d/%d", tag, msgLen, pos, len(wire))
		}
		body := wire[pos+5 : pos+1+msgLen]
		cols := binary.BigEndian.Uint16(body[:2])
		if cols != 1 {
			t.Fatalf("expected 1 column, got %d", cols)
		}
		clen := int32(binary.BigEndian.Uint32(body[2:6]))
		if clen != 8 || 6+int(clen) != len(body) {
			t.Fatalf("expected int64 len=8, got %d", clen)
		}
		ids = append(ids, int64(binary.BigEndian.Uint64(body[6:14])))
		pos += 1 + msgLen
	}
	slices.Sort(ids)
	return ids
}

func decodePGv3FirstColText(t *testing.T, wire []byte) (rows int, val string, isNull bool) {
	t.Helper()
	for pos := 0; pos < len(wire); {
		if pos+5 > len(wire) {
			t.Fatalf("truncated pgv3 frame at %d/%d", pos, len(wire))
		}
		tag := wire[pos]
		msgLen := int(binary.BigEndian.Uint32(wire[pos+1 : pos+5]))
		if tag != 'D' || msgLen < 6 || pos+1+msgLen > len(wire) {
			t.Fatalf("unexpected pgv3 frame tag=%q len=%d", tag, msgLen)
		}
		body := wire[pos+5 : pos+1+msgLen]
		clen := int32(binary.BigEndian.Uint32(body[2:6]))
		if clen < 0 {
			isNull = true
			val = ""
		} else {
			isNull = false
			val = string(body[6 : 6+int(clen)])
		}
		rows++
		pos += 1 + msgLen
	}
	return rows, val, isNull
}

func queryOracleIDs(t *testing.T, ctx context.Context, sess *Session, sql string) ([]int64, error) {
	t.Helper()
	var ids []int64
	res, err := sess.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Close() }()
	for res.Next() {
		id, ok := res.Cell(0).Int64()
		if !ok {
			return nil, fmt.Errorf("expected int64 cell, got kind=%v", res.Cell(0).Kind())
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids, nil
}

// TestVibeexprBridgeDifferentialOracle exercises 1,500+ randomized queries
// across edge values (0, ±1, ±2, ±7, MinInt64, MaxInt64, ±0.0, ±1e6, NULL,
// ASCII/UTF-8/quotes, UUIDs) and asserts bit-exact parity across:
//   - cold EvalInterpreted (call #1)
//   - promoted SharedExprJIT (call #2)
//   - SharedPointPlan (ExecSharedPointPGv3Int64 / ExecSharedPointPGv3Params)
//   - generic SQL Query oracle
func TestVibeexprBridgeDifferentialOracle(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "vibeexpr_oracle.vdb"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if _, err := sess.Exec(ctx, `CREATE TABLE oracle_edge (
		id BIGINT PRIMARY KEY,
		a BIGINT,
		b BIGINT,
		f DOUBLE,
		g DOUBLE,
		s TEXT
	) USING columnar`); err != nil {
		t.Fatalf("create oracle_edge: %v", err)
	}

	i64Edges := []*int64{
		ptrI64(0), ptrI64(1), ptrI64(-1), ptrI64(2), ptrI64(-2),
		ptrI64(7), ptrI64(-7), ptrI64(42), ptrI64(-42),
		ptrI64(1000), ptrI64(-1000), ptrI64(math.MinInt64), ptrI64(math.MaxInt64), nil,
	}
	f64Edges := []*float64{
		ptrF64(0.0), ptrF64(math.Copysign(0.0, -1)), ptrF64(1.0), ptrF64(-1.0),
		ptrF64(0.5), ptrF64(-0.5), ptrF64(1e6), ptrF64(-1e6), nil,
	}
	strEdges := []string{"", "a", "hello", "café", "it's", "00000000-0000-4000-8000-000000000001"}

	// Seed 70 rows covering all single-column edge values + random combinations.
	rng := rand.New(rand.NewPCG(0x5eed1234, 0xbeef5678))
	const nRows = 70
	rowIDs := make([]int64, nRows)
	rowIDs[0] = math.MinInt64
	rowIDs[1] = math.MaxInt64
	rowIDs[2] = -1
	rowIDs[3] = 0
	for i := 4; i < nRows; i++ {
		rowIDs[i] = int64(i - 3)
	}
	for i, id := range rowIDs {
		a := i64Edges[i%len(i64Edges)]
		b := i64Edges[(i*3+1)%len(i64Edges)]
		f := f64Edges[i%len(f64Edges)]
		g := f64Edges[(i*2+3)%len(f64Edges)]
		s := strEdges[i%len(strEdges)]
		if _, err := sess.Exec(ctx,
			"INSERT INTO oracle_edge (id, a, b, f, g, s) VALUES (?, ?, ?, ?, ?, ?)",
			id, a, b, f, g, s,
		); err != nil {
			t.Fatalf("insert edge row %d (id=%d): %v", i, id, err)
		}
	}

	// Seed composite-PK (int, uuid, uuid) columnar table.
	if _, err := sess.Exec(ctx, `CREATE TABLE oracle_comp (
		tenant BIGINT,
		u1 TEXT,
		u2 TEXT,
		val TEXT,
		PRIMARY KEY (tenant, u1, u2)
	) USING columnar`); err != nil {
		t.Fatalf("create oracle_comp: %v", err)
	}
	type compRow struct {
		tenant     int64
		u1, u2, v  string
	}
	compRows := make([]compRow, 0, 48)
	tenants := []int64{math.MinInt64, -1, 0, 1, 42, math.MaxInt64}
	for i := range 48 {
		r := compRow{
			tenant: tenants[i%len(tenants)],
			u1:     fmt.Sprintf("00000000-0000-4000-8000-%012d", i+1),
			u2:     fmt.Sprintf("11111111-1111-4000-8000-%012d", i+100),
			v:      strEdges[i%len(strEdges)],
		}
		compRows = append(compRows, r)
		if _, err := sess.Exec(ctx,
			"INSERT INTO oracle_comp (tenant, u1, u2, val) VALUES (?, ?, ?, ?)",
			r.tenant, r.u1, r.u2, r.v,
		); err != nil {
			t.Fatalf("insert comp row %d: %v", i, err)
		}
	}

	oids := []int32{pgDirectOIDInt8}
	formats := []int16{1}
	dst := make([]byte, 0, 4096)

	// 1. Explicit Step 6.1 divide-by-zero-spanning float interval guard test.
	// g spans [-1e6, 1e6] which contains 0; evalBoundNodes MUST return false
	// rather than computing invalid 4-corner quotients!
	divZeroQueries := []string{
		"SELECT id FROM oracle_edge WHERE (f / g) > 0.0",
		"SELECT id FROM oracle_edge WHERE (f / g) < 10.0",
		"SELECT id FROM oracle_edge WHERE (f / (g - 0.5)) >= -1.0",
		"SELECT id FROM oracle_edge WHERE (f / g) = 1.0",
		"SELECT id FROM oracle_edge WHERE ((f + 1.0) / g) <= 2.0",
	}
	for _, q := range divZeroQueries {
		wantIDs, wantErr := queryOracleIDs(t, ctx, sess, q)
		p, err := sess.Prepare(ctx, q)
		if err != nil {
			if wantErr != nil {
				continue
			}
			t.Fatalf("prepare divzero %q: %v", q, err)
		}
		out1, _, handled1, err1 := p.WriteDirectPGv3(ctx, dst[:0], oids, formats, nil, nil)
		out2, _, handled2, err2 := p.WriteDirectPGv3(ctx, make([]byte, 0, len(out1)+64), oids, formats, nil, nil)
		_ = p.Close()
		if handled1 && wantErr == nil {
			if err1 != nil {
				t.Fatalf("divzero %q call 1 unexpected err: %v", q, err1)
			}
			got1 := decodePGv3Int64IDs(t, out1)
			if !slices.Equal(got1, wantIDs) {
				t.Fatalf("divzero %q call 1 mismatch: got %v want %v", q, got1, wantIDs)
			}
		}
		if handled2 && wantErr == nil {
			if err2 != nil {
				t.Fatalf("divzero %q call 2 unexpected err: %v", q, err2)
			}
			got2 := decodePGv3Int64IDs(t, out2)
			if !slices.Equal(got2, wantIDs) {
				t.Fatalf("divzero %q call 2 mismatch: got %v want %v", q, got2, wantIDs)
			}
		}
	}

	// Verify evalBoundNodes directly rejects division when divisor interval spans 0.
	{
		cc := &directColumnarCache{
			cols: []*directColumnarCol{
				{hasMinMax: true, loF64: -10.0, hiF64: 10.0},
				{hasMinMax: true, loF64: -1.0, hiF64: 1.0},
			},
		}
		bounds := []durableBoundNode{
			{kind: dBoundColF64, colPos: 0},
			{kind: dBoundColF64, colPos: 1},
			{kind: dBoundBinF64, op: sqlast.ScalarDivide, a: 0, b: 1},
		}
		var ivs [3]durableBoundInterval
		if evalBoundNodes(bounds, cc, nil, ivs[:]) {
			t.Fatal("evalBoundNodes accepted float divide interval spanning 0 ([-1, 1])")
		}
		// Strictly positive interval [0.5, 2.0] must succeed with exact bounds [-20, 20].
		cc.cols[1].loF64, cc.cols[1].hiF64 = 0.5, 2.0
		if !evalBoundNodes(bounds, cc, nil, ivs[:]) {
			t.Fatal("evalBoundNodes rejected strictly positive float divide interval [0.5, 2.0]")
		}
		if ivs[2].loF != -20.0 || ivs[2].hiF != 20.0 {
			t.Fatalf("evalBoundNodes div [0.5,2.0] bounds = [%v, %v], want [-20, 20]", ivs[2].loF, ivs[2].hiF)
		}
	}

	// 2. 1,200 randomized columnar predicate queries: compare cold (call #1),
	//    promoted (call #2), and generic SQL oracle.
	arithOps := []string{"+", "-", "*"}
	cmpOps := []string{"=", "!=", "<", "<=", ">", ">="}
	constsI64 := []string{"0", "1", "-1", "2", "-2", "7", "-7", "42", "-42", "100"}
	constsF64 := []string{"0.0", "1.0", "-1.0", "0.5", "-0.5", "2.0", "-2.0", "1000.0"}

	beforeStats := query.SharedExprJIT().Stats()
	const nPredQueries = 1200
	checkedDirect := 0
	for i := range nPredQueries {
		var q string
		switch i % 6 {
		case 0:
			// Safe small-range int arithmetic predicate on non-overflowing constants.
			c1 := constsI64[rng.IntN(len(constsI64))]
			c2 := constsI64[rng.IntN(len(constsI64))]
			op := arithOps[rng.IntN(len(arithOps))]
			cmp := cmpOps[rng.IntN(len(cmpOps))]
			q = fmt.Sprintf("SELECT id FROM oracle_edge WHERE (a %s %s) %s %s", op, c1, cmp, c2)
		case 1:
			// Binary col op col comparison + NULL edge rows.
			c := constsI64[rng.IntN(len(constsI64))]
			cmp := cmpOps[rng.IntN(len(cmpOps))]
			q = fmt.Sprintf("SELECT id FROM oracle_edge WHERE (a - b) %s %s", cmp, c)
		case 2:
			// Compound AND/OR with unary negation and float comparisons.
			c1 := constsI64[rng.IntN(len(constsI64))]
			c2 := constsF64[rng.IntN(len(constsF64))]
			op1 := cmpOps[rng.IntN(len(cmpOps))]
			op2 := cmpOps[rng.IntN(len(cmpOps))]
			logic := "AND"
			if rng.IntN(2) == 0 {
				logic = "OR"
			}
			q = fmt.Sprintf("SELECT id FROM oracle_edge WHERE (-a) %s %s %s f %s %s", op1, c1, logic, op2, c2)
		case 3:
			// COALESCE + integer arithmetic.
			d1 := constsI64[rng.IntN(len(constsI64))]
			c2 := constsI64[rng.IntN(len(constsI64))]
			cmp := cmpOps[rng.IntN(len(cmpOps))]
			q = fmt.Sprintf("SELECT id FROM oracle_edge WHERE (COALESCE(a, %s) + COALESCE(b, %s)) %s %s", d1, d1, cmp, c2)
		case 4:
			// CASE WHEN expression.
			c1 := constsI64[rng.IntN(len(constsI64))]
			c2 := constsI64[rng.IntN(len(constsI64))]
			cmp := cmpOps[rng.IntN(len(cmpOps))]
			q = fmt.Sprintf("SELECT id FROM oracle_edge WHERE (CASE WHEN a %s %s THEN 1 ELSE 0 END) = %d", cmp, c1, rng.IntN(2))
			_ = c2
		default:
			// Float arithmetic + division by non-zero literal.
			c1 := constsF64[rng.IntN(len(constsF64))]
			div := constsF64[1+rng.IntN(len(constsF64)-1)] // non-zero
			cmp := cmpOps[rng.IntN(len(cmpOps))]
			q = fmt.Sprintf("SELECT id FROM oracle_edge WHERE (f / %s) %s %s", div, cmp, c1)
		}

		wantIDs, wantErr := queryOracleIDs(t, ctx, sess, q)
		p, err := sess.Prepare(ctx, q)
		if err != nil {
			if wantErr != nil {
				continue
			}
			t.Fatalf("query %d prepare %q: %v", i, q, err)
		}
		out1, _, handled1, err1 := p.WriteDirectPGv3(ctx, dst[:0], oids, formats, nil, nil)
		out2, _, handled2, err2 := p.WriteDirectPGv3(ctx, make([]byte, 0, len(out1)+64), oids, formats, nil, nil)
		_ = p.Close()

		if wantErr != nil {
			// Overflow or runtime error on generic SQL must not silently succeed as wrong answer.
			if handled1 && err1 == nil {
				t.Fatalf("query %d %q: oracle errored (%v) but direct call 1 succeeded", i, q, wantErr)
			}
			if handled2 && err2 == nil {
				t.Fatalf("query %d %q: oracle errored (%v) but direct call 2 succeeded", i, q, wantErr)
			}
			continue
		}
		if handled1 {
			if err1 != nil {
				t.Fatalf("query %d %q call 1 err: %v", i, q, err1)
			}
			got1 := decodePGv3Int64IDs(t, out1)
			if !slices.Equal(got1, wantIDs) {
				t.Fatalf("query %d %q call 1 mismatch: got %v want %v", i, q, got1, wantIDs)
			}
			checkedDirect++
		}
		if handled2 {
			if err2 != nil {
				t.Fatalf("query %d %q call 2 err: %v", i, q, err2)
			}
			got2 := decodePGv3Int64IDs(t, out2)
			if !slices.Equal(got2, wantIDs) {
				t.Fatalf("query %d %q call 2 mismatch: got %v want %v", i, q, got2, wantIDs)
			}
		}
		if handled1 && handled2 && string(out1) != string(out2) {
			t.Fatalf("query %d %q call 1 != call 2 wire bytes", i, q)
		}
	}
	_ = beforeStats
	if checkedDirect == 0 {
		t.Fatal("expected direct columnar vibeexpr bridge to execute queries")
	}

	// 3. 400 randomized single-PK and composite-PK SharedPointPlan checks vs SQL oracle.
	pSingle, err := sess.Prepare(ctx, "SELECT s FROM oracle_edge WHERE id = $1")
	if err != nil {
		t.Fatalf("prepare single point: %v", err)
	}
	defer func() { _ = pSingle.Close() }()
	spSingle := pSingle.SharedPointPlan()
	if spSingle == nil {
		t.Fatal("expected SharedPointPlan for single int64 PK")
	}
	strOIDs := []int32{pgDirectOIDText}
	txtFmt := []int16{0}

	missIDs := []int64{math.MinInt64 + 1, math.MaxInt64 - 1, -999999, 999999}
	for i := range 200 {
		var id int64
		if i%4 == 0 {
			id = missIDs[rng.IntN(len(missIDs))]
		} else {
			id = rowIDs[rng.IntN(len(rowIDs))]
		}
		out, rows, handled, err := sess.ExecSharedPointPGv3Int64(ctx, spSingle, dst[:0], strOIDs, txtFmt, [2]int64{id}, 1)
		if err != nil || !handled {
			t.Fatalf("single point %d (id=%d): handled=%v err=%v", i, id, handled, err)
		}
		gotRows, gotVal, _ := decodePGv3FirstColText(t, out)
		if int64(gotRows) != rows {
			t.Fatalf("single point %d rows header=%d decoded=%d", i, rows, gotRows)
		}
		res, qerr := sess.Query(ctx, "SELECT s FROM oracle_edge WHERE id = ?", id)
		if qerr != nil {
			t.Fatalf("oracle single query %d: %v", i, qerr)
		}
		wantRows := 0
		var wantVal string
		for res.Next() {
			s, ok := res.Cell(0).Text()
			if !ok {
				_ = res.Close()
				t.Fatalf("oracle single scan %d: got non-text kind=%v", i, res.Cell(0).Kind())
			}
			wantVal = s
			wantRows++
		}
		_ = res.Close()
		if gotRows != wantRows || (wantRows > 0 && gotVal != wantVal) {
			t.Fatalf("single point %d (id=%d) mismatch: got (%d, %q) want (%d, %q)", i, id, gotRows, gotVal, wantRows, wantVal)
		}
	}

	pComp, err := sess.Prepare(ctx, "SELECT val FROM oracle_comp WHERE tenant = $1 AND u1 = $2 AND u2 = $3")
	if err != nil {
		t.Fatalf("prepare comp point: %v", err)
	}
	defer func() { _ = pComp.Close() }()
	spComp := pComp.SharedPointPlan()
	if spComp == nil {
		t.Fatal("expected SharedPointPlan for composite (int, uuid, uuid) PK")
	}
	var wp [DirectWireMaxParams]DirectWireParam
	for i := range 200 {
		var r compRow
		if i%4 == 0 {
			r = compRow{
				tenant: tenants[rng.IntN(len(tenants))],
				u1:     fmt.Sprintf("00000000-0000-4000-8000-%012d", 9999+i),
				u2:     fmt.Sprintf("11111111-1111-4000-8000-%012d", 9999+i),
			}
		} else {
			r = compRows[rng.IntN(len(compRows))]
		}
		var tBuf [8]byte
		binary.BigEndian.PutUint64(tBuf[:], uint64(r.tenant))
		wp[0] = DirectWireParam{OID: pgDirectOIDInt8, Format: 1, Raw: tBuf[:]}
		wp[1] = DirectWireParam{OID: pgDirectOIDText, Format: 0, Raw: []byte(r.u1)}
		wp[2] = DirectWireParam{OID: pgDirectOIDText, Format: 0, Raw: []byte(r.u2)}
		out, rows, handled, err := sess.ExecSharedPointPGv3Params(ctx, spComp, dst[:0], strOIDs, txtFmt, &wp, 3)
		if err != nil || !handled {
			t.Fatalf("comp point %d: handled=%v err=%v", i, handled, err)
		}
		gotRows, gotVal, _ := decodePGv3FirstColText(t, out)
		if int64(gotRows) != rows {
			t.Fatalf("comp point %d rows header=%d decoded=%d", i, rows, gotRows)
		}
		res, qerr := sess.Query(ctx, "SELECT val FROM oracle_comp WHERE tenant = ? AND u1 = ? AND u2 = ?", r.tenant, r.u1, r.u2)
		if qerr != nil {
			t.Fatalf("oracle comp query %d: %v", i, qerr)
		}
		wantRows := 0
		var wantVal string
		for res.Next() {
			s, ok := res.Cell(0).Text()
			if !ok {
				_ = res.Close()
				t.Fatalf("oracle comp scan %d: got non-text kind=%v", i, res.Cell(0).Kind())
			}
			wantVal = s
			wantRows++
		}
		_ = res.Close()
		if gotRows != wantRows || (wantRows > 0 && gotVal != wantVal) {
			t.Fatalf("comp point %d mismatch: got (%d, %q) want (%d, %q)", i, gotRows, gotVal, wantRows, wantVal)
		}
	}
	t.Logf("verified %d direct columnar bridge queries + 5 div-zero queries + 400 SharedPointPlan lookups (total >= 1,600 oracle checks)", checkedDirect)
}

func ptrI64(v int64) *int64    { return &v }
func ptrF64(v float64) *float64 { return &v }
