package driver

import (
	"context"
	stdsql "database/sql"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
)

func TestRound5ScalarContainsSQL(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		dsn  func(t *testing.T) string
		ddl  string
	}{
		{
			name: "memory",
			dsn:  func(t *testing.T) string { return ":memory:" },
			ddl:  `CREATE TABLE arr_t (id BIGINT PRIMARY KEY, nums INT[])`,
		},
		{
			name: "durable",
			dsn:  func(t *testing.T) string { return filepath.Join(t.TempDir(), "contains.vdb") },
			ddl:  `CREATE TABLE arr_t (id BIGINT PRIMARY KEY, nums INT[])`,
		},
		{
			name: "columnar",
			dsn:  func(t *testing.T) string { return filepath.Join(t.TempDir(), "contains_col.vdb") },
			ddl:  `CREATE TABLE arr_t (id BIGINT PRIMARY KEY, nums INT[]) USING columnar`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := stdsql.Open("vibedb", tc.dsn(t))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)

			if _, err := db.ExecContext(ctx, tc.ddl); err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO arr_t (id, nums) VALUES (1, ARRAY[1, 3, 5]), (2, ARRAY[-1, 2, 4]), (3, ARRAY[1, NULL, 9])`); err != nil {
				t.Fatal(err)
			}

			queryIDs := func(q string, args ...any) []int64 {
				t.Helper()
				rows, err := db.QueryContext(ctx, q, args...)
				if err != nil {
					t.Fatalf("query %q: %v", q, err)
				}
				defer rows.Close()
				var ids []int64
				for rows.Next() {
					var id int64
					if err := rows.Scan(&id); err != nil {
						t.Fatal(err)
					}
					ids = append(ids, id)
				}
				if err := rows.Err(); err != nil {
					t.Fatal(err)
				}
				return ids
			}

			if got := queryIDs(`SELECT id FROM arr_t WHERE nums @> ARRAY[1 + 2] ORDER BY id`); len(got) != 1 || got[0] != 1 {
				t.Fatalf("nums @> ARRAY[1 + 2] = %v, want [1]", got)
			}
			if got := queryIDs(`SELECT id FROM arr_t WHERE nums @> ARRAY[-1] ORDER BY id`); len(got) != 1 || got[0] != 2 {
				t.Fatalf("nums @> ARRAY[-1] = %v, want [2]", got)
			}
			if got := queryIDs(`SELECT id FROM arr_t WHERE nums @> ARRAY[NULL] ORDER BY id`); len(got) != 1 || got[0] != 3 {
				t.Fatalf("nums @> ARRAY[NULL] = %v, want [3]", got)
			}

			var b bool
			if err := db.QueryRowContext(ctx, `SELECT ARRAY['a','b']::text[] @> ARRAY[$1]::text[]`, "a").Scan(&b); err != nil || !b {
				t.Fatalf("ARRAY['a','b']::text[] @> ARRAY[$1]::text[] = (%v, %v), want (true, nil)", b, err)
			}
			if err := db.QueryRowContext(ctx, `SELECT ARRAY['a','b']::text[] @> ARRAY[$1]::text[]`, "z").Scan(&b); err != nil || b {
				t.Fatalf("ARRAY['a','b']::text[] @> ARRAY['z']::text[] = (%v, %v), want (false, nil)", b, err)
			}
			if err := db.QueryRowContext(ctx, `SELECT '{"a":1,"b":2}'::jsonb @> '{"a":1}'::jsonb`).Scan(&b); err != nil || !b {
				t.Fatalf("jsonb @> = (%v, %v), want (true, nil)", b, err)
			}
		})
	}
}

func TestRound5DirectColumnarTsBuiltRace(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "ts_race.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()

	if _, err := sess.Exec(ctx, `CREATE TABLE ev (id BIGINT PRIMARY KEY, v BIGINT, ts TIMESTAMPTZ) USING columnar`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 64; i++ {
		if _, err := sess.Exec(ctx, fmt.Sprintf(
			"INSERT INTO ev (id, v, ts) VALUES (%d, %d, '2026-01-01T00:00:%02dZ')",
			i, i, i%60,
		)); err != nil {
			t.Fatal(err)
		}
	}

	// Prepare two statements sharing the same *directColumnarCol via db.colSlabs.
	pA, err := sess.Prepare(ctx, `SELECT id, ts FROM ev WHERE v > 0`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pA.Close() }()
	pB, err := sess.Prepare(ctx, `SELECT id, ts FROM ev WHERE v > 0`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pB.Close() }()

	// Populate the shared slab cache without building the ts sidecar yet.
	oids := []int32{pgDirectOIDInt8, pgDirectOIDTimestamptz}
	fmts := []int16{0, 0}
	bufA := make([]byte, 0, 8192)
	if _, rows, handled, err := pA.WriteDirectPGv3(ctx, bufA[:0], oids, fmts, nil, nil); err != nil || !handled || rows != 64 {
		t.Fatalf("warm pA: rows=%d handled=%v err=%v", rows, handled, err)
	}
	if _, rows, handled, err := pB.WriteDirectPGv3(ctx, bufA[:0], oids, fmts, nil, nil); err != nil || !handled || rows != 64 {
		t.Fatalf("warm pB: rows=%d handled=%v err=%v", rows, handled, err)
	}

	scA := pA.statement.directColScan
	scB := pB.statement.directColScan
	colA := scA.cache.cols[scA.cache.projPos[1]]
	colB := scB.cache.cols[scB.cache.projPos[1]]
	if colA == nil || colA != colB {
		t.Fatalf("expected shared *directColumnarCol from db.colSlabs, got A=%p B=%p", colA, colB)
	}

	// Race concurrent ensureTemporal calls against concurrent appendRow calls.
	const workers = 4
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 200 {
				colA.ensureTemporal(typedTimestampTZ, colA.rows)
			}
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			local := make([]byte, 0, 256)
			for i := range 200 {
				if _, ok := scB.cache.appendRow(local[:0], i%colB.rows, oids, fmts); !ok {
					t.Errorf("appendRow failed at %d", i)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
}

func TestRound5SharedPointParamValidation(t *testing.T) {
	// parseSharedWireParamInt64 strict OID & bounds checks.
	var two [2]byte
	binary.BigEndian.PutUint16(two[:], 7)
	var four [4]byte
	binary.BigEndian.PutUint32(four[:], 7)
	var eight [8]byte
	binary.BigEndian.PutUint64(eight[:], 7)

	cases := []struct {
		name string
		p    DirectWireParam
		want bool
		val  int64
	}{
		{"bin_oidText_2bytes", DirectWireParam{OID: pgDirectOIDText, Format: 1, Raw: two[:]}, false, 0},
		{"bin_oidZero_4bytes", DirectWireParam{OID: 0, Format: 1, Raw: four[:]}, false, 0},
		{"bin_oidInt4_2bytes", DirectWireParam{OID: pgDirectOIDInt4, Format: 1, Raw: two[:]}, false, 0},
		{"bin_oidInt2_2bytes", DirectWireParam{OID: pgDirectOIDInt2, Format: 1, Raw: two[:]}, true, 7},
		{"bin_oidInt4_4bytes", DirectWireParam{OID: pgDirectOIDInt4, Format: 1, Raw: four[:]}, true, 7},
		{"bin_oidInt8_8bytes", DirectWireParam{OID: pgDirectOIDInt8, Format: 1, Raw: eight[:]}, true, 7},
		{"txt_oidInt4_overflow", DirectWireParam{OID: pgDirectOIDInt4, Format: 0, Raw: []byte("9999999999")}, false, 0},
		{"txt_oidInt2_overflow", DirectWireParam{OID: pgDirectOIDInt2, Format: 0, Raw: []byte("40000")}, false, 0},
		{"txt_oidText_rejected", DirectWireParam{OID: pgDirectOIDText, Format: 0, Raw: []byte("7")}, false, 0},
		{"txt_oidUnknown_ok", DirectWireParam{OID: pgDirectOIDUnknown, Format: 0, Raw: []byte("42")}, true, 42},
		{"txt_oidZero_ok", DirectWireParam{OID: 0, Format: 0, Raw: []byte("42")}, true, 42},
	}
	for _, tc := range cases {
		got, ok := parseSharedWireParamInt64(&tc.p)
		if ok != tc.want || (ok && got != tc.val) {
			t.Fatalf("%s: got (%d, %v), want (%d, %v)", tc.name, got, ok, tc.val, tc.want)
		}
	}

	// ExecSharedPointPGv3Params: (NULL, invalid_param2) must decline (handled=false).
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "sp_null.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()

	if _, err := sess.Exec(ctx, `CREATE TABLE sp_t (id BIGINT PRIMARY KEY, v BIGINT) USING columnar`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO sp_t (id, v) VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}
	p, err := sess.Prepare(ctx, `SELECT id, v FROM sp_t WHERE id = ?`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	sp := p.SharedPointPlan()
	if sp == nil || sp.hasComp || !sp.isInt64PK {
		t.Fatalf("expected non-composite int64 SharedPointPlan, got %+v", sp)
	}
	sp2 := *sp
	sp2.paramOrder = nil
	sp2.params = 2
	sp2.int64Kind = directValueParam1
	var params [DirectWireMaxParams]DirectWireParam
	params[0] = DirectWireParam{IsNull: true}
	params[1] = DirectWireParam{OID: pgDirectOIDInt4, Format: 0, Raw: []byte("9999999999")}
	if _, _, handled, err := sess.ExecSharedPointPGv3Params(ctx, &sp2, nil, []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{0, 0}, &params, 2); err != nil || handled {
		t.Fatalf("(NULL, overflow) got handled=%v err=%v, want handled=false err=nil", handled, err)
	}
	params[1] = DirectWireParam{OID: pgDirectOIDText, Format: 1, Raw: two[:]}
	if _, _, handled, err := sess.ExecSharedPointPGv3Params(ctx, &sp2, nil, []int32{pgDirectOIDInt8, pgDirectOIDInt8}, []int16{0, 0}, &params, 2); err != nil || handled {
		t.Fatalf("(NULL, binary oidText) got handled=%v err=%v, want handled=false err=nil", handled, err)
	}
}

func TestRound5EvalUnshreddedStrPredDoesNotAlias(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "jsonb_alias.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()

	if _, err := sess.Exec(ctx, `CREATE TABLE docs (id BIGINT PRIMARY KEY, v BIGINT, body JSONB) USING columnar`); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `INSERT INTO docs (id, v, body) VALUES (1, 1, '{"k":"alpha"}'), (2, 2, '{"k":"beta"}')`); err != nil {
		t.Fatal(err)
	}
	p, err := sess.Prepare(ctx, `SELECT id, body FROM docs WHERE v > 0`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	if _, _, handled, err := p.WriteDirectPGv3(ctx, nil, []int32{pgDirectOIDInt8, pgDirectOIDJSON}, []int16{0, 0}, nil, nil); err != nil || !handled {
		t.Fatalf("warm docs: handled=%v err=%v", handled, err)
	}
	sc := p.statement.directColScan
	col := sc.cache.cols[sc.cache.projPos[1]]
	j, ok := col.ensureJSONB(col.rows)
	if !ok || j == nil {
		t.Fatal("expected directJSONBCol")
	}
	kd := &jsonbKeyData{key: "k", keyBytes: []byte("k")}
	m1, n1, ok1 := j.evalUnshreddedStrPred(kd, []byte("alpha"), false)
	if !ok1 || len(m1) == 0 {
		t.Fatal("first evalUnshreddedStrPred failed")
	}
	savedM1 := append([]uint64(nil), m1...)
	savedN1 := append([]uint64(nil), n1...)

	m2, _, ok2 := j.evalUnshreddedStrPred(kd, []byte("beta"), false)
	if !ok2 || len(m2) == 0 {
		t.Fatal("second evalUnshreddedStrPred failed")
	}
	for i := range savedM1 {
		if m1[i] != savedM1[i] || n1[i] != savedN1[i] {
			t.Fatalf("cache miss mutated previously returned slice at word %d: m1=%#x want=%#x", i, m1[i], savedM1[i])
		}
	}
}
