package pgwire

import (
	"encoding/binary"
	"testing"
)

// TestPostgreSQLMinMaxResultTypes pins the result type of MIN and MAX over
// every ordered declared type, grouped and windowed, in text and binary.
// PostgreSQL 16 types each as its argument; vibedb stores INTEGER as int8.
func TestPostgreSQLMinMaxResultTypes(t *testing.T) {
	srv, err := NewServer(testDatabase(t, "items", nil), Options{Auth: Trust(), Database: "typed"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "typed"})

	requireWireOK(t, c.query(`CREATE TABLE e (id INTEGER PRIMARY KEY, s TEXT, ts TIMESTAMP,
		tz TIMESTAMPTZ, d DATE, tm TIME, ttz TIMETZ, iv INTERVAL, n NUMERIC,
		f DOUBLE PRECISION, i INTEGER)`))
	requireWireOK(t, c.query(`INSERT INTO e VALUES
		(1,'B','2024-01-02 03:04:05.5','2024-01-02 03:04:05+00','2024-01-02','03:04:05','10:00:00+02','1 day 02:00:00',1.5,0.5,7),
		(2,'a','2023-12-31 23:59:59','2024-01-02 05:04:05+03','2023-12-31','23:59:59.25','09:00:00+01','-1 year 2 mons 3 days 04:05:06.5',20,1.5,9)`))
	requireWireOK(t, c.query(`SET vibedb.typed_results = on`))

	const q = `SELECT min(s), max(ts), max(tz), min(d), max(tm), min(ttz), max(iv), min(iv), min(n), max(f), max(i) FROM e`
	msgs := c.query(q)
	desc := decodeRowDescription(t, find(t, msgs, msgRowDescription).body)
	want := []int32{oidText, oidTimestamp, oidTimestamptz, oidDate, oidTime, oidTimetz,
		oidInterval, oidInterval, oidNumeric, oidFloat8, oidInt8}
	wantText := []string{"B", "2024-01-02 03:04:05.5", "2024-01-02 03:04:05+00", "2023-12-31",
		"23:59:59.25", "10:00:00+02", "1 day 02:00:00", "-10 mons +3 days 04:05:06.5", "1.5", "1.5", "9"}
	rows := rowsOf(t, msgs)
	if len(desc) != len(want) || len(rows) != 1 {
		t.Fatalf("desc %d columns, %d rows", len(desc), len(rows))
	}
	for i := range want {
		if desc[i].oid != want[i] {
			t.Errorf("col %d OID = %d, want %d", i, desc[i].oid, want[i])
		}
		if string(rows[0][i]) != wantText[i] {
			t.Errorf("col %d text = %q, want %q", i, rows[0][i], wantText[i])
		}
	}

	windowed := c.query(`SELECT max(iv) OVER (ORDER BY id), min(ttz) OVER (ORDER BY id), min(s) OVER (ORDER BY id) FROM e ORDER BY id`)
	wdesc := decodeRowDescription(t, find(t, windowed, msgRowDescription).body)
	for i, oid := range []int32{oidInterval, oidTimetz, oidText} {
		if wdesc[i].oid != oid {
			t.Errorf("window col %d OID = %d, want %d", i, wdesc[i].oid, oid)
		}
	}

	// Binary: interval is (microseconds int64, days int32, months int32);
	// timetz is (microseconds int64, zone seconds west int32).
	c.send(msgParse, parseMsg("bin_mm", `SELECT max(iv), min(ttz) FROM e`))
	c.send(msgBind, bindMsg("", "bin_mm", nil, nil, []int16{formatBinary}))
	c.send(msgDescribe, append([]byte{'P'}, 0))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	bin := c.until(msgReadyForQuery)
	brows := rowsOf(t, bin)
	if len(brows) != 1 || len(brows[0][0]) != 16 || len(brows[0][1]) != 12 {
		t.Fatalf("binary rows = %x", brows)
	}
	iv := brows[0][0]
	if us, days, months := int64(binary.BigEndian.Uint64(iv)), int32(binary.BigEndian.Uint32(iv[8:])),
		int32(binary.BigEndian.Uint32(iv[12:])); us != 2*3600e6 || days != 1 || months != 0 {
		t.Errorf("binary interval = (%d us, %d days, %d months), want (7200000000, 1, 0)", us, days, months)
	}
	tt := brows[0][1]
	if us, zone := int64(binary.BigEndian.Uint64(tt)), int32(binary.BigEndian.Uint32(tt[8:])); us != 10*3600e6 || zone != -7200 {
		t.Errorf("binary timetz = (%d us, zone %d), want (36000000000, -7200)", us, zone)
	}
}
