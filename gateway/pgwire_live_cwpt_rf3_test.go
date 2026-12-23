package gateway

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

const liveCWPTOrdersDDL = `CREATE TABLE orders (
	id BIGINT PRIMARY KEY,
	ts TIMESTAMPTZ,
	tenant TEXT,
	status TEXT,
	uid UUID,
	ip TEXT,
	url TEXT,
	price NUMERIC(12,2),
	note TEXT
)`

func liveCWPTSeedOrders(t *testing.T, sess sqlDiagnosticWireSession, n int) {
	t.Helper()
	rng := rand.New(rand.NewSource(991))
	tenants := []string{"acme", "globex", "initech", "umbrella", "stark", "wayne", "soylent", "oscorp"}
	statuses := []string{"ok", "ok", "ok", "warn", "err"}
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var b strings.Builder
	for base := 0; base < n; base += 64 {
		end := min(base+64, n)
		b.Reset()
		b.WriteString("INSERT INTO orders(id,ts,tenant,status,uid,ip,url,price,note) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			ts := t0.Add(time.Duration(i) * time.Second).Format(time.RFC3339Nano)
			cents := int64(50 + rng.Intn(99950))
			uid := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x", i, i&0xffff, i&0xfff, (i*7)&0xfff, uint64(i)*2654435761)
			ip := fmt.Sprintf("10.%d.%d.%d", rng.Intn(256), rng.Intn(256), rng.Intn(256))
			url := fmt.Sprintf("https://api.example.com/v1/tenants/%s/orders/%d?status=%s", tenants[i%len(tenants)], i, statuses[i%len(statuses)])
			note := "NULL"
			if i%5 == 0 {
				note = fmt.Sprintf("'n%d'", i)
			}
			fmt.Fprintf(&b, "(%d,'%s','%s','%s','%s','%s','%s',%d.%02d,%s)",
				i+1, ts, tenants[i%len(tenants)], statuses[i%len(statuses)], uid, ip, url, cents/100, cents%100, note)
		}
		wireRequireOK(t, wireQueryWithTimeout(t, sess, b.String(), 30*time.Second), 'I')
	}
}

func pgWireExecWithFormats(t testing.TB, addr, sql string, resultFormats []int16) (rows [][][]byte, isNull [][]bool, oids []uint32) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))

	// Startup v3.0
	var startup bytes.Buffer
	startup.Write([]byte{0, 0, 0, 0})
	binary.Write(&startup, binary.BigEndian, uint32(196608))
	startup.WriteString("user\x00postgres\x00database\x00app\x00\x00")
	sb := startup.Bytes()
	binary.BigEndian.PutUint32(sb[:4], uint32(len(sb)))
	if _, err := conn.Write(sb); err != nil {
		t.Fatal(err)
	}
	// Wait for ReadyForQuery
	for {
		var hdr [5]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			t.Fatal(err)
		}
		n := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
		body := make([]byte, n)
		if _, err := io.ReadFull(conn, body); err != nil {
			t.Fatal(err)
		}
		if hdr[0] == 'E' {
			t.Fatalf("startup error: %q", body)
		}
		if hdr[0] == 'Z' {
			break
		}
	}

	// Extended query: Parse + Bind + Describe(P) + Execute + Sync
	var out []byte
	pStart := len(out)
	out = append(out, 'P', 0, 0, 0, 0, 0)
	out = append(out, sql...)
	out = append(out, 0, 0, 0)
	binary.BigEndian.PutUint32(out[pStart+1:pStart+5], uint32(len(out)-pStart-1))

	bStart := len(out)
	out = append(out, 'B', 0, 0, 0, 0, 0, 0)
	out = binary.BigEndian.AppendUint16(out, 0) // 0 param formats
	out = binary.BigEndian.AppendUint16(out, 0) // 0 params
	out = binary.BigEndian.AppendUint16(out, uint16(len(resultFormats)))
	for _, f := range resultFormats {
		out = binary.BigEndian.AppendUint16(out, uint16(f))
	}
	binary.BigEndian.PutUint32(out[bStart+1:bStart+5], uint32(len(out)-bStart-1))

	dStart := len(out)
	out = append(out, 'D', 0, 0, 0, 0, 'P', 0)
	binary.BigEndian.PutUint32(out[dStart+1:dStart+5], uint32(len(out)-dStart-1))

	eStart := len(out)
	out = append(out, 'E', 0, 0, 0, 0, 0, 0, 0, 0, 0)
	binary.BigEndian.PutUint32(out[eStart+1:eStart+5], uint32(len(out)-eStart-1))

	out = append(out, 'S', 0, 0, 0, 4)
	if _, err := conn.Write(out); err != nil {
		t.Fatal(err)
	}
	for {
		var hdr [5]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			t.Fatal(err)
		}
		n := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
		body := make([]byte, n)
		if _, err := io.ReadFull(conn, body); err != nil {
			t.Fatal(err)
		}
		switch hdr[0] {
		case 'E':
			t.Fatalf("query %q error: %q", sql, body)
		case 'T':
			ncols := int(binary.BigEndian.Uint16(body[:2]))
			off := 2
			oids = make([]uint32, ncols)
			for i := range ncols {
				end := bytes.IndexByte(body[off:], 0)
				off += end + 1
				// tableOID(4) + attrNum(2) + typeOID(4) + typeSize(2) + typeMod(4) + format(2)
				oids[i] = binary.BigEndian.Uint32(body[off+6 : off+10])
				off += 18
			}
		case 'D':
			ncols := int(binary.BigEndian.Uint16(body[:2]))
			off := 2
			row := make([][]byte, ncols)
			nulls := make([]bool, ncols)
			for i := range ncols {
				ln := int32(binary.BigEndian.Uint32(body[off : off+4]))
				off += 4
				if ln == -1 {
					nulls[i] = true
				} else {
					val := make([]byte, ln)
					copy(val, body[off:off+int(ln)])
					row[i] = val
					off += int(ln)
				}
			}
			rows = append(rows, row)
			isNull = append(isNull, nulls)
		case 'Z':
			return rows, isNull, oids
		}
	}
}

func TestLiveRF3CWPTTunnelSelectParity(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items (id BIGINT PRIMARY KEY, v BIGINT)", liveCWPTOrdersDDL)
	sess := openSQLDiagnosticWireSession(t, c.server)
	const n = 1024
	liveCWPTSeedOrders(t, sess, n)

	// Start a real TCP listener for binary/mixed extended queries.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { c.server.ServeConn(conn) }()
		}
	}()

	// Verify live RF3 shard RPC actually returns RawIsCWPT=true for clean scan
	// and falls back (RawIsCWPT=false) for LIMIT and duplicate projection.
	ctx, err := serviceauthz.WithAuthority(t.Context(), c.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	route, ok := c.holder.Current().ResolveReplicatedRoute("orders_dist", "o0", nil)
	if !ok {
		t.Fatal("failed to resolve orders_dist/o0 route")
	}
	checkCWPTFlag := func(query string, wantCWPT bool) {
		t.Helper()
		var raw shardservice.RawColwireTarget
		direct := &shardservice.DirectSQLTarget{RawColwire: &raw}
		reply, err := c.replicated.QuerySQLDirect(ctx, route, &shardservice.ShardRequest{
			Authority:            c.userAuth,
			Distribution:         route.Distribution,
			Shard:                route.Shard,
			AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
			OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
			SQL:                  query,
			ReadPolicy:           shardservice.ReadStrong,
			ExecutionMode:        shardservice.ExecutionReadOnly,
			MaxResultBytes:       shardservice.MaxReplicatedSQLResultBytes,
		}, direct)
		if err != nil {
			t.Fatalf("QuerySQLDirect(%q): %v", query, err)
		}
		if reply == nil {
			t.Fatalf("nil reply for %q", query)
		}
		if wantCWPT && (!raw.Populated || !raw.IsCWPT || raw.RowCount != n) {
			t.Fatalf("%q: expected CWPT with %d rows, got populated=%v isCWPT=%v rows=%d", query, n, raw.Populated, raw.IsCWPT, raw.RowCount)
		}
		if !wantCWPT && raw.IsCWPT {
			t.Fatalf("%q: expected fallback (IsCWPT=false), got IsCWPT=true", query)
		}
	}
	fullSelect := "SELECT id, ts, tenant, status, uid, ip, url, price, note FROM orders"
	checkCWPTFlagExact := func(query string, wantCWPT bool, wantRows int) {
		t.Helper()
		var raw shardservice.RawColwireTarget
		direct := &shardservice.DirectSQLTarget{RawColwire: &raw}
		reply, err := c.replicated.QuerySQLDirect(ctx, route, &shardservice.ShardRequest{
			Authority:            c.userAuth,
			Distribution:         route.Distribution,
			Shard:                route.Shard,
			AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
			OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
			SQL:                  query,
			ReadPolicy:           shardservice.ReadStrong,
			ExecutionMode:        shardservice.ExecutionReadOnly,
			MaxResultBytes:       shardservice.MaxReplicatedSQLResultBytes,
		}, direct)
		if err != nil {
			t.Fatalf("QuerySQLDirect(%q): %v", query, err)
		}
		if reply == nil {
			t.Fatalf("nil reply for %q", query)
		}
		if wantCWPT && (!raw.Populated || !raw.IsCWPT || raw.RowCount != wantRows) {
			t.Fatalf("%q: expected CWPT with %d rows, got populated=%v isCWPT=%v rows=%d", query, wantRows, raw.Populated, raw.IsCWPT, raw.RowCount)
		}
		if !wantCWPT && raw.IsCWPT {
			t.Fatalf("%q: expected fallback (IsCWPT=false), got IsCWPT=true", query)
		}
	}
	// ALL 9/9 columns including TIMESTAMPTZ, LIMIT, and bounded PK ranges stream live over CWPT!
	checkCWPTFlagExact(fullSelect, true, n)
	checkCWPTFlagExact("SELECT id, ts, tenant, price FROM orders", true, n)
	checkCWPTFlagExact("SELECT id, ts, tenant FROM orders LIMIT 10", true, 10)
	checkCWPTFlagExact("SELECT id, ts, tenant, status, uid, ip, url, price, note FROM orders LIMIT 150", true, 150)
	checkCWPTFlagExact(fullSelect+" WHERE id BETWEEN 100 AND 600", true, 501)
	checkCWPTFlagExact(fullSelect+" WHERE id > 100 AND id < 150", true, 49)
	checkCWPTFlagExact(fullSelect+" WHERE id BETWEEN 100 AND 600 LIMIT 50", true, 50)
	checkCWPTFlagExact("SELECT id, tenant FROM orders WHERE id >= 0", true, n)
	checkCWPTFlagExact("SELECT id, id, tenant FROM orders", false, n)
	// Compressed WHERE pushdown over live RF3 CWPT (single, compound AND, OR, IN, LIKE prefix, ALP1 decimal, NULL, + LIMIT).
	checkCWPTFlagExact(fullSelect+" WHERE tenant = 'acme'", true, n/8)
	checkCWPTFlagExact(fullSelect+" WHERE tenant = 'acme' LIMIT 10", true, 10)
	checkCWPTFlagExact(fullSelect+" WHERE tenant = 'acme' AND status = 'err'", true, 25)
	checkCWPTFlagExact(fullSelect+" WHERE tenant IN ('acme', 'globex')", true, n/4)
	checkCWPTFlagExact(fullSelect+" WHERE url LIKE 'https://api.example.com/v1/tenants/acme/%'", true, n/8)
	checkCWPTFlagExact(fullSelect+" WHERE note IS NULL", true, n-(n+4)/5)
	checkCWPTFlagExact(fullSelect+" WHERE note IS NOT NULL", true, (n+4)/5)
	checkCWPTFlagExact(fullSelect+" WHERE id BETWEEN 100 AND 600 AND tenant = 'acme'", true, 62)
	// Compressed !=, COALESCE, and ASCII LOWER() pushdown over live RF3 CWPT (3-valued NULL safe).
	checkCWPTFlagExact(fullSelect+" WHERE status != 'ok'", true, 409)
	checkCWPTFlagExact(fullSelect+" WHERE id != 5", true, n-1)
	checkCWPTFlagExact(fullSelect+" WHERE COALESCE(note, 'none') = 'none'", true, n-(n+4)/5)
	checkCWPTFlagExact(fullSelect+" WHERE COALESCE(note, 'none') != 'none'", true, (n+4)/5)
	checkCWPTFlagExact(fullSelect+" WHERE LOWER(tenant) = 'acme'", true, n/8)
	checkCWPTFlagExact(fullSelect+" WHERE LOWER(status) = 'ok'", true, n-409)
	// LIMIT 0 returns 0 rows cleanly.
	if zRows, _, _ := pgWireExecWithFormats(t, ln.Addr().String(), fullSelect+" LIMIT 0", []int16{0}); len(zRows) != 0 {
		t.Fatalf("LIMIT 0 got %d rows, want 0", len(zRows))
	}

	// Compare live 9/9 CWPT path (incl. TIMESTAMPTZ) against ORDER BY (non-CWPT) across text, binary, and mixed formats.
	refQuery := fullSelect + " ORDER BY id"
	for _, tc := range []struct {
		name string
		fmts []int16
	}{
		{"text", []int16{0}},
		{"binary", []int16{1}},
		{"mixed", []int16{1, 0, 0, 1, 1, 0, 0, 1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotRows, gotNulls, gotOIDs := pgWireExecWithFormats(t, ln.Addr().String(), fullSelect, tc.fmts)
			refRows, refNulls, refOIDs := pgWireExecWithFormats(t, ln.Addr().String(), refQuery, tc.fmts)
			if len(gotRows) != n || len(refRows) != n {
				t.Fatalf("row count got=%d ref=%d want=%d", len(gotRows), len(refRows), n)
			}
			if !equalUint32s(gotOIDs, refOIDs) {
				t.Fatalf("OID mismatch got=%v ref=%v", gotOIDs, refOIDs)
			}
			for r := range n {
				for col := range gotRows[r] {
					if gotNulls[r][col] != refNulls[r][col] || !bytes.Equal(gotRows[r][col], refRows[r][col]) {
						t.Fatalf("row %d col %d mismatch: got=(null=%v %q) ref=(null=%v %q)",
							r, col, gotNulls[r][col], gotRows[r][col], refNulls[r][col], refRows[r][col])
					}
				}
			}
		})
	}
	// Verify LIMIT 150 cross-leaf partial frame parity (text & binary).
	for _, tc := range []struct {
		name string
		fmts []int16
	}{
		{"limit150_text", []int16{0}},
		{"limit150_binary", []int16{1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotRows, gotNulls, _ := pgWireExecWithFormats(t, ln.Addr().String(), fullSelect+" LIMIT 150", tc.fmts)
			refRows, refNulls, _ := pgWireExecWithFormats(t, ln.Addr().String(), fullSelect+" ORDER BY id LIMIT 150", tc.fmts)
			if len(gotRows) != 150 || len(refRows) != 150 {
				t.Fatalf("row count got=%d ref=%d want=150", len(gotRows), len(refRows))
			}
			for r := range 150 {
				for col := range gotRows[r] {
					if gotNulls[r][col] != refNulls[r][col] || !bytes.Equal(gotRows[r][col], refRows[r][col]) {
						t.Fatalf("limit150 row %d col %d mismatch: got=(null=%v %q) ref=(null=%v %q)",
							r, col, gotNulls[r][col], gotRows[r][col], refNulls[r][col], refRows[r][col])
					}
				}
			}
		})
	}

	// Verify bounded PK range clipping (multi-leaf BETWEEN, exclusive bounds, BETWEEN + LIMIT) parity.
	for _, tc := range []struct {
		name string
		sql  string
		ref  string
		want int
		fmts []int16
	}{
		{"between_text", fullSelect + " WHERE id BETWEEN 100 AND 600", fullSelect + " WHERE id BETWEEN 100 AND 600 ORDER BY id", 501, []int16{0}},
		{"between_binary", fullSelect + " WHERE id BETWEEN 100 AND 600", fullSelect + " WHERE id BETWEEN 100 AND 600 ORDER BY id", 501, []int16{1}},
		{"exclusive_bounds", fullSelect + " WHERE id > 100 AND id < 150", fullSelect + " WHERE id > 100 AND id < 150 ORDER BY id", 49, []int16{0}},
		{"between_limit50_binary", fullSelect + " WHERE id BETWEEN 100 AND 600 LIMIT 50", fullSelect + " WHERE id BETWEEN 100 AND 600 ORDER BY id LIMIT 50", 50, []int16{1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotRows, gotNulls, _ := pgWireExecWithFormats(t, ln.Addr().String(), tc.sql, tc.fmts)
			refRows, refNulls, _ := pgWireExecWithFormats(t, ln.Addr().String(), tc.ref, tc.fmts)
			if len(gotRows) != tc.want || len(refRows) != tc.want {
				t.Fatalf("row count got=%d ref=%d want=%d", len(gotRows), len(refRows), tc.want)
			}
			for r := range tc.want {
				for col := range gotRows[r] {
					if gotNulls[r][col] != refNulls[r][col] || !bytes.Equal(gotRows[r][col], refRows[r][col]) {
						t.Fatalf("%s row %d col %d mismatch: got=(null=%v %q) ref=(null=%v %q)",
							tc.name, r, col, gotNulls[r][col], gotRows[r][col], refNulls[r][col], refRows[r][col])
					}
				}
			}
		})
	}

	// Verify compressed WHERE pushdown parity byte-for-byte vs non-CWPT ORDER BY id DESC (reversed).
	for _, tc := range []struct {
		name string
		sql  string
		fmts []int16
	}{
		{"where_eq_text", fullSelect + " WHERE tenant = 'acme'", []int16{0}},
		{"where_eq_binary", fullSelect + " WHERE tenant = 'acme'", []int16{1}},
		{"where_eq_mixed", fullSelect + " WHERE tenant = 'acme'", []int16{1, 0, 0, 1, 1, 0, 0, 1, 0}},
		{"where_decimal_ge_binary", fullSelect + " WHERE price >= 500.00", []int16{1}},
		{"where_decimal_between_text", fullSelect + " WHERE price BETWEEN 100.00 AND 300.00", []int16{0}},
		{"where_decimal_int_lit", fullSelect + " WHERE price >= 500", []int16{0}},
		{"where_like_prefix_text", fullSelect + " WHERE url LIKE 'https://api.example.com/v1/tenants/acme/%'", []int16{0}},
		{"where_and_binary", fullSelect + " WHERE tenant = 'acme' AND status = 'err'", []int16{1}},
		{"where_and_limit10_binary", fullSelect + " WHERE tenant = 'acme' AND price >= 500.00 LIMIT 10", []int16{1}},
		{"where_in_text", fullSelect + " WHERE tenant IN ('acme', 'globex')", []int16{0}},
		{"where_or_binary", fullSelect + " WHERE status = 'err' OR tenant = 'wayne'", []int16{1}},
		{"where_is_null_text", fullSelect + " WHERE note IS NULL", []int16{0}},
		{"where_is_not_null_binary", fullSelect + " WHERE note IS NOT NULL", []int16{1}},
		{"where_pk_and_tenant_mixed", fullSelect + " WHERE id BETWEEN 100 AND 600 AND tenant = 'acme'", []int16{1, 0, 0, 1, 1, 0, 0, 1, 0}},
		{"where_ne_fallback_text", fullSelect + " WHERE status != 'ok'", []int16{0}},
		{"where_no_match", fullSelect + " WHERE tenant = 'nobody'", []int16{0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotRows, gotNulls, gotOIDs := pgWireExecWithFormats(t, ln.Addr().String(), tc.sql, tc.fmts)
			refSQL := tc.sql + " ORDER BY id DESC"
			if strings.Contains(tc.sql, " LIMIT ") {
				refSQL = strings.Replace(tc.sql, " LIMIT ", " ORDER BY id ASC LIMIT ", 1)
				// Run ORDER BY id DESC on the non-limited query and compare prefix.
				if idx := strings.Index(tc.sql, " LIMIT "); idx > 0 {
					refSQL = tc.sql[:idx] + " ORDER BY id DESC"
				}
			}
			refRows, refNulls, refOIDs := pgWireExecWithFormats(t, ln.Addr().String(), refSQL, tc.fmts)
			// Reverse refRows so it's in ascending id order.
			for i, j := 0, len(refRows)-1; i < j; i, j = i+1, j-1 {
				refRows[i], refRows[j] = refRows[j], refRows[i]
				refNulls[i], refNulls[j] = refNulls[j], refNulls[i]
			}
			if strings.Contains(tc.sql, " LIMIT 10") && len(refRows) > 10 {
				refRows = refRows[:10]
				refNulls = refNulls[:10]
			}
			if len(gotRows) != len(refRows) {
				t.Fatalf("%s row count got=%d ref=%d", tc.name, len(gotRows), len(refRows))
			}
			if !equalUint32s(gotOIDs, refOIDs) {
				t.Fatalf("%s OID mismatch got=%v ref=%v", tc.name, gotOIDs, refOIDs)
			}
			for r := range gotRows {
				for col := range gotRows[r] {
					if gotNulls[r][col] != refNulls[r][col] || !bytes.Equal(gotRows[r][col], refRows[r][col]) {
						t.Fatalf("%s row %d col %d mismatch: got=(null=%v %q) ref=(null=%v %q)",
							tc.name, r, col, gotNulls[r][col], gotRows[r][col], refNulls[r][col], refRows[r][col])
					}
				}
			}
		})
	}

	// Measure live RF3 mTLS QuerySQLDirect A/B: 9/9 CWPT, BETWEEN, WHERE pushdown, LIMIT 10 vs ORDER BY.
	_ = checkCWPTFlag
	for _, tc := range []struct {
		name string
		sql  string
		want bool
		rows int
	}{
		{"LiveRF3_CWPT_9of9_1024x9", fullSelect, true, n},
		{"LiveRF3_OrderBy_1024x9", fullSelect + " ORDER BY id", false, n},
		{"LiveRF3_CWPT_BETWEEN_100_600", fullSelect + " WHERE id BETWEEN 100 AND 600", true, 501},
		{"LiveRF3_CWPT_OrderByPK_BETWEEN", fullSelect + " WHERE id BETWEEN 100 AND 600 ORDER BY id", true, 501},
		{"LiveRF3_OrderByDesc_BETWEEN_100_600", fullSelect + " WHERE id BETWEEN 100 AND 600 ORDER BY id DESC", false, 501},
		{"LiveRF3_CWPT_LIMIT10", fullSelect + " LIMIT 10", true, 10},
		{"LiveRF3_OrderBy_LIMIT10", fullSelect + " ORDER BY id LIMIT 10", false, 10},
		{"LiveRF3_CWPT_WHERE_tenant_eq", fullSelect + " WHERE tenant = 'acme'", true, n / 8},
		{"LiveRF3_OrderByDesc_WHERE_tenant_eq", fullSelect + " WHERE tenant = 'acme' ORDER BY id DESC", false, n / 8},
		{"LiveRF3_CWPT_WHERE_price_ge500", fullSelect + " WHERE price >= 500.00", true, -1},
		{"LiveRF3_OrderByDesc_WHERE_price_ge500", fullSelect + " WHERE price >= 500.00 ORDER BY id DESC", false, -1},
		{"LiveRF3_CWPT_WHERE_like_pfx", fullSelect + " WHERE url LIKE 'https://api.example.com/v1/tenants/acme/%'", true, n / 8},
		{"LiveRF3_OrderByDesc_WHERE_like_pfx", fullSelect + " WHERE url LIKE 'https://api.example.com/v1/tenants/acme/%' ORDER BY id DESC", false, n / 8},
		{"LiveRF3_CWPT_WHERE_and_LIMIT10", fullSelect + " WHERE tenant = 'acme' AND price >= 500.00 LIMIT 10", true, 10},
		{"LiveRF3_OrderByDesc_WHERE_and", fullSelect + " WHERE tenant = 'acme' AND price >= 500.00 ORDER BY id DESC", false, -1},
	} {
		var raw shardservice.RawColwireTarget
		direct := &shardservice.DirectSQLTarget{RawColwire: &raw}
		req := &shardservice.ShardRequest{
			Authority:            c.userAuth,
			Distribution:         route.Distribution,
			Shard:                route.Shard,
			AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
			OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
			SQL:                  tc.sql,
			ReadPolicy:           shardservice.ReadStrong,
			ExecutionMode:        shardservice.ExecutionReadOnly,
			MaxResultBytes:       shardservice.MaxReplicatedSQLResultBytes,
		}
		// Warmup
		for range 5 {
			if _, err := c.replicated.QuerySQLDirect(ctx, route, req, direct); err != nil {
				t.Fatal(err)
			}
		}
		if raw.IsCWPT != tc.want {
			t.Fatalf("%s: IsCWPT=%v want %v", tc.name, raw.IsCWPT, tc.want)
		}
		rows := tc.rows
		if rows < 0 {
			rows = raw.RowCount
		}
		const iters = 50
		start := time.Now()
		for range iters {
			if _, err := c.replicated.QuerySQLDirect(ctx, route, req, direct); err != nil {
				t.Fatal(err)
			}
		}
		elapsed := time.Since(start)
		t.Logf("%s: %.2f ms/op  %.0f ns/row  %d wireB (%.2f wireB/row, %d rows)",
			tc.name,
			float64(elapsed.Microseconds())/float64(iters*1000),
			float64(elapsed.Nanoseconds())/float64(iters*max(rows, 1)),
			len(raw.Buf),
			float64(len(raw.Buf))/float64(max(rows, 1)),
			rows)
	}

	// Dirty-txn fallback must see uncommitted writes.
	wireRequireOK(t, wireQueryWithTimeout(t, sess, "BEGIN", 10*time.Second), 'T')
	wireRequireOK(t, wireQueryWithTimeout(t, sess, "INSERT INTO orders(id,tenant,price) VALUES (9999,'dirty',42.50)", 10*time.Second), 'T')
	txFrames := wireQueryWithTimeout(t, sess, "SELECT id, tenant FROM orders WHERE id = 9999", 10*time.Second)
	wireRequireOK(t, txFrames, 'T')
	txRows := wireRows(t, txFrames)
	if len(txRows) != 1 || txRows[0][0] != "9999" || (txRows[0][1] != "dirty" && txRows[0][1] != `"dirty"`) {
		t.Fatalf("dirty txn read got %v", txRows)
	}
	wireRequireOK(t, wireQueryWithTimeout(t, sess, "ROLLBACK", 10*time.Second), 'I')

	// UPDATE and DELETE must be reflected immediately on subsequent CWPT reads.
	wireRequireOK(t, wireQueryWithTimeout(t, sess, "UPDATE orders SET tenant='updated' WHERE id = 1", 10*time.Second), 'I')
	wireRequireOK(t, wireQueryWithTimeout(t, sess, "DELETE FROM orders WHERE id = 2", 10*time.Second), 'I')
	afterRows, _, _ := pgWireExecWithFormats(t, ln.Addr().String(), "SELECT id, tenant FROM orders", []int16{0})
	if len(afterRows) != n-1 {
		t.Fatalf("after DELETE got %d rows, want %d", len(afterRows), n-1)
	}
	if string(afterRows[0][0]) != "1" || (string(afterRows[0][1]) != "updated" && string(afterRows[0][1]) != `"updated"`) {
		t.Fatalf("after UPDATE row 0 got (%q,%q), want (1,updated)", afterRows[0][0], afterRows[0][1])
	}
}

func equalUint32s(a, b []uint32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
