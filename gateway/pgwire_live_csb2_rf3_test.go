package gateway

import (
	"bytes"
	"fmt"
	"math/rand"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
)

const liveCSB2EventsDDL = `CREATE TABLE events (
	id BIGINT PRIMARY KEY,
	tenant TEXT,
	email TEXT,
	url TEXT,
	price NUMERIC(12,2),
	note TEXT
)`

func liveCSB2SeedEvents(t *testing.T, sess sqlDiagnosticWireSession, n int) {
	t.Helper()
	rng := rand.New(rand.NewSource(771))
	tenants := []string{"acme", "globex", "initech", "umbrella", "stark", "wayne", "soylent", "oscorp", "cyberdyne", "hooli"}
	for base := 0; base < n; base += 64 {
		end := min(base+64, n)
		var b strings.Builder
		b.WriteString("INSERT INTO events(id,tenant,email,url,price,note) VALUES ")
		for i := base; i < end; i++ {
			if i > base {
				b.WriteByte(',')
			}
			ten := tenants[i%len(tenants)]
			email := fmt.Sprintf("user-%05d.%s@mail.enterprise.example.com", i, ten)
			url := fmt.Sprintf("https://cdn.enterprise.example.com/api/v2/orgs/%s/projects/alpha/events/%06d?mode=live", ten, i)
			cents := int64(100 + rng.Intn(99900))
			note := "NULL"
			if i%4 == 0 {
				note = fmt.Sprintf("'note-%s-%04d'", ten, i)
			}
			fmt.Fprintf(&b, "(%d,'%s','%s','%s',%d.%02d,%s)", i+1, ten, email, url, cents/100, cents%100, note)
		}
		wireRequireOK(t, wireQueryWithTimeout(t, sess, b.String(), 30*time.Second), 'I')
	}
}

func TestLiveRF3AdaptiveCSB2Tunnel(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items (id BIGINT PRIMARY KEY, v BIGINT)", liveCWPTOrdersDDL)
	sess := openSQLDiagnosticWireSession(t, c.server)

	const n = 1024
	liveCWPTSeedOrders(t, sess, n)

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

	ctx, err := serviceauthz.WithAuthority(t.Context(), c.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	ordersRoute, ok := c.holder.Current().ResolveReplicatedRoute("orders_dist", "o0", nil)
	if !ok {
		t.Fatal("failed to resolve orders_dist/o0")
	}

	probe := func(route ReplicatedRoute, sql string) (raw shardservice.RawColwireTarget) {
		t.Helper()
		direct := &shardservice.DirectSQLTarget{RawColwire: &raw}
		reply, err := c.replicated.QuerySQLDirect(ctx, route, &shardservice.ShardRequest{
			Authority:            c.userAuth,
			Distribution:         route.Distribution,
			Shard:                route.Shard,
			AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
			OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
			SQL:                  sql,
			ReadPolicy:           shardservice.ReadStrong,
			ExecutionMode:        shardservice.ExecutionReadOnly,
			MaxResultBytes:       shardservice.MaxReplicatedSQLResultBytes,
		}, direct)
		if err != nil {
			t.Fatalf("QuerySQLDirect(%q): %v", sql, err)
		}
		if reply == nil {
			t.Fatalf("nil reply for %q", sql)
		}
		return raw
	}

	fullOrders := "SELECT id, ts, tenant, status, uid, ip, url, price, note FROM orders"

	// 1. Verify adaptive magic selection: dense -> CWPT, sparse -> CSBA (wrapping CSB2).
	for _, tc := range []struct {
		name      string
		route     ReplicatedRoute
		sql       string
		wantCWPT  bool
		wantMagic string
		wantRows  int
	}{
		{"orders_full_dense", ordersRoute, fullOrders, true, "CWPT", n},
		{"orders_price_ge500_mixed", ordersRoute, fullOrders + " WHERE price >= 500.00", true, "ANY", -1},
		{"orders_tenant_acme_sparse", ordersRoute, fullOrders + " WHERE tenant = 'acme'", true, "CSBA", n / 8},
		{"orders_and_limit10_sparse", ordersRoute, fullOrders + " WHERE tenant = 'acme' AND price >= 500.00 LIMIT 10", true, "CSBA", 10},
		{"orders_and_status_err_sparse", ordersRoute, fullOrders + " WHERE tenant = 'acme' AND status = 'err'", true, "CSBA", 25},
		{"orders_like_pfx_sparse", ordersRoute, fullOrders + " WHERE url LIKE 'https://api.example.com/v1/tenants/acme/%'", true, "CSBA", n / 8},
		{"orders_is_not_null_sparse", ordersRoute, fullOrders + " WHERE note IS NOT NULL", true, "CSBA", (n + 4) / 5},
		{"orders_ne_sparse", ordersRoute, fullOrders + " WHERE status != 'ok'", true, "CSBA", 409},
		{"orders_empty", ordersRoute, fullOrders + " WHERE tenant = 'nobody'", false, "", 0},
	} {
		t.Run("magic_"+tc.name, func(t *testing.T) {
			raw := probe(tc.route, tc.sql)
			if raw.IsCWPT != tc.wantCWPT {
				t.Fatalf("%s: IsCWPT=%v want %v", tc.name, raw.IsCWPT, tc.wantCWPT)
			}
			if !tc.wantCWPT {
				return
			}
			if tc.wantRows >= 0 && raw.RowCount != tc.wantRows {
				t.Fatalf("%s: RowCount=%d want %d", tc.name, raw.RowCount, tc.wantRows)
			}
			if len(raw.Buf) < 4 || (tc.wantMagic != "ANY" && string(raw.Buf[:4]) != tc.wantMagic) || (tc.wantMagic == "ANY" && string(raw.Buf[:4]) != "CWPT" && string(raw.Buf[:4]) != "CSBA") {
				got := ""
				if len(raw.Buf) >= 4 {
					got = string(raw.Buf[:4])
				}
				var fl byte
				if len(raw.Buf) >= 6 {
					fl = raw.Buf[5]
				}
				t.Fatalf("%s: frame magic=%q want %q (len=%d flags=0x%02x)", tc.name, got, tc.wantMagic, len(raw.Buf), fl)
			}
			gotMagic := string(raw.Buf[:4])
			if gotMagic == "CSBA" {
				if _, _, _, inner, _, err := pgwire.ParseCSBAFrame(raw.Buf, 64, n); err != nil {
					t.Fatalf("%s: ParseCSBAFrame failed: %v", tc.name, err)
				} else if string(inner[:4]) != "CSB2" {
					t.Fatalf("%s: inner magic=%q want CSB2", tc.name, string(inner[:4]))
				}
			}
			t.Logf("%s: magic=%s rows=%d wireB=%d (%.2f B/row)", tc.name, gotMagic, raw.RowCount, len(raw.Buf), float64(len(raw.Buf))/float64(max(raw.RowCount, 1)))
		})
	}

	// 2. Verify fail-closed rejection on corrupt CSBA frames.
	t.Run("corrupt_csba_rejected", func(t *testing.T) {
		raw := probe(ordersRoute, fullOrders+" WHERE tenant = 'acme'")
		if !pgwire.IsCSBA(raw.Buf) {
			t.Fatalf("expected CSBA frame")
		}
		bad := append([]byte(nil), raw.Buf...)
		bad[20] ^= 0x01 // corrupt first frame body (outer CSBA CRC32C)
		if _, _, _, _, _, err := pgwire.ParseCSBAFrame(bad, 64, n); err == nil {
			t.Fatal("expected error on flipped body byte")
		}
		badTail := append([]byte(nil), raw.Buf...)
		badTail[len(badTail)-1] ^= 0x01 // corrupt last frame tail byte across multi-frame stream
		var tailErr error
		for rem := badTail; len(rem) > 0; {
			if pgwire.IsCSBA(rem) {
				_, _, _, _, rem, tailErr = pgwire.ParseCSBAFrame(rem, 64, n)
				if tailErr != nil {
					break
				}
			} else {
				tailErr = fmt.Errorf("unexpected trailing bytes")
				break
			}
		}
		if tailErr == nil {
			t.Fatal("expected error on flipped tail byte across adaptive stream")
		}
		badHdr := append([]byte(nil), raw.Buf...)
		badHdr[4] = 99 // bad version
		if _, _, _, _, _, err := pgwire.ParseCSBAFrame(badHdr, 64, n); err == nil {
			t.Fatal("expected error on bad version")
		}
		badFlags := append([]byte(nil), raw.Buf...)
		badFlags[5] = 0x80 // unknown flag
		if _, _, _, _, _, err := pgwire.ParseCSBAFrame(badFlags, 64, n); err == nil {
			t.Fatal("expected error on bad flags")
		}
		if _, _, _, _, _, err := pgwire.ParseCSBAFrame(raw.Buf[:12], 64, n); err == nil {
			t.Fatal("expected error on truncated frame")
		}
	})

	// 3. Verify byte-for-byte PGv3 parity on orders table (text, binary, mixed).
	for _, tc := range []struct {
		name string
		sql  string
		fmts []int16
	}{
		{"orders_sparse_text", fullOrders + " WHERE tenant = 'acme'", []int16{0}},
		{"orders_sparse_binary", fullOrders + " WHERE tenant = 'acme'", []int16{1}},
		{"orders_sparse_mixed", fullOrders + " WHERE tenant = 'acme'", []int16{1, 0, 0, 1, 1, 0, 0, 1, 0}},
		{"orders_limit10_binary", fullOrders + " WHERE tenant = 'acme' AND price >= 500.00 LIMIT 10", []int16{1}},
	} {
		t.Run("parity_"+tc.name, func(t *testing.T) {
			gotRows, gotNulls, gotOIDs := pgWireExecWithFormats(t, ln.Addr().String(), tc.sql, tc.fmts)
			refSQL := tc.sql + " ORDER BY id DESC"
			if idx := strings.Index(tc.sql, " LIMIT "); idx > 0 {
				refSQL = tc.sql[:idx] + " ORDER BY id DESC"
			}
			refRows, refNulls, refOIDs := pgWireExecWithFormats(t, ln.Addr().String(), refSQL, tc.fmts)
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

	// 4. Live RF3 mTLS A/B timings: adaptive CWPT+CSBA vs ORDER BY id DESC.
	for _, tc := range []struct {
		name  string
		route ReplicatedRoute
		sql   string
	}{
		{"LiveRF3_Adaptive_orders_full", ordersRoute, fullOrders},
		{"LiveRF3_Ref_orders_full", ordersRoute, fullOrders + " ORDER BY id"},
		{"LiveRF3_Adaptive_orders_tenant_acme", ordersRoute, fullOrders + " WHERE tenant = 'acme'"},
		{"LiveRF3_Ref_orders_tenant_acme", ordersRoute, fullOrders + " WHERE tenant = 'acme' ORDER BY id DESC"},
		{"LiveRF3_Adaptive_orders_and_LIMIT10", ordersRoute, fullOrders + " WHERE tenant = 'acme' AND price >= 500.00 LIMIT 10"},
		{"LiveRF3_Ref_orders_and", ordersRoute, fullOrders + " WHERE tenant = 'acme' AND price >= 500.00 ORDER BY id DESC"},
	} {
		var raw shardservice.RawColwireTarget
		direct := &shardservice.DirectSQLTarget{RawColwire: &raw}
		req := &shardservice.ShardRequest{
			Authority:            c.userAuth,
			Distribution:         tc.route.Distribution,
			Shard:                tc.route.Shard,
			AllocationGeneration: distribution.ShardAllocationGeneration(tc.route.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(tc.route.Command.RoutingVersion),
			OwnershipEpoch:       distribution.OwnershipEpoch(tc.route.Command.OwnershipEpoch),
			SQL:                  tc.sql,
			ReadPolicy:           shardservice.ReadStrong,
			ExecutionMode:        shardservice.ExecutionReadOnly,
			MaxResultBytes:       shardservice.MaxReplicatedSQLResultBytes,
		}
		for range 5 {
			if _, err := c.replicated.QuerySQLDirect(ctx, tc.route, req, direct); err != nil {
				t.Fatal(err)
			}
		}
		const iters = 50
		start := time.Now()
		for range iters {
			if _, err := c.replicated.QuerySQLDirect(ctx, tc.route, req, direct); err != nil {
				t.Fatal(err)
			}
		}
		elapsed := time.Since(start)
		magic := "COLW"
		if raw.IsCWPT && len(raw.Buf) >= 4 {
			magic = string(raw.Buf[:4])
		}
		t.Logf("%s [%s]: %.2f ms/op  %d wireB (%.2f B/row, %d rows)",
			tc.name, magic,
			float64(elapsed.Microseconds())/float64(iters*1000),
			len(raw.Buf),
			float64(len(raw.Buf))/float64(max(raw.RowCount, 1)),
			raw.RowCount)
	}
}
