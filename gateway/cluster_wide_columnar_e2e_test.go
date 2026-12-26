package gateway

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestLiveRF3ClusterWideColumnarPartitionDDLAndFailover(t *testing.T) {
	const (
		logsDDL = `CREATE TABLE logs (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, status INTEGER NOT NULL, service TEXT, host TEXT, body TEXT, latency_ms DOUBLE PRECISION) USING columnar PARTITION BY RANGE (ts) WITH (cluster_by='service,host,ts', partition_interval='3600000', retention='7d')`
		svcsDDL = `CREATE TABLE services (name TEXT PRIMARY KEY, tier INTEGER NOT NULL) USING columnar`
	)

	// 1. Cluster schema validator accepts partitioned wide columnar DDL + SEAL + EXPIRE PARTITIONS,
	//    and refuses unsupported variants fail-closed with 0A000.
	for _, ddl := range []string{
		logsDDL,
		svcsDDL,
	} {
		parsed, err := sqlast.ParseStatement(ddl)
		if err != nil {
			t.Fatalf("parse %q: %v", ddl, err)
		}
		if err := sqldriver.ValidateClusterSchemaStatement(ddl, parsed, sqldriver.ClusterSchemaProvisioning); err != nil {
			t.Fatalf("ValidateClusterSchemaStatement(provisioning, %q): %v", ddl, err)
		}
		if err := sqldriver.ValidateClusterSchemaStatement(ddl, parsed, sqldriver.ClusterSchemaOnline); err != nil {
			t.Fatalf("ValidateClusterSchemaStatement(online, %q): %v", ddl, err)
		}
	}
	for _, onlineDDL := range []string{
		`ALTER TABLE logs SEAL`,
		`ALTER TABLE logs EXPIRE PARTITIONS BEFORE 3600000`,
	} {
		parsed, err := sqlast.ParseStatement(onlineDDL)
		if err != nil {
			t.Fatalf("parse %q: %v", onlineDDL, err)
		}
		if err := sqldriver.ValidateClusterSchemaStatement(onlineDDL, parsed, sqldriver.ClusterSchemaOnline); err != nil {
			t.Fatalf("ValidateClusterSchemaStatement(online, %q): %v", onlineDDL, err)
		}
	}
	for _, badDDL := range []string{
		`CREATE TABLE bad_hash (id BIGINT PRIMARY KEY, ts BIGINT) USING columnar PARTITION BY HASH (ts)`,
		`CREATE TABLE bad_eng (id BIGINT PRIMARY KEY) USING bogus_engine`,
		`CREATE TABLE bad_opt (id BIGINT PRIMARY KEY, ts BIGINT) USING columnar PARTITION BY RANGE (ts) WITH (bogus_opt='1')`,
	} {
		parsed, err := sqlast.ParseStatement(badDDL)
		if err != nil {
			continue // refused at parse time (e.g. PARTITION BY HASH)
		}
		if err := sqldriver.ValidateClusterSchemaStatement(badDDL, parsed, sqldriver.ClusterSchemaOnline); err == nil {
			t.Fatalf("expected refusal for %q, got nil", badDDL)
		}
	}

	// 2. Start live 3-node RF3 Raft shard group for logs (USING columnar PARTITION BY RANGE (ts) WITH (...))
	//    and a second live 3-node RF3 Raft shard group for services (dimension table).
	tlsAuth := newGatewayTLSAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{61, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{62, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x61}
	userNode := rafttransport.NodeID{0x71}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}

	logsGroup := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist: "logs-data", shard: "all", allocGen: 1, keyRange: fullRange,
		baseTable: "logs", baseCreateSQL: logsDDL, nodeBase: 0x30, groupSalt: 0x61, endpointPref: "log",
	})
	svcsGroup := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist: "svcs-data", shard: "all", allocGen: 2, keyRange: fullRange,
		baseTable: "services", baseCreateSQL: svcsDDL, nodeBase: 0x40, groupSalt: 0x62, endpointPref: "svc",
	})

	// Verify all 3 RF3 members bound both tables as Columnar == true (durable VCSB).
	for m := 0; m < 3; m++ {
		if len(logsGroup.bases[m].Relations) == 0 || !logsGroup.bases[m].Relations[0].Columnar {
			t.Fatalf("logs member %d Columnar = false, want true", m)
		}
		if len(svcsGroup.bases[m].Relations) == 0 || !svcsGroup.bases[m].Relations[0].Columnar {
			t.Fatalf("services member %d Columnar = false, want true", m)
		}
	}

	logsManifest, err := distribution.NewManifest("logs-data", 17, []distribution.Shard{
		{ID: "all", AllocationGeneration: 1, Epoch: 11, Leaders: []distribution.EndpointID{"log-a", "log-b", "log-c"}, Range: fullRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	svcsManifest, err := distribution.NewManifest("svcs-data", 17, []distribution.Shard{
		{ID: "all", AllocationGeneration: 2, Epoch: 11, Leaders: []distribution.EndpointID{"svc-a", "svc-b", "svc-c"}, Range: fullRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "logs-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: "svcs-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "logs", Distribution: "logs-data", Columns: []string{"/id"}},
			{Table: "services", Distribution: "svcs-data", Columns: []string{"/name"}},
		},
		Manifests: []*distribution.Manifest{logsManifest, svcsManifest},
	}
	endpoints := map[distribution.EndpointID]string{
		"log-a": "127.0.0.2:41101", "log-b": "127.0.0.2:41102", "log-c": "127.0.0.2:41103",
		"log-native-a": logsGroup.rpcAddrs[0], "log-native-b": logsGroup.rpcAddrs[1], "log-native-c": logsGroup.rpcAddrs[2],
		"log-control-a": "127.0.0.2:41301", "log-control-b": "127.0.0.2:41302", "log-control-c": "127.0.0.2:41303",

		"svc-a": "127.0.0.2:42101", "svc-b": "127.0.0.2:42102", "svc-c": "127.0.0.2:42103",
		"svc-native-a": svcsGroup.rpcAddrs[0], "svc-native-b": svcsGroup.rpcAddrs[1], "svc-native-c": svcsGroup.rpcAddrs[2],
		"svc-control-a": "127.0.0.2:42301", "svc-control-b": "127.0.0.2:42302", "svc-control-c": "127.0.0.2:42303",
	}
	snap, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 5, nil, nil,
		[]ReplicatedShardDescriptor{logsGroup.descriptor, svcsGroup.descriptor},
		[]ReplicatedTableProfile{logsGroup.profile, svcsGroup.profile},
		[]ReplicatedTableDeclaration{
			{Table: "logs", CreateTable: logsDDL},
			{Table: "services", CreateTable: svcsDDL},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	_, _, _, _, server := openLiveRF3BundleGateway(t, tlsAuth, domain, gatewayNode, userAuth, snap)
	c := openSQLDiagnosticWireSession(t, server)
	q := func(sqlText string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, c, sqlText, 20*time.Second)
	}

	// 3. Replicate dimension & multi-hour log rows across all 3 RF3 nodes over PGWire.
	wireRequireOK(t, q(`INSERT INTO services (name, tier) VALUES ('auth', 1), ('billing', 1), ('metrics', 2), ('search', 3)`), 'I')

	const needleToken = "fatal_upstream_timeout_cluster_77"
	var b strings.Builder
	b.WriteString(`INSERT INTO logs (id, ts, status, service, host, body, latency_ms) VALUES `)
	services := []string{"auth", "billing", "metrics", "search"}
	hosts := []string{"host-a", "host-b", "host-c"}
	const totalRows = 120
	wantNeedle := 0
	for i := 1; i <= totalRows; i++ {
		if i > 1 {
			b.WriteByte(',')
		}
		hour := int64((i - 1) / 30) // 4 hourly windows: 0..3 * 3600000
		ts := hour*3_600_000 + int64(i%30)*60_000
		svc := services[i%len(services)]
		host := hosts[i%len(hosts)]
		status := 200
		if i%10 == 0 {
			status = 500
		}
		body := fmt.Sprintf("GET /api/v1/%s status=%d ok", svc, status)
		if i%15 == 0 {
			body = fmt.Sprintf("ERR %s service=%s host=%s", needleToken, svc, host)
			wantNeedle++
		}
		lat := float64(10 + (i*7)%90)
		fmt.Fprintf(&b, "(%d, %d, %d, '%s', '%s', '%s', %.1f)", i, ts, status, svc, host, body, lat)
	}
	wireRequireOK(t, q(b.String()), 'I')

	// Pre-failover sanity checks (COUNT, needle filter, equi-JOIN, time-bucket GROUP BY).
	rows := wireRows(t, q(`SELECT COUNT(*) FROM logs`))
	if len(rows) != 1 || rows[0][0] != fmt.Sprintf("%d", totalRows) {
		t.Fatalf("pre-failover COUNT(*) = %v, want [[%d]]", rows, totalRows)
	}
	rows = wireRows(t, q(fmt.Sprintf(`SELECT COUNT(*) FROM logs WHERE body LIKE '%%%s%%'`, needleToken)))
	if len(rows) != 1 || rows[0][0] != fmt.Sprintf("%d", wantNeedle) {
		t.Fatalf("pre-failover needle COUNT(*) = %v, want [[%d]]", rows, wantNeedle)
	}

	// Verify all 3 RF3 replicas reached the same applied index before leader kill.
	leaderIdx, oldTerm := waitForLiveShardLeader(t, logsGroup, 0, 1)
	wantApplied := logsGroup.applies[leaderIdx].Applied()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		synced := 0
		for m := 0; m < 3; m++ {
			if logsGroup.applies[m].Applied() >= wantApplied {
				synced++
			}
		}
		if synced == 3 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for m := 0; m < 3; m++ {
		if logsGroup.applies[m].Applied() < wantApplied {
			t.Fatalf("replica %d lagging before failover: got applied=%d want>=%d", m, logsGroup.applies[m].Applied(), wantApplied)
		}
	}

	// 4. KILL current Raft leader on logs shard and elect a new leader from the surviving 2/3 quorum!
	logsGroup.stopMember[leaderIdx]()
	newLeaderIdx, newTerm := waitForLiveShardLeader(t, logsGroup, uint64(leaderIdx+1), oldTerm+1)
	t.Logf("RF3 logs failover: oldLeader=m%d(term=%d) -> newLeader=m%d(term=%d)", leaderIdx+1, oldTerm, newLeaderIdx+1, newTerm)

	// 5. Verify 100% exact SQL queries from the promoted follower with ZERO data loss!
	rows = wireRows(t, q(`SELECT COUNT(*) FROM logs`))
	if len(rows) != 1 || rows[0][0] != fmt.Sprintf("%d", totalRows) {
		t.Fatalf("post-failover COUNT(*) = %v, want [[%d]]", rows, totalRows)
	}
	rows = wireRows(t, q(fmt.Sprintf(`SELECT id, service FROM logs WHERE body LIKE '%%%s%%' ORDER BY id`, needleToken)))
	if len(rows) != wantNeedle {
		t.Fatalf("post-failover needle rows = %d (%v), want %d", len(rows), rows, wantNeedle)
	}
	// Cross-shard equi-JOIN between logs (promoted follower) and services.
	rows = wireRows(t, q(`SELECT s.tier, COUNT(*) FROM logs l JOIN services s ON l.service = s.name GROUP BY s.tier ORDER BY s.tier`))
	if len(rows) != 3 {
		t.Fatalf("post-failover equi-JOIN groups = %v, want 3 tiers", rows)
	}
	var joinTotal int
	for _, r := range rows {
		var cnt int
		_, _ = fmt.Sscanf(r[1], "%d", &cnt)
		joinTotal += cnt
	}
	if joinTotal != totalRows {
		t.Fatalf("post-failover equi-JOIN total = %d, want %d (%v)", joinTotal, totalRows, rows)
	}
	// Time-bucket GROUP BY query post-failover.
	rows = wireRows(t, q(`SELECT (ts / 3600000) * 3600000, COUNT(*) FROM logs GROUP BY 1 ORDER BY 1`))
	if len(rows) != 4 {
		t.Fatalf("post-failover time-bucket groups = %v, want 4 hourly buckets", rows)
	}
	for i, r := range rows {
		wantBucket := fmt.Sprintf("%d", int64(i)*3_600_000)
		if r[0] != wantBucket || r[1] != "30" {
			t.Fatalf("post-failover bucket %d = %v, want [%s 30]", i, r, wantBucket)
		}
	}

	// Verify writes continue cleanly on the promoted follower post-failover!
	wireRequireOK(t, q(`INSERT INTO logs (id, ts, status, service, host, body, latency_ms) VALUES (999, 14400000, 200, 'auth', 'host-a', 'post_failover_write', 12.0)`), 'I')
	rows = wireRows(t, q(`SELECT body FROM logs WHERE id = 999`))
	if len(rows) != 1 || rows[0][0] != `"post_failover_write"` {
		t.Fatalf("post-failover write readback = %v, want [[\"post_failover_write\"]]", rows)
	}
}

func TestWideColumnarMultiBlockVTT1SealExpireAndCompressedQueries(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "wide_rf3_replica.vdb")
	db, err := sqldriver.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()

	execMust := func(sqlText string) {
		t.Helper()
		prep, err := sess.Prepare(ctx, sqlText)
		if err != nil {
			t.Fatalf("prepare %q: %v", sqlText, err)
		}
		defer prep.Close()
		if _, err := prep.Exec(ctx, nil); err != nil {
			t.Fatalf("exec %q: %v", sqlText, err)
		}
	}

	execMust(`CREATE TABLE logs (id BIGINT PRIMARY KEY, ts BIGINT NOT NULL, status INTEGER NOT NULL, service TEXT, host TEXT, body TEXT, latency_ms DOUBLE PRECISION) USING columnar PARTITION BY RANGE (ts) WITH (cluster_by='service,host,ts', partition_interval='3600000', retention='7d')`)
	execMust(`CREATE TABLE services (name TEXT PRIMARY KEY, tier INTEGER NOT NULL) USING columnar`)
	execMust(`INSERT INTO services (name, tier) VALUES ('auth', 1), ('billing', 1), ('metrics', 2)`)

	// Directly build 3 wide VCSB blocks (one per hourly partition, 65,536 rows in block 1 to force multi-page
	// PageOverflow + VTT1 Binary-Fuse3 skip filters!) using durable.PrepareColumnarWideBlock + PutColumnarWideBlocks.
	const (
		wideBlockRows = storeio.ColumnarWideLeafMaxRows // 65,536 rows -> triggers PageOverflow + VTT1
		needleText    = "fatal_overflow_needle_cluster_99"
	)
	services := []string{"auth", "billing", "metrics", "search"}
	hosts := []string{"node-01", "node-02", "node-03", "node-04"}
	logSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "ts", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "service", Type: columnbatch.TypeBytes},
		{Name: "host", Type: columnbatch.TypeBytes},
		{Name: "body", Type: columnbatch.TypeBytes},
		{Name: "latency_ms", Type: columnbatch.TypeFloat64},
	}

	dir := t.TempDir()
	var (
		partFiles  []*os.File
		partTables []*durable.Table
		partSnaps  []durable.Snapshot
	)
	defer func() {
		for i := range partSnaps {
			_ = partSnaps[i].Close()
		}
		for i := range partTables {
			_ = partTables[i].Close()
		}
		for i := range partFiles {
			_ = partFiles[i].Close()
		}
	}()

	var wantNeedle, wantJoinInner, wantBuckets int
	bucketWidth := int64(600_000)
	refBuckets := make(map[int64]uint64)
	var wideBuilder storeio.ColumnarWideLeafBuilder
	nw := columnbatch.NullWords(wideBlockRows)
	for blkIdx := 0; blkIdx < 3; blkIdx++ {
		rows := wideBlockRows
		wb := &columnbatch.WideBatch{}
		wb.ResetSchema(logSpecs...)
		for i := range wb.Cols {
			wb.Cols[i].Rows = rows
			wb.Cols[i].Nulls = make([]uint64, nw)
		}
		wb.Cols[0].I64 = make([]int64, rows)
		wb.Cols[1].I64 = make([]int64, rows)
		wb.Cols[2].I64 = make([]int64, rows)
		wb.Cols[3].Refs = make([]uint64, rows)
		wb.Cols[4].Refs = make([]uint64, rows)
		wb.Cols[5].Refs = make([]uint64, rows)
		wb.Cols[6].F64 = make([]float64, rows)
		keys := make([][]byte, rows)
		baseTS := int64(blkIdx) * 3_600_000
		for r := 0; r < rows; r++ {
			id := int64(blkIdx*wideBlockRows + r + 1)
			ts := baseTS + int64(r%3600)*1000
			svc := services[(r+blkIdx)%len(services)]
			host := hosts[(r/8+blkIdx)%len(hosts)]
			status := int64(200)
			if r%19 == 0 {
				status = 500
			}
			body := fmt.Sprintf("INFO request service=%s host=%s status=%d payload=normal_ok_%d", svc, host, status, r%64)
			if blkIdx == 2 && r == 12345 {
				body = fmt.Sprintf("ERROR %s service=%s host=%s", needleText, svc, host)
				wantNeedle++
			}
			wb.Cols[0].I64[r] = id
			wb.Cols[1].I64[r] = ts
			wb.Cols[2].I64[r] = status
			sOff := len(wb.Cols[3].Arena)
			wb.Cols[3].Arena = append(wb.Cols[3].Arena, svc...)
			wb.Cols[3].Refs[r] = columnbatch.PackRef(sOff, len(svc))
			hOff := len(wb.Cols[4].Arena)
			wb.Cols[4].Arena = append(wb.Cols[4].Arena, host...)
			wb.Cols[4].Refs[r] = columnbatch.PackRef(hOff, len(host))
			bOff := len(wb.Cols[5].Arena)
			wb.Cols[5].Arena = append(wb.Cols[5].Arena, body...)
			wb.Cols[5].Refs[r] = columnbatch.PackRef(bOff, len(body))
			wb.Cols[6].F64[r] = float64(5 + r%80)
			wb.Rows++
			keys[r] = []byte(fmt.Sprintf("%012d", id))
			if svc == "auth" || svc == "billing" || svc == "metrics" {
				wantJoinInner++
			}
			refBuckets[ts/bucketWidth]++
		}
		prepared, err := durable.PrepareColumnarWideBlock(keys, wb, []int{3, 4, 1}, []int{3, 5}, uint64(blkIdx*wideBlockRows+1), &wideBuilder)
		if err != nil {
			t.Fatalf("PrepareColumnarWideBlock(%d): %v", blkIdx, err)
		}
		f, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf("logs_p%d.vjc", blkIdx)), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			t.Fatal(err)
		}
		tbl, err := durable.Create(f, durable.Options{
			ColumnarCols: logSpecs,
			Durability:   durable.DurabilitySync,
		})
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := tbl.PutColumnarWideBlocks([]durable.PreparedWideBlock{prepared}); err != nil {
			_ = tbl.Close()
			_ = f.Close()
			t.Fatal(err)
		}
		var snap durable.Snapshot
		if err := tbl.SnapshotInto(&snap); err != nil {
			_ = tbl.Close()
			_ = f.Close()
			t.Fatal(err)
		}
		partFiles = append(partFiles, f)
		partTables = append(partTables, tbl)
		partSnaps = append(partSnaps, snap)
	}
	wantBuckets = len(refBuckets)

	// Build dimension table (EncDict) for zero-decompression equi-JOIN.
	dimFile, err := os.OpenFile(filepath.Join(dir, "dim_services.vjc"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dimFile.Close() }()
	dimSpecs := []columnbatch.ColSpec{
		{Name: "name", Type: columnbatch.TypeBytes},
		{Name: "tier", Type: columnbatch.TypeInt64},
	}
	dimTbl, err := durable.Create(dimFile, durable.Options{
		ColumnarCols: dimSpecs,
		Durability:   durable.DurabilitySync,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dimTbl.Close() }()
	dimBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dimBatch)
	dimBatch.ResetSchema(dimSpecs...)
	for rep := 0; rep < 4; rep++ {
		for _, pair := range []struct {
			name string
			tier int64
		}{{"auth", 1}, {"billing", 1}, {"metrics", 2}} {
			dimBatch.Cols[0].AppendBytes([]byte(pair.name))
			dimBatch.Cols[1].AppendInt64(pair.tier)
			dimBatch.Rows++
		}
	}
	dimKeys := make([][]byte, dimBatch.Rows)
	for i := range dimKeys {
		dimKeys[i] = []byte(fmt.Sprintf("d%03d", i))
	}
	if err := dimTbl.PutColumnarBatches(dimKeys, []*columnbatch.Batch{dimBatch}); err != nil {
		t.Fatal(err)
	}
	if _, err := dimTbl.SealWideColumnar(nil, []int{0}); err != nil {
		t.Fatal(err)
	}
	var dimSnap durable.Snapshot
	if err := dimTbl.SnapshotInto(&dimSnap); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dimSnap.Close() }()

	// Zero-decompression Needle COUNT(*) + VTT1 skip verification across all 3 wide blocks!
	var sc query.CompressedExecScratch
	needlePreds := []query.CompressedPredicate{
		{Kind: query.PredBytesLike, Col: 5, Pattern: "%" + needleText + "%", PatternBytes: []byte("%" + needleText + "%")},
	}
	var totalNeedle uint64
	var totalSkippedVTT1, totalOverflowRead int
	for _, snap := range partSnaps {
		st, err := query.ScanCompressedFiltered(&snap, needlePreds, nil, &sc, nil)
		if err != nil {
			t.Fatalf("ScanCompressedFiltered: %v", err)
		}
		totalNeedle += st.RowsMatched
		totalSkippedVTT1 += st.BlocksSkippedVTT1
		totalOverflowRead += st.OverflowBlocksRead
	}
	if totalNeedle != uint64(wantNeedle) {
		t.Fatalf("VTT1 needle COUNT(*) = %d, want %d", totalNeedle, wantNeedle)
	}
	if totalSkippedVTT1 < 2 {
		t.Fatalf("expected >=2 blocks skipped via VTT1 Binary-Fuse3 filter, got %d", totalSkippedVTT1)
	}
	t.Logf("wide multi-block needle: rows=%d matched=%d skipped_vtt1=%d overflow_read=%d",
		3*wideBlockRows, totalNeedle, totalSkippedVTT1, totalOverflowRead)

	// Zero-decompression absent needle must skip 100% of blocks with 0 overflow reads!
	absentPreds := []query.CompressedPredicate{
		{Kind: query.PredBytesLike, Col: 5, Pattern: "%definitely_absent_needle_xyz_00%", PatternBytes: []byte("%definitely_absent_needle_xyz_00%")},
	}
	for bi, snap := range partSnaps {
		st, err := query.ScanCompressedFiltered(&snap, absentPreds, nil, &sc, nil)
		if err != nil {
			t.Fatalf("absent scan block %d: %v", bi, err)
		}
		if st.BlocksSkippedVTT1 != st.BlocksTotal || st.OverflowBlocksRead != 0 {
			t.Fatalf("block %d absent needle expected 100%% VTT1 skip & 0 overflow reads, got %+v", bi, st)
		}
	}

	// Zero-decompression Equi-JOIN across all 3 wide blocks!
	var gotJoin uint64
	for bi, snap := range partSnaps {
		cnt, _, err := query.CompressedDictHashJoin(&dimSnap, 0, &snap, 3, columnbatch.JoinInner, nil, &sc)
		if err != nil {
			t.Fatalf("CompressedDictHashJoin block %d: %v", bi, err)
		}
		gotJoin += cnt
	}
	// dim repeats each service 4 times.
	if gotJoin != uint64(wantJoinInner*4) {
		t.Fatalf("compressed equi-JOIN count = %d, want %d", gotJoin, wantJoinInner*4)
	}

	// Zero-decompression TimeBucket aggregation across all 3 wide blocks!
	gotBuckets := make(map[int64]uint64)
	for bi, snap := range partSnaps {
		bks, _, err := query.CompressedTimeBucketAgg(&snap, 1, bucketWidth, nil, &sc, nil)
		if err != nil {
			t.Fatalf("CompressedTimeBucketAgg block %d: %v", bi, err)
		}
		for _, bk := range bks {
			gotBuckets[bk.Bucket] += bk.Count
		}
	}
	if len(gotBuckets) != wantBuckets {
		t.Fatalf("time buckets len=%d, want %d", len(gotBuckets), wantBuckets)
	}
	for bk, want := range refBuckets {
		if gotBuckets[bk] != want {
			t.Fatalf("bucket %d got=%d want=%d", bk, gotBuckets[bk], want)
		}
	}

	// Verify ALTER TABLE logs SEAL and ALTER TABLE logs EXPIRE PARTITIONS BEFORE 3600000 on SQL engine!
	execMust(`INSERT INTO logs (id, ts, status, service, host, body, latency_ms) VALUES (1, 1000, 200, 'auth', 'node-01', 'hour0', 1.0), (2, 4000000, 200, 'billing', 'node-02', 'hour1', 2.0), (3, 7500000, 500, 'metrics', 'node-03', 'hour2', 3.0)`)
	execMust(`ALTER TABLE logs SEAL`)
	execMust(`ALTER TABLE logs EXPIRE PARTITIONS BEFORE 3600000`)
	prep, err := sess.Prepare(ctx, `SELECT COUNT(*) FROM logs`)
	if err != nil {
		t.Fatal(err)
	}
	defer prep.Close()
	rset, err := prep.Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rset.Close()
	if !rset.Next() {
		t.Fatalf("expected COUNT(*) row after EXPIRE PARTITIONS")
	}
	cell := rset.Cell(0)
	if got := string(cell.JSON()); got != "2" {
		t.Fatalf("COUNT(*) after EXPIRE PARTITIONS BEFORE 3600000 = %q, want \"2\"", got)
	}
}
