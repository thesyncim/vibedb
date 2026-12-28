package gateway

import (
	"errors"
	"math"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
)

func gatewayTestStatistics() []TableStatistics {
	return []TableStatistics{{
		Table:    "messages",
		Rows:     Estimate{Value: 10_000, Lower: 9_000, Upper: 12_000, Confidence: .95},
		RowBytes: Estimate{Value: 200, Lower: 100, Upper: 256, Confidence: .9},
		Partitions: []PartitionStatistics{
			{Partition: "-80", Rows: Estimate{Value: 5_500, Upper: 7_000, Confidence: .9}},
			{Partition: "80-", Rows: Estimate{Value: 4_500, Upper: 5_000, Confidence: .9}},
		},
		Columns: []ColumnStatistics{{
			Path: "/tenant_id", Distinct: Estimate{Value: 1000, Upper: 1200, Confidence: .9},
			MostCommon: []ValueFrequency{{Value: `"acme"`, Frequency: .1}},
		}},
	}}
}

func TestUpdateTableStatisticsRepeatedBatch(t *testing.T) {
	holder := NewCatalogHolder(testSnapshot(t, 1))
	first := gatewayTestStatistics()[0]
	second := gatewayTestStatistics()[0]
	second.Columns[0].Path = "/user"
	second.Partitions = append(second.Partitions, PartitionStatistics{Partition: "retired"})
	updates := []TableStatistics{first, {Table: "unknown"}, second}
	if err := holder.UpdateTableStatistics(updates, []string{"messages"}); err != nil {
		t.Fatal(err)
	}
	got := holder.LiveStatisticsDescriptors()
	if len(got) != 1 || got[0].Table != "messages" || len(got[0].Partitions) != 2 ||
		len(got[0].Columns) != 2 || got[0].Columns[0].Path != "/tenant_id" || got[0].Columns[1].Path != "/user" {
		t.Fatalf("partial update = %+v", got)
	}
	if err := holder.UpdateTableStatistics(updates[:1], []string{"another", "messages"}); err != nil {
		t.Fatal(err)
	}
	if got = holder.LiveStatisticsDescriptors(); len(got) != 1 || len(got[0].Columns) != 2 {
		t.Fatalf("partial table set = %+v", got)
	}
	if err := holder.UpdateTableStatistics(updates[:1], nil); err != nil {
		t.Fatal(err)
	}
	got = holder.LiveStatisticsDescriptors()
	if len(got) != 1 || len(got[0].Columns) != 1 || got[0].Columns[0].Path != "/tenant_id" {
		t.Fatalf("full update = %+v", got)
	}
}

func TestPartialStatisticsMergeGroupsByPathSetAndPartition(t *testing.T) {
	group := func(n float64, paths ...string) GroupStatistics {
		return GroupStatistics{Paths: paths, Distinct: queryplanner.ExactEstimate(n)}
	}
	old := group(20, "/a", "/b")
	kept := group(12, "/b", "/c")
	replacement := group(17, "/b", "/a")
	added := group(6, "/c", "/a")
	previous := TableStatistics{
		Groups: []GroupStatistics{old, kept},
		Partitions: []PartitionStatistics{
			{Partition: "left", Groups: []GroupStatistics{old, kept}},
			{Partition: "right", Groups: []GroupStatistics{old}},
		},
	}
	update := TableStatistics{
		Groups: []GroupStatistics{replacement, added},
		Partitions: []PartitionStatistics{
			{Partition: "right", Groups: []GroupStatistics{added}},
			{Partition: "left", Groups: []GroupStatistics{replacement}},
		},
	}
	got := mergePartialTableStatistics(previous, update)
	want := TableStatistics{
		Groups: []GroupStatistics{replacement, kept, added},
		Partitions: []PartitionStatistics{
			{Partition: "right", Groups: []GroupStatistics{old, added}},
			{Partition: "left", Groups: []GroupStatistics{replacement, kept}},
		},
		Columns: []ColumnStatistics{},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("merged statistics = %+v, want %+v", got, want)
	}
	if replacement.Paths[0] != "/b" || added.Paths[0] != "/c" {
		t.Fatal("merge reordered group coordinates in the input")
	}
}

func TestSnapshotStatisticsPersistAndPlan(t *testing.T) {
	snapshot, err := NewSnapshotWithPlannerMetadata(
		testConfig(t), testEndpoints(), 7, nil, gatewayTestStatistics(),
	)
	if err != nil {
		t.Fatal(err)
	}
	stats, ok := snapshot.Statistics("messages")
	if !ok || stats.Rows().Value != 10_000 || stats.RowBytes().Upper != 256 {
		t.Fatalf("statistics = %+v/%v", stats, ok)
	}
	if snapshot.PlannerStatisticsBytes() == 0 {
		t.Fatal("statistics metadata reports zero retained bytes")
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		table, _ := snapshot.Statistics("messages")
		column, _ := table.Column("/tenant_id")
		_ = column.EqualitySelectivity(`"acme"`)
	}); allocs != 0 {
		t.Fatalf("snapshot statistics lookup allocations = %v, want 0", allocs)
	}

	executor := newRouteExecutor(t, snapshot)
	physical, err := routeSQL(t, executor, snapshot, `SELECT n FROM messages`, ClassBatch)
	if err != nil {
		t.Fatal(err)
	}
	if physical.physical == nil || physical.physical.Expression.Op != queryplanner.OpGather ||
		len(physical.physical.Children) != 1 || physical.physical.Children[0].Expression.Op != queryplanner.OpRemoteQuery {
		t.Fatalf("physical plan:\n%s", physical.physical)
	}
	// All shards are selected, so the risk-aware remote IO estimate uses the
	// table's upper row and width bounds: 12,000 * 256.
	if got, want := physical.physical.Children[0].Cost.IO, float64(12_000*256); got != want {
		t.Fatalf("remote IO cost = %v, want %v", got, want)
	}

	prepared, err := snapshot.Prepare(t.Context(),
		`SELECT n FROM messages WHERE tenant_id = 'acme'`)
	if err != nil {
		t.Fatal(err)
	}
	bound, err := prepared.Bind(nil)
	if err != nil {
		t.Fatal(err)
	}
	route := routeBoundPlan(t, bound)
	scanRows, scanBytes, outputRows, width := snapshot.distributedEstimates(bound, route)
	wantScan := 0.0
	for _, target := range route.Targets {
		partition, ok := stats.PartitionRows(string(target.Shard))
		if !ok {
			t.Fatalf("missing partition statistics for %s", target.Shard)
		}
		wantScan += partition.Upper
	}
	if scanRows != wantScan || scanBytes != wantScan*256 ||
		outputRows != min(wantScan, 1_200.0) || width != 256 {
		t.Fatalf("predicate estimates = scan=%v bytes=%v output=%v width=%v, want scan=%v bytes=%v output=%v width=256",
			scanRows, scanBytes, outputRows, width, wantScan, wantScan*256, min(wantScan, 1_200.0))
	}

	emptyPrepared, err := snapshot.Prepare(t.Context(),
		`SELECT n FROM messages WHERE tenant_id = 'a' AND tenant_id = 'b'`)
	if err != nil {
		t.Fatal(err)
	}
	emptyBound, err := emptyPrepared.Bind(nil)
	if err != nil {
		t.Fatal(err)
	}
	emptyRoute := routeBoundPlan(t, emptyBound)
	if scan, bytes, output, _ := snapshot.distributedEstimates(emptyBound, emptyRoute); scan != 0 || bytes != 0 || output != 0 {
		t.Fatalf("empty-route estimates = scan=%v bytes=%v output=%v, want zero", scan, bytes, output)
	}

	path := filepath.Join(t.TempDir(), "catalog.json")
	if err := SaveSnapshot(path, snapshot); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadSnapshot(path)
	if err != nil {
		t.Fatal(err)
	}
	loadedStats, ok := loaded.Statistics("messages")
	if !ok || loadedStats.Rows().Value != 10_000 || loadedStats.RowBytes().Upper != 256 {
		t.Fatalf("loaded statistics = %+v/%v", loadedStats, ok)
	}
	if partition, ok := loadedStats.PartitionRows("-80"); !ok || partition.Upper != 7_000 {
		t.Fatalf("loaded partition statistics = %+v/%v", partition, ok)
	}
}

func TestDistributedEstimatesAccountForEveryColocatedJoinTable(t *testing.T) {
	config := testConfig(t)
	config.Placements = append(config.Placements, distribution.TablePlacement{
		Table: "users", Distribution: "tenant_data", Columns: []string{"/tenant_id"},
	})
	statistics := gatewayTestStatistics()
	statistics = append(statistics, TableStatistics{
		Table:    "users",
		Rows:     Estimate{Value: 1_800, Lower: 1_500, Upper: 2_000, Confidence: .9},
		RowBytes: Estimate{Value: 48, Lower: 32, Upper: 64, Confidence: .9},
		Partitions: []PartitionStatistics{
			{Partition: "-80", Rows: Estimate{Value: 1_000, Upper: 1_200, Confidence: .9}},
			{Partition: "80-", Rows: Estimate{Value: 800, Upper: 800, Confidence: .9}},
		},
	})
	snapshot, err := NewSnapshotWithPlannerMetadata(config, testEndpoints(), 1, nil, statistics)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := snapshot.Prepare(t.Context(), `
		SELECT messages.n
		FROM messages JOIN users ON messages.tenant_id = users.tenant_id`)
	if err != nil {
		t.Fatal(err)
	}
	bound, err := prepared.Bind(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(bound.tables) != 2 || bound.tables[0] != "messages" || bound.tables[1] != "users" {
		t.Fatalf("physical relation list = %v", bound.tables)
	}
	route := routeBoundPlan(t, bound)
	if err := bound.ValidateRoute(route); err != nil {
		t.Fatal(err)
	}
	scanRows, scanBytes, outputRows, width := snapshot.distributedEstimates(bound, route)
	const (
		wantScanRows   = 14_000.0
		wantScanBytes  = 12_000.0*256 + 2_000.0*64
		wantOutputRows = 12_000.0 * 2_000.0
		wantWidth      = 320.0
	)
	if scanRows != wantScanRows || scanBytes != wantScanBytes ||
		outputRows != wantOutputRows || width != wantWidth {
		t.Fatalf("join estimates = rows=%v bytes=%v output=%v width=%v, want %v/%v/%v/%v",
			scanRows, scanBytes, outputRows, width,
			wantScanRows, wantScanBytes, wantOutputRows, wantWidth)
	}
	physical, _, err := optimizeDistributedPlan(
		t.Context(), snapshot, bound, route, DefaultProfiles()[ClassBatch],
	)
	if err != nil {
		t.Fatal(err)
	}
	if physical.Expression.Op != queryplanner.OpGather || len(physical.Children) != 1 ||
		physical.Children[0].Cost.IO != wantScanBytes {
		t.Fatalf("join physical cost did not retain all scan bytes:\n%s", physical)
	}
}

func TestSnapshotStatisticsRejectUnplacedTable(t *testing.T) {
	statistics := gatewayTestStatistics()
	statistics[0].Table = "missing"
	_, err := NewSnapshotWithPlannerMetadata(testConfig(t), testEndpoints(), 1, nil, statistics)
	if !errors.Is(err, ErrInvalidCatalog) {
		t.Fatalf("error = %v, want ErrInvalidCatalog", err)
	}
}

func TestSnapshotStatisticsRejectInactivePartition(t *testing.T) {
	statistics := gatewayTestStatistics()
	statistics[0].Partitions[0].Partition = "retired"
	_, err := NewSnapshotWithPlannerMetadata(testConfig(t), testEndpoints(), 1, nil, statistics)
	if !errors.Is(err, ErrInvalidCatalog) {
		t.Fatalf("error = %v, want ErrInvalidCatalog", err)
	}
}

func BenchmarkDistributedEstimatesSkewedPointRoute(b *testing.B) {
	snapshot, err := NewSnapshotWithPlannerMetadata(
		testConfig(b), testEndpoints(), 7, nil, gatewayTestStatistics(),
	)
	if err != nil {
		b.Fatal(err)
	}
	prepared, err := snapshot.Prepare(b.Context(),
		`SELECT n FROM messages WHERE tenant_id = 'acme'`)
	if err != nil {
		b.Fatal(err)
	}
	bound, err := prepared.Bind(nil)
	if err != nil {
		b.Fatal(err)
	}
	route := routeBoundPlan(b, bound)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_, _, _, _ = snapshot.distributedEstimates(bound, route)
	}
}

func TestGatewayVCS1BridgeRoundTripAndUnifiedSelectivity(t *testing.T) {
	ts := TableStatistics{
		Table:    "events",
		Rows:     queryplanner.ExactEstimate(100_000),
		RowBytes: queryplanner.ExactEstimate(128),
		Columns: []ColumnStatistics{
			{
				Path:          "/city",
				Distinct:      queryplanner.ExactEstimate(100),
				NullFraction:  0.0,
				AvgValueBytes: 8,
				MostCommon: []ValueFrequency{
					{Value: `"paris"`, Frequency: 0.01},
					{Value: `"london"`, Frequency: 0.05},
				},
			},
			{
				Path:          "/country",
				Distinct:      queryplanner.ExactEstimate(10),
				NullFraction:  0.0,
				AvgValueBytes: 2,
				MostCommon: []ValueFrequency{
					{Value: `"fr"`, Frequency: 0.10},
					{Value: `"uk"`, Frequency: 0.20},
				},
			},
			{
				Path:          "/age",
				Distinct:      queryplanner.ExactEstimate(50),
				NullFraction:  0.10,
				AvgValueBytes: 8,
				MostCommon: []ValueFrequency{
					{Value: `25`, Frequency: 0.05},
				},
				Histogram: []HistogramBucket{
					{Upper: `20`, Frequency: 0.225, Distinct: 12},
					{Upper: `40`, Frequency: 0.45, Distinct: 25},
					{Upper: `60`, Frequency: 0.675, Distinct: 37},
					{Upper: `80`, Frequency: 0.90, Distinct: 50},
				},
			},
			{
				Path:          "/active",
				Distinct:      queryplanner.ExactEstimate(2),
				NullFraction:  0.0,
				AvgValueBytes: 1,
				MostCommon: []ValueFrequency{
					{Value: `true`, Frequency: 0.80},
					{Value: `false`, Frequency: 0.20},
				},
			},
		},
	}
	colIDs := bytemap.NewTable[uint32](4)
	for i, path := range []string{"/city", "/country", "/age", "/active"} {
		colIDs.PutString(path, uint32(i+1))
	}
	colNames := map[uint32]string{1: "/city", 2: "/country", 3: "/age", 4: "/active"}
	corrs := []storeio.VCS1CorrEntry{
		{ColA: 2, ColB: 1, CorrMilli: 980, FDABMilli: 0, FDBAMilli: 1000, Flags: storeio.VCS1CorrFlagVFD1, JointNDV: 100},
	}

	raw, err := EncodeVCS1FromTableStatisticsInto(nil, ts, colIDs, corrs, 42)
	if err != nil {
		t.Fatalf("EncodeVCS1FromTableStatisticsInto: %v", err)
	}
	var view storeio.VCS1StatsView
	if err := storeio.OpenVCS1Into(raw, &view); err != nil {
		t.Fatalf("OpenVCS1Into: %v", err)
	}
	if view.RowCount != 100_000 || view.ColCount != 4 || view.Generation != 42 || view.CorrCount != 1 {
		t.Fatalf("unexpected VCS1 view header: %+v", view)
	}

	// Reverse bridge back to TableStatistics.
	rt, err := TableStatisticsFromVCS1("events", &view, colNames)
	if err != nil {
		t.Fatalf("TableStatisticsFromVCS1: %v", err)
	}
	if rt.Table != "events" || rt.Rows.Value != 100_000 || len(rt.Columns) != 4 {
		t.Fatalf("unexpected round-trip TableStatistics: %+v", rt)
	}
	if math.Abs(rt.Columns[2].NullFraction-0.10) > 1e-6 {
		t.Fatalf("age NullFraction got=%.6f want=0.10", rt.Columns[2].NullFraction)
	}

	// Compact TableStatistic -> VCS1 bridge parity check.
	cat, err := queryplanner.NewStatisticsCatalog(7, []TableStatistics{ts})
	if err != nil {
		t.Fatalf("NewStatisticsCatalog: %v", err)
	}
	compact, ok := cat.Table("events")
	if !ok {
		t.Fatal("missing events TableStatistic")
	}
	raw2, err := EncodeVCS1FromTableStatisticInto(nil, compact, colIDs, corrs, 7)
	if err != nil {
		t.Fatalf("EncodeVCS1FromTableStatisticInto: %v", err)
	}
	var view2 storeio.VCS1StatsView
	if err := storeio.OpenVCS1Into(raw2, &view2); err != nil {
		t.Fatalf("OpenVCS1Into(raw2): %v", err)
	}

	// Selectivity parity: gateway TableStatistic vs VCS1 unified CBOSelectivityANDWithFD.
	pCity := query.CBOPredicate{ColID: 1, Op: query.CBOPredEq, Kind: storeio.VCS1KindString, Key: storeio.VCS1OrderKeyString("paris"), Hash: storeio.VCS1HashString("paris")}
	pCountry := query.CBOPredicate{ColID: 2, Op: query.CBOPredEq, Kind: storeio.VCS1KindString, Key: storeio.VCS1OrderKeyString("fr"), Hash: storeio.VCS1HashString("fr")}
	cityCol, _ := compact.Column("/city")
	wantCitySel := cityCol.EqualitySelectivity(`"paris"`)
	if got := query.CBOSelectivity(&view2, pCity); math.Abs(got-wantCitySel) > 1e-5 {
		t.Fatalf("city sel parity mismatch: vcs1=%.6f gateway=%.6f", got, wantCitySel)
	}

	fds := &query.FDGraph{
		Edges: []query.FDEdge{{TableID: 1, DetColID: 1, DepColID: 2, Exact: true, NullSafe: true}},
	}
	gotUnified := UnifiedCBOSelectivityAND(&view2, fds, 1, []query.CBOPredicate{pCity, pCountry})
	gotLocal := query.CBOSelectivityANDWithFD(&view2, fds, 1, []query.CBOPredicate{pCity, pCountry})
	if gotUnified != gotLocal || math.Abs(gotUnified-0.01) > 1e-5 {
		t.Fatalf("unified FD sel=%.6f local=%.6f want=0.01", gotUnified, gotLocal)
	}
	est, ok := estimateBoundSelectivityWithVCS1(&view2, fds, 1, []query.CBOPredicate{pCity, pCountry})
	if !ok || math.Abs(est.Value-0.01) > 1e-5 {
		t.Fatalf("estimateBoundSelectivityWithVCS1 = (%+v,%v), want 0.01", est, ok)
	}

	// Warm zero-alloc gate.
	if allocs := testing.AllocsPerRun(200, func() {
		_ = UnifiedCBOSelectivityAND(&view2, fds, 1, []query.CBOPredicate{pCity, pCountry})
		_, _ = estimateBoundSelectivityWithVCS1(&view2, fds, 1, []query.CBOPredicate{pCity, pCountry})
	}); allocs != 0 {
		t.Fatalf("UnifiedCBOSelectivityAND warm allocs=%.2f, want 0", allocs)
	}

	// Fail-closed error checks.
	if _, err := TableStatisticsFromVCS1("x", nil, nil); !errors.Is(err, ErrInvalidVCS1Bridge) {
		t.Fatalf("expected ErrInvalidVCS1Bridge on nil view, got %v", err)
	}
	// An explicit directory omits unlisted paths.
	subset := bytemap.NewTable[uint32](1)
	subset.PutString("/age", 3)
	raw, err = EncodeVCS1FromTableStatisticsInto(nil, ts, subset, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := storeio.OpenVCS1Into(raw, &view); err != nil || view.ColCount != 1 {
		t.Fatalf("subset column count = %d, err = %v", view.ColCount, err)
	}

	badIDs := bytemap.NewTable[uint32](2)
	badIDs.PutString("/city", 1)
	badIDs.PutString("/country", 1)
	if _, err := EncodeVCS1FromTableStatisticsInto(nil, ts, badIDs, nil, 1); !errors.Is(err, ErrInvalidVCS1Bridge) {
		t.Fatalf("expected ErrInvalidVCS1Bridge on duplicate colID, got %v", err)
	}
}

var gatewayCBOSink float64

func BenchmarkGatewayUnifiedCBOSelectivity(b *testing.B) {
	ts := TableStatistics{
		Table:    "events",
		Rows:     queryplanner.ExactEstimate(100_000),
		RowBytes: queryplanner.ExactEstimate(128),
		Columns: []ColumnStatistics{
			{Path: "/city", Distinct: queryplanner.ExactEstimate(100), MostCommon: []ValueFrequency{{Value: `"paris"`, Frequency: 0.01}}},
			{Path: "/country", Distinct: queryplanner.ExactEstimate(10), MostCommon: []ValueFrequency{{Value: `"fr"`, Frequency: 0.10}}},
		},
	}
	raw, err := EncodeVCS1FromTableStatisticsInto(nil, ts, nil, nil, 1)
	if err != nil {
		b.Fatal(err)
	}
	var view storeio.VCS1StatsView
	if err := storeio.OpenVCS1Into(raw, &view); err != nil {
		b.Fatal(err)
	}
	fds := &query.FDGraph{Edges: []query.FDEdge{{TableID: 1, DetColID: 1, DepColID: 2, Exact: true, NullSafe: true}}}
	preds := []query.CBOPredicate{
		{ColID: 1, Op: query.CBOPredEq, Kind: storeio.VCS1KindString, Key: storeio.VCS1OrderKeyString("paris"), Hash: storeio.VCS1HashString("paris")},
		{ColID: 2, Op: query.CBOPredEq, Kind: storeio.VCS1KindString, Key: storeio.VCS1OrderKeyString("fr"), Hash: storeio.VCS1HashString("fr")},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		gatewayCBOSink = UnifiedCBOSelectivityAND(&view, fds, 1, preds)
	}
}
