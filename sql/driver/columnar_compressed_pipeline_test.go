package driver_test

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

type explainCompressedDoc struct {
	Plan struct {
		Analyze *struct {
			ColumnarScan bool `json:"columnar_scan"`
			Compressed   *struct {
				StripesSkipped          int    `json:"stripes_skipped"`
				DictEntriesEvaluated    uint64 `json:"dict_entries_evaluated"`
				FactStringsExpanded     uint64 `json:"fact_strings_expanded"`
				JoinPairsMaterialized   uint64 `json:"join_pairs_materialized"`
				FullColumnsDecoded      uint64 `json:"full_columns_decoded"`
				NumericValuesUnpacked   uint64 `json:"numeric_values_unpacked"`
				JITHits                 uint64 `json:"jit_hits"`
				JITFallbacks            uint64 `json:"jit_fallbacks"`
				DirectEncodedAggStripes uint64 `json:"direct_encoded_agg_stripes"`
				JoinFreqFastPath        uint64 `json:"join_freq_fast_path"`
				OutputGroups            uint64 `json:"output_groups"`
			} `json:"compressed"`
		} `json:"analyze"`
	} `json:"plan"`
}

func TestColumnarCompressedPipelineEndToEndSQL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pipeline_w3.vdb")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`
		CREATE TABLE sales (
			id BIGINT PRIMARY KEY,
			sku TEXT,
			region TEXT,
			status TEXT,
			active BOOLEAN,
			cents BIGINT
		) USING columnar
	`); err != nil {
		t.Fatalf("CREATE sales: %v", err)
	}
	if _, err := db.Exec(`
		CREATE TABLE offers (
			id BIGINT PRIMARY KEY,
			sku TEXT,
			active BOOLEAN
		) USING columnar
	`); err != nil {
		t.Fatalf("CREATE offers: %v", err)
	}

	// Row-store table for ensuring non-columnar EXPLAIN ANALYZE omits "compressed".
	if _, err := db.Exec(`CREATE TABLE row_t (id BIGINT PRIMARY KEY, v BIGINT)`); err != nil {
		t.Fatalf("CREATE row_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO row_t (id, v) VALUES (1, 10)`); err != nil {
		t.Fatalf("INSERT row_t: %v", err)
	}

	offerRows := []struct {
		id     int64
		sku    string
		active bool
	}{
		{1, "sku-a", true},
		{2, "sku-a", true}, // duplicate active SKU -> weight 2
		{3, "sku-a", false},
		{4, "sku-b", true},
		{5, "sku-c", false},
		{6, "sku-d", true},
	}
	for _, o := range offerRows {
		if _, err := db.Exec(
			fmt.Sprintf(`INSERT INTO offers (id, sku, active) VALUES (%d, '%s', %t)`, o.id, o.sku, o.active),
		); err != nil {
			t.Fatalf("INSERT offers: %v", err)
		}
	}

	skus := []string{"sku-a", "sku-b", "sku-c", "sku-d", "sku-miss"}
	regions := []string{"eu-west", "eu-central", "us-east", "ap-south"}
	statuses := []string{"paid", "settled", "pending", "refunded"}

	const nSales = 640
	type wantAgg struct {
		cnt, sum, mn, mx int64
		has              bool
	}
	offerFreq := map[string]int64{}
	for _, o := range offerRows {
		if o.active {
			offerFreq[o.sku]++
		}
	}
	wantJoin := map[string]*wantAgg{}
	wantSingleGrp := map[string]*wantAgg{}
	var wantScalar wantAgg

	for start := 1; start <= nSales; start += 64 {
		end := start + 63
		var sb strings.Builder
		sb.WriteString(`INSERT INTO sales (id, sku, region, status, active, cents) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			i := id - 1
			sku := skus[i%len(skus)]
			reg := regions[(i/16)%len(regions)]
			st := statuses[i%len(statuses)]
			act := i%2 == 0
			cents := int64(((i/32)%8)+1) * 100
			fmt.Fprintf(&sb, "(%d, '%s', '%s', '%s', %t, %d)", id, sku, reg, st, act, cents)

			// Scalar oracle.
			wantScalar.cnt++
			wantScalar.sum += cents
			if !wantScalar.has {
				wantScalar.mn, wantScalar.mx, wantScalar.has = cents, cents, true
			} else {
				wantScalar.mn = min(wantScalar.mn, cents)
				wantScalar.mx = max(wantScalar.mx, cents)
			}

			// Single-table filtered GROUP BY oracle.
			if (st == "paid" || st == "settled") && act && strings.HasPrefix(reg, "eu") {
				g := wantSingleGrp[reg]
				if g == nil {
					g = &wantAgg{}
					wantSingleGrp[reg] = g
				}
				g.cnt++
				g.sum += cents
				if !g.has {
					g.mn, g.mx, g.has = cents, cents, true
				} else {
					g.mn = min(g.mn, cents)
					g.mx = max(g.mx, cents)
				}
			}

			// Join oracle.
			if st == "paid" || st == "settled" {
				if w := offerFreq[sku]; w > 0 {
					g := wantJoin[reg]
					if g == nil {
						g = &wantAgg{}
						wantJoin[reg] = g
					}
					g.cnt += w
					g.sum += cents * w
					if !g.has {
						g.mn, g.mx, g.has = cents, cents, true
					} else {
						g.mn = min(g.mn, cents)
						g.mx = max(g.mx, cents)
					}
				}
			}
		}
		if _, err := db.Exec(sb.String()); err != nil {
			t.Fatalf("INSERT sales %d..%d: %v", start, end, err)
		}
	}

	readExplain := func(q string) explainCompressedDoc {
		t.Helper()
		var txt string
		if err := db.QueryRow("EXPLAIN ANALYZE " + q).Scan(&txt); err != nil {
			t.Fatalf("EXPLAIN ANALYZE %s: %v", q, err)
		}
		var doc explainCompressedDoc
		if err := json.Unmarshal([]byte(txt), &doc); err != nil {
			t.Fatalf("json.Unmarshal explain: %v\nraw=%s", err, txt)
		}
		return doc
	}

	checkGrp := func(label, q string, want map[string]*wantAgg) explainCompressedDoc {
		t.Helper()
		rows, err := db.Query(q)
		if err != nil {
			t.Fatalf("%s Query: %v", label, err)
		}
		defer func() { _ = rows.Close() }()
		gotCount := 0
		for rows.Next() {
			var reg string
			var cnt, sum, mn, mx int64
			if err := rows.Scan(&reg, &cnt, &sum, &mn, &mx); err != nil {
				t.Fatalf("%s Scan: %v", label, err)
			}
			w := want[reg]
			if w == nil {
				t.Fatalf("%s unexpected region %q", label, reg)
			}
			if cnt != w.cnt || sum != w.sum || mn != w.mn || mx != w.mx {
				t.Fatalf("%s region %q got (%d,%d,%d,%d) want (%d,%d,%d,%d)",
					label, reg, cnt, sum, mn, mx, w.cnt, w.sum, w.mn, w.mx)
			}
			gotCount++
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s rows.Err: %v", label, err)
		}
		if gotCount != len(want) {
			t.Fatalf("%s got %d groups want %d", label, gotCount, len(want))
		}
		return readExplain(q)
	}

	// 1. Canonical Fact JOIN Dim order (small 6-row plain-encoded offers dim decodes its 1 join-key col honestly).
	qJoin1 := `SELECT f.region, COUNT(*), SUM(f.cents), MIN(f.cents), MAX(f.cents) FROM sales f JOIN offers d ON f.sku = d.sku WHERE d.active = true AND f.status IN ('paid', 'settled') GROUP BY f.region`
	doc1 := checkGrp("join_fact_dim", qJoin1, wantJoin)
	if doc1.Plan.Analyze == nil || doc1.Plan.Analyze.Compressed == nil {
		t.Fatalf("join_fact_dim missing analyze.compressed: %+v", doc1)
	}
	c1 := doc1.Plan.Analyze.Compressed
	if c1.JoinPairsMaterialized != 0 || c1.JoinFreqFastPath == 0 || c1.FactStringsExpanded != 0 ||
		c1.FullColumnsDecoded != 1 || c1.OutputGroups != uint64(len(wantJoin)) {
		t.Fatalf("join_fact_dim bad compressed telemetry: %+v", c1)
	}

	// 2. Swapped Dim JOIN Fact order with AND inside ON clause (auto-oriented!).
	qJoin2 := `SELECT f.region, COUNT(*), SUM(f.cents), MIN(f.cents), MAX(f.cents) FROM offers d JOIN sales f ON d.sku = f.sku AND d.active = true WHERE f.status IN ('paid', 'settled') GROUP BY f.region`
	doc2 := checkGrp("join_dim_fact_swapped", qJoin2, wantJoin)
	if doc2.Plan.Analyze == nil || doc2.Plan.Analyze.Compressed == nil {
		t.Fatalf("join_dim_fact_swapped missing analyze.compressed: %+v", doc2)
	}
	c2 := doc2.Plan.Analyze.Compressed
	if c2.JoinPairsMaterialized != 0 || c2.JoinFreqFastPath == 0 || c2.FactStringsExpanded != 0 ||
		c2.FullColumnsDecoded != 1 || c2.OutputGroups != uint64(len(wantJoin)) {
		t.Fatalf("join_dim_fact_swapped bad compressed telemetry: %+v", c2)
	}

	// 2b. Dict-encoded dimension table achieves strictly FullColumnsDecoded == 0.
	if _, err := db.Exec(`
		CREATE TABLE offers_dict (
			id BIGINT PRIMARY KEY,
			sku TEXT,
			active BOOLEAN
		) USING columnar
	`); err != nil {
		t.Fatalf("CREATE offers_dict: %v", err)
	}
	var dsb strings.Builder
	dsb.WriteString(`INSERT INTO offers_dict (id, sku, active) VALUES `)
	dictSKUs := []string{"sku-a", "sku-b", "sku-c", "sku-d"}
	for i := range 64 {
		if i > 0 {
			dsb.WriteByte(',')
		}
		fmt.Fprintf(&dsb, "(%d, '%s', %t)", i+1, dictSKUs[i%len(dictSKUs)], i%4 != 2)
	}
	if _, err := db.Exec(dsb.String()); err != nil {
		t.Fatalf("INSERT offers_dict: %v", err)
	}
	qJoinDict := `SELECT f.region, COUNT(*), SUM(f.cents) FROM sales f JOIN offers_dict d ON f.sku = d.sku WHERE d.active = true AND f.status IN ('paid', 'settled') GROUP BY f.region`
	docDict := readExplain(qJoinDict)
	if docDict.Plan.Analyze == nil || docDict.Plan.Analyze.Compressed == nil {
		t.Fatalf("join_dict_dim missing analyze.compressed: %+v", docDict)
	}
	cDict := docDict.Plan.Analyze.Compressed
	if cDict.JoinPairsMaterialized != 0 || cDict.JoinFreqFastPath == 0 || cDict.FactStringsExpanded != 0 ||
		cDict.FullColumnsDecoded != 0 || cDict.OutputGroups != uint64(len(wantJoin)) {
		t.Fatalf("join_dict_dim bad compressed telemetry: %+v", cDict)
	}

	// 3. Single-table filtered multi-agg dict GROUP BY.
	qSingleGrp := `SELECT region, COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales WHERE status IN ('paid', 'settled') AND active = true AND region LIKE 'eu%' GROUP BY region`
	doc3 := checkGrp("single_grp", qSingleGrp, wantSingleGrp)
	if doc3.Plan.Analyze == nil || doc3.Plan.Analyze.Compressed == nil {
		t.Fatalf("single_grp missing analyze.compressed: %+v", doc3)
	}
	c3 := doc3.Plan.Analyze.Compressed
	if c3.DirectEncodedAggStripes == 0 || c3.FullColumnsDecoded != 0 || c3.OutputGroups != uint64(len(wantSingleGrp)) {
		t.Fatalf("single_grp bad compressed telemetry: %+v", c3)
	}

	// 4. Single-table RLE scalar agg.
	qScalar := `SELECT COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales`
	var cnt, sum, mn, mx int64
	if err := db.QueryRow(qScalar).Scan(&cnt, &sum, &mn, &mx); err != nil {
		t.Fatalf("scalar Scan: %v", err)
	}
	if cnt != wantScalar.cnt || sum != wantScalar.sum || mn != wantScalar.mn || mx != wantScalar.mx {
		t.Fatalf("scalar got (%d,%d,%d,%d) want (%d,%d,%d,%d)",
			cnt, sum, mn, mx, wantScalar.cnt, wantScalar.sum, wantScalar.mn, wantScalar.mx)
	}
	doc4 := readExplain(qScalar)
	if doc4.Plan.Analyze == nil || doc4.Plan.Analyze.Compressed == nil {
		t.Fatalf("scalar missing analyze.compressed: %+v", doc4)
	}
	c4 := doc4.Plan.Analyze.Compressed
	if c4.DirectEncodedAggStripes == 0 || c4.FullColumnsDecoded != 0 {
		t.Fatalf("scalar bad compressed telemetry: %+v", c4)
	}

	// 5. Non-columnar row-store table must omit "compressed".
	var rowExplain string
	if err := db.QueryRow(`EXPLAIN ANALYZE SELECT COUNT(*) FROM row_t`).Scan(&rowExplain); err != nil {
		t.Fatalf("EXPLAIN ANALYZE row_t: %v", err)
	}
	if strings.Contains(rowExplain, `"compressed"`) {
		t.Fatalf("expected row_t EXPLAIN ANALYZE to omit compressed, got %s", rowExplain)
	}

	// 6. Wave 4 Phase 2: IS NOT NULL, NOT IN, != pushdown (FullColumnsDecoded == 0).
	qNot := `SELECT COUNT(*) FROM sales WHERE sku IS NOT NULL AND status NOT IN ('pending', 'refunded') AND region != 'ap-south'`
	var gotNot, wantNot int64
	for i := range nSales {
		reg := regions[(i/16)%len(regions)]
		st := statuses[i%len(statuses)]
		if st != "pending" && st != "refunded" && reg != "ap-south" {
			wantNot++
		}
	}
	if err := db.QueryRow(qNot).Scan(&gotNot); err != nil {
		t.Fatalf("qNot Scan: %v", err)
	}
	if gotNot != wantNot {
		t.Fatalf("qNot got=%d want=%d", gotNot, wantNot)
	}
	docNot := readExplain(qNot)
	if docNot.Plan.Analyze == nil || docNot.Plan.Analyze.Compressed == nil || docNot.Plan.Analyze.Compressed.FullColumnsDecoded != 0 {
		t.Fatalf("qNot expected FullColumnsDecoded==0, got %+v", docNot)
	}

	// 7. Wave 4 Phase 2: EXISTS / NOT EXISTS / IN (SELECT ...) over dict-encoded bytes keys.
	dictActive := map[string]bool{"sku-a": true, "sku-b": true, "sku-d": true}
	type saAgg struct{ cnt, sum int64 }
	wantExists := map[string]*saAgg{}
	var wantNotExistsCnt, wantNotExistsSum int64
	for i := range nSales {
		sku := skus[i%len(skus)]
		reg := regions[(i/16)%len(regions)]
		cents := int64(((i/32)%8)+1) * 100
		if dictActive[sku] {
			g := wantExists[reg]
			if g == nil {
				g = &saAgg{}
				wantExists[reg] = g
			}
			g.cnt++
			g.sum += cents
		} else {
			wantNotExistsCnt++
			wantNotExistsSum += cents
		}
	}

	checkSemiGrp := func(label, q string) {
		t.Helper()
		rows, err := db.Query(q)
		if err != nil {
			t.Fatalf("%s Query: %v", label, err)
		}
		defer func() { _ = rows.Close() }()
		seen := 0
		for rows.Next() {
			var reg string
			var c, s int64
			if err := rows.Scan(&reg, &c, &s); err != nil {
				t.Fatalf("%s Scan: %v", label, err)
			}
			w := wantExists[reg]
			if w == nil || c != w.cnt || s != w.sum {
				t.Fatalf("%s region %q got=(%d,%d) want=%+v", label, reg, c, s, w)
			}
			seen++
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s rows.Err: %v", label, err)
		}
		if seen != len(wantExists) {
			t.Fatalf("%s groups got=%d want=%d", label, seen, len(wantExists))
		}
		doc := readExplain(q)
		if doc.Plan.Analyze == nil || doc.Plan.Analyze.Compressed == nil {
			t.Fatalf("%s missing analyze.compressed: %+v", label, doc)
		}
		cc := doc.Plan.Analyze.Compressed
		if cc.JoinPairsMaterialized != 0 || cc.FullColumnsDecoded != 0 || cc.JoinFreqFastPath == 0 {
			t.Fatalf("%s bad compressed telemetry: %+v", label, cc)
		}
	}

	checkSemiGrp("exists_dict", `SELECT f.region, COUNT(*), SUM(f.cents) FROM sales f WHERE EXISTS (SELECT 1 FROM offers_dict d WHERE d.sku = f.sku AND d.active = true) GROUP BY f.region`)
	checkSemiGrp("in_subq_dict_ordered", `SELECT f.region, COUNT(*), SUM(f.cents) FROM sales f WHERE f.sku IN (SELECT sku FROM offers_dict WHERE active = true) GROUP BY f.region ORDER BY f.region`)

	qNotExists := `SELECT COUNT(*), SUM(f.cents) FROM sales f WHERE NOT EXISTS (SELECT 1 FROM offers_dict d WHERE d.sku = f.sku AND d.active = true)`
	var neCnt, neSum int64
	if err := db.QueryRow(qNotExists).Scan(&neCnt, &neSum); err != nil {
		t.Fatalf("not_exists Scan: %v", err)
	}
	if neCnt != wantNotExistsCnt || neSum != wantNotExistsSum {
		t.Fatalf("not_exists got=(%d,%d) want=(%d,%d)", neCnt, neSum, wantNotExistsCnt, wantNotExistsSum)
	}
	docNE := readExplain(qNotExists)
	if docNE.Plan.Analyze == nil || docNE.Plan.Analyze.Compressed == nil {
		t.Fatalf("not_exists missing analyze.compressed: %+v", docNE)
	}
	cNE := docNE.Plan.Analyze.Compressed
	if cNE.JoinPairsMaterialized != 0 || cNE.FullColumnsDecoded != 0 || cNE.JoinFreqFastPath == 0 {
		t.Fatalf("not_exists bad compressed telemetry: %+v", cNE)
	}
}
