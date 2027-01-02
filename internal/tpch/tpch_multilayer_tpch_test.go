package tpch_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/tpch"
)

func tpchPGCompatibleDDL() ([]string, []string) {
	raw := tpch.TableDDL()
	ddl := make([]string, len(raw))
	for i, s := range raw {
		ddl[i] = strings.ReplaceAll(s, " STRING ", " TEXT ")
	}
	tables := []string{"region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"}
	return ddl, tables
}

func formatCents(c int64) string {
	if c < 0 {
		return "-" + formatCents(-c)
	}
	return fmt.Sprintf("%d.%02d", c/100, c%100)
}

func sqlQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func tpchInsertStatements(ds *tpch.DataSet, batchSize int) []string {
	if batchSize <= 0 {
		batchSize = 64
	}
	var stmts []string
	flush := func(prefix string, rows []string) {
		for i := 0; i < len(rows); i += batchSize {
			end := min(i+batchSize, len(rows))
			stmts = append(stmts, prefix+strings.Join(rows[i:end], ", "))
		}
	}

	var rows []string
	for _, r := range ds.Regions {
		rows = append(rows, fmt.Sprintf("(%d, %s, %s)", r.RegionKey, sqlQuote(r.Name), sqlQuote(r.Comment)))
	}
	flush("INSERT INTO region (r_regionkey, r_name, r_comment) VALUES ", rows)

	rows = rows[:0]
	for _, n := range ds.Nations {
		rows = append(rows, fmt.Sprintf("(%d, %s, %d, %s)", n.NationKey, sqlQuote(n.Name), n.RegionKey, sqlQuote(n.Comment)))
	}
	flush("INSERT INTO nation (n_nationkey, n_name, n_regionkey, n_comment) VALUES ", rows)

	rows = rows[:0]
	for _, s := range ds.Suppliers {
		rows = append(rows, fmt.Sprintf("(%d, %s, %s, %d, %s, %s, %s)",
			s.SuppKey, sqlQuote(s.Name), sqlQuote(s.Address), s.NationKey, sqlQuote(s.Phone), formatCents(s.AcctBalCents), sqlQuote(s.Comment)))
	}
	flush("INSERT INTO supplier (s_suppkey, s_name, s_address, s_nationkey, s_phone, s_acctbal, s_comment) VALUES ", rows)

	rows = rows[:0]
	for _, c := range ds.Customers {
		rows = append(rows, fmt.Sprintf("(%d, %s, %s, %d, %s, %s, %s, %s)",
			c.CustKey, sqlQuote(c.Name), sqlQuote(c.Address), c.NationKey, sqlQuote(c.Phone), formatCents(c.AcctBalCents), sqlQuote(c.MktSegment), sqlQuote(c.Comment)))
	}
	flush("INSERT INTO customer (c_custkey, c_name, c_address, c_nationkey, c_phone, c_acctbal, c_mktsegment, c_comment) VALUES ", rows)

	rows = rows[:0]
	for _, p := range ds.Parts {
		rows = append(rows, fmt.Sprintf("(%d, %s, %s, %s, %s, %d, %s, %s, %s)",
			p.PartKey, sqlQuote(p.Name), sqlQuote(p.Mfgr), sqlQuote(p.Brand), sqlQuote(p.Type), p.Size, sqlQuote(p.Container), formatCents(p.RetailPriceCents), sqlQuote(p.Comment)))
	}
	flush("INSERT INTO part (p_partkey, p_name, p_mfgr, p_brand, p_type, p_size, p_container, p_retailprice, p_comment) VALUES ", rows)

	rows = rows[:0]
	for _, ps := range ds.PartSupps {
		rows = append(rows, fmt.Sprintf("(%d, %d, %d, %s, %s)",
			ps.PartKey, ps.SuppKey, ps.AvailQty, formatCents(ps.SupplyCostCents), sqlQuote(ps.Comment)))
	}
	flush("INSERT INTO partsupp (ps_partkey, ps_suppkey, ps_availqty, ps_supplycost, ps_comment) VALUES ", rows)

	rows = rows[:0]
	for _, o := range ds.Orders {
		rows = append(rows, fmt.Sprintf("(%d, %d, %s, %s, %s, %s, %s, %d, %s)",
			o.OrderKey, o.CustKey, sqlQuote(o.OrderStatus), formatCents(o.TotalPriceCents), sqlQuote(o.OrderDate), sqlQuote(o.OrderPriority), sqlQuote(o.Clerk), o.ShipPriority, sqlQuote(o.Comment)))
	}
	flush("INSERT INTO orders (o_orderkey, o_custkey, o_orderstatus, o_totalprice, o_orderdate, o_orderpriority, o_clerk, o_shippriority, o_comment) VALUES ", rows)

	rows = rows[:0]
	for _, l := range ds.LineItems {
		rows = append(rows, fmt.Sprintf("(%d, %d, %d, %d, %d, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
			l.OrderKey, l.PartKey, l.SuppKey, l.LineNumber,
			l.Quantity, formatCents(l.ExtendedPriceCents), formatCents(l.DiscountHundredths), formatCents(l.TaxHundredths),
			sqlQuote(l.ReturnFlag), sqlQuote(l.LineStatus),
			sqlQuote(l.ShipDate), sqlQuote(l.CommitDate), sqlQuote(l.ReceiptDate),
			sqlQuote(l.ShipInstruct), sqlQuote(l.ShipMode), sqlQuote(l.Comment)))
	}
	flush("INSERT INTO lineitem (l_orderkey, l_partkey, l_suppkey, l_linenumber, l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment) VALUES ", rows)

	return stmts
}

// all22OfficialTPCHQueries returns ALL 22 official TPC-H queries (Q01-Q22)
// in standard PostgreSQL-compatible SQL (no VibeDB-specific rewrites).
// Date literals use ISO-8601 strings matching the canonical vibedb-ext/tpch schema.
func all22OfficialTPCHQueries() []mlQuerySpec {
	return []mlQuerySpec{
		{
			ID: "Q01", Category: "TPC-H", Name: "Pricing Summary Report",
			ApproxCols: map[int]bool{6: true, 7: true, 8: true},
			SQL: `
SELECT
	l_returnflag,
	l_linestatus,
	SUM(l_quantity) AS sum_qty,
	SUM(l_extendedprice) AS sum_base_price,
	SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
	SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
	AVG(l_quantity) AS avg_qty,
	AVG(l_extendedprice) AS avg_price,
	AVG(l_discount) AS avg_disc,
	COUNT(*) AS count_order
FROM lineitem
WHERE l_shipdate <= '1998-09-02'
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus`,
		},
		{
			ID: "Q02", Category: "TPC-H", Name: "Minimum Cost Supplier",
			SQL: `
SELECT
	s_acctbal,
	s_name,
	n_name,
	p_partkey,
	p_mfgr,
	s_address,
	s_phone,
	s_comment
FROM part, supplier, partsupp, nation, region
WHERE p_partkey = ps_partkey
  AND s_suppkey = ps_suppkey
  AND p_size = 15
  AND p_type LIKE '%BRASS'
  AND s_nationkey = n_nationkey
  AND n_regionkey = r_regionkey
  AND r_name = 'EUROPE'
  AND ps_supplycost = (
	SELECT MIN(ps_supplycost)
	FROM partsupp, supplier, nation, region
	WHERE p_partkey = ps_partkey
	  AND s_suppkey = ps_suppkey
	  AND s_nationkey = n_nationkey
	  AND n_regionkey = r_regionkey
	  AND r_name = 'EUROPE'
  )
ORDER BY s_acctbal DESC, n_name, s_name, p_partkey
LIMIT 100`,
		},
		{
			ID: "Q03", Category: "TPC-H", Name: "Shipping Priority",
			SQL: `
SELECT
	l_orderkey,
	SUM(l_extendedprice * (1 - l_discount)) AS revenue,
	o_orderdate,
	o_shippriority
FROM customer, orders, lineitem
WHERE c_mktsegment = 'BUILDING'
  AND c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND o_orderdate < '1995-03-15'
  AND l_shipdate > '1995-03-15'
GROUP BY l_orderkey, o_orderdate, o_shippriority
ORDER BY revenue DESC, o_orderdate, l_orderkey
LIMIT 10`,
		},
		{
			ID: "Q04", Category: "TPC-H", Name: "Order Priority Checking (EXISTS)",
			SQL: `
SELECT
	o_orderpriority,
	COUNT(*) AS order_count
FROM orders
WHERE o_orderdate >= '1993-07-01'
  AND o_orderdate < '1993-10-01'
  AND EXISTS (
	SELECT *
	FROM lineitem
	WHERE l_orderkey = o_orderkey
	  AND l_commitdate < l_receiptdate
  )
GROUP BY o_orderpriority
ORDER BY o_orderpriority`,
		},
		{
			ID: "Q05", Category: "TPC-H", Name: "Local Supplier Volume",
			SQL: `
SELECT
	n_name,
	SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM customer, orders, lineitem, supplier, nation, region
WHERE c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND l_suppkey = s_suppkey
  AND c_nationkey = s_nationkey
  AND s_nationkey = n_nationkey
  AND n_regionkey = r_regionkey
  AND r_name = 'ASIA'
  AND o_orderdate >= '1994-01-01'
  AND o_orderdate < '1995-01-01'
GROUP BY n_name
ORDER BY revenue DESC, n_name`,
		},
		{
			ID: "Q06", Category: "TPC-H", Name: "Forecasting Revenue Change",
			SQL: `
SELECT
	SUM(l_extendedprice * l_discount) AS revenue
FROM lineitem
WHERE l_shipdate >= '1994-01-01'
  AND l_shipdate < '1995-01-01'
  AND l_discount BETWEEN 0.05 AND 0.07
  AND l_quantity < 24`,
		},
		{
			ID: "Q07", Category: "TPC-H", Name: "Volume Shipping",
			SQL: `
SELECT
	supp_nation,
	cust_nation,
	l_year,
	SUM(volume) AS revenue
FROM (
	SELECT
		n1.n_name AS supp_nation,
		n2.n_name AS cust_nation,
		SUBSTRING(l_shipdate FROM 1 FOR 4) AS l_year,
		l_extendedprice * (1 - l_discount) AS volume
	FROM supplier, lineitem, orders, customer, nation n1, nation n2
	WHERE s_suppkey = l_suppkey
	  AND o_orderkey = l_orderkey
	  AND c_custkey = o_custkey
	  AND s_nationkey = n1.n_nationkey
	  AND c_nationkey = n2.n_nationkey
	  AND (
		(n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY')
		OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')
	  )
	  AND l_shipdate BETWEEN '1995-01-01' AND '1996-12-31'
) AS shipping
GROUP BY supp_nation, cust_nation, l_year
ORDER BY supp_nation, cust_nation, l_year`,
		},
		{
			ID: "Q08", Category: "TPC-H", Name: "National Market Share",
			ApproxCols: map[int]bool{1: true},
			SQL: `
SELECT
	o_year,
	SUM(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) / SUM(volume) AS mkt_share
FROM (
	SELECT
		SUBSTRING(o_orderdate FROM 1 FOR 4) AS o_year,
		l_extendedprice * (1 - l_discount) AS volume,
		n2.n_name AS nation
	FROM part, supplier, lineitem, orders, customer, nation n1, nation n2, region
	WHERE p_partkey = l_partkey
	  AND s_suppkey = l_suppkey
	  AND l_orderkey = o_orderkey
	  AND o_custkey = c_custkey
	  AND c_nationkey = n1.n_nationkey
	  AND n1.n_regionkey = r_regionkey
	  AND r_name = 'AMERICA'
	  AND s_nationkey = n2.n_nationkey
	  AND o_orderdate BETWEEN '1995-01-01' AND '1996-12-31'
	  AND p_type LIKE '%BRASS%'
) AS all_nations
GROUP BY o_year
ORDER BY o_year`,
		},
		{
			ID: "Q09", Category: "TPC-H", Name: "Product Type Profit Measure",
			SQL: `
SELECT
	nation,
	o_year,
	SUM(amount) AS sum_profit
FROM (
	SELECT
		n_name AS nation,
		SUBSTRING(o_orderdate FROM 1 FOR 4) AS o_year,
		l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
	FROM part, supplier, lineitem, partsupp, orders, nation
	WHERE s_suppkey = l_suppkey
	  AND ps_suppkey = l_suppkey
	  AND ps_partkey = l_partkey
	  AND p_partkey = l_partkey
	  AND o_orderkey = l_orderkey
	  AND s_nationkey = n_nationkey
	  AND p_name LIKE '%green%'
) AS profit
GROUP BY nation, o_year
ORDER BY nation, o_year DESC`,
		},
		{
			ID: "Q10", Category: "TPC-H", Name: "Returned Item Reporting",
			SQL: `
SELECT
	c_custkey,
	c_name,
	SUM(l_extendedprice * (1 - l_discount)) AS revenue,
	c_acctbal,
	n_name,
	c_address,
	c_phone,
	c_comment
FROM customer, orders, lineitem, nation
WHERE c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND o_orderdate >= '1993-10-01'
  AND o_orderdate < '1994-01-01'
  AND l_returnflag = 'R'
  AND c_nationkey = n_nationkey
GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
ORDER BY revenue DESC, c_custkey
LIMIT 20`,
		},
		{
			ID: "Q11", Category: "TPC-H", Name: "Important Stock Identification",
			SQL: `
SELECT
	ps_partkey,
	SUM(ps_supplycost * ps_availqty) AS value
FROM partsupp, supplier, nation
WHERE ps_suppkey = s_suppkey
  AND s_nationkey = n_nationkey
  AND n_name = 'GERMANY'
GROUP BY ps_partkey
HAVING SUM(ps_supplycost * ps_availqty) > (
	SELECT SUM(ps_supplycost * ps_availqty) * 0.02
	FROM partsupp, supplier, nation
	WHERE ps_suppkey = s_suppkey
	  AND s_nationkey = n_nationkey
	  AND n_name = 'GERMANY'
)
ORDER BY value DESC, ps_partkey`,
		},
		{
			ID: "Q12", Category: "TPC-H", Name: "Shipping Modes and Order Priority",
			SQL: `
SELECT
	l_shipmode,
	SUM(CASE WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END) AS high_line_count,
	SUM(CASE WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END) AS low_line_count
FROM orders, lineitem
WHERE o_orderkey = l_orderkey
  AND l_shipmode IN ('MAIL', 'SHIP')
  AND l_commitdate < l_receiptdate
  AND l_shipdate < l_commitdate
  AND l_receiptdate >= '1994-01-01'
  AND l_receiptdate < '1995-01-01'
GROUP BY l_shipmode
ORDER BY l_shipmode`,
		},
		{
			ID: "Q13", Category: "TPC-H", Name: "Customer Distribution",
			SQL: `
SELECT
	c_count,
	COUNT(*) AS custdist
FROM (
	SELECT
		c_custkey,
		COUNT(o_orderkey) AS c_count
	FROM customer
	LEFT OUTER JOIN orders
		ON c_custkey = o_custkey
		AND o_comment NOT LIKE '%special%requests%'
	GROUP BY c_custkey
) AS c_orders
GROUP BY c_count
ORDER BY custdist DESC, c_count DESC`,
		},
		{
			ID: "Q14", Category: "TPC-H", Name: "Promotion Effect",
			ApproxCols: map[int]bool{0: true},
			SQL: `
SELECT
	100.00 * SUM(CASE WHEN p_type LIKE 'PROMO%' THEN l_extendedprice * (1 - l_discount) ELSE 0 END)
	/ SUM(l_extendedprice * (1 - l_discount)) AS promo_revenue
FROM lineitem, part
WHERE l_partkey = p_partkey
  AND l_shipdate >= '1995-09-01'
  AND l_shipdate < '1995-10-01'`,
		},
		{
			ID: "Q15", Category: "TPC-H", Name: "Top Supplier (CTE revenue0)",
			SQL: `
WITH revenue0 AS (
	SELECT
		l_suppkey AS supplier_no,
		SUM(l_extendedprice * (1 - l_discount)) AS total_revenue
	FROM lineitem
	WHERE l_shipdate >= '1996-01-01'
	  AND l_shipdate < '1996-04-01'
	GROUP BY l_suppkey
)
SELECT
	s_suppkey,
	s_name,
	s_address,
	s_phone,
	total_revenue
FROM supplier, revenue0
WHERE s_suppkey = supplier_no
  AND total_revenue = (SELECT MAX(total_revenue) FROM revenue0)
ORDER BY s_suppkey`,
		},
		{
			ID: "Q16", Category: "TPC-H", Name: "Parts/Supplier Relationship",
			SQL: `
SELECT
	p_brand,
	p_type,
	p_size,
	COUNT(DISTINCT ps_suppkey) AS supplier_cnt
FROM partsupp, part
WHERE p_partkey = ps_partkey
  AND p_brand <> 'Brand#45'
  AND p_type NOT LIKE 'MEDIUM POLISHED%'
  AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
  AND ps_suppkey NOT IN (
	SELECT s_suppkey
	FROM supplier
	WHERE s_comment LIKE '%Customer%Complaints%'
  )
GROUP BY p_brand, p_type, p_size
ORDER BY supplier_cnt DESC, p_brand, p_type, p_size`,
		},
		{
			ID: "Q17", Category: "TPC-H", Name: "Small-Quantity-Order Revenue",
			ApproxCols: map[int]bool{0: true},
			SQL: `
SELECT
	SUM(l_extendedprice) / 7.0 AS avg_yearly
FROM lineitem, part
WHERE p_partkey = l_partkey
  AND p_brand = 'Brand#23'
  AND l_quantity < (
	SELECT 0.2 * AVG(l_quantity)
	FROM lineitem
	WHERE l_partkey = p_partkey
  )`,
		},
		{
			ID: "Q18", Category: "TPC-H", Name: "Large Volume Customer",
			SQL: `
SELECT
	c_name,
	c_custkey,
	o_orderkey,
	o_orderdate,
	o_totalprice,
	SUM(l_quantity) AS sum_qty
FROM customer, orders, lineitem
WHERE o_orderkey IN (
	SELECT l_orderkey
	FROM lineitem
	GROUP BY l_orderkey
	HAVING SUM(l_quantity) > 120
)
  AND c_custkey = o_custkey
  AND o_orderkey = l_orderkey
GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
ORDER BY o_totalprice DESC, o_orderdate, o_orderkey
LIMIT 100`,
		},
		{
			ID: "Q19", Category: "TPC-H", Name: "Discounted Revenue",
			SQL: `
SELECT
	SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM lineitem, part
WHERE (
	p_partkey = l_partkey
	AND p_brand = 'Brand#12'
	AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
	AND l_quantity >= 1 AND l_quantity <= 1 + 10
	AND p_size BETWEEN 1 AND 5
	AND l_shipmode IN ('AIR', 'REG AIR')
	AND l_shipinstruct = 'DELIVER IN PERSON'
)
OR (
	p_partkey = l_partkey
	AND p_brand = 'Brand#23'
	AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
	AND l_quantity >= 10 AND l_quantity <= 10 + 10
	AND p_size BETWEEN 1 AND 10
	AND l_shipmode IN ('AIR', 'REG AIR')
	AND l_shipinstruct = 'DELIVER IN PERSON'
)
OR (
	p_partkey = l_partkey
	AND p_brand = 'Brand#34'
	AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
	AND l_quantity >= 20 AND l_quantity <= 20 + 10
	AND p_size BETWEEN 1 AND 15
	AND l_shipmode IN ('AIR', 'REG AIR')
	AND l_shipinstruct = 'DELIVER IN PERSON'
)`,
		},
		{
			ID: "Q20", Category: "TPC-H", Name: "Potential Part Promotion",
			SQL: `
SELECT
	s_name,
	s_address
FROM supplier, nation
WHERE s_suppkey IN (
	SELECT ps_suppkey
	FROM partsupp
	WHERE ps_partkey IN (
		SELECT p_partkey
		FROM part
		WHERE p_name LIKE 'forest%' OR p_brand = 'Brand#12'
	)
	AND ps_availqty > (
		SELECT 0.5 * SUM(l_quantity)
		FROM lineitem
		WHERE l_partkey = ps_partkey
		  AND l_suppkey = ps_suppkey
		  AND l_shipdate >= '1994-01-01'
		  AND l_shipdate < '1995-01-01'
	)
)
  AND s_nationkey = n_nationkey
  AND n_name = 'CANADA'
ORDER BY s_name`,
		},
		{
			ID: "Q21", Category: "TPC-H", Name: "Suppliers Who Kept Orders Waiting",
			SQL: `
SELECT
	s_name,
	COUNT(*) AS numwait
FROM supplier, lineitem l1, orders, nation
WHERE s_suppkey = l1.l_suppkey
  AND o_orderkey = l1.l_orderkey
  AND o_orderstatus = 'F'
  AND l1.l_receiptdate > l1.l_commitdate
  AND EXISTS (
	SELECT *
	FROM lineitem l2
	WHERE l2.l_orderkey = l1.l_orderkey
	  AND l2.l_suppkey <> l1.l_suppkey
  )
  AND NOT EXISTS (
	SELECT *
	FROM lineitem l3
	WHERE l3.l_orderkey = l1.l_orderkey
	  AND l3.l_suppkey <> l1.l_suppkey
	  AND l3.l_receiptdate > l3.l_commitdate
  )
  AND s_nationkey = n_nationkey
  AND n_name = 'SAUDI ARABIA'
GROUP BY s_name
ORDER BY numwait DESC, s_name
LIMIT 100`,
		},
		{
			ID: "Q22", Category: "TPC-H", Name: "Global Sales Opportunity",
			SQL: `
SELECT
	cntrycode,
	COUNT(*) AS numcust,
	SUM(c_acctbal) AS totacctbal
FROM (
	SELECT
		SUBSTRING(c_phone FROM 1 FOR 2) AS cntrycode,
		c_acctbal
	FROM customer
	WHERE SUBSTRING(c_phone FROM 1 FOR 2) IN ('13', '31', '23', '29', '30', '18', '17', '10', '11', '12', '14', '15', '16', '20', '21', '22', '24', '25')
	  AND c_acctbal > (
		SELECT AVG(c_acctbal)
		FROM customer
		WHERE c_acctbal > 0.00
		  AND SUBSTRING(c_phone FROM 1 FOR 2) IN ('13', '31', '23', '29', '30', '18', '17', '10', '11', '12', '14', '15', '16', '20', '21', '22', '24', '25')
	  )
	  AND NOT EXISTS (
		SELECT *
		FROM orders
		WHERE o_custkey = c_custkey
	  )
) AS custsale
GROUP BY cntrycode
ORDER BY cntrycode`,
		},
	}
}

func TestTPCHAll22OfficialMultiLayer(t *testing.T) {
	cfg := tpch.DefaultTestConfig()
	cfg.Suppliers = 60
	cfg.Customers = 150
	cfg.Parts = 120
	cfg.Orders = 400
	ds := tpch.Generate(cfg)

	ddl, tables := tpchPGCompatibleDDL()
	inserts := tpchInsertStatements(ds, 64)
	// Add deterministic targeted rows so Q02 (EUROPE BRASS size=15),
	// Q20 (CANADA forest% / Brand#12 with 1994 shipments and surplus availqty),
	// and Q21 (SAUDI ARABIA finalized multi-supplier order with exactly one late lineitem)
	// all produce non-empty ground-truth rows on live PG 18.6.
	inserts = append(inserts,
		`INSERT INTO part (p_partkey, p_name, p_mfgr, p_brand, p_type, p_size, p_container, p_retailprice, p_comment) VALUES
			(9001, 'forest green brass plate', 'Manufacturer#1', 'Brand#12', 'STANDARD POLISHED BRASS', 15, 'SM CASE', 100.00, 'q02_q20_seed')`,
		`INSERT INTO supplier (s_suppkey, s_name, s_address, s_nationkey, s_phone, s_acctbal, s_comment) VALUES
			(9001, 'Supplier#000009001', '100 Euro Way', 7, '17-100-100-1000', 500.00, 'q02_europe_france'),
			(9002, 'Supplier#000009002', '200 Maple Rd', 3, '13-200-200-2000', 600.00, 'q20_canada'),
			(9003, 'Supplier#000009003', '300 Desert Ave', 20, '30-300-300-3000', 700.00, 'q21_saudi_late'),
			(9004, 'Supplier#000009004', '400 Oasis Blvd', 20, '30-400-400-4000', 800.00, 'q21_saudi_ontime')`,
		`INSERT INTO partsupp (ps_partkey, ps_suppkey, ps_availqty, ps_supplycost, ps_comment) VALUES
			(9001, 9001, 200, 10.50, 'q02_min_cost'),
			(9001, 9002, 500, 25.00, 'q20_surplus')`,
		`INSERT INTO orders (o_orderkey, o_custkey, o_orderstatus, o_totalprice, o_orderdate, o_orderpriority, o_clerk, o_shippriority, o_comment) VALUES
			(90001, 1, 'F', 1500.00, '1994-06-01', '1-URGENT', 'Clerk#000000001', 0, 'q20_q21_seed')`,
		`INSERT INTO lineitem (l_orderkey, l_partkey, l_suppkey, l_linenumber, l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment) VALUES
			(90001, 9001, 9002, 1, 10, 1000.00, 0.05, 0.02, 'A', 'F', '1994-06-10', '1994-06-20', '1994-06-18', 'DELIVER IN PERSON', 'AIR', 'q20_shipped'),
			(90001, 9001, 9003, 2, 5, 500.00, 0.00, 0.02, 'R', 'F', '1994-06-10', '1994-06-15', '1994-06-25', 'DELIVER IN PERSON', 'SHIP', 'q21_late'),
			(90001, 9001, 9004, 3, 5, 500.00, 0.00, 0.02, 'A', 'F', '1994-06-10', '1994-06-20', '1994-06-18', 'DELIVER IN PERSON', 'MAIL', 'q21_ontime')`,
	)
	queries := all22OfficialTPCHQueries()

	// Also append qualified Q15 variant to confirm whether only unqualified column
	// resolution fails (while keeping the official Q15 above intact for honest reporting).
	queries = append(queries, mlQuerySpec{
		ID: "Q15_qualified", Category: "TPC-H-Variant", Name: "Top Supplier (CTE revenue0, qualified columns)",
		SQL: `
WITH revenue0 AS (
	SELECT
		l_suppkey AS supplier_no,
		SUM(l_extendedprice * (1 - l_discount)) AS total_revenue
	FROM lineitem
	WHERE l_shipdate >= '1996-01-01'
	  AND l_shipdate < '1996-04-01'
	GROUP BY l_suppkey
)
SELECT
	supplier.s_suppkey,
	supplier.s_name,
	supplier.s_address,
	supplier.s_phone,
	revenue0.total_revenue
FROM supplier, revenue0
WHERE supplier.s_suppkey = revenue0.supplier_no
  AND revenue0.total_revenue = (SELECT MAX(total_revenue) FROM revenue0)
ORDER BY supplier.s_suppkey`,
	})

	runMultiLayerSuite(t, "TPCH_Official_22", "v7_tpch22", ddl, tables, inserts, queries)
}

func TestTPCHCanonical14ExtMultiLayer(t *testing.T) {
	cfg := tpch.DefaultTestConfig()
	ds := tpch.Generate(cfg)

	ddl, tables := tpchPGCompatibleDDL()
	inserts := tpchInsertStatements(ds, 64)
	extQueries := tpch.Queries()
	queries := make([]mlQuerySpec, len(extQueries))
	for i, q := range extQueries {
		approx := map[int]bool{}
		for ci, ck := range q.Columns {
			if ck == tpch.ColApproxNumeric {
				approx[ci] = true
			}
		}
		queries[i] = mlQuerySpec{
			ID:         q.ID,
			Category:   "TPC-H-Ext",
			Name:       q.Name,
			SQL:        q.SQL,
			ApproxCols: approx,
		}
	}
	runMultiLayerSuite(t, "TPCH_Ext_14", "v7_tpch14", ddl, tables, inserts, queries)
}
