package tpch

// ColKind classifies the expected comparison semantics for a result column.
type ColKind uint8

const (
	// ColString requires exact string equality.
	ColString ColKind = iota
	// ColInt requires exact integer equality.
	ColInt
	// ColNumeric requires exact decimal equality (sums, products, differences).
	ColNumeric
	// ColApproxNumeric allows a small floating/decimal tolerance for AVG or division.
	ColApproxNumeric
)

// QuerySpec pairs a canonical TPC-H analytical SQL query with its column types
// and independent pure-Go ground-truth reference evaluator.
type QuerySpec struct {
	ID        string
	Name      string
	SQL       string
	Columns   []ColKind
	Reference func(*DataSet) [][]any
}

// Queries returns all 14 canonical TPC-H analytical queries supported by the
// ground-truth parity and benchmark suite.
//
// VibeDB's SQL aggregate functions (SUM, AVG, MIN, MAX) accept column/path
// arguments, so queries that aggregate computed scalar expressions project
// those expressions in a standard derived table or CTE before aggregating.
func Queries() []QuerySpec {
	return []QuerySpec{
		{
			ID:   "Q01",
			Name: "Pricing Summary Report",
			SQL: `
SELECT
	l_returnflag,
	l_linestatus,
	SUM(l_quantity) AS sum_qty,
	SUM(l_extendedprice) AS sum_base_price,
	SUM(disc_price) AS sum_disc_price,
	SUM(charge) AS sum_charge,
	AVG(l_quantity) AS avg_qty,
	AVG(l_extendedprice) AS avg_price,
	AVG(l_discount) AS avg_disc,
	COUNT(*) AS count_order
FROM (
	SELECT
		l_returnflag,
		l_linestatus,
		l_quantity,
		l_extendedprice,
		l_discount,
		l_extendedprice * (1 - l_discount) AS disc_price,
		l_extendedprice * (1 - l_discount) * (1 + l_tax) AS charge
	FROM lineitem
	WHERE l_shipdate <= '1998-09-02'
) AS priced
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus`,
			Columns: []ColKind{
				ColString, ColString,
				ColNumeric, ColNumeric, ColNumeric, ColNumeric,
				ColApproxNumeric, ColApproxNumeric, ColApproxNumeric,
				ColInt,
			},
			Reference: refQ01,
		},
		{
			ID:   "Q03",
			Name: "Shipping Priority",
			SQL: `
SELECT
	l_orderkey,
	SUM(disc_price) AS revenue,
	o_orderdate,
	o_shippriority
FROM (
	SELECT
		l.l_orderkey AS l_orderkey,
		l.l_extendedprice * (1 - l.l_discount) AS disc_price,
		o.o_orderdate AS o_orderdate,
		o.o_shippriority AS o_shippriority
	FROM customer AS c
	INNER JOIN orders AS o ON c.c_custkey = o.o_custkey
	INNER JOIN lineitem AS l ON l.l_orderkey = o.o_orderkey
	WHERE c.c_mktsegment = 'BUILDING'
	  AND o.o_orderdate < '1995-03-15'
	  AND l.l_shipdate > '1995-03-15'
) AS shipping
GROUP BY l_orderkey, o_orderdate, o_shippriority
ORDER BY revenue DESC, o_orderdate ASC, l_orderkey ASC
LIMIT 10`,
			Columns:   []ColKind{ColInt, ColNumeric, ColString, ColInt},
			Reference: refQ03,
		},
		{
			ID:   "Q04",
			Name: "Order Priority Checking",
			SQL: `
WITH late_orders AS (
	SELECT DISTINCT l_orderkey
	FROM lineitem
	WHERE l_commitdate < l_receiptdate
)
SELECT
	o.o_orderpriority,
	COUNT(*) AS order_count
FROM orders AS o
INNER JOIN late_orders AS lo ON o.o_orderkey = lo.l_orderkey
WHERE o.o_orderdate >= '1993-07-01'
  AND o.o_orderdate < '1993-10-01'
GROUP BY o.o_orderpriority
ORDER BY o.o_orderpriority`,
			Columns:   []ColKind{ColString, ColInt},
			Reference: refQ04,
		},
		{
			ID:   "Q05",
			Name: "Local Supplier Volume",
			SQL: `
SELECT
	n_name,
	SUM(disc_price) AS revenue
FROM (
	SELECT
		n.n_name AS n_name,
		l.l_extendedprice * (1 - l.l_discount) AS disc_price
	FROM customer AS c
	INNER JOIN orders AS o ON c.c_custkey = o.o_custkey
	INNER JOIN lineitem AS l ON l.l_orderkey = o.o_orderkey
	INNER JOIN supplier AS s ON l.l_suppkey = s.s_suppkey AND c.c_nationkey = s.s_nationkey
	INNER JOIN nation AS n ON s.s_nationkey = n.n_nationkey
	INNER JOIN region AS r ON n.n_regionkey = r.r_regionkey
	WHERE r.r_name = 'ASIA'
	  AND o.o_orderdate >= '1994-01-01'
	  AND o.o_orderdate < '1995-01-01'
) AS local_sales
GROUP BY n_name
ORDER BY revenue DESC, n_name ASC`,
			Columns:   []ColKind{ColString, ColNumeric},
			Reference: refQ05,
		},
		{
			ID:   "Q06",
			Name: "Forecasting Revenue Change",
			SQL: `
SELECT
	COALESCE(SUM(disc_rev), 0) AS revenue
FROM (
	SELECT
		l_extendedprice * l_discount AS disc_rev
	FROM lineitem
	WHERE l_shipdate >= '1994-01-01'
	  AND l_shipdate < '1995-01-01'
	  AND l_discount BETWEEN 0.05 AND 0.07
	  AND l_quantity < 24
) AS forecast`,
			Columns:   []ColKind{ColNumeric},
			Reference: refQ06,
		},
		{
			ID:   "Q07",
			Name: "Volume Shipping",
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
		LEFT(l.l_shipdate, 4) AS l_year,
		l.l_extendedprice * (1 - l.l_discount) AS volume
	FROM supplier AS s
	INNER JOIN lineitem AS l ON s.s_suppkey = l.l_suppkey
	INNER JOIN orders AS o ON o.o_orderkey = l.l_orderkey
	INNER JOIN customer AS c ON c.c_custkey = o.o_custkey
	INNER JOIN nation AS n1 ON s.s_nationkey = n1.n_nationkey
	INNER JOIN nation AS n2 ON c.c_nationkey = n2.n_nationkey
	WHERE (
			(n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY')
			OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')
		)
	  AND l.l_shipdate BETWEEN '1995-01-01' AND '1996-12-31'
) AS shipping
GROUP BY supp_nation, cust_nation, l_year
ORDER BY supp_nation, cust_nation, l_year`,
			Columns:   []ColKind{ColString, ColString, ColString, ColNumeric},
			Reference: refQ07,
		},
		{
			ID:   "Q10",
			Name: "Returned Item Reporting",
			SQL: `
SELECT
	c_custkey,
	c_name,
	SUM(disc_price) AS revenue,
	c_acctbal,
	n_name,
	c_address,
	c_phone,
	c_comment
FROM (
	SELECT
		c.c_custkey AS c_custkey,
		c.c_name AS c_name,
		l.l_extendedprice * (1 - l.l_discount) AS disc_price,
		c.c_acctbal AS c_acctbal,
		n.n_name AS n_name,
		c.c_address AS c_address,
		c.c_phone AS c_phone,
		c.c_comment AS c_comment
	FROM customer AS c
	INNER JOIN orders AS o ON c.c_custkey = o.o_custkey
	INNER JOIN lineitem AS l ON l.l_orderkey = o.o_orderkey
	INNER JOIN nation AS n ON c.c_nationkey = n.n_nationkey
	WHERE o.o_orderdate >= '1993-10-01'
	  AND o.o_orderdate < '1994-01-01'
	  AND l.l_returnflag = 'R'
) AS returned
GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
ORDER BY revenue DESC, c_custkey ASC
LIMIT 20`,
			Columns: []ColKind{
				ColInt, ColString, ColNumeric, ColNumeric,
				ColString, ColString, ColString, ColString,
			},
			Reference: refQ10,
		},
		{
			ID:   "Q11",
			Name: "Important Stock Identification",
			SQL: `
WITH germany_stock AS (
	SELECT
		ps.ps_partkey AS ps_partkey,
		ps.ps_supplycost * ps.ps_availqty AS stock_val
	FROM partsupp AS ps
	INNER JOIN supplier AS s ON ps.ps_suppkey = s.s_suppkey
	INNER JOIN nation AS n ON s.s_nationkey = n.n_nationkey
	WHERE n.n_name = 'GERMANY'
),
part_totals AS (
	SELECT
		ps_partkey,
		SUM(stock_val) AS val
	FROM germany_stock
	GROUP BY ps_partkey
),
threshold AS (
	SELECT SUM(stock_val) * 0.02 AS min_val
	FROM germany_stock
)
SELECT
	pt.ps_partkey,
	pt.val
FROM part_totals AS pt
CROSS JOIN threshold AS th
WHERE pt.val > th.min_val
ORDER BY pt.val DESC, pt.ps_partkey ASC`,
			Columns:   []ColKind{ColInt, ColNumeric},
			Reference: refQ11,
		},
		{
			ID:   "Q12",
			Name: "Shipping Modes and Order Priority",
			SQL: `
SELECT
	l_shipmode,
	SUM(high_flag) AS high_line_count,
	SUM(low_flag) AS low_line_count
FROM (
	SELECT
		l.l_shipmode AS l_shipmode,
		CASE
			WHEN o.o_orderpriority = '1-URGENT' OR o.o_orderpriority = '2-HIGH' THEN 1
			ELSE 0
		END AS high_flag,
		CASE
			WHEN o.o_orderpriority <> '1-URGENT' AND o.o_orderpriority <> '2-HIGH' THEN 1
			ELSE 0
		END AS low_flag
	FROM orders AS o
	INNER JOIN lineitem AS l ON o.o_orderkey = l.l_orderkey
	WHERE l.l_shipmode IN ('MAIL', 'SHIP')
	  AND l.l_commitdate < l.l_receiptdate
	  AND l.l_shipdate < l.l_commitdate
	  AND l.l_receiptdate >= '1994-01-01'
	  AND l.l_receiptdate < '1995-01-01'
) AS modes
GROUP BY l_shipmode
ORDER BY l_shipmode`,
			Columns:   []ColKind{ColString, ColInt, ColInt},
			Reference: refQ12,
		},
		{
			ID:   "Q13",
			Name: "Customer Distribution",
			SQL: `
SELECT
	c_count,
	COUNT(*) AS custdist
FROM (
	SELECT
		c.c_custkey,
		COUNT(o.o_orderkey) AS c_count
	FROM customer AS c
	LEFT OUTER JOIN orders AS o
		ON c.c_custkey = o.o_custkey
		AND o.o_comment NOT LIKE '%special%requests%'
	GROUP BY c.c_custkey
) AS c_orders
GROUP BY c_count
ORDER BY custdist DESC, c_count DESC`,
			Columns:   []ColKind{ColInt, ColInt},
			Reference: refQ13,
		},
		{
			ID:   "Q14",
			Name: "Promotion Effect",
			SQL: `
SELECT
	100.00 * SUM(promo_rev) / SUM(total_rev) AS promo_revenue
FROM (
	SELECT
		CASE
			WHEN LEFT(p.p_type, 5) = 'PROMO' THEN l.l_extendedprice * (1 - l.l_discount)
			ELSE 0
		END AS promo_rev,
		l.l_extendedprice * (1 - l.l_discount) AS total_rev
	FROM lineitem AS l
	INNER JOIN part AS p ON l.l_partkey = p.p_partkey
	WHERE l.l_shipdate >= '1995-09-01'
	  AND l.l_shipdate < '1995-10-01'
) AS promo`,
			Columns:   []ColKind{ColApproxNumeric},
			Reference: refQ14,
		},
		{
			ID:   "Q16",
			Name: "Parts/Supplier Relationship",
			SQL: `
SELECT
	p_brand,
	p_type,
	p_size,
	COUNT(*) AS supplier_cnt
FROM (
	SELECT DISTINCT
		p.p_brand AS p_brand,
		p.p_type AS p_type,
		p.p_size AS p_size,
		ps.ps_suppkey AS ps_suppkey
	FROM partsupp AS ps
	INNER JOIN part AS p ON p.p_partkey = ps.ps_partkey
	INNER JOIN supplier AS s ON ps.ps_suppkey = s.s_suppkey
	WHERE p.p_brand <> 'Brand#45'
	  AND p.p_type NOT LIKE 'MEDIUM POLISHED%'
	  AND p.p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
	  AND s.s_comment NOT LIKE '%Customer%Complaints%'
) AS distinct_pairs
GROUP BY p_brand, p_type, p_size
ORDER BY supplier_cnt DESC, p_brand ASC, p_type ASC, p_size ASC`,
			Columns:   []ColKind{ColString, ColString, ColInt, ColInt},
			Reference: refQ16,
		},
		{
			ID:   "Q18",
			Name: "Large Volume Customer",
			SQL: `
SELECT
	c.c_name,
	c.c_custkey,
	o.o_orderkey,
	o.o_orderdate,
	o.o_totalprice,
	SUM(l.l_quantity) AS sum_qty
FROM customer AS c
INNER JOIN orders AS o ON c.c_custkey = o.o_custkey
INNER JOIN lineitem AS l ON o.o_orderkey = l.l_orderkey
WHERE o.o_orderkey IN (
	SELECT l2.l_orderkey
	FROM lineitem AS l2
	GROUP BY l2.l_orderkey
	HAVING SUM(l2.l_quantity) > 120
)
GROUP BY c.c_name, c.c_custkey, o.o_orderkey, o.o_orderdate, o.o_totalprice
ORDER BY o.o_totalprice DESC, o.o_orderdate ASC, o.o_orderkey ASC
LIMIT 100`,
			Columns:   []ColKind{ColString, ColInt, ColInt, ColString, ColNumeric, ColNumeric},
			Reference: refQ18,
		},
		{
			ID:   "Q19",
			Name: "Discounted Revenue",
			SQL: `
SELECT
	COALESCE(SUM(disc_price), 0) AS revenue
FROM (
	SELECT
		l.l_extendedprice * (1 - l.l_discount) AS disc_price
	FROM lineitem AS l
	INNER JOIN part AS p ON p.p_partkey = l.l_partkey
	WHERE (
			p.p_brand = 'Brand#12'
			AND p.p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
			AND l.l_quantity >= 1 AND l.l_quantity <= 11
			AND p.p_size BETWEEN 1 AND 5
			AND l.l_shipmode IN ('AIR', 'REG AIR')
			AND l.l_shipinstruct = 'DELIVER IN PERSON'
		)
		OR (
			p.p_brand = 'Brand#23'
			AND p.p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
			AND l.l_quantity >= 10 AND l.l_quantity <= 20
			AND p.p_size BETWEEN 1 AND 10
			AND l.l_shipmode IN ('AIR', 'REG AIR')
			AND l.l_shipinstruct = 'DELIVER IN PERSON'
		)
		OR (
			p.p_brand = 'Brand#34'
			AND p.p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
			AND l.l_quantity >= 20 AND l.l_quantity <= 30
			AND p.p_size BETWEEN 1 AND 15
			AND l.l_shipmode IN ('AIR', 'REG AIR')
			AND l.l_shipinstruct = 'DELIVER IN PERSON'
		)
) AS discounted`,
			Columns:   []ColKind{ColNumeric},
			Reference: refQ19,
		},
	}
}
