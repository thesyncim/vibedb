package tpch

// TableDDL returns the DDL statements creating all 8 canonical TPC-H tables
// with primary keys matching the TPC-H specification.
//
// Dates are stored as ISO-8601 strings ("YYYY-MM-DD"), which preserve exact
// chronological ordering under lexicographic comparison in VibeDB SQL.
func TableDDL() []string {
	return []string{
		`CREATE TABLE region (
			r_regionkey INTEGER PRIMARY KEY,
			r_name STRING NOT NULL,
			r_comment STRING NOT NULL
		)`,
		`CREATE TABLE nation (
			n_nationkey INTEGER PRIMARY KEY,
			n_name STRING NOT NULL,
			n_regionkey INTEGER NOT NULL,
			n_comment STRING NOT NULL
		)`,
		`CREATE TABLE supplier (
			s_suppkey INTEGER PRIMARY KEY,
			s_name STRING NOT NULL,
			s_address STRING NOT NULL,
			s_nationkey INTEGER NOT NULL,
			s_phone STRING NOT NULL,
			s_acctbal NUMERIC NOT NULL,
			s_comment STRING NOT NULL
		)`,
		`CREATE TABLE customer (
			c_custkey INTEGER PRIMARY KEY,
			c_name STRING NOT NULL,
			c_address STRING NOT NULL,
			c_nationkey INTEGER NOT NULL,
			c_phone STRING NOT NULL,
			c_acctbal NUMERIC NOT NULL,
			c_mktsegment STRING NOT NULL,
			c_comment STRING NOT NULL
		)`,
		`CREATE TABLE part (
			p_partkey INTEGER PRIMARY KEY,
			p_name STRING NOT NULL,
			p_mfgr STRING NOT NULL,
			p_brand STRING NOT NULL,
			p_type STRING NOT NULL,
			p_size INTEGER NOT NULL,
			p_container STRING NOT NULL,
			p_retailprice NUMERIC NOT NULL,
			p_comment STRING NOT NULL
		)`,
		`CREATE TABLE partsupp (
			ps_partkey INTEGER NOT NULL,
			ps_suppkey INTEGER NOT NULL,
			ps_availqty INTEGER NOT NULL,
			ps_supplycost NUMERIC NOT NULL,
			ps_comment STRING NOT NULL,
			PRIMARY KEY (ps_partkey, ps_suppkey)
		)`,
		`CREATE TABLE orders (
			o_orderkey INTEGER PRIMARY KEY,
			o_custkey INTEGER NOT NULL,
			o_orderstatus STRING NOT NULL,
			o_totalprice NUMERIC NOT NULL,
			o_orderdate STRING NOT NULL,
			o_orderpriority STRING NOT NULL,
			o_clerk STRING NOT NULL,
			o_shippriority INTEGER NOT NULL,
			o_comment STRING NOT NULL
		)`,
		`CREATE TABLE lineitem (
			l_orderkey INTEGER NOT NULL,
			l_partkey INTEGER NOT NULL,
			l_suppkey INTEGER NOT NULL,
			l_linenumber INTEGER NOT NULL,
			l_quantity NUMERIC NOT NULL,
			l_extendedprice NUMERIC NOT NULL,
			l_discount NUMERIC NOT NULL,
			l_tax NUMERIC NOT NULL,
			l_returnflag STRING NOT NULL,
			l_linestatus STRING NOT NULL,
			l_shipdate STRING NOT NULL,
			l_commitdate STRING NOT NULL,
			l_receiptdate STRING NOT NULL,
			l_shipinstruct STRING NOT NULL,
			l_shipmode STRING NOT NULL,
			l_comment STRING NOT NULL,
			PRIMARY KEY (l_orderkey, l_linenumber)
		)`,
	}
}

// IndexDDL returns secondary exact indexes covering join foreign keys and
// selective equality predicates across the 8 TPC-H tables.
func IndexDDL() []string {
	return []string{
		`CREATE INDEX idx_nation_regionkey ON nation(n_regionkey)`,
		`CREATE INDEX idx_nation_name ON nation(n_name)`,
		`CREATE INDEX idx_region_name ON region(r_name)`,
		`CREATE INDEX idx_supplier_nationkey ON supplier(s_nationkey)`,
		`CREATE INDEX idx_customer_nationkey ON customer(c_nationkey)`,
		`CREATE INDEX idx_customer_mktsegment ON customer(c_mktsegment)`,
		`CREATE INDEX idx_part_brand ON part(p_brand)`,
		`CREATE INDEX idx_part_size ON part(p_size)`,
		`CREATE INDEX idx_partsupp_suppkey ON partsupp(ps_suppkey)`,
		`CREATE INDEX idx_orders_custkey ON orders(o_custkey)`,
		`CREATE INDEX idx_orders_orderdate ON orders(o_orderdate)`,
		`CREATE INDEX idx_orders_priority ON orders(o_orderpriority)`,
		`CREATE INDEX idx_lineitem_orderkey ON lineitem(l_orderkey)`,
		`CREATE INDEX idx_lineitem_partkey ON lineitem(l_partkey)`,
		`CREATE INDEX idx_lineitem_suppkey ON lineitem(l_suppkey)`,
		`CREATE INDEX idx_lineitem_part_supp ON lineitem(l_partkey, l_suppkey)`,
		`CREATE INDEX idx_lineitem_returnflag ON lineitem(l_returnflag)`,
		`CREATE INDEX idx_lineitem_shipmode ON lineitem(l_shipmode)`,
		`CREATE INDEX idx_lineitem_shipinstruct ON lineitem(l_shipinstruct)`,
	}
}
