package tpch_test

import "testing"

func TestJOBStyleMultiWayJoinsMultiLayer(t *testing.T) {
	tables := []string{
		"title", "name", "role_type", "cast_info",
		"info_type", "movie_info", "keyword", "movie_keyword",
		"company_name", "movie_companies",
	}
	ddl := []string{
		`CREATE TABLE title (id INTEGER PRIMARY KEY, title TEXT NOT NULL, production_year INTEGER, kind_id INTEGER, episode_of_id INTEGER, rating NUMERIC(4,2))`,
		`CREATE TABLE name (id INTEGER PRIMARY KEY, name TEXT NOT NULL, gender TEXT, birth_year INTEGER)`,
		`CREATE TABLE role_type (id INTEGER PRIMARY KEY, role TEXT NOT NULL)`,
		`CREATE TABLE cast_info (id INTEGER PRIMARY KEY, person_id INTEGER, movie_id INTEGER, role_id INTEGER, nr_order INTEGER, note TEXT)`,
		`CREATE TABLE info_type (id INTEGER PRIMARY KEY, info TEXT NOT NULL)`,
		`CREATE TABLE movie_info (id INTEGER PRIMARY KEY, movie_id INTEGER, info_type_id INTEGER, info TEXT, note TEXT)`,
		`CREATE TABLE keyword (id INTEGER PRIMARY KEY, keyword TEXT NOT NULL)`,
		`CREATE TABLE movie_keyword (id INTEGER PRIMARY KEY, movie_id INTEGER, keyword_id INTEGER)`,
		`CREATE TABLE company_name (id INTEGER PRIMARY KEY, name TEXT NOT NULL, country_code TEXT)`,
		`CREATE TABLE movie_companies (id INTEGER PRIMARY KEY, movie_id INTEGER, company_id INTEGER, note TEXT)`,
	}
	inserts := []string{
		`INSERT INTO title (id, title, production_year, kind_id, episode_of_id, rating) VALUES
			(1, 'Alpha Dawn', 1999, 1, NULL, 8.40),
			(2, 'Beta Storm', 2004, 1, NULL, 7.10),
			(3, 'Gamma Echo', 2008, 2, 1, 9.00),
			(4, 'Delta Night', 2012, 1, NULL, NULL),
			(5, 'Epsilon Fog', 2015, 2, 2, 6.50),
			(6, 'Zeta Pulse', 2019, 1, NULL, 8.80),
			(7, 'Eta Shadow', 2021, 1, NULL, 7.90),
			(8, 'Theta Drift', 1995, 1, NULL, 5.20)`,
		`INSERT INTO name (id, name, gender, birth_year) VALUES
			(1, 'Alice Voss', 'f', 1970),
			(2, 'Bob Crane', 'm', 1965),
			(3, 'Carol Pike', 'f', 1982),
			(4, 'Dan Mercer', 'm', NULL),
			(5, 'Eve Lin', 'f', 1990),
			(6, 'Frank Cole', NULL, 1958),
			(7, 'Grace Hall', 'f', 1975)`,
		`INSERT INTO role_type (id, role) VALUES
			(1, 'actor'),
			(2, 'actress'),
			(3, 'director'),
			(4, 'writer'),
			(5, 'producer')`,
		`INSERT INTO cast_info (id, person_id, movie_id, role_id, nr_order, note) VALUES
			(1, 1, 1, 2, 1, '(voice)'),
			(2, 2, 1, 3, NULL, NULL),
			(3, 1, 2, 2, 2, '(uncredited)'),
			(4, 3, 2, 4, 1, 'screenplay'),
			(5, 4, 3, 1, 1, '(voice)'),
			(6, 2, 3, 3, NULL, NULL),
			(7, 5, 4, 2, 1, NULL),
			(8, 6, 4, 1, 2, '(archive footage)'),
			(9, NULL, 4, 1, 3, 'mystery'),
			(10, 1, 6, 2, 1, '(voice)'),
			(11, 2, 6, 1, 2, '(voice)'),
			(12, 3, 6, 3, NULL, NULL),
			(13, 7, 6, 4, NULL, 'story'),
			(14, 5, 7, 2, 1, NULL),
			(15, 2, 7, 3, NULL, NULL),
			(16, 4, 8, 1, 1, '(uncredited)'),
			(17, 1, 1, 2, 1, '(voice)')`,
		`INSERT INTO info_type (id, info) VALUES
			(1, 'genres'),
			(2, 'countries'),
			(3, 'languages'),
			(4, 'budget'),
			(5, 'votes')`,
		`INSERT INTO movie_info (id, movie_id, info_type_id, info, note) VALUES
			(1, 1, 1, 'Action', NULL),
			(2, 1, 2, 'USA', 'theatrical'),
			(3, 1, 4, '10000000', NULL),
			(4, 2, 1, 'Drama', NULL),
			(5, 2, 2, 'UK', NULL),
			(6, 3, 1, 'Sci-Fi', 'series'),
			(7, 3, 3, 'English', NULL),
			(8, 4, 1, 'Action', NULL),
			(9, 4, 2, NULL, 'unknown'),
			(10, 6, 1, 'Action', NULL),
			(11, 6, 2, 'USA', NULL),
			(12, 6, 4, '50000000', 'est'),
			(13, 7, 1, 'Thriller', NULL),
			(14, 7, 2, 'Germany', NULL),
			(15, 8, 1, 'Drama', NULL)`,
		`INSERT INTO keyword (id, keyword) VALUES
			(1, 'sequel'),
			(2, 'space'),
			(3, 'hero'),
			(4, 'noir'),
			(5, 'cyberpunk')`,
		`INSERT INTO movie_keyword (id, movie_id, keyword_id) VALUES
			(1, 1, 1),
			(2, 1, 3),
			(3, 2, 4),
			(4, 3, 2),
			(5, 3, 5),
			(6, 4, 3),
			(7, 6, 1),
			(8, 6, 2),
			(9, 6, 3),
			(10, 7, 4),
			(11, 7, 3),
			(12, 8, NULL)`,
		`INSERT INTO company_name (id, name, country_code) VALUES
			(1, 'Lumen Pictures', '[us]'),
			(2, 'Northstar Film', '[gb]'),
			(3, 'KinoHaus', '[de]'),
			(4, 'IndieWorks', NULL)`,
		`INSERT INTO movie_companies (id, movie_id, company_id, note) VALUES
			(1, 1, 1, '(USA)'),
			(2, 2, 2, '(UK)'),
			(3, 3, 1, '(co-production)'),
			(4, 3, 3, '(Germany)'),
			(5, 4, 4, NULL),
			(6, 6, 1, '(USA)'),
			(7, 6, 2, '(worldwide)'),
			(8, 7, 3, '(Germany)'),
			(9, 8, NULL, '(unknown)')`,
	}

	queries := []mlQuerySpec{
		{
			ID: "JOB01_5way_equi", Category: "JOB", Name: "5-way inner join with string filters and aggregates",
			SQL: `
SELECT MIN(t.title) AS min_title, MAX(t.title) AS max_title, COUNT(*) AS cnt, MIN(n.name) AS first_person
FROM title t
JOIN cast_info ci ON ci.movie_id = t.id
JOIN name n ON n.id = ci.person_id
JOIN role_type rt ON rt.id = ci.role_id
JOIN movie_keyword mk ON mk.movie_id = t.id
WHERE t.production_year >= 1999
  AND rt.role IN ('actor', 'actress', 'director')
  AND (ci.note IS NULL OR ci.note LIKE '%voice%')`,
		},
		{
			ID: "JOB02_6way_selective", Category: "JOB", Name: "6-way join with keyword and info filters",
			SQL: `
SELECT t.title, n.name, k.keyword, mi.info
FROM title t
JOIN cast_info ci ON ci.movie_id = t.id
JOIN name n ON n.id = ci.person_id
JOIN role_type rt ON rt.id = ci.role_id
JOIN movie_keyword mk ON mk.movie_id = t.id
JOIN keyword k ON k.id = mk.keyword_id
JOIN movie_info mi ON mi.movie_id = t.id
WHERE rt.role = 'actress'
  AND k.keyword IN ('hero', 'space')
  AND mi.info IN ('Action', 'USA')
ORDER BY t.title, n.name, k.keyword, mi.info`,
		},
		{
			ID: "JOB03_7way_grouped", Category: "JOB", Name: "7-way join with GROUP BY and duplicates",
			SQL: `
SELECT t.production_year, cn.country_code, k.keyword, COUNT(*) AS rows_cnt, COUNT(DISTINCT n.id) AS people_cnt
FROM title t
JOIN cast_info ci ON ci.movie_id = t.id
JOIN name n ON n.id = ci.person_id
JOIN movie_keyword mk ON mk.movie_id = t.id
JOIN keyword k ON k.id = mk.keyword_id
JOIN movie_companies mc ON mc.movie_id = t.id
JOIN company_name cn ON cn.id = mc.company_id
WHERE cn.country_code IS NOT NULL
GROUP BY t.production_year, cn.country_code, k.keyword
ORDER BY t.production_year, cn.country_code, k.keyword`,
		},
		{
			ID: "JOB04_8way_full_chain", Category: "JOB", Name: "8-way join (title, ci, n, rt, mi, it, mk, k)",
			SQL: `
SELECT t.title, n.name, rt.role, it.info AS info_kind, mi.info AS info_val, k.keyword
FROM title t
JOIN cast_info ci ON ci.movie_id = t.id
JOIN name n ON n.id = ci.person_id
JOIN role_type rt ON rt.id = ci.role_id
JOIN movie_info mi ON mi.movie_id = t.id
JOIN info_type it ON it.id = mi.info_type_id
JOIN movie_keyword mk ON mk.movie_id = t.id
JOIN keyword k ON k.id = mk.keyword_id
WHERE it.info = 'genres'
  AND t.rating >= 7.0
ORDER BY t.title, n.name, rt.role, k.keyword, mi.info`,
		},
		{
			ID: "JOB05_8way_outer_nulls", Category: "JOB", Name: "8-way mixed INNER + LEFT OUTER join preserving NULLs",
			SQL: `
SELECT
	t.id,
	t.title,
	COUNT(ci.id) AS cast_rows,
	COUNT(n.id) AS named_rows,
	COUNT(mc.company_id) AS comp_rows,
	COUNT(cn.country_code) AS country_rows,
	COUNT(mk.keyword_id) AS kw_rows
FROM title t
LEFT JOIN cast_info ci ON ci.movie_id = t.id
LEFT JOIN name n ON n.id = ci.person_id
LEFT JOIN role_type rt ON rt.id = ci.role_id
LEFT JOIN movie_companies mc ON mc.movie_id = t.id
LEFT JOIN company_name cn ON cn.id = mc.company_id
LEFT JOIN movie_keyword mk ON mk.movie_id = t.id
LEFT JOIN keyword k ON k.id = mk.keyword_id
GROUP BY t.id, t.title
ORDER BY t.id`,
		},
		{
			ID: "JOB06_selfjoin_episode_costar", Category: "JOB", Name: "6-way self-join on title and cast_info (co-stars + episodes)",
			SQL: `
SELECT t.title AS movie, n1.name AS person1, n2.name AS person2, ep.title AS episode_title
FROM cast_info c1
JOIN cast_info c2 ON c1.movie_id = c2.movie_id AND c1.person_id < c2.person_id
JOIN name n1 ON n1.id = c1.person_id
JOIN name n2 ON n2.id = c2.person_id
JOIN title t ON t.id = c1.movie_id
LEFT JOIN title ep ON ep.episode_of_id = t.id
ORDER BY t.title, n1.name, n2.name, ep.title NULLS FIRST`,
		},
		{
			ID: "JOB07_outer_full_anti", Category: "JOB", Name: "6-way FULL OUTER join + selective IS NULL filter",
			SQL: `
SELECT COALESCE(n.name, '<no-name>') AS person, COALESCE(t.title, '<no-title>') AS movie, rt.role
FROM cast_info ci
FULL OUTER JOIN name n ON n.id = ci.person_id
LEFT JOIN title t ON t.id = ci.movie_id
LEFT JOIN role_type rt ON rt.id = ci.role_id
LEFT JOIN movie_companies mc ON mc.movie_id = t.id
LEFT JOIN company_name cn ON cn.id = mc.company_id AND cn.country_code = '[us]'
WHERE ci.id IS NULL OR ci.person_id IS NULL OR cn.id IS NOT NULL
ORDER BY person, movie, rt.role NULLS FIRST`,
		},
		{
			ID: "JOB08_6way_dup_distinct", Category: "JOB", Name: "6-way join with COUNT(DISTINCT) over duplicate rows",
			SQL: `
SELECT rt.role, COUNT(*) AS raw_cnt, COUNT(DISTINCT ci.id) AS ci_cnt, COUNT(DISTINCT ci.person_id) AS nonnull_people, COUNT(DISTINCT t.id) AS movies
FROM role_type rt
LEFT JOIN cast_info ci ON ci.role_id = rt.id
LEFT JOIN title t ON t.id = ci.movie_id
LEFT JOIN movie_info mi ON mi.movie_id = t.id AND mi.info_type_id = 1
LEFT JOIN movie_keyword mk ON mk.movie_id = t.id
LEFT JOIN keyword k ON k.id = mk.keyword_id
GROUP BY rt.role
ORDER BY rt.role`,
		},
		{
			ID: "JOB09_7way_mixed_implicit_explicit", Category: "JOB", Name: "7-way mixed comma and JOIN syntax with inequality",
			SQL: `
SELECT t.title, cn.name AS studio, n.name AS lead_name, mi.info AS genre
FROM title t, movie_companies mc, company_name cn, cast_info ci, name n, movie_info mi, info_type it
WHERE mc.movie_id = t.id
  AND mc.company_id = cn.id
  AND ci.movie_id = t.id
  AND ci.person_id = n.id
  AND mi.movie_id = t.id
  AND mi.info_type_id = it.id
  AND it.info = 'genres'
  AND ci.nr_order = 1
  AND (n.birth_year IS NULL OR t.production_year - n.birth_year >= 25)
ORDER BY t.title, studio, lead_name, genre`,
		},
		{
			ID: "JOB10_8way_having_avg", Category: "JOB", Name: "8-way join with HAVING and AVG rating",
			ApproxCols: map[int]bool{2: true},
			SQL: `
SELECT cn.name AS studio, rt.role, AVG(t.rating) AS avg_rating, COUNT(*) AS n_rows
FROM company_name cn
JOIN movie_companies mc ON mc.company_id = cn.id
JOIN title t ON t.id = mc.movie_id
JOIN cast_info ci ON ci.movie_id = t.id
JOIN name n ON n.id = ci.person_id
JOIN role_type rt ON rt.id = ci.role_id
JOIN movie_keyword mk ON mk.movie_id = t.id
JOIN keyword k ON k.id = mk.keyword_id
GROUP BY cn.name, rt.role
HAVING COUNT(*) >= 2
ORDER BY cn.name, rt.role`,
		},
	}

	runMultiLayerSuite(t, "JOB_MultiWay_Joins", "v7_job", ddl, tables, inserts, queries)
}

func TestTPCDSComplexSQLMultiLayer(t *testing.T) {
	tables := []string{"dept", "emp", "sales", "store_dim", "item_dim", "json_events", "num_edges"}
	ddl := []string{
		`CREATE TABLE dept (id INTEGER PRIMARY KEY, name TEXT NOT NULL, parent_id INTEGER, region TEXT)`,
		`CREATE TABLE emp (id INTEGER PRIMARY KEY, name TEXT NOT NULL, dept_id INTEGER, manager_id INTEGER, salary NUMERIC(12,2), bonus NUMERIC(12,2), tags TEXT[], scores INTEGER[], active BOOLEAN)`,
		`CREATE TABLE store_dim (id INTEGER PRIMARY KEY, region TEXT, city TEXT, tier TEXT)`,
		`CREATE TABLE item_dim (id INTEGER PRIMARY KEY, category TEXT NOT NULL, brand TEXT, price NUMERIC(12,4))`,
		`CREATE TABLE sales (id INTEGER PRIMARY KEY, store_id INTEGER, item_id INTEGER, emp_id INTEGER, sale_date TEXT NOT NULL, qty INTEGER, amt NUMERIC(14,4), discount NUMERIC(6,4), channel TEXT, is_return BOOLEAN)`,
		`CREATE TABLE json_events (id INTEGER PRIMARY KEY, kind TEXT, payload JSONB, scores INTEGER[], meta TEXT)`,
		`CREATE TABLE num_edges (id INTEGER PRIMARY KEY, a NUMERIC(20,6), b NUMERIC(20,6), f DOUBLE PRECISION, d INTEGER, label TEXT)`,
	}
	inserts := []string{
		`INSERT INTO dept (id, name, parent_id, region) VALUES
			(1, 'HQ', NULL, 'GLOBAL'),
			(2, 'Sales', 1, 'NA'),
			(3, 'Eng', 1, 'NA'),
			(4, 'Enterprise', 2, 'NA'),
			(5, 'SMB', 2, 'EMEA'),
			(6, 'CoreDB', 3, 'NA'),
			(7, 'FieldOps', 5, 'EMEA')`,
		`INSERT INTO emp (id, name, dept_id, manager_id, salary, bonus, tags, scores, active) VALUES
			(1, 'CEO', 1, NULL, 300000.00, 50000.00, ARRAY['exec','lead'], ARRAY[10,20,30], true),
			(2, 'VP Sales', 2, 1, 220000.00, 30000.00, ARRAY['sales','lead'], ARRAY[15,25], true),
			(3, 'VP Eng', 3, 1, 240000.00, NULL, ARRAY['eng','lead'], ARRAY[100,95,90], true),
			(4, 'Alice', 4, 2, 150000.00, 15000.00, ARRAY['sales','west'], ARRAY[8,12,16], true),
			(5, 'Bob', 4, 2, 150000.00, 0.00, ARRAY['sales','east'], ARRAY[5,NULL,10], false),
			(6, 'Carol', 5, 2, 120000.00, 10000.00, ARRAY['sales','emea'], ARRAY[20,20], true),
			(7, 'Dave', 6, 3, 180000.00, NULL, ARRAY['eng','db'], ARRAY[50,60,70], true),
			(8, 'Eve', 7, 6, 95000.00, 5000.00, ARRAY[]::TEXT[], NULL, true),
			(9, 'Frank', NULL, 2, 110000.00, NULL, NULL, ARRAY[1], false)`,
		`INSERT INTO store_dim (id, region, city, tier) VALUES
			(1, 'NA', 'NYC', 'gold'),
			(2, 'NA', 'SF', 'gold'),
			(3, 'NA', 'Austin', 'silver'),
			(4, 'EMEA', 'London', 'gold'),
			(5, 'EMEA', NULL, 'bronze'),
			(6, NULL, 'Remote', 'bronze')`,
		`INSERT INTO item_dim (id, category, brand, price) VALUES
			(1, 'Books', 'PressA', 19.9900),
			(2, 'Books', 'PressB', 39.5000),
			(3, 'Tech', 'Acme', 499.9950),
			(4, 'Tech', 'Globex', 125.0000),
			(5, 'Home', NULL, 10.0000)`,
		`INSERT INTO sales (id, store_id, item_id, emp_id, sale_date, qty, amt, discount, channel, is_return) VALUES
			(1, 1, 1, 4, '2025-01-01', 2, 39.9800, 0.0000, 'web', false),
			(2, 1, 3, 4, '2025-01-02', 1, 499.9950, 0.1000, 'store', false),
			(3, 2, 2, 4, '2025-01-02', 3, 118.5000, 0.0500, 'web', false),
			(4, 2, 3, 5, '2025-01-03', 1, 499.9950, 0.0000, 'store', true),
			(5, 3, 4, 5, '2025-01-03', 4, 500.0000, 0.2500, 'web', false),
			(6, 4, 1, 6, '2025-01-04', 5, 99.9500, 0.0000, 'store', false),
			(7, 4, 4, 6, '2025-01-05', NULL, 125.0000, NULL, 'web', false),
			(8, 5, 5, 8, '2025-01-05', 10, 100.0000, 0.1250, 'web', false),
			(9, 6, 2, 9, '2025-01-06', 1, 39.5000, 0.0000, NULL, false),
			(10, 1, 1, 4, '2025-01-07', 2, 39.9800, 0.0000, 'web', true),
			(11, 2, 4, 6, '2025-01-08', 2, 250.0000, 0.0000, 'store', false),
			(12, 3, 5, NULL, '2025-01-09', 1, 10.0000, 0.0000, 'web', false)`,
		`INSERT INTO json_events (id, kind, payload, scores, meta) VALUES
			(1, 'click', '{"user":{"id":10,"name":"alice"},"tags":["a","b"],"active":true,"score":12.5}'::jsonb, ARRAY[1,2,3], 'ok'),
			(2, 'click', '{"user":{"id":20,"name":"bob"},"tags":["b","c"],"active":false,"score":null}'::jsonb, ARRAY[2,3,4], NULL),
			(3, 'buy', '{"user":{"id":10,"name":"alice"},"items":[{"sku":"x","qty":2},{"sku":"y","qty":1}],"total":99.95}'::jsonb, ARRAY[10], 'paid'),
			(4, 'refund', '{"user":null,"reason":"dup","total":0}'::jsonb, ARRAY[]::INTEGER[], 'void'),
			(5, 'empty', NULL, NULL, NULL)`,
		`INSERT INTO num_edges (id, a, b, f, d, label) VALUES
			(1, 0.500000, 1.500000, 0.5, 2, 'half_pos'),
			(2, -0.500000, -2.500000, -0.5, 3, 'half_neg'),
			(3, 2.500000, 3.500000, 2.5, 0, 'div_zero'),
			(4, 1.000000, 3.000000, 1.0, 3, 'one_third'),
			(5, 999999999999.123456, 0.000001, 1e12, 7, 'huge_plus_tiny'),
			(6, NULL, 10.000000, NULL, NULL, 'nulls'),
			(7, -10.250000, 10.250000, 0.0, 4, 'cancel_zero')`,
	}

	queries := []mlQuerySpec{
		// 1. Chained CTEs
		{
			ID: "CTE01_chained_4deep", Category: "CTE", Name: "4-deep chained CTEs with reuse",
			ApproxCols: map[int]bool{3: true},
			SQL: `
WITH base AS (
	SELECT s.id, st.region, it.category, s.amt, COALESCE(s.discount, 0) AS disc, s.is_return
	FROM sales s
	JOIN store_dim st ON st.id = s.store_id
	JOIN item_dim it ON it.id = s.item_id
),
net AS (
	SELECT region, category, CASE WHEN is_return THEN -amt ELSE amt * (1 - disc) END AS net_amt
	FROM base
),
reg_cat AS (
	SELECT region, category, SUM(net_amt) AS cat_total, COUNT(*) AS tx_cnt
	FROM net
	GROUP BY region, category
),
reg_tot AS (
	SELECT region, SUM(cat_total) AS region_total
	FROM reg_cat
	GROUP BY region
)
SELECT rc.region, rc.category, rc.cat_total, rc.cat_total / NULLIF(rt.region_total, 0) AS share, rc.tx_cnt
FROM reg_cat rc
JOIN reg_tot rt ON rt.region IS NOT DISTINCT FROM rc.region
ORDER BY rc.region NULLS FIRST, rc.category`,
		},
		// 2. WITH RECURSIVE
		{
			ID: "REC01_dept_hierarchy", Category: "RECURSIVE", Name: "WITH RECURSIVE department tree with depth and path",
			SQL: `
WITH RECURSIVE tree AS (
	SELECT id, name, parent_id, 0 AS depth, name AS path
	FROM dept
	WHERE parent_id IS NULL
	UNION ALL
	SELECT d.id, d.name, d.parent_id, t.depth + 1, t.path || '/' || d.name
	FROM dept d
	JOIN tree t ON d.parent_id = t.id
)
SELECT id, name, depth, path
FROM tree
ORDER BY depth, id`,
		},
		{
			ID: "REC02_series_union_dedup", Category: "RECURSIVE", Name: "WITH RECURSIVE UNION dedup graph reachability",
			SQL: `
WITH RECURSIVE reach(n) AS (
	SELECT 1
	UNION
	SELECT CASE WHEN n < 6 THEN n + 1 ELSE 6 END
	FROM reach
	WHERE n < 10
)
SELECT n FROM reach ORDER BY n`,
		},
		{
			ID: "REC03_emp_mgmt_rollup", Category: "RECURSIVE", Name: "WITH RECURSIVE manager chain salary sum",
			SQL: `
WITH RECURSIVE sub AS (
	SELECT id AS root_id, id AS emp_id, salary
	FROM emp
	UNION ALL
	SELECT s.root_id, e.id, e.salary
	FROM sub s
	JOIN emp e ON e.manager_id = s.emp_id
)
SELECT root_id, COUNT(*) AS team_size, SUM(salary) AS team_salary
FROM sub
GROUP BY root_id
ORDER BY root_id`,
		},
		// 3. Correlated EXISTS / NOT EXISTS / NOT IN NULL trap
		{
			ID: "SUB01_exists_not_exists", Category: "SUBQUERY", Name: "Correlated EXISTS and NOT EXISTS",
			SQL: `
SELECT e.id, e.name
FROM emp e
WHERE EXISTS (SELECT 1 FROM sales s WHERE s.emp_id = e.id AND s.is_return = false)
  AND NOT EXISTS (SELECT 1 FROM sales s WHERE s.emp_id = e.id AND s.is_return = true)
ORDER BY e.id`,
		},
		{
			ID: "SUB02_not_in_null_trap", Category: "SUBQUERY", Name: "NOT IN with NULL in subquery (returns 0 rows)",
			SQL: `
SELECT id, name
FROM emp
WHERE id NOT IN (SELECT emp_id FROM sales)
ORDER BY id`,
		},
		{
			ID: "SUB03_any_all_correlated", Category: "SUBQUERY", Name: "Correlated ANY / ALL including empty subquery",
			SQL: `
SELECT e.id, e.name,
	e.salary > ALL (SELECT e2.salary FROM emp e2 WHERE e2.dept_id = e.dept_id AND e2.id <> e.id) AS strictly_top_in_dept,
	e.salary = ANY (SELECT e2.salary FROM emp e2 WHERE e2.id <> e.id) AS shares_salary
FROM emp e
ORDER BY e.id`,
		},
		{
			ID: "SUB04_doubly_nested_exists", Category: "SUBQUERY", Name: "Doubly nested correlated EXISTS",
			SQL: `
SELECT d.id, d.name
FROM dept d
WHERE EXISTS (
	SELECT 1 FROM emp e
	WHERE e.dept_id = d.id
	  AND EXISTS (
		SELECT 1 FROM sales s
		WHERE s.emp_id = e.id AND s.amt > 100
	  )
)
ORDER BY d.id`,
		},
		// 4. LATERAL
		{
			ID: "LAT01_cross_lateral_top2", Category: "LATERAL", Name: "LEFT JOIN LATERAL top-2 sales per employee",
			SQL: `
SELECT e.id AS emp_id, e.name, top_s.sale_id, top_s.amt
FROM emp e
LEFT JOIN LATERAL (
	SELECT s.id AS sale_id, s.amt
	FROM sales s
	WHERE s.emp_id = e.id
	ORDER BY s.amt DESC, s.id ASC
	LIMIT 2
) AS top_s ON true
ORDER BY e.id, top_s.amt DESC NULLS LAST, top_s.sale_id ASC NULLS FIRST`,
		},
		{
			ID: "LAT02_cross_lateral_multi_ref", Category: "LATERAL", Name: "CROSS JOIN LATERAL referencing two preceding tables",
			SQL: `
SELECT d.id AS dept_id, e.name, agg.cnt, agg.total_amt
FROM dept d
JOIN emp e ON e.dept_id = d.id
CROSS JOIN LATERAL (
	SELECT COUNT(*) AS cnt, COALESCE(SUM(s.amt), 0) AS total_amt
	FROM sales s
	WHERE s.emp_id = e.id AND s.amt >= 50
) AS agg
ORDER BY d.id, e.name`,
		},
		// 5. ROLLUP / CUBE / GROUPING SETS
		{
			ID: "GS01_rollup", Category: "GROUPING_SETS", Name: "ROLLUP with GROUPING() bitmask and NULL data",
			SQL: `
SELECT st.region, it.category, GROUPING(st.region) AS g_reg, GROUPING(it.category) AS g_cat, GROUPING(st.region, it.category) AS g_both, COUNT(*) AS cnt, SUM(s.amt) AS total_amt
FROM sales s
JOIN store_dim st ON st.id = s.store_id
JOIN item_dim it ON it.id = s.item_id
GROUP BY ROLLUP (st.region, it.category)
ORDER BY g_reg, g_cat, st.region NULLS FIRST, it.category NULLS FIRST`,
		},
		{
			ID: "GS02_cube", Category: "GROUPING_SETS", Name: "CUBE with channel and region",
			SQL: `
SELECT st.region, s.channel, GROUPING(st.region) AS g_reg, GROUPING(s.channel) AS g_ch, SUM(s.amt) AS total_amt, COUNT(*) AS cnt
FROM sales s
JOIN store_dim st ON st.id = s.store_id
GROUP BY CUBE (st.region, s.channel)
ORDER BY g_reg, g_ch, st.region NULLS FIRST, s.channel NULLS FIRST`,
		},
		{
			ID: "GS03_grouping_sets_explicit", Category: "GROUPING_SETS", Name: "Explicit GROUPING SETS with HAVING",
			SQL: `
SELECT st.region, it.category, s.channel, COUNT(*) AS cnt, SUM(s.amt) AS total_amt
FROM sales s
JOIN store_dim st ON st.id = s.store_id
JOIN item_dim it ON it.id = s.item_id
GROUP BY GROUPING SETS ((st.region, it.category), (s.channel), ())
HAVING COUNT(*) >= 1
ORDER BY st.region NULLS FIRST, it.category NULLS FIRST, s.channel NULLS FIRST, cnt`,
		},
		// 6. Window frames: ROWS / RANGE / GROUPS
		{
			ID: "WIN01_rows_frame", Category: "WINDOW", Name: "ROWS BETWEEN sliding window + LAG/LEAD/FIRST/LAST",
			ApproxCols: map[int]bool{3: true},
			SQL: `
SELECT
	id,
	sale_date,
	amt,
	AVG(amt) OVER (ORDER BY sale_date, id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS mov_avg,
	SUM(amt) OVER (ORDER BY sale_date, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_sum,
	LAG(amt, 1, -1) OVER (ORDER BY sale_date, id) AS prev_amt,
	LEAD(amt, 1) OVER (ORDER BY sale_date, id) AS next_amt,
	FIRST_VALUE(id) OVER (ORDER BY sale_date, id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS first_id,
	LAST_VALUE(id) OVER (ORDER BY sale_date, id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS last_id
FROM sales
ORDER BY sale_date, id`,
		},
		{
			ID: "WIN02_range_offset", Category: "WINDOW", Name: "RANGE BETWEEN numeric offset frame with ties",
			SQL: `
SELECT
	id,
	amt,
	SUM(amt) OVER (ORDER BY amt RANGE BETWEEN 10.0 PRECEDING AND 10.0 FOLLOWING) AS range_sum,
	COUNT(*) OVER (ORDER BY amt RANGE BETWEEN 10.0 PRECEDING AND 10.0 FOLLOWING) AS range_cnt,
	RANK() OVER (ORDER BY amt) AS rnk,
	DENSE_RANK() OVER (ORDER BY amt) AS drnk,
	ROW_NUMBER() OVER (ORDER BY amt, id) AS rn
FROM sales
ORDER BY amt, id`,
		},
		{
			ID: "WIN03_groups_frame", Category: "WINDOW", Name: "GROUPS BETWEEN peer groups frame",
			SQL: `
SELECT
	id,
	sale_date,
	amt,
	SUM(amt) OVER (ORDER BY sale_date GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS grp_sum,
	COUNT(*) OVER (ORDER BY sale_date GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS grp_cnt
FROM sales
ORDER BY sale_date, id`,
		},
		{
			ID: "WIN04_ranking_ntile_percent", Category: "WINDOW", Name: "NTILE, PERCENT_RANK, CUME_DIST, NTH_VALUE",
			ApproxCols: map[int]bool{3: true, 4: true},
			SQL: `
SELECT
	id,
	amt,
	NTILE(3) OVER (ORDER BY amt, id) AS tile,
	PERCENT_RANK() OVER (ORDER BY amt) AS pct_rnk,
	CUME_DIST() OVER (ORDER BY amt) AS cume_d,
	NTH_VALUE(id, 2) OVER (ORDER BY amt, id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS second_id
FROM sales
ORDER BY amt, id`,
		},
		// 7. FILTER (WHERE ...)
		{
			ID: "FLT01_agg_filter", Category: "FILTER", Name: "FILTER (WHERE ...) across aggregates",
			ApproxCols: map[int]bool{3: true},
			SQL: `
SELECT
	st.region,
	COUNT(*) AS all_cnt,
	COUNT(*) FILTER (WHERE s.is_return = false) AS non_ret_cnt,
	AVG(s.amt) FILTER (WHERE s.channel = 'web') AS web_avg,
	SUM(s.amt) FILTER (WHERE s.qty >= 2 AND s.is_return = false) AS big_sales,
	MIN(s.amt) FILTER (WHERE s.is_return = true) AS min_ret,
	MAX(s.amt) FILTER (WHERE s.channel = 'store') AS max_store,
	BOOL_AND(s.is_return = false) FILTER (WHERE s.channel = 'web') AS all_web_clean,
	BOOL_OR(s.is_return) FILTER (WHERE s.channel = 'store') AS any_store_ret
FROM sales s
JOIN store_dim st ON st.id = s.store_id
GROUP BY st.region
ORDER BY st.region NULLS FIRST`,
		},
		{
			ID: "FLT02_window_filter", Category: "FILTER", Name: "Window aggregate with FILTER (WHERE ...)",
			SQL: `
SELECT
	id,
	channel,
	amt,
	SUM(amt) FILTER (WHERE is_return = false) OVER (ORDER BY id) AS running_clean_sum,
	COUNT(*) FILTER (WHERE channel = 'web') OVER (ORDER BY id) AS running_web_cnt
FROM sales
ORDER BY id`,
		},
		// 8. JSONB (individual probes so every operator reports exact pass/fail)
		{
			ID: "JSN01a_arrow", Category: "JSONB", Name: "JSONB -> and ->> extraction",
			SQL: `SELECT id, payload -> 'user' -> 'name' AS user_name_json, payload -> 'user' ->> 'name' AS user_name_text FROM json_events ORDER BY id`,
		},
		{
			ID: "JSN01b_hash_arrow", Category: "JSONB", Name: "JSONB #> and #>> path extraction",
			SQL: `SELECT id, payload #> '{user,name}' AS path_json, payload #>> '{user,id}' AS user_id_text FROM json_events ORDER BY id`,
		},
		{
			ID: "JSN01c_contains", Category: "JSONB", Name: "JSONB @> containment",
			SQL: `SELECT id, payload @> '{"active":true}'::jsonb AS is_active FROM json_events ORDER BY id`,
		},
		{
			ID: "JSN01d_exists_key", Category: "JSONB", Name: "JSONB ? / ?| / ?& key existence",
			SQL: `SELECT id, payload ? 'tags' AS has_tags, payload ?| ARRAY['items','reason'] AS has_any_key, payload ?& ARRAY['user','total'] AS has_all_keys FROM json_events ORDER BY id`,
		},
		{
			ID: "JSN02_agg_build", Category: "JSONB", Name: "jsonb_build_object and jsonb_agg",
			SQL: `
SELECT
	kind,
	jsonb_agg(id ORDER BY id) AS ids_json,
	jsonb_build_object('kind', kind, 'cnt', COUNT(*)) AS summary
FROM json_events
GROUP BY kind
ORDER BY kind`,
		},
		{
			ID: "JSN03_array_elements", Category: "JSONB", Name: "jsonb_array_elements via LATERAL",
			SQL: `
SELECT je.id, elem ->> 'sku' AS sku, (elem ->> 'qty')::INTEGER AS qty
FROM json_events je
CROSS JOIN LATERAL jsonb_array_elements(je.payload -> 'items') AS elem
ORDER BY je.id, sku`,
		},
		// 9. ARRAY
		{
			ID: "ARR01_ops", Category: "ARRAY", Name: "ARRAY containment, overlap, length, indexing, ANY/ALL",
			SQL: `
SELECT
	id,
	name,
	tags[1] AS first_tag,
	array_length(tags, 1) AS tag_len,
	'lead' = ANY(tags) AS is_lead,
	tags @> ARRAY['sales'] AS is_sales,
	tags && ARRAY['eng','exec'] AS eng_or_exec,
	array_to_string(tags, ',') AS tags_csv
FROM emp
ORDER BY id`,
		},
		{
			ID: "ARR02_agg_unnest", Category: "ARRAY", Name: "ARRAY_AGG with ORDER BY and UNNEST with NULLs",
			SQL: `
SELECT e.id, s_val
FROM emp e
CROSS JOIN LATERAL UNNEST(e.scores) AS s_val
WHERE e.id IN (4, 5, 6)
ORDER BY e.id, s_val NULLS FIRST`,
		},
		{
			ID: "ARR03_array_agg_filter", Category: "ARRAY", Name: "ARRAY_AGG with DISTINCT/ORDER BY/FILTER",
			SQL: `
SELECT
	st.region,
	ARRAY_AGG(DISTINCT it.category ORDER BY it.category) AS cats,
	ARRAY_AGG(s.id ORDER BY s.id) FILTER (WHERE s.is_return = false) AS clean_ids
FROM sales s
JOIN store_dim st ON st.id = s.store_id
JOIN item_dim it ON it.id = s.item_id
GROUP BY st.region
ORDER BY st.region NULLS FIRST`,
		},
		// 10. CASE + DECIMAL / NUMERIC precision edge cases
		{
			ID: "NUM01_rounding_trunc_case", Category: "NUMERIC_CASE", Name: "ROUND/TRUNC/CEIL/FLOOR on half/negatives + CASE div0 guard",
			SQL: `
SELECT
	id,
	label,
	ROUND(a, 0) AS round_a,
	ROUND(b, 0) AS round_b,
	TRUNC(b, 0) AS trunc_b,
	CEIL(a) AS ceil_a,
	FLOOR(a) AS floor_a,
	CASE WHEN d <> 0 THEN ROUND(a / d, 6) ELSE NULL END AS safe_div,
	COALESCE(NULLIF(d, 0), -1) AS non_zero_d
FROM num_edges
ORDER BY id`,
		},
		{
			ID: "NUM02_high_precision_cancel", Category: "NUMERIC_CASE", Name: "Exact NUMERIC(20,6) huge+tiny and cancellation",
			SQL: `
SELECT
	SUM(a + b) AS exact_sum,
	SUM(CASE WHEN label = 'huge_plus_tiny' THEN a + b ELSE 0 END) AS huge_tiny,
	SUM(CASE WHEN label = 'cancel_zero' THEN a + b ELSE 0 END) AS cancel_zero,
	GREATEST(a_max, b_max) AS max_ab,
	LEAST(a_min, b_min) AS min_ab
FROM (
	SELECT a, b, label,
		MAX(a) OVER () AS a_max,
		MAX(b) OVER () AS b_max,
		MIN(a) OVER () AS a_min,
		MIN(b) OVER () AS b_min
	FROM num_edges
) t
GROUP BY a_max, b_max, a_min, b_min`,
		},
		{
			ID: "NUM03_case_mixed_types", Category: "NUMERIC_CASE", Name: "CASE with mixed NULL, INT, NUMERIC, division exactness",
			SQL: `
SELECT
	id,
	CASE
		WHEN qty IS NULL THEN NULL
		WHEN discount IS NULL THEN amt
		ELSE ROUND(amt * (1 - discount), 4)
	END AS eff_amt,
	CASE
		WHEN amt > 200 THEN 'high'
		WHEN amt > 50 THEN 'mid'
		ELSE 'low'
	END AS bucket
FROM sales
ORDER BY id`,
		},
	}

	runMultiLayerSuite(t, "TPCDS_Complex_SQL", "v7_tpcds", ddl, tables, inserts, queries)
}
