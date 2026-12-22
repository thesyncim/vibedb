//go:build darwin || linux

package gatewayruntime

// engineParityIntervalJSONB checks that a comparison whose stored spellings
// do not order as PostgreSQL's values do is refused before any row changes:
// interval '1 day' equals '24:00:00', and jsonb compares by value. Each entry
// of the postgres map is the code all engines answer, not PostgreSQL's rows.
func engineParityIntervalJSONB() engineParityScenario {
	scenario := engineParityScenario{
		name: "interval_jsonb",
		schema: []string{
			`CREATE TABLE {p}t (id INTEGER PRIMARY KEY, iv INTERVAL, iw INTERVAL, j JSONB, k JSONB, js JSON, tt TIMETZ, m INTEGER)`,
			`CREATE TABLE {p}s (id INTEGER PRIMARY KEY, iv INTERVAL, j JSONB)`,
		},
		postgres: map[string]string{},
		params:   map[string][]string{},
	}
	add := func(name, sql, want string, params ...string) {
		scenario.script = append(scenario.script, engineParityStatement{name, sql})
		if want != "" {
			scenario.postgres[name] = want
		}
		if params != nil {
			scenario.params[name] = params
		}
	}
	const rows = `SELECT id, m FROM {p}t ORDER BY id`
	add("seed", `INSERT INTO {p}t (id, iv, iw, j, k, js, tt, m) VALUES (1, '1 day', '24:00:00', '{"k":5}', '{"k":5.0}', '{"k":5}', '10:00+00', 0), (2, '1 mon', '30 days', '{"k":[1,2]}', '{"k":[1,2]}', '[1,2]', '11:00+02', 0), (3, NULL, NULL, NULL, NULL, NULL, NULL, 0)`, "")
	add("seed source", `INSERT INTO {p}s (id, iv, j) VALUES (1, '24:00:00', '{"k":5.0}')`, "")
	for _, c := range []struct{ where, code, param string }{
		{`iv = '24:00:00'`, "0A000", ""},
		{`iv <> '24:00:00'`, "0A000", ""},
		{`NOT (iv = '24:00:00')`, "0A000", ""},
		{`iv < '10 days'`, "0A000", ""},
		{`iv > $1`, "0A000", "24:00:00"},
		{`iv IN ('24:00:00')`, "0A000", ""},
		{`iv NOT IN ('24:00:00', '2 days')`, "0A000", ""},
		{`iv BETWEEN '0' AND '2 days'`, "0A000", ""},
		{`iv IS DISTINCT FROM '24:00:00'`, "0A000", ""},
		{`iv = iw`, "0A000", ""},
		{`iv <> iw`, "0A000", ""},
		{`iv + iw > '1 day'::interval`, "0A000", ""},
		{`iv <> (SELECT iv FROM {p}s)`, "0A000", ""},
		{`iv IN (SELECT iv FROM {p}s)`, "0A000", ""},
		{`NOT EXISTS (SELECT 1 FROM {p}s s WHERE s.iv = {p}t.iv)`, "0A000", ""},
		{`iv = 5`, "42883", ""},
		{`iv = '1 day'::text`, "42883", ""},
		{`j = '{"k": 5}'`, "0A000", ""},
		{`j <> '{"k": 5}'`, "0A000", ""},
		{`j <> $1`, "0A000", `{"k": 5}`},
		{`NOT (j = '{"k": 5}')`, "0A000", ""},
		{`j > '{"k": 1}'`, "0A000", ""},
		{`j IN ('{"k": 5}')`, "0A000", ""},
		{`j NOT IN ('{"k": 5}')`, "0A000", ""},
		{`j IS DISTINCT FROM '{"k": 5}'`, "0A000", ""},
		{`j <> k`, "0A000", ""},
		{`j = 5`, "42883", ""},
		{`j <> (SELECT j FROM {p}s)`, "0A000", ""},
		{`js = '{"k": 5}'`, "42883", ""},
		{`js <> js`, "42883", ""},
		{`j -> 'k' = '5'`, "0A000", ""},
		{`NOT (j -> 'k' = '5')`, "0A000", ""},
		{`j -> 'k' <> '5'`, "0A000", ""},
		{`j -> 'k' <> $1`, "0A000", "5"},
		{`j -> 'k' < '6'`, "0A000", ""},
		{`j -> 'k' > '4'`, "0A000", ""},
		{`j -> 'k' = '5'::jsonb`, "0A000", ""},
		{`j -> 'k' IN ('5')`, "0A000", ""},
		{`j -> 'k' NOT IN ('5')`, "0A000", ""},
		{`j -> 'k' BETWEEN '4' AND '6'`, "0A000", ""},
		{`j -> 'k' IS DISTINCT FROM '5'`, "0A000", ""},
		{`CASE WHEN j -> 'k' = '5' THEN false ELSE true END`, "0A000", ""},
		{`CASE j -> 'k' WHEN '5' THEN false ELSE true END`, "0A000", ""},
		{`j -> 'k' <> k -> 'k'`, "0A000", ""},
		{`j['k'] <> '5'`, "0A000", ""},
		{`j -> 'k' <> (SELECT s.j -> 'k' FROM {p}s s)`, "0A000", ""},
		{`NOT EXISTS (SELECT 1 FROM {p}s s WHERE s.j -> 'k' = {p}t.j -> 'k')`, "0A000", ""},
		{`j -> 'k' = 5`, "42883", ""},
		{`js -> 'k' = '5'`, "42883", ""},
		{`tt < '10:30+01'`, "0A000", ""},
	} {
		var params []string
		if c.param != "" {
			params = []string{c.param}
		}
		add("select "+c.where, `SELECT id FROM {p}t WHERE `+c.where, c.code, params...)
		add("update "+c.where, `UPDATE {p}t SET m = 1 WHERE `+c.where, c.code, params...)
		add("delete "+c.where, `DELETE FROM {p}t WHERE `+c.where, c.code, params...)
	}
	add("rows", rows, "1,0;2,0;3,0")
	add("begin", `BEGIN`, "")
	add("tx delete", `DELETE FROM {p}t WHERE iv <> '24:00:00'`, "0A000")
	add("rollback", `ROLLBACK`, "")
	add("join", `SELECT t.id FROM {p}t t JOIN {p}s s ON t.iv = s.iv`, "0A000")
	add("join using", `SELECT s.id FROM {p}t t JOIN {p}s s USING (iv)`, "0A000")
	add("join jsonb using", `SELECT s.id FROM {p}t t JOIN {p}s s USING (j)`, "0A000")
	add("join member", `SELECT t.id FROM {p}t t JOIN {p}s s ON t.j -> 'k' = s.j -> 'k'`, "0A000")
	add("join member and literal", `SELECT t.id FROM {p}t t JOIN {p}s s ON t.id = s.id AND t.j -> 'k' <> '5'`, "0A000")
	add("derived member", `SELECT id FROM (SELECT id, j FROM {p}t) d WHERE NOT (d.j -> 'k' = '5')`, "0A000")
	add("derived member output", `SELECT id FROM (SELECT id, j -> 'k' AS v FROM {p}t) d WHERE NOT (d.v = '5')`, "0A000")
	add("filter member", `SELECT count(*) FILTER (WHERE j -> 'k' <> '5') FROM {p}t`, "0A000")
	add("merge member", `MERGE INTO {p}t t USING {p}s s ON t.id = s.id WHEN MATCHED AND t.j -> 'k' <> '5' THEN DELETE`, "0A000")
	add("upsert member", `INSERT INTO {p}t (id, m) VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET m = 9 WHERE {p}t.j -> 'k' <> '5'`, "0A000")
	add("case", `SELECT CASE iv WHEN '24:00:00' THEN 1 ELSE 0 END FROM {p}t`, "0A000")
	add("nullif", `SELECT NULLIF(iv, '24:00:00') FROM {p}t`, "0A000")
	add("greatest", `SELECT GREATEST(iv, iw) FROM {p}t`, "0A000")
	add("merge", `MERGE INTO {p}t t USING {p}s s ON t.id = s.id WHEN MATCHED AND t.iv <> '24:00:00' THEN DELETE`, "0A000")
	add("merge on", `MERGE INTO {p}t t USING {p}s s ON t.iv = s.iv WHEN MATCHED THEN DELETE`, "0A000")
	add("upsert", `INSERT INTO {p}t (id, m) VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET m = 9 WHERE {p}t.j <> '{"k": 5}'`, "0A000")
	add("rows left", rows, "1,0;2,0;3,0")
	// Operators that do not depend on the spelling still work.
	add("null test", `SELECT id FROM {p}t WHERE iv IS NULL AND j IS NULL`, "3")
	add("contains", `SELECT id FROM {p}t WHERE j @> '{"k":5}'`, "1")
	add("member contains", `SELECT id FROM {p}t WHERE j -> 'k' @> '5'`, "1")
	add("member not contains", `SELECT id FROM {p}t WHERE id < 3 AND NOT (j -> 'k' @> '5')`, "2")
	add("member null test", `SELECT id FROM {p}t WHERE j -> 'k' IS NOT NULL ORDER BY id`, "1;2")
	add("member of a member as text", `SELECT id FROM {p}t WHERE j -> 'k' ->> 0 = '1'`, "2")
	add("field", `SELECT id FROM {p}t WHERE j->>'k' = '5'`, "1")
	add("timetz equality", `SELECT id FROM {p}t WHERE tt = '10:00+00'`, "1")
	return scenario
}
