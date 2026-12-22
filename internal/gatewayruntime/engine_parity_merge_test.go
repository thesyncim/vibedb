//go:build darwin || linux

package gatewayruntime

// engineParityMergeOrder checks MERGE row-by-row execution order across
// memory, file, and cluster: each source row finishes its expressions, checks,
// primary key, and unique index rules before the next source row begins.
// Expected codes and rows match PostgreSQL 16 (and TestClusterMergeRowOrder).
func engineParityMergeOrder() engineParityScenario {
	return engineParityScenario{
		name: "merge_order",
		schema: []string{
			`CREATE TABLE {p}t (id INTEGER PRIMARY KEY, a INTEGER UNIQUE, v INTEGER CHECK (v < 100))`,
			`CREATE TABLE {p}src (a INTEGER PRIMARY KEY, b INTEGER)`,
		},
		script: []engineParityStatement{
			{"seed", `INSERT INTO {p}t (id, a, v) VALUES (1, 1, 1), (2, 2, 2)`},
			{"expression before second change", `MERGE INTO {p}t USING (VALUES (1, 1), (1, 0)) AS s(id, x) ON {p}t.id = s.id WHEN MATCHED THEN UPDATE SET v = 1 / s.x`},
			{"rows 1", `SELECT id, a, v FROM {p}t ORDER BY id`},
			{"unique value a later row gives up", `MERGE INTO {p}t USING (VALUES (1, 2), (2, 1)) AS s(id, x) ON {p}t.id = s.id WHEN MATCHED THEN UPDATE SET a = s.x`},
			{"rows 2", `SELECT id, a, v FROM {p}t ORDER BY id`},
			{"check of the first row", `MERGE INTO {p}t USING (VALUES (1, 500), (1, 0)) AS s(id, x) ON {p}t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.x`},
			{"rows 3", `SELECT id, a, v FROM {p}t ORDER BY id`},
			{"unique value before a later check", `MERGE INTO {p}t USING (VALUES (3, 1, 1), (4, 9, 500)) AS s(id, a, v) ON {p}t.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.a, s.v)`},
			{"rows 4", `SELECT id, a, v FROM {p}t ORDER BY id`},
			{"key a later row gives up", `MERGE INTO {p}t USING (VALUES (3, 3, 1), (1, 3, 1)) AS s(id, a, v) ON {p}t.id = s.id WHEN MATCHED THEN UPDATE SET id = 5, a = 7 WHEN NOT MATCHED THEN INSERT VALUES (1, s.a, s.v)`},
			{"rows 5", `SELECT id, a, v FROM {p}t ORDER BY id`},
			{"unknown column", `MERGE INTO {p}t USING (VALUES (9)) AS s(id) ON {p}t.id = s.id WHEN NOT MATCHED THEN INSERT (id, nope) VALUES (9, 1)`},
			{"rows 6", `SELECT id, a, v FROM {p}t ORDER BY id`},
			{"key an earlier row gave up", `MERGE INTO {p}t USING (VALUES (1, 3, 1), (3, 3, 1)) AS s(id, a, v) ON {p}t.id = s.id WHEN MATCHED THEN UPDATE SET id = 5, a = 7 WHEN NOT MATCHED THEN INSERT VALUES (1, s.a, s.v)`},
			{"rows 7", `SELECT id, a, v FROM {p}t ORDER BY id`},
			{"unique value an earlier row gave up", `MERGE INTO {p}t USING (VALUES (5, 0), (6, 7)) AS s(id, a) ON {p}t.id = s.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.a, 4)`},
			{"rows 8", `SELECT id, a, v FROM {p}t ORDER BY id`},
			{"seed alias source", `INSERT INTO {p}src (a, b) VALUES (1, 10), (8, 70)`},
			{"table source alias rejects original name", `MERGE INTO {p}t USING {p}src AS s(k, w) ON {p}t.id = s.a WHEN MATCHED THEN UPDATE SET v = s.w`},
			{"table source alias", `MERGE INTO {p}t USING {p}src AS s(k, w) ON {p}t.id = s.k WHEN MATCHED THEN UPDATE SET v = {p}t.v + s.w WHEN NOT MATCHED THEN INSERT VALUES (s.k, s.k, s.w)`},
			{"rows 9", `SELECT id, a, v FROM {p}t ORDER BY id`},
		},
		postgres: map[string]string{
			"seed":                                "",
			"expression before second change":     "22012",
			"rows 1":                              "1,1,1;2,2,2",
			"unique value a later row gives up":   "23505",
			"rows 2":                              "1,1,1;2,2,2",
			"check of the first row":              "23514",
			"rows 3":                              "1,1,1;2,2,2",
			"unique value before a later check":   "23505",
			"rows 4":                              "1,1,1;2,2,2",
			"key a later row gives up":            "23505",
			"rows 5":                              "1,1,1;2,2,2",
			"unknown column":                      "42703",
			"rows 6":                              "1,1,1;2,2,2",
			"key an earlier row gave up":          "",
			"rows 7":                              "1,3,1;2,2,2;5,7,1",
			"unique value an earlier row gave up": "",
			"rows 8":                              "1,3,1;2,2,2;6,7,4",
			"seed alias source":                   "",
			"table source alias rejects original name": "42703",
			"table source alias":                       "",
			"rows 9":                                   "1,3,11;2,2,2;6,7,4;8,8,70",
		},
	}
}
