//go:build darwin || linux

package gatewayruntime

// engineParityTriggerSteps builds a script whose triggers write to {p}log.
// Each step shows the lines its statement wrote and clears them. Expected
// results were read from PostgreSQL 16; a TEXT column prints with JSON quotes
// here by default.
type engineParityTriggerSteps struct{ engineParityScenario }

func newEngineParityTriggerSteps(name string, tables ...string) *engineParityTriggerSteps {
	s := new(engineParityTriggerSteps)
	s.name = name
	s.schema = append([]string{
		`CREATE SEQUENCE {p}seq`,
		`CREATE TABLE {p}log (n BIGINT PRIMARY KEY DEFAULT nextval('{p}seq'), tag TEXT, op TEXT, id INTEGER)`,
	}, tables...)
	return s
}

func (s *engineParityTriggerSteps) run(name, sql string) {
	s.script = append(s.script, engineParityStatement{name, sql})
}

func (s *engineParityTriggerSteps) step(name, sql string) {
	s.run(name, sql)
	s.run("log "+name, `SELECT tag, op, id FROM {p}log ORDER BY n`)
	s.run("clear", `DELETE FROM {p}log`)
}

func (s *engineParityTriggerSteps) function(name, body string) {
	s.run("function "+name, `CREATE FUNCTION {p}`+name+`() RETURNS trigger LANGUAGE plpgsql AS $$ `+body+` END $$`)
}

func (s *engineParityTriggerSteps) logFunctions() {
	s.function("stmt", `BEGIN INSERT INTO {p}log (tag, op) VALUES (TG_NAME, TG_OP); RETURN NULL;`)
	s.function("new_row", `BEGIN INSERT INTO {p}log (tag, op, id) VALUES (TG_NAME, TG_OP, NEW.id); RETURN NULL;`)
	s.function("old_row", `BEGIN INSERT INTO {p}log (tag, op, id) VALUES (TG_NAME, TG_OP, OLD.id); RETURN NULL;`)
}

func (s *engineParityTriggerSteps) trigger(name, when, table, scope, function string) {
	s.run("trigger "+name, `CREATE TRIGGER `+name+` `+when+` ON {p}`+table+` FOR EACH `+scope+` EXECUTE FUNCTION {p}`+function+`()`)
}

// engineParityTriggerOrder records the order one statement's triggers run in.
func engineParityTriggerOrder() engineParityScenario {
	s := newEngineParityTriggerSteps("trigger_order", `CREATE TABLE {p}t (id INTEGER PRIMARY KEY, v INTEGER CHECK (v < 1000))`)
	s.logFunctions()
	s.function("add1", `BEGIN NEW.v := NEW.v + 1; RETURN NEW;`)
	s.function("twice", `BEGIN NEW.v := NEW.v * 2; RETURN NEW;`)
	s.trigger("t_before", "BEFORE INSERT OR UPDATE OR DELETE", "t", "STATEMENT", "stmt")
	s.trigger("t_after", "AFTER INSERT OR UPDATE OR DELETE", "t", "STATEMENT", "stmt")
	s.trigger("t_row1", "AFTER INSERT OR UPDATE", "t", "ROW", "new_row")
	s.trigger("t_row2", "AFTER INSERT OR UPDATE", "t", "ROW", "new_row")
	s.trigger("t_del", "AFTER DELETE", "t", "ROW", "old_row")
	s.trigger("t_a", "BEFORE INSERT", "t", "ROW", "add1")
	s.trigger("t_b", "BEFORE INSERT", "t", "ROW", "twice")
	s.step("insert", `INSERT INTO {p}t (id, v) VALUES (1, 1), (2, 2) RETURNING id, v`)
	s.step("upsert", `INSERT INTO {p}t (id, v) VALUES (2, 20), (3, 3) ON CONFLICT (id) DO UPDATE SET v = excluded.v RETURNING id, v`)
	s.step("upsert without conflict", `INSERT INTO {p}t (id, v) VALUES (4, 4) ON CONFLICT (id) DO UPDATE SET v = excluded.v`)
	s.step("do nothing", `INSERT INTO {p}t (id, v) VALUES (4, 4) ON CONFLICT (id) DO NOTHING`)
	s.step("update no row", `UPDATE {p}t SET v = 0 WHERE id = 99`)
	s.step("delete no row", `DELETE FROM {p}t WHERE id = 99`)
	s.step("insert select no row", `INSERT INTO {p}t (id, v) SELECT id, v FROM {p}t WHERE id = 99`)
	s.step("merge", `MERGE INTO {p}t t USING (VALUES (1, 11), (2, 0), (9, 9)) AS s(id, v) ON t.id = s.id WHEN MATCHED AND s.v = 0 THEN DELETE WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)`)
	s.step("merge no row", `MERGE INTO {p}t t USING (SELECT id FROM {p}t WHERE id = 99) AS s ON t.id = s.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, 0)`)
	s.step("update", `UPDATE {p}t SET v = v + 1 WHERE id = 3`)
	s.step("delete", `DELETE FROM {p}t WHERE id = 3 RETURNING id, v`)
	s.step("err check", `INSERT INTO {p}t (id, v) VALUES (50, 1), (51, 5000)`)
	s.step("err key", `INSERT INTO {p}t (id, v) VALUES (50, 1), (1, 1)`)
	s.run("rows", `SELECT id, v FROM {p}t ORDER BY id`)
	s.postgres = map[string]string{
		"insert":                      "1,4;2,6",
		"log insert":                  `"t_before","INSERT",NULL;"t_row1","INSERT",1;"t_row2","INSERT",1;"t_row1","INSERT",2;"t_row2","INSERT",2;"t_after","INSERT",NULL`,
		"upsert":                      "2,42;3,8",
		"log upsert":                  `"t_before","INSERT",NULL;"t_before","UPDATE",NULL;"t_row1","UPDATE",2;"t_row2","UPDATE",2;"t_row1","INSERT",3;"t_row2","INSERT",3;"t_after","UPDATE",NULL;"t_after","INSERT",NULL`,
		"upsert without conflict":     "",
		"log upsert without conflict": `"t_before","INSERT",NULL;"t_before","UPDATE",NULL;"t_row1","INSERT",4;"t_row2","INSERT",4;"t_after","UPDATE",NULL;"t_after","INSERT",NULL`,
		"do nothing":                  "",
		"log do nothing":              `"t_before","INSERT",NULL;"t_after","INSERT",NULL`,
		"update no row":               "",
		"log update no row":           `"t_before","UPDATE",NULL;"t_after","UPDATE",NULL`,
		"delete no row":               "",
		"log delete no row":           `"t_before","DELETE",NULL;"t_after","DELETE",NULL`,
		"insert select no row":        "",
		"log insert select no row":    `"t_before","INSERT",NULL;"t_after","INSERT",NULL`,
		"merge":                       "",
		"log merge":                   `"t_before","INSERT",NULL;"t_before","UPDATE",NULL;"t_before","DELETE",NULL;"t_row1","UPDATE",1;"t_row2","UPDATE",1;"t_del","DELETE",2;"t_row1","INSERT",9;"t_row2","INSERT",9;"t_after","DELETE",NULL;"t_after","UPDATE",NULL;"t_after","INSERT",NULL`,
		"merge no row":                "",
		"log merge no row":            `"t_before","INSERT",NULL;"t_before","DELETE",NULL;"t_after","DELETE",NULL;"t_after","INSERT",NULL`,
		"update":                      "",
		"log update":                  `"t_before","UPDATE",NULL;"t_row1","UPDATE",3;"t_row2","UPDATE",3;"t_after","UPDATE",NULL`,
		"delete":                      "3,9",
		"log delete":                  `"t_before","DELETE",NULL;"t_del","DELETE",3;"t_after","DELETE",NULL`,
		"err check":                   "23514",
		"log err check":               "",
		"err key":                     "23505",
		"log err key":                 "",
		"rows":                        "1,11;4,10;9,20",
	}
	return s.engineParityScenario
}

// engineParityTriggerCascade fires triggers on both ends of a foreign key.
func engineParityTriggerCascade() engineParityScenario {
	s := newEngineParityTriggerSteps("trigger_cascade",
		`CREATE TABLE {p}p (id INTEGER PRIMARY KEY, v INTEGER)`,
		`CREATE TABLE {p}c (id INTEGER PRIMARY KEY, p INTEGER REFERENCES {p}p (id) ON DELETE CASCADE ON UPDATE CASCADE)`,
	)
	s.logFunctions()
	s.run("parents", `INSERT INTO {p}p (id, v) VALUES (1, 1)`)
	s.run("children", `INSERT INTO {p}c (id, p) VALUES (10, 1), (11, 1)`)
	s.trigger("c_before", "BEFORE UPDATE OR DELETE", "c", "STATEMENT", "stmt")
	s.trigger("c_after", "AFTER INSERT OR UPDATE OR DELETE", "c", "STATEMENT", "stmt")
	s.trigger("c_row", "AFTER INSERT OR UPDATE OR DELETE", "c", "ROW", "old_row")
	s.trigger("p_after", "AFTER UPDATE OR DELETE", "p", "STATEMENT", "stmt")
	s.trigger("p_row", "AFTER UPDATE OR DELETE", "p", "ROW", "old_row")
	s.step("err foreign key", `INSERT INTO {p}c (id, p) VALUES (12, 77)`)
	s.step("cascade update", `UPDATE {p}p SET id = 6 WHERE id = 1`)
	s.run("rows after update", `SELECT id, p FROM {p}c ORDER BY id`)
	s.step("cascade delete", `DELETE FROM {p}p WHERE id = 6`)
	s.run("rows after delete", `SELECT id, p FROM {p}c ORDER BY id`)
	s.known = map[string]string{
		"log cascade update": "memory and file run the child's AFTER triggers before the parent's",
		"log cascade delete": "memory and file run the child's AFTER triggers before the parent's",
	}
	s.postgres = map[string]string{
		"err foreign key":     "23503",
		"log err foreign key": "",
		"cascade update":      "",
		"log cascade update":  `"c_before","UPDATE",NULL;"p_row","UPDATE",1;"p_after","UPDATE",NULL;"c_row","UPDATE",10;"c_row","UPDATE",11;"c_after","UPDATE",NULL`,
		"rows after update":   "10,6;11,6",
		"cascade delete":      "",
		"log cascade delete":  `"c_before","DELETE",NULL;"p_row","DELETE",6;"p_after","DELETE",NULL;"c_row","DELETE",10;"c_row","DELETE",11;"c_after","DELETE",NULL`,
		"rows after delete":   "",
	}
	return s.engineParityScenario
}

// engineParityTriggerNesting covers an exception block, which undoes only the
// writes made inside it, and two tables whose triggers write to each other 40
// levels deep.
func engineParityTriggerNesting() engineParityScenario {
	s := newEngineParityTriggerSteps("trigger_nesting",
		`CREATE TABLE {p}x (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE {p}e (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE {p}a (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE {p}b (id INTEGER PRIMARY KEY)`,
	)
	s.function("caught", `BEGIN BEGIN INSERT INTO {p}e (id) VALUES (NEW.id); INSERT INTO {p}e (id) VALUES (1); EXCEPTION WHEN unique_violation THEN INSERT INTO {p}log (tag, id) VALUES ('caught', NEW.id); END; RETURN NULL;`)
	s.trigger("x_row", "AFTER INSERT", "x", "ROW", "caught")
	s.run("seed", `INSERT INTO {p}e (id) VALUES (1)`)
	s.step("exception", `INSERT INTO {p}x (id) VALUES (5), (6)`)
	s.run("rows after exception", `SELECT id FROM {p}e ORDER BY id`)
	s.function("ab", `DECLARE n INTEGER; BEGIN n := NEW.id + 1; IF n < 41 THEN INSERT INTO {p}b (id) VALUES (n); END IF; RETURN NULL;`)
	s.function("ba", `DECLARE n INTEGER; BEGIN n := NEW.id + 1; IF n < 41 THEN INSERT INTO {p}a (id) VALUES (n); END IF; RETURN NULL;`)
	s.trigger("a_row", "AFTER INSERT", "a", "ROW", "ab")
	s.trigger("b_row", "AFTER INSERT", "b", "ROW", "ba")
	s.run("recursion", `INSERT INTO {p}a (id) VALUES (1)`)
	s.run("recursion rows", `SELECT count(*), max(id) FROM {p}b`)
	s.postgres = map[string]string{
		"exception":            "",
		"log exception":        `"caught",NULL,5;"caught",NULL,6`,
		"rows after exception": "1",
		"recursion":            "",
		"recursion rows":       "20,40",
	}
	return s.engineParityScenario
}
