//go:build darwin || linux

package gatewayruntime

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/loopbackport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
)

// TestForeignKeyConcurrentWritesCluster races statements that add a reference
// with statements that remove the referenced row, on two gateways of a
// development RF3 cluster. Whichever wins, no committed row may reference a missing parent.
func TestForeignKeyConcurrentWritesCluster(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a development RF3 cluster")
	}
	open := startForeignKeyCluster(t)
	a, b := open("child", 0), open("parent", 1)
	must := func(e *engineParityEngine, sql string) engineParityResult {
		t.Helper()
		got := e.run(t, sql)
		if got.sqlstate != "" {
			t.Fatalf("%s: %s", sql, got)
		}
		return got
	}
	for _, ddl := range []string{
		`CREATE TABLE fk_parent (id INTEGER PRIMARY KEY, n INTEGER)`,
		`CREATE TABLE fk_source (id INTEGER PRIMARY KEY, pid INTEGER)`,
		`CREATE TABLE fk_child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES fk_parent (id), n INTEGER)`,
		`CREATE TABLE fk_casc_parent (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE fk_casc_child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES fk_casc_parent (id) ON DELETE CASCADE ON UPDATE CASCADE)`,
		`CREATE TABLE fk_null_parent (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE fk_null_child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES fk_null_parent (id) ON DELETE SET NULL)`,
		`CREATE TABLE fk_pair_parent (a INTEGER, b INTEGER, PRIMARY KEY (a, b))`,
		`CREATE TABLE fk_pair_child (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, FOREIGN KEY (a, b) REFERENCES fk_pair_parent (a, b))`,
		`CREATE TABLE fk_self (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES fk_self (id))`,
	} {
		must(a, ddl)
	}

	// %[1]d is the round's row, %[2]d a key no other round uses.
	const pid = `fk_child c LEFT JOIN fk_parent p ON p.id = c.pid WHERE c.pid IS NOT NULL AND p.id IS NULL`
	const childSeed = `INSERT INTO fk_child (id, pid, n) VALUES (%[1]d, NULL, 0)`
	const deleteParent = `DELETE FROM fk_parent WHERE id = %[1]d`
	for index, race := range []struct {
		name          string
		seed          []string
		child, parent string
		orphans       string
	}{
		{"insert/delete", nil, `INSERT INTO fk_child (id, pid) VALUES (%[1]d, %[1]d)`, deleteParent, pid},
		{"insert returning/delete returning", nil, `INSERT INTO fk_child (id, pid) VALUES (%[1]d, %[1]d) RETURNING id`, deleteParent + ` RETURNING id`, pid},
		{"insert/delete scan", nil, `INSERT INTO fk_child (id, pid) VALUES (%[1]d, %[1]d)`, `DELETE FROM fk_parent WHERE n = %[1]d`, pid},
		{"insert/key update", nil, `INSERT INTO fk_child (id, pid) VALUES (%[1]d, %[1]d)`, `UPDATE fk_parent SET id = %[2]d WHERE id = %[1]d`, pid},
		{"insert/merge delete", nil, `INSERT INTO fk_child (id, pid) VALUES (%[1]d, %[1]d)`, `MERGE INTO fk_parent p USING (VALUES (%[1]d)) s(id) ON p.id = s.id WHEN MATCHED THEN DELETE`, pid},
		{"update/delete", []string{childSeed}, `UPDATE fk_child SET pid = %[1]d WHERE id = %[1]d`, deleteParent, pid},
		{"update scan/delete", []string{childSeed}, `UPDATE fk_child SET pid = id WHERE pid IS NULL AND id <= %[1]d`, deleteParent, pid},
		{"upsert/delete", []string{childSeed}, `INSERT INTO fk_child (id, pid) VALUES (%[1]d, %[1]d) ON CONFLICT (id) DO UPDATE SET pid = excluded.pid`, deleteParent, pid},
		{"do nothing/delete", nil, `INSERT INTO fk_child (id, pid) VALUES (%[1]d, %[1]d) ON CONFLICT DO NOTHING`, deleteParent, pid},
		{"merge insert/delete", nil, `MERGE INTO fk_child c USING (VALUES (%[1]d)) s(id) ON c.id = s.id WHEN NOT MATCHED THEN INSERT (id, pid) VALUES (s.id, s.id)`, deleteParent, pid},
		{"insert select/delete", []string{`INSERT INTO fk_source (id, pid) VALUES (%[1]d, %[1]d)`}, `INSERT INTO fk_child (id, pid) SELECT id, pid FROM fk_source WHERE id = %[1]d`, deleteParent, pid},
		{"copy/delete", nil, "COPY fk_child (id, pid) FROM STDIN|%[1]d\t%[1]d\n", deleteParent, pid},
		{"insert/cascade delete", []string{`INSERT INTO fk_casc_parent (id) VALUES (%[1]d)`}, `INSERT INTO fk_casc_child (id, pid) VALUES (%[1]d, %[1]d)`, `DELETE FROM fk_casc_parent WHERE id = %[1]d`,
			`fk_casc_child c LEFT JOIN fk_casc_parent p ON p.id = c.pid WHERE c.pid IS NOT NULL AND p.id IS NULL`},
		{"insert/set null delete", []string{`INSERT INTO fk_null_parent (id) VALUES (%[1]d)`}, `INSERT INTO fk_null_child (id, pid) VALUES (%[1]d, %[1]d)`, `DELETE FROM fk_null_parent WHERE id = %[1]d`,
			`fk_null_child c LEFT JOIN fk_null_parent p ON p.id = c.pid WHERE c.pid IS NOT NULL AND p.id IS NULL`},
		{"pair insert/delete", []string{`INSERT INTO fk_pair_parent (a, b) VALUES (%[1]d, 1)`}, `INSERT INTO fk_pair_child (id, a, b) VALUES (%[1]d, %[1]d, 1)`, `DELETE FROM fk_pair_parent WHERE a = %[1]d AND b = 1`,
			`fk_pair_child c LEFT JOIN fk_pair_parent p ON p.a = c.a AND p.b = c.b WHERE c.a IS NOT NULL AND c.b IS NOT NULL AND p.a IS NULL`},
		{"self insert/delete", []string{`INSERT INTO fk_self (id) VALUES (%[1]d)`}, `INSERT INTO fk_self (id, pid) VALUES (%[2]d, %[1]d)`, `DELETE FROM fk_self WHERE id = %[1]d`,
			`fk_self c LEFT JOIN fk_self p ON p.id = c.pid WHERE c.pid IS NOT NULL AND p.id IS NULL`},
	} {
		for _, block := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/block=%t", race.name, block), func(t *testing.T) {
				outcomes := map[string]int{}
				for round := range 12 {
					id := index*1000 + round + 1
					if block {
						id += 500
					}
					expand := func(sql string) string {
						if !strings.Contains(sql, "%[2]d") {
							return fmt.Sprintf(sql, id)
						}
						return fmt.Sprintf(sql, id, id+100_000)
					}
					must(a, expand(`INSERT INTO fk_parent (id, n) VALUES (%[1]d, %[1]d)`))
					for _, seed := range race.seed {
						must(a, expand(seed))
					}
					var results [2]string
					var wg sync.WaitGroup
					for i, e := range []*engineParityEngine{a, b} {
						sql := expand([]string{race.child, race.parent}[i])
						wg.Go(func() {
							if block {
								_ = e.run(t, `BEGIN`)
							}
							copySQL, data, copying := strings.Cut(sql, "|")
							var got engineParityResult
							if copying {
								got = e.copyFrom(t, copySQL, data)
							} else {
								got = e.run(t, sql)
							}
							if block {
								if end := e.run(t, `COMMIT`); got.sqlstate == "" {
									got.sqlstate = end.sqlstate
								}
							}
							results[i] = got.sqlstate
							if got.sqlstate != "" && got.sqlstate != "40001" && got.sqlstate != "40P01" && got.sqlstate != "23503" {
								t.Errorf("%s: %s", sql, got)
							}
						})
					}
					wg.Wait()
					outcomes[fmt.Sprintf("child %q, parent %q", results[0], results[1])]++
				}
				if got := must(a, `SELECT c.id FROM `+race.orphans); len(got.rows) != 0 {
					t.Errorf("%d orphan rows: %v", len(got.rows), got.rows)
				}
				t.Log(outcomes)
			})
		}
	}
	t.Run("same parent", func(t *testing.T) {
		must(a, `INSERT INTO fk_parent (id, n) VALUES (900000, 0)`)
		for _, sessions := range []int{1, 8, 32} {
			for _, updating := range []bool{false, true} {
				var mu sync.Mutex
				outcomes := map[string]int{}
				record := func(what string, r engineParityResult) {
					mu.Lock()
					outcomes[what+" "+r.sqlstate]++
					mu.Unlock()
				}
				// Every session connects before the first one writes: a refused
				// connection ends the test, which must not leave writers behind.
				conns := make([]*engineParityEngine, sessions)
				for s := range conns {
					conns[s] = open(fmt.Sprint("session ", s), s%3)
				}
				stop := make(chan struct{})
				var updater, wg sync.WaitGroup
				if updating {
					updater.Go(func() {
						for {
							select {
							case <-stop:
								return
							default:
								record("update", b.run(t, `UPDATE fk_parent SET n = n + 1 WHERE id = 900000`))
							}
						}
					})
				}
				start := time.Now()
				for s, e := range conns {
					base := 1_000_000 + sessions*10_000 + s*100
					if updating {
						base += 5_000_000
					}
					wg.Go(func() {
						defer func() { _ = e.conn.Close() }()
						for i := range 10 {
							record("insert", e.run(t, fmt.Sprintf(`INSERT INTO fk_child (id, pid) VALUES (%d, 900000)`, base+i)))
						}
					})
				}
				wg.Wait()
				close(stop)
				updater.Wait()
				t.Logf("%d sessions, parent updates=%t, %s: %v", sessions, updating, time.Since(start).Round(time.Millisecond), outcomes)
				if n := outcomes["insert "]; !updating && n != sessions*10 {
					t.Errorf("%d of %d inserts of one parent's children succeeded", n, sessions*10)
				}
			}
		}
	})
}

// startForeignKeyCluster starts a development cluster and returns a function
// that connects to one of its three gateways.
func startForeignKeyCluster(t *testing.T) func(name string, gateway int) *engineParityEngine {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "vdb-fk-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	vibedbBinary, _ := buildDevClusterBinaries(t, root)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	t.Cleanup(cancel)
	addresses := make([]string, 3)
	for i := range addresses {
		if addresses[i], err = loopbackport.Reserve(); err != nil {
			t.Fatal(err)
		}
	}
	process := &rf3testfixture.ExternalProcess{
		Binary: vibedbBinary,
		Args: []string{"cluster", "dev", "--physical-nodes", "3", "--root", filepath.Join(root, "state"),
			"--pg-listens", strings.Join(addresses, ","), "--diagnostics-on-exit"},
	}
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer stopCancel()
		if err := process.Stop(stopCtx); err != nil {
			t.Errorf("cluster cleanup: %v", err)
		}
	})
	if err := process.WaitReady(ctx, "VibeDB development RF3 physical cluster ready:"); err != nil {
		t.Fatalf("startup: %v\n%s", err, process.Diagnostics())
	}
	return func(name string, gateway int) *engineParityEngine {
		t.Helper()
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addresses[gateway])
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return engineParityConnect(t, ctx, name, conn)
	}
}

// copyFrom runs one COPY ... FROM STDIN with data as its text rows.
func (e *engineParityEngine) copyFrom(t *testing.T, sql, data string) engineParityResult {
	t.Helper()
	send := func(kind byte, body string) {
		frame := binary.BigEndian.AppendUint32([]byte{kind}, uint32(len(body)+4))
		if _, err := e.conn.Write(append(frame, body...)); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
	send('Q', sql+"\x00")
	var header [5]byte
	if _, err := io.ReadFull(e.read, header[:]); err != nil {
		t.Errorf("%s: %v", sql, err)
		return engineParityResult{sqlstate: "XXXXX"}
	}
	body := make([]byte, binary.BigEndian.Uint32(header[1:])-4)
	_, _ = io.ReadFull(e.read, body)
	if header[0] == 'E' {
		got, _ := e.collect()
		got.sqlstate, got.message = engineParityField(body, 'C'), engineParityField(body, 'M')
		return got
	}
	send('d', data)
	send('c', "")
	got, err := e.collect()
	if err != nil {
		t.Errorf("%s: %v", sql, err)
	}
	return got
}
