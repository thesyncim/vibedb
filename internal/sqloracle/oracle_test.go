package sqloracle

import (
	stdsql "database/sql"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	_ "github.com/thesyncim/vibedb/sql/driver"
)

func openOracleDB(tb testing.TB) *stdsql.DB {
	tb.Helper()
	db, err := stdsql.Open("vibedb", filepath.Join(tb.TempDir(), "oracle.vdb"))
	if err != nil {
		tb.Fatalf("open vibedb: %v", err)
	}
	tb.Cleanup(func() {
		if err := db.Close(); err != nil {
			tb.Errorf("close vibedb: %v", err)
		}
	})
	return db
}

func envPositiveInt(name string, fallback int) int {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func TestSQLOracleTLP(t *testing.T) {
	t.Parallel()
	numSeeds := envPositiveInt("VIBEDB_SQLORACLE_SEEDS", 3)
	queriesPerSeed := envPositiveInt("VIBEDB_SQLORACLE_QUERIES", 10)
	for i := 0; i < numSeeds; i++ {
		seed := uint64(0x51a07e0000000001) + uint64(i)
		t.Run(fmt.Sprintf("seed=0x%016x", seed), func(t *testing.T) {
			t.Parallel()
			db := openOracleDB(t)
			if err := RunTLPSeed(db, seed, queriesPerSeed); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSQLOracleNoREC(t *testing.T) {
	t.Parallel()
	numSeeds := envPositiveInt("VIBEDB_SQLORACLE_SEEDS", 3)
	queriesPerSeed := envPositiveInt("VIBEDB_SQLORACLE_QUERIES", 10)
	for i := 0; i < numSeeds; i++ {
		seed := uint64(0x00ec0de000000001) + uint64(i)
		t.Run(fmt.Sprintf("seed=0x%016x", seed), func(t *testing.T) {
			t.Parallel()
			db := openOracleDB(t)
			if err := RunNoRECSeed(db, seed, queriesPerSeed); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSQLOracleDQPIndexedVsScan(t *testing.T) {
	t.Parallel()
	numSeeds := envPositiveInt("VIBEDB_SQLORACLE_SEEDS", 3)
	queriesPerSeed := envPositiveInt("VIBEDB_SQLORACLE_QUERIES", 10)
	for i := 0; i < numSeeds; i++ {
		seed := uint64(0xd09cafe000000001) + uint64(i)
		t.Run(fmt.Sprintf("seed=0x%016x", seed), func(t *testing.T) {
			t.Parallel()
			db := openOracleDB(t)
			if err := RunDQPSeed(db, seed, queriesPerSeed); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestSQLOracleDQPExercisesExactIndexes verifies that index-targeted predicates
// actually trigger VibeDB's exact-index access path on both single-column and
// composite secondary indexes (guarding against DQP degenerating to scan-vs-scan).
func TestSQLOracleDQPExercisesExactIndexes(t *testing.T) {
	t.Parallel()
	db := openOracleDB(t)
	gen := NewGenerator(0x01d3c0de00000001)
	schema := gen.GenerateSchema(1, 1)
	if err := ExecSchema(db, schema); err != nil {
		t.Fatal(err)
	}
	tbl := schema.Tables[0]
	proj := projectionList(tbl, false)

	exactHits := 0
	compositeHits := 0
	const trials = 16
	for i := 0; i < trials; i++ {
		pred := gen.GenerateIndexTargetedPredicate(tbl, false)
		q := fmt.Sprintf("EXPLAIN ANALYZE SELECT %s FROM %s WHERE (%s)", proj, tbl.Name, pred.SQL)
		var plan string
		if err := db.QueryRow(q).Scan(&plan); err != nil {
			t.Fatalf("EXPLAIN ANALYZE failed for %s: %v", q, err)
		}
		if strings.Contains(plan, `"actual_access_path":"exact-index"`) {
			exactHits++
			if strings.Contains(plan, `"where":"and"`) {
				compositeHits++
			}
		}
	}
	if exactHits == 0 {
		t.Fatalf("expected index-targeted predicates to trigger exact-index access path, got 0/%d", trials)
	}
	if compositeHits == 0 {
		t.Fatalf("expected index-targeted predicates to trigger composite exact-index access path, got 0/%d", trials)
	}
}

func FuzzSQLOracle(f *testing.F) {
	seeds := []uint64{
		0x0000000000000001,
		0x0123456789abcdef,
		0xdeadbeefcafebabe,
	}
	for _, s := range seeds {
		var buf [9]byte
		binary.LittleEndian.PutUint64(buf[:8], s)
		buf[8] = byte(s % 3)
		f.Add(buf[:])
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 9 {
			return
		}
		seed := binary.LittleEndian.Uint64(data[:8])
		mode := data[8] % 3

		db := openOracleDB(t)
		switch mode {
		case 0:
			if err := RunTLPSeed(db, seed, 4); err != nil {
				t.Fatal(err)
			}
		case 1:
			if err := RunNoRECSeed(db, seed, 4); err != nil {
				t.Fatal(err)
			}
		case 2:
			if err := RunDQPSeed(db, seed, 5); err != nil {
				t.Fatal(err)
			}
		}
	})
}
