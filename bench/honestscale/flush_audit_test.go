package honestscale

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/bench/pgcompare"
	"github.com/thesyncim/vibedb/store/durable"
)

func auditSyncPrimitives(t *testing.T) {
	t.Helper()
	darwinPath := filepath.Join("..", "..", "internal", "storeio", "sync_darwin.go")
	linuxPath := filepath.Join("..", "..", "internal", "storeio", "sync_linux.go")

	readText := func(p string) string {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		return string(b)
	}
	dSrc := readText(darwinPath)
	lSrc := readText(linuxPath)

	darwinDataSync := "unknown"
	if strings.Contains(dSrc, "unix.F_FULLFSYNC") {
		darwinDataSync = "fcntl(F_FULLFSYNC)"
	}
	darwinFSSync := "unknown"
	if strings.Contains(dSrc, "unix.Fsync(fd)") {
		darwinFSSync = "fsync(fd)"
	}
	darwinBarrier := "unknown"
	if strings.Contains(dSrc, "unix.F_BARRIERFSYNC") {
		darwinBarrier = "fcntl(F_BARRIERFSYNC) -> F_FULLFSYNC fallback"
	}
	linuxDataSync := "unknown"
	if strings.Contains(lSrc, "return file.Sync()") {
		linuxDataSync = "file.Sync() [fsync]"
	}
	linuxFSSync := "unknown"
	if strings.Contains(lSrc, "unix.Fdatasync(fd)") {
		linuxFSSync = "fdatasync(fd)"
	}

	t.Logf("=== VibeDB Sync Primitive Audit (runtime=%s/%s) ===", runtime.GOOS, runtime.GOARCH)
	t.Logf("  Darwin dataSync       : %s (drains volatile drive cache)", darwinDataSync)
	t.Logf("  Darwin filesystemSync : %s (does NOT drain volatile drive cache)", darwinFSSync)
	t.Logf("  Darwin dataBarrier    : %s", darwinBarrier)
	t.Logf("  Linux  dataSync       : %s", linuxDataSync)
	t.Logf("  Linux  filesystemSync : %s", linuxFSSync)

	// Audit bench/complexpgcompare disk accounting method.
	cpcPath := filepath.Join("..", "complexpgcompare", "cmd", "complexpgcompare", "main.go")
	cpcSrc := readText(cpcPath)
	usesDirSize := strings.Contains(cpcSrc, "pgcompare.DirSizeKB(pgSrv.DataDir)")
	usesRelSize := strings.Contains(cpcSrc, "pg_total_relation_size")
	t.Logf("=== complexpgcompare Disk Accounting Audit ===")
	t.Logf("  Uses DirSizeKB(PGDATA)       : %v (includes 16 MiB WAL + ~7 MiB catalogs)", usesDirSize)
	t.Logf("  Uses pg_total_relation_size  : %v (pure table+index bytes)", usesRelSize)
}

func summarizeDurations(d []time.Duration) (p50, p99, maxD time.Duration) {
	if len(d) == 0 {
		return 0, 0, 0
	}
	cp := make([]time.Duration, len(d))
	copy(cp, d)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	p50 = cp[len(cp)/2]
	p99Idx := (len(cp) * 99) / 100
	if p99Idx >= len(cp) {
		p99Idx = len(cp) - 1
	}
	return p50, cp[p99Idx], cp[len(cp)-1]
}

var trailingIntRe = regexp.MustCompile(`(\d+)`)

func parseSingleInt(t *testing.T, row []string, label string) int64 {
	t.Helper()
	if len(row) == 0 {
		t.Fatalf("%s: empty query row", label)
	}
	m := trailingIntRe.FindString(row[0])
	v, err := strconv.ParseInt(m, 10, 64)
	if err != nil {
		t.Fatalf("%s: parse %q: %v", label, row[0], err)
	}
	return v
}

func TestFlushAndDiskAccountingAudit(t *testing.T) {
	auditSyncPrimitives(t)

	// Measure VibeDB DurabilitySync (F_FULLFSYNC on Darwin, fsync on Linux).
	const rows = 4096
	const commitSamples = 50
	vdbDir := t.TempDir()
	vdbPath := filepath.Join(vdbDir, "audit.vdb")
	vf, err := os.Create(vdbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer vf.Close()
	tbl, err := durable.Create(vf, durable.Options{
		ResidentBytes:     64 << 20,
		Backend:           durable.BackendPortable,
		Durability:        durable.DurabilitySync,
		MaxBatchDocuments: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	// Bulk seed accounts in batches of 128.
	for base := 0; base < rows; base += 128 {
		end := min(base+128, rows)
		if err := tbl.Update(func(b *durable.WriteBatch) error {
			for i := base; i < end; i++ {
				key := fmt.Appendf(nil, "acct-%06d", i)
				doc := fmt.Appendf(nil, `{"id":%d,"tenant_id":%d,"score":%d,"status":"active"}`, i, i%16, i*17)
				if err := b.Put(key, doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	vdbDurs := make([]time.Duration, 0, commitSamples)
	for i := range commitSamples {
		start := time.Now()
		if err := tbl.Update(func(b *durable.WriteBatch) error {
			key := fmt.Appendf(nil, "acct-%06d", i)
			doc := fmt.Appendf(nil, `{"id":%d,"tenant_id":%d,"score":%d,"status":"updated"}`, i, i%16, 9000+i)
			return b.Put(key, doc)
		}); err != nil {
			t.Fatal(err)
		}
		vdbDurs = append(vdbDurs, time.Since(start))
	}
	vdbFI, err := os.Stat(vdbPath)
	if err != nil {
		t.Fatal(err)
	}
	vdbDirKB, _ := pgcompare.DirSizeKB(vdbDir)
	vp50, vp99, vmax := summarizeDurations(vdbDurs)
	t.Logf("VibeDB DurabilitySync (%d rows): p50=%s p99=%s max=%s | .vdb=%d B (%.2f MiB) | dataDir=%d KiB",
		rows, vp50.Round(time.Microsecond), vp99.Round(time.Microsecond), vmax.Round(time.Microsecond),
		vdbFI.Size(), float64(vdbFI.Size())/(1<<20), vdbDirKB)

	// Run live PostgreSQL audit if local binaries are installed.
	if _, _, err := pgcompare.FindPostgresBinaries(); err != nil {
		t.Logf("PostgreSQL not installed locally (%v); skipping live PG comparison", err)
		return
	}
	syncModes := []string{""}
	if runtime.GOOS == "darwin" {
		syncModes = append(syncModes, "fsync_writethrough")
	}
	for _, mode := range syncModes {
		label := "default"
		if mode != "" {
			label = mode
		}
		pgDir := t.TempDir()
		srv, err := pgcompare.StartNativePostgresWithSync(pgDir, mode)
		if err != nil {
			t.Fatalf("start postgres (%s): %v", label, err)
		}
		cli, err := pgcompare.DialPG(srv.Addr, srv.User, srv.Database, 10*time.Second)
		if err != nil {
			srv.Stop()
			t.Fatalf("dial postgres (%s): %v", label, err)
		}
		_, walMethodRow, _ := cli.QuerySimpleFirstRow("SHOW wal_sync_method;")
		_, fsyncRow, _ := cli.QuerySimpleFirstRow("SHOW fsync;")
		_, syncCommitRow, _ := cli.QuerySimpleFirstRow("SHOW synchronous_commit;")

		if _, err := cli.ExecSimple(`CREATE TABLE accounts (id BIGINT PRIMARY KEY, tenant_id INT NOT NULL, score INT NOT NULL, status TEXT NOT NULL);`); err != nil {
			cli.Close()
			srv.Stop()
			t.Fatal(err)
		}
		if _, err := cli.ExecSimple(`CREATE INDEX idx_accounts_tenant ON accounts (tenant_id);`); err != nil {
			cli.Close()
			srv.Stop()
			t.Fatal(err)
		}
		if _, err := cli.ExecSimple(fmt.Sprintf(
			`INSERT INTO accounts SELECT g, g %% 16, g * 17, 'active' FROM generate_series(0, %d) AS g;`, rows-1,
		)); err != nil {
			cli.Close()
			srv.Stop()
			t.Fatal(err)
		}
		pgDurs := make([]time.Duration, 0, commitSamples)
		for i := range commitSamples {
			start := time.Now()
			if _, err := cli.ExecSimple(fmt.Sprintf(
				`UPDATE accounts SET score = %d, status = 'updated' WHERE id = %d;`, 9000+i, i,
			)); err != nil {
				cli.Close()
				srv.Stop()
				t.Fatal(err)
			}
			pgDurs = append(pgDurs, time.Since(start))
		}
		_, _ = cli.ExecSimple("CHECKPOINT;")
		_, relRow, err1 := cli.QuerySimpleFirstRow("SELECT pg_total_relation_size('accounts')::text;")
		_, dbRow, err2 := cli.QuerySimpleFirstRow("SELECT pg_database_size(current_database())::text;")
		cli.Close()
		pgDataKB, _ := pgcompare.DirSizeKB(srv.DataDir)
		srv.Stop()

		var relBytes, dbBytes int64
		if err1 == nil {
			relBytes = parseSingleInt(t, relRow, "pg_total_relation_size")
		}
		if err2 == nil {
			dbBytes = parseSingleInt(t, dbRow, "pg_database_size")
		}
		pp50, pp99, pmax := summarizeDurations(pgDurs)
		t.Logf("PG (%s: wal_sync_method=%v fsync=%v sync_commit=%v): p50=%s p99=%s max=%s",
			label, walMethodRow, fsyncRow, syncCommitRow,
			pp50.Round(time.Microsecond), pp99.Round(time.Microsecond), pmax.Round(time.Microsecond))
		t.Logf("  PG disk: pg_total_relation_size=%d B (%.2f MiB) | pg_database_size=%d B (%.2f MiB) | PGDATA=%d KiB (%.2f MiB)",
			relBytes, float64(relBytes)/(1<<20),
			dbBytes, float64(dbBytes)/(1<<20),
			pgDataKB, float64(pgDataKB)/1024)
		t.Logf("  HONEST comparison vs VibeDB .vdb (%.2f MiB): rel_ratio=%.2fx | pgdata_ratio=%.2fx",
			float64(vdbFI.Size())/(1<<20),
			float64(vdbFI.Size())/float64(max(1, relBytes)),
			float64(vdbFI.Size())/float64(max(1, pgDataKB*1024)))
	}
}
