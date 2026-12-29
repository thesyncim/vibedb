package clusterdriver

import (
	"context"
	stdsql "database/sql"
	stdsqldriver "database/sql/driver"
	"errors"
	"path/filepath"
	"runtime/debug"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/resourceguard"
)

const (
	catalogVersion       = sqldriver.CatalogVersion
	maxCatalogBytes      = sqldriver.MaxCatalogBytes
	storageIdentityBytes = 32
	catalogTableOverhead = 512
)

var (
	ErrUniqueConstraint = sqldriver.ErrUniqueConstraint
	maxCatalogTables    = func() int {
		soft, known := resourceguard.FDSoftLimit()
		if !known {
			return 128
		}
		return int(min(soft/2, uint64(maxCatalogBytes/catalogTableOverhead)))
	}()
)

type (
	Cursor       = sqldriver.Cursor
	Session      = sqldriver.Session
	TxOptions    = sqldriver.TxOptions
	seedDocument struct {
		key      string
		document []byte
	}
)

func testRuntimeExec(session *sqldriver.Session, statement string, values []any) error {
	prepared, err := session.Prepare(context.Background(), statement)
	if err == nil {
		_, err = prepared.Exec(context.Background(), values)
	}
	if prepared != nil {
		err = errors.Join(err, prepared.Close())
	}
	return err
}

func openRuntimeSession(t *testing.T) (*sqldriver.Database, *sqldriver.Session) {
	t.Helper()
	database, err := sqldriver.Open(filepath.Join(t.TempDir(), "catalog.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	session, err := database.NewSession(context.Background())
	if err != nil {
		_ = database.Close()
		t.Fatal(err)
	}
	return database, session
}

func runtimePrepare(t testing.TB, session *sqldriver.Session, statement string) *sqldriver.Prepared {
	t.Helper()
	prepared, err := session.Prepare(context.Background(), statement)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = prepared.Close() })
	return prepared
}

func openTestDB(t *testing.T) *stdsql.DB {
	t.Helper()
	db, err := stdsql.Open("vibedb", filepath.Join(t.TempDir(), "catalog.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

func directExec(
	tb testing.TB,
	connection stdsqldriver.Conn,
	statement string,
	args []stdsqldriver.NamedValue,
) {
	tb.Helper()
	if _, err := connection.(stdsqldriver.ExecerContext).ExecContext(
		context.Background(), statement, args,
	); err == nil {
		return
	} else if !errors.Is(err, stdsqldriver.ErrSkip) {
		tb.Fatal(err)
	}
	prepared, err := connection.Prepare(statement)
	if err != nil {
		tb.Fatal(err)
	}
	defer prepared.Close()
	values := make([]stdsqldriver.Value, len(args))
	for i := range args {
		values[i] = args[i].Value
	}
	if _, err := prepared.Exec(values); err != nil {
		tb.Fatal(err)
	}
}

func raceDetectorEnabled() bool {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range info.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func assertZeroAllocs(t *testing.T, label string, runs int, fn func()) {
	t.Helper()
	if raceDetectorEnabled() {
		for range 4 {
			fn()
		}
		return
	}
	if allocs := testing.AllocsPerRun(runs, fn); allocs != 0 {
		t.Fatalf("%s allocated %.2f times, want 0", label, allocs)
	}
}

func boundedCatalogTableMeta(materialized bool) *tableMeta {
	return &tableMeta{
		PrimaryKey: "/id",
		Schema: &schemaMeta{
			Root: uint16(store.SchemaObject),
			Fields: []schemaFieldMeta{{
				Path: "/id", Types: uint16(store.SchemaString), Required: true,
			}},
		},
		Materialized: materialized,
	}
}

func documentKey(
	document []byte,
	pointer string,
	primary vibejson.CompiledPointer,
	maxKeyBytes int,
) (string, error) {
	var scratch [128]byte
	buf, _, err := sqldriver.AppendDocumentKey(scratch[:0], document, pointer, primary, maxKeyBytes)
	if err != nil {
		return "", err
	}
	return string(buf), nil
}

func decodeCatalogJSON(data []byte, dst *catalogFileVibe) error {
	return sqldriver.DecodeCatalogJSON(data, dst)
}

func appendCatalogJSON(dst []byte, catalog catalogFile) ([]byte, error) {
	return sqldriver.AppendCatalogJSON(dst, catalog)
}

func catalogSizeUpperBound(catalog catalogFile) (int, error) {
	return sqldriver.CatalogSizeUpperBound(catalog)
}

func wrapCatalogEnvelope(payload []byte) []byte {
	return sqldriver.WrapCatalogEnvelope(payload)
}

func readCatalogFile(path string) ([]byte, bool, error) {
	return sqldriver.ReadCatalogFile(path)
}

func replicatedDigest(m *tableMeta) [32]byte {
	return m.ReplicatedDigest()
}

func getReplicatedShardStore(c *catalogFile) *ReplicatedShardStoreIdentity {
	if c == nil {
		return nil
	}
	return catalogGetReplicatedShardStore(c.CatalogHost())
}

func getReplicatedApply(c *catalogFile) *replicatedApplyMeta {
	if c == nil {
		return nil
	}
	return catalogGetReplicatedApply(c.CatalogHost())
}

func setReplicatedApply(c *catalogFile, m *replicatedApplyMeta) {
	if c == nil {
		return
	}
	catalogSetReplicatedApply(c.CatalogHost(), m)
}

func testNameTable[V any](entries map[string]V) *sqldriver.NameTable[V] {
	return newTestNameTable(entries)
}

func newTestNameTable[V any](entries map[string]V) *sqldriver.NameTable[V] {
	t := sqldriver.NewNameTable[V](len(entries))
	for k, v := range entries {
		t.Set(k, v)
	}
	return t
}
