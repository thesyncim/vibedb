package gateway

import (
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

func TestClusterForeignKeyInteractiveRestrictCascadeAndSetNull(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	base := executor.catalog.Current()
	baseProf := base.replicatedTableProfiles()[0]
	cfg := base.config
	cfg.Distributions = append([]distribution.DistributionSpec(nil), cfg.Distributions...)
	cfg.Manifests = append(base.config.Manifests[:0:0], base.config.Manifests...)
	cfg.Placements = append([]distribution.TablePlacement(nil), cfg.Placements...)
	replicatedDescs := append([]ReplicatedShardDescriptor(nil), base.replicatedDescriptors()...)
	profiles := append([]ReplicatedTableProfile(nil), base.replicatedTableProfiles()...)
	decls := append([]ReplicatedTableDeclaration(nil), base.ReplicatedTableDeclarations()...)
	tableSpecs := []struct {
		name string
		ddl  string
	}{
		{"parents", `CREATE TABLE parents (id TEXT PRIMARY KEY, name TEXT)`},
		{"children", `CREATE TABLE children (id TEXT PRIMARY KEY, parent_id TEXT REFERENCES parents (id) ON DELETE CASCADE)`},
		{"notes", `CREATE TABLE notes (id TEXT PRIMARY KEY, parent_id TEXT REFERENCES parents (id) ON DELETE SET NULL)`},
		{"strict_refs", `CREATE TABLE strict_refs (id TEXT PRIMARY KEY, parent_id TEXT REFERENCES parents (id) ON DELETE RESTRICT)`},
	}
	for i, ts := range tableSpecs {
		distName := distribution.DistributionName("dist_" + ts.name)
		dSpec := base.config.Distributions[0]
		dSpec.Name = distName
		cfg.Distributions = append(cfg.Distributions, dSpec)
		baseManifest := base.config.Manifests[0]
		shards := make([]distribution.Shard, baseManifest.ShardCount())
		for sIdx := range shards {
			sh, _ := baseManifest.ShardInfo(sIdx)
			shards[sIdx] = sh
		}
		mCfg, mErr := distribution.NewManifest(distName, baseManifest.Version(), shards)
		if mErr != nil {
			t.Fatalf("NewManifest: %v", mErr)
		}
		cfg.Manifests = append(cfg.Manifests, mCfg)
		cfg.Placements = append(cfg.Placements, distribution.TablePlacement{Table: ts.name, Distribution: distName, Columns: []string{"/id"}})
		prof := baseProf
		prof.Table = ts.name
		profiles = append(profiles, prof)
		decls = append(decls, ReplicatedTableDeclaration{Table: ts.name, CreateTable: ts.ddl})
		for _, rd := range base.replicatedDescriptors() {
			if rd.Distribution == base.config.Distributions[0].Name {
				copyRD := rd
				copyRD.Distribution = distName
				copyRD.Group.GroupID[0] += byte(i + 1)
				replicatedDescs = append(replicatedDescs, copyRD)
			}
		}
	}
	snap, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, base.endpoints, base.Generation()+1,
		base.indexDescriptors(), base.statistics.Descriptors(), replicatedDescs,
		profiles, decls,
	)
	if err != nil {
		t.Fatalf("NewSnapshotWithReplicatedTableMetadata: %v", err)
	}
	fkExec := NewExecutor(executor.client, NewCatalogHolder(snap), Options{})

	clock := hlc.NewClock(nil, 0)
	decisions := distributedtxn.NewMemoryDecisionStore()
	participants := distributedtxn.NewMemoryParticipantStore()
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        clock,
		Decisions:    decisions,
		Participants: NewShardParticipantAdapter(participants),
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	server, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor:       fkExec,
			Authorize:      func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
			DistributedTxn: coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	defer server.Close()

	c := openSQLDiagnosticWireSession(t, server)

	// 1. Insert child referencing missing parent -> SQLSTATE 23503!
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	if code := wireErrorSQLState(t, c.query(t, `INSERT INTO children (id, parent_id) VALUES ('c1', 'missing')`)); code != "23503" {
		t.Fatalf("orphan child INSERT SQLSTATE = %q, want 23503", code)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')

	// 2. Insert parent + child + note + NULL FK in one transaction -> succeeds!
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO parents (id, name) VALUES ('p1', 'alpha')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO parents (id, name) VALUES ('p2', 'beta')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO children (id, parent_id) VALUES ('c1', 'p1')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO children (id, parent_id) VALUES ('c_null', NULL)`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO notes (id, parent_id) VALUES ('n1', 'p1')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO strict_refs (id, parent_id) VALUES ('s1', 'p2')`), 'T')
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')

	// 3. DELETE parent referenced by RESTRICT -> SQLSTATE 23503!
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	if code := wireErrorSQLState(t, c.query(t, `DELETE FROM parents WHERE id = 'p2'`)); code != "23503" {
		t.Fatalf("DELETE parent with RESTRICT child SQLSTATE = %q, want 23503", code)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')

	// 4. UPDATE child to nonexistent parent -> SQLSTATE 23503!
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	if code := wireErrorSQLState(t, c.query(t, `UPDATE children SET parent_id = 'ghost' WHERE id = 'c1'`)); code != "23503" {
		t.Fatalf("UPDATE child to missing parent SQLSTATE = %q, want 23503", code)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')

	// 5. DELETE parent p1 -> CASCADEs children('c1') AND SET NULLs notes('n1') atomically!
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, `DELETE FROM parents WHERE id = 'p1'`), 'T')
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')

	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	childRows := wireRows(t, c.query(t, `SELECT id FROM children ORDER BY id`))
	if len(childRows) != 1 || childRows[0][0] != `"c_null"` {
		t.Fatalf("children after CASCADE = %v, want only c_null", childRows)
	}
	noteRows := wireRows(t, c.query(t, `SELECT id, parent_id FROM notes WHERE id = 'n1'`))
	if len(noteRows) != 1 || noteRows[0][1] != "<NULL>" {
		t.Fatalf("notes after SET NULL = %v, want parent_id=<NULL>", noteRows)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')
}
