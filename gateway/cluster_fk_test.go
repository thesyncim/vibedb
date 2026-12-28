package gateway

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestCreateTableSelfForeignKeyValidation(t *testing.T) {
	for _, tc := range []struct {
		definition string
		want       error
	}{
		{"id INT PRIMARY KEY, parent INT, FOREIGN KEY (parent) REFERENCES tree", nil},
		{"id INT PRIMARY KEY, a INT, b INT, UNIQUE (a, b), FOREIGN KEY (id, a) REFERENCES tree (b, a)", nil},
		{"id INT PRIMARY KEY, a INT UNIQUE, FOREIGN KEY (id) REFERENCES tree (a)", nil},
		{"id INT PRIMARY KEY, a INT, FOREIGN KEY (id) REFERENCES tree (a)", sqldriver.ErrInvalidForeignKey},
		{"id INT PRIMARY KEY, a INT, FOREIGN KEY (id, a) REFERENCES tree", sqldriver.ErrInvalidForeignKey},
	} {
		stmt, err := sqlast.ParseStatement("CREATE TABLE tree (" + tc.definition + ")")
		if err != nil {
			t.Fatal(err)
		}
		if err := ValidateClusterCreateTableForeignKeys(nil, stmt.CreateTable); !errors.Is(err, tc.want) {
			t.Errorf("catalog validation of %q returned %v, want %v", tc.definition, err, tc.want)
		}
		if err := (*sessionDDLState)(nil).validateCreateTableForeignKeys(stmt.CreateTable); !errors.Is(err, tc.want) {
			t.Errorf("transactional validation of %q returned %v, want %v", tc.definition, err, tc.want)
		}
	}
}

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

func buildFKTestSnapshot(t testing.TB, tableSpecs []struct {
	name string
	ddl  string
}, singleShard bool) (*Executor, *Snapshot) {
	t.Helper()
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
	for i, ts := range tableSpecs {
		distName := distribution.DistributionName("dist_" + ts.name)
		dSpec := base.config.Distributions[0]
		dSpec.Name = distName
		cfg.Distributions = append(cfg.Distributions, dSpec)
		baseManifest := base.config.Manifests[0]
		var shards []distribution.Shard
		if singleShard {
			sh0, _ := baseManifest.ShardInfo(0)
			sh0.ID = "all"
			sh0.Range = distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
			shards = []distribution.Shard{sh0}
		} else {
			shards = make([]distribution.Shard, baseManifest.ShardCount())
			for sIdx := range shards {
				sh, _ := baseManifest.ShardInfo(sIdx)
				shards[sIdx] = sh
			}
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
		added := 0
		for _, rd := range base.replicatedDescriptors() {
			if rd.Distribution == base.config.Distributions[0].Name {
				copyRD := rd
				copyRD.Distribution = distName
				if singleShard {
					copyRD.Shard = "all"
				}
				copyRD.Group.GroupID[0] += byte(i + 1)
				replicatedDescs = append(replicatedDescs, copyRD)
				added++
				if singleShard && added == 1 {
					break
				}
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
	return NewExecutor(executor.client, NewCatalogHolder(snap), Options{}), snap
}

func TestClusterForeignKeyInteractiveNonPKRefColumnAndParentUpdate(t *testing.T) {
	fkExec, _ := buildFKTestSnapshot(t, []struct {
		name string
		ddl  string
	}{
		{"parents", `CREATE TABLE parents (id TEXT PRIMARY KEY, code TEXT, name TEXT)`},
		{"code_children", `CREATE TABLE code_children (id TEXT PRIMARY KEY, parent_code TEXT REFERENCES parents (code) ON DELETE CASCADE ON UPDATE CASCADE)`},
		{"code_setnull", `CREATE TABLE code_setnull (id TEXT PRIMARY KEY, parent_code TEXT REFERENCES parents (code) ON DELETE SET NULL ON UPDATE SET NULL)`},
		{"code_strict", `CREATE TABLE code_strict (id TEXT PRIMARY KEY, parent_code TEXT REFERENCES parents (code) ON DELETE RESTRICT ON UPDATE RESTRICT)`},
	}, false)

	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()),
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 2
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

	// 1. Child referencing missing non-PK parent column fails with 23503.
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	if code := wireErrorSQLState(t, c.query(t, `INSERT INTO code_children (id, parent_code) VALUES ('c1', 'NO_SUCH_CODE')`)); code != "23503" {
		t.Fatalf("orphan non-PK FK INSERT SQLSTATE = %q, want 23503", code)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')

	// 2. Child referencing uncommitted parent non-PK column in the same tx succeeds!
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO parents (id, code, name) VALUES ('p1', 'C1', 'alpha')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO parents (id, code, name) VALUES ('p2', 'C2', 'beta')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO code_children (id, parent_code) VALUES ('cc1', 'C1')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO code_setnull (id, parent_code) VALUES ('sn1', 'C1')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO code_strict (id, parent_code) VALUES ('st1', 'C2')`), 'T')
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')

	// 3. Updating parent's referenced column when ON UPDATE RESTRICT child references it -> 23503!
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	if code := wireErrorSQLState(t, c.query(t, `UPDATE parents SET code = 'C2_NEW' WHERE id = 'p2'`)); code != "23503" {
		t.Fatalf("parent UPDATE with ON UPDATE RESTRICT child SQLSTATE = %q, want 23503", code)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')

	// 4. Updating a non-referenced column on parent p2 succeeds even with strict child.
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, `UPDATE parents SET name = 'beta_renamed' WHERE id = 'p2'`), 'T')
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')

	// 5. Updating parent p1.code cascades to code_children and sets code_setnull to NULL!
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, `UPDATE parents SET code = 'C1_NEW' WHERE id = 'p1'`), 'T')
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')

	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	ccRows := wireRows(t, c.query(t, `SELECT id, parent_code FROM code_children WHERE id = 'cc1'`))
	if len(ccRows) != 1 || ccRows[0][1] != `"C1_NEW"` {
		t.Fatalf("code_children after ON UPDATE CASCADE = %v, want C1_NEW", ccRows)
	}
	snRows := wireRows(t, c.query(t, `SELECT id, parent_code FROM code_setnull WHERE id = 'sn1'`))
	if len(snRows) != 1 || snRows[0][1] != "<NULL>" {
		t.Fatalf("code_setnull after ON UPDATE SET NULL = %v, want <NULL>", snRows)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')

	// 6. Deleting parent p1 cascades deletion to code_children matching non-PK ref column 'C1_NEW'!
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, `DELETE FROM parents WHERE id = 'p1'`), 'T')
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')

	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	afterDel := wireRows(t, c.query(t, `SELECT id FROM code_children`))
	if len(afterDel) != 0 {
		t.Fatalf("code_children after non-PK ON DELETE CASCADE = %v, want empty", afterDel)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')
}

func TestClusterForeignKeyAutocommitCascadeAndSetNull(t *testing.T) {
	fkExec, _ := buildFKTestSnapshot(t, []struct {
		name string
		ddl  string
	}{
		{"parents", `CREATE TABLE parents (id TEXT PRIMARY KEY, name TEXT)`},
		{"children", `CREATE TABLE children (id TEXT PRIMARY KEY, parent_id TEXT REFERENCES parents (id) ON DELETE CASCADE)`},
		{"notes", `CREATE TABLE notes (id TEXT PRIMARY KEY, parent_id TEXT REFERENCES parents (id) ON DELETE SET NULL)`},
		{"strict_refs", `CREATE TABLE strict_refs (id TEXT PRIMARY KEY, parent_id TEXT REFERENCES parents (id) ON DELETE RESTRICT)`},
	}, false)

	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()),
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 3
	autocommitWriteCalls := 0
	server, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor:  fkExec,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil },
			Write: func(_ context.Context, _ serviceauthz.Authority, q Query) (*Result, error) {
				autocommitWriteCalls++
				return nil, errors.New("unexpected direct autocommit Write call for " + q.SQL)
			},
			DistributedTxn: coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	defer server.Close()

	c := openSQLDiagnosticWireSession(t, server)

	// Seed rows inside BEGIN..COMMIT.
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO parents (id, name) VALUES ('p1', 'alpha')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO parents (id, name) VALUES ('p2', 'beta')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO parents (id, name) VALUES ('p3', 'gamma')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO children (id, parent_id) VALUES ('c1', 'p1')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO children (id, parent_id) VALUES ('c3', 'p3')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO notes (id, parent_id) VALUES ('n1', 'p1')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO strict_refs (id, parent_id) VALUES ('s2', 'p2')`), 'T')
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')

	// Autocommit DELETE (no BEGIN!) on parent p1 transparently cascades children and SET NULLs notes!
	wireRequireOK(t, c.query(t, `DELETE FROM parents WHERE id = 'p1'`), 'I')
	if autocommitWriteCalls != 0 {
		t.Fatalf("autocommitWriteCalls = %d, want 0 (should execute via ephemeral DistributedTxSession)", autocommitWriteCalls)
	}

	// Autocommit DELETE with RETURNING on parent p3 also cascades and returns deleted parent row!
	retRows := wireRows(t, c.query(t, `DELETE FROM parents WHERE id = 'p3' RETURNING id, name`))
	if len(retRows) != 1 || retRows[0][0] != `"p3"` || retRows[0][1] != `"gamma"` {
		t.Fatalf("autocommit CASCADE DELETE RETURNING = %v, want [p3, gamma]", retRows)
	}

	// Autocommit DELETE on parent p2 (referenced by ON DELETE RESTRICT) fails with 23503!
	if code := wireErrorSQLState(t, c.query(t, `DELETE FROM parents WHERE id = 'p2'`)); code != "23503" {
		t.Fatalf("autocommit DELETE parent with RESTRICT child SQLSTATE = %q, want 23503", code)
	}

	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	if got := wireRows(t, c.query(t, `SELECT id FROM children`)); len(got) != 0 {
		t.Fatalf("children after autocommit CASCADE DELETE = %v, want empty", got)
	}
	noteRows := wireRows(t, c.query(t, `SELECT id, parent_id FROM notes WHERE id = 'n1'`))
	if len(noteRows) != 1 || noteRows[0][1] != "<NULL>" {
		t.Fatalf("notes after autocommit SET NULL = %v, want <NULL>", noteRows)
	}
	parentRows := wireRows(t, c.query(t, `SELECT id FROM parents`))
	if len(parentRows) != 1 || parentRows[0][0] != `"p2"` {
		t.Fatalf("remaining parents = %v, want only p2", parentRows)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')
}

type fkBatchingTransport struct {
	mu           sync.Mutex
	routes       map[raftmember.GroupKey]ReplicatedRoute
	querySQLs    []string
	queryParams  [][]shardservice.Param
	pointDocs    map[string][]byte
	queryHandler func(sql string, params []shardservice.Param) [][]shardservice.Cell
}

func (f *fkBatchingTransport) DoReplicated(_ context.Context, endpoint ReplicatedEndpoint, req *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	route := f.routes[req.Fence.Group]
	state := shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group: route.Group, AllocationGeneration: route.AllocationGeneration,
			Command: route.Command, MemberID: endpoint.Member, StoreID: endpoint.StoreID,
			NodeIncarnation: endpoint.NodeIncarnation, Term: 3,
		},
		LeaderID: 2, Applied: 20, Commit: 20, CheckpointApplied: 1,
	}
	if req.Operation == shardservice.ReplicatedProbe {
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	}
	if req.Operation == shardservice.ReplicatedReadLeader || req.Operation == shardservice.ReplicatedReadFollower {
		doc, ok := f.pointDocs[string(req.Key)]
		kind := shardservice.ReplicatedReadMissing
		if ok {
			kind = shardservice.ReplicatedReadFound
		}
		return &shardservice.ReplicatedResponse{
			Kind: kind, HasState: true, State: state,
			ReadApplied: 20, Value: doc,
		}, nil
	}
	if req.Operation != shardservice.ReplicatedQueryLeader {
		return nil, ErrReplicatedRoute
	}
	inner, err := shardservice.DecodeRequest(bytes.NewReader(req.Query))
	if err != nil {
		return nil, err
	}
	f.querySQLs = append(f.querySQLs, inner.SQL)
	f.queryParams = append(f.queryParams, append([]shardservice.Param(nil), inner.Params...))
	var rows [][]shardservice.Cell
	if f.queryHandler != nil {
		rows = f.queryHandler(inner.SQL, inner.Params)
	}
	colCount := 1
	if len(rows) > 0 && len(rows[0]) > 1 {
		colCount = len(rows[0])
	}
	cols := make([]shardservice.Column, colCount)
	for i := range cols {
		cols[i] = shardservice.Column{Name: "col", TypeOID: 114}
	}
	var encoded bytes.Buffer
	resp := shardservice.RowsResponse(cols, rowsOfJSON(rows))
	if err := shardservice.EncodeResponse(&encoded, resp); err != nil {
		return nil, err
	}
	return &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedQueryResult, HasState: true, State: state,
		ReadApplied: 20, Value: encoded.Bytes(),
	}, nil
}

func TestClusterForeignKeyAutocommitBatchedAndParentUpdate(t *testing.T) {
	_, snap := buildFKTestSnapshot(t, []struct {
		name string
		ddl  string
	}{
		{"parents", `CREATE TABLE parents (id TEXT PRIMARY KEY, code TEXT, name TEXT)`},
		{"children", `CREATE TABLE children (id TEXT PRIMARY KEY, parent_id TEXT REFERENCES parents (id))`},
		{"code_refs", `CREATE TABLE code_refs (id TEXT PRIMARY KEY, parent_code TEXT REFERENCES parents (code) ON UPDATE RESTRICT)`},
	}, true)

	routes := make(map[raftmember.GroupKey]ReplicatedRoute)
	for _, rd := range snap.replicatedDescriptors() {
		r, ok := snap.ResolveReplicatedRoute(rd.Distribution, rd.Shard, nil)
		if ok {
			routes[r.Group] = r
		}
	}
	p1Key, _ := appendReplicatedSQLScalarKey(nil, distribution.NewString("p1"))
	transport := &fkBatchingTransport{
		routes: routes,
		pointDocs: map[string][]byte{
			string(p1Key): []byte(`{"code":"C1","id":"p1","name":"alpha"}`),
		},
	}
	exec := NewExecutor(nil, NewCatalogHolder(snap), Options{})
	data, err := NewReplicatedExecutor(transport, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := serviceauthz.WithAuthority(context.Background(), serviceauthz.Authority{Node: [16]byte{0x44}, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Multi-row INSERT into children batches into ONE parent lookup RPC (not 3 N+1 RPCs).
	transport.queryHandler = func(sql string, _ []shardservice.Param) [][]shardservice.Cell {
		if strings.Contains(sql, `"parents"`) {
			return [][]shardservice.Cell{
				{{Bytes: []byte(`"p1"`)}},
				{{Bytes: []byte(`"p2"`)}},
				{{Bytes: []byte(`"p3"`)}},
			}
		}
		return nil
	}
	_, handled, err := exec.planReplicatedSQLTransactionWithData(
		ctx, snap,
		[]Query{{SQL: `INSERT INTO children (id, parent_id) VALUES ('c1', 'p1'), ('c2', 'p2'), ('c3', 'p3')`, Class: ClassBatch}},
		exec.profileFor(ClassBatch), data,
	)
	if err != nil || !handled {
		t.Fatalf("batched multi-row INSERT err=%v handled=%v", err, handled)
	}
	if len(transport.querySQLs) != 1 || len(transport.queryParams[0]) != 3 {
		t.Fatalf("multi-row INSERT FK queries = %d (params=%v), want 1 batched query with 3 params", len(transport.querySQLs), transport.queryParams)
	}

	// 2. Multi-row DELETE on parents batches into ONE child lookup RPC per referencing FK (not N+1).
	transport.querySQLs = nil
	transport.queryParams = nil
	transport.queryHandler = func(sql string, _ []shardservice.Param) [][]shardservice.Cell {
		if strings.Contains(sql, `SELECT "code" FROM "parents"`) {
			return [][]shardservice.Cell{{{Bytes: []byte(`"C1"`)}}}
		}
		return nil // no referencing child rows
	}
	_, handled, err = exec.planReplicatedSQLTransactionWithData(
		ctx, snap,
		[]Query{{SQL: `DELETE FROM parents WHERE id IN ('p1', 'p2', 'p3')`, Class: ClassBatch}},
		exec.profileFor(ClassBatch), data,
	)
	if err != nil || !handled {
		t.Fatalf("batched multi-row DELETE err=%v handled=%v", err, handled)
	}
	childCheckCount := 0
	for i, sql := range transport.querySQLs {
		if strings.Contains(sql, `FROM "children"`) {
			childCheckCount++
			if len(transport.queryParams[i]) != 3 {
				t.Fatalf("DELETE children FK check params = %d, want 3 batched params", len(transport.queryParams[i]))
			}
		}
	}
	if childCheckCount != 1 {
		t.Fatalf("DELETE children FK check count = %d (queries=%v), want 1 batched query", childCheckCount, transport.querySQLs)
	}

	// 3. Autocommit parent UPDATE changing referenced column 'code' fails with ErrForeignKeyViolation when child exists.
	transport.querySQLs = nil
	transport.queryParams = nil
	transport.queryHandler = func(sql string, _ []shardservice.Param) [][]shardservice.Cell {
		if strings.Contains(sql, `FROM "code_refs"`) {
			return [][]shardservice.Cell{{{Bytes: []byte(`"cr1"`)}}}
		}
		return nil
	}
	_, _, err = exec.planReplicatedSQLTransactionWithData(
		ctx, snap,
		[]Query{{SQL: `UPDATE parents SET code = 'C1_CHANGED' WHERE id = 'p1'`, Class: ClassBatch}},
		exec.profileFor(ClassBatch), data,
	)
	if !errors.Is(err, sqldriver.ErrForeignKeyViolation) {
		t.Fatalf("autocommit parent UPDATE changing referenced code err = %v, want ErrForeignKeyViolation", err)
	}

	// 4. Autocommit parent UPDATE changing ONLY non-referenced column 'name' succeeds with 0 child lookups!
	transport.querySQLs = nil
	transport.queryParams = nil
	_, handled, err = exec.planReplicatedSQLTransactionWithData(
		ctx, snap,
		[]Query{{SQL: `UPDATE parents SET name = 'alpha2' WHERE id = 'p1'`, Class: ClassBatch}},
		exec.profileFor(ClassBatch), data,
	)
	if err != nil || !handled {
		t.Fatalf("autocommit parent UPDATE non-referenced column err=%v handled=%v", err, handled)
	}
	if len(transport.querySQLs) != 0 {
		t.Fatalf("non-referenced column UPDATE issued %d FK queries (%v), want 0", len(transport.querySQLs), transport.querySQLs)
	}
}
