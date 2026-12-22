package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	pb "go.etcd.io/raft/v3/raftpb"
)

var errSchemaSuffixCrash = errors.New("process stopped")

// electionSchemaOwner commits a new leader's empty entry between the durable
// activation record and the transition that record describes.
type electionSchemaOwner struct {
	*dynamicSchemaOwner
	readyID uint64
	term    uint64
	// stopAfterElection ends the proposal once the empty entry is applied,
	// stopAfterCommit once the transition is.
	stopAfterElection, stopAfterCommit bool
}

func (o *electionSchemaOwner) apply1(data []byte) error {
	o.readyID++
	index, kind := o.apply.Applied()+1, pb.EntryNormal
	entry := &pb.Entry{Index: &index, Term: &o.term, Type: &kind}
	if data != nil {
		entry.Data = testStampedEntryData(data)
	}
	if err := o.log.Persist(raftmodel.PersistBatch{NodeIncarnation: o.identity.NodeIncarnation,
		ReadyID: o.readyID, MustSync: true, HardState: &pb.HardState{Term: &o.term, Commit: &index},
		Entries: []*pb.Entry{entry},
	}); err != nil {
		return err
	}
	_, err := o.apply.ApplyNormal(raftmodel.ApplyMeta{Index: index, Term: o.term, Type: kind}, data)
	return err
}

func (o *electionSchemaOwner) ProposeSchemaTransition(_ context.Context, _ raftservice.ServingFence, raw []byte) error {
	if err := o.apply1(nil); err != nil {
		return err
	}
	if o.stopAfterElection {
		return errSchemaSuffixCrash
	}
	if err := o.apply1(raw); err != nil {
		return err
	}
	o.committed = true
	if o.stopAfterCommit {
		return errSchemaSuffixCrash
	}
	return nil
}

func (o *electionSchemaOwner) FenceCommittedSchemaGeneration(context.Context, raftmember.GroupKey, []byte) error {
	return nil
}

// An election can commit an empty entry after a member recorded the index its
// transition should commit at and before the transition itself. The member
// must still publish, live and after a restart at either cut.
func TestRF3SchemaActivationSurvivesElectionBeforeCommit(t *testing.T) {
	for _, test := range []struct {
		name                               string
		stopAfterElection, stopAfterCommit bool
	}{
		{name: "live"},
		{name: "restart after commit", stopAfterCommit: true},
		{name: "restart before commit", stopAfterElection: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newRF3NodeRecoveryFixtureWithLearner(t, true)
			if _, err := f.store.BeginIncarnations([]uint64{1}); err != nil {
				t.Fatal(err)
			}
			log, _ := f.store.GroupByID(f.boots[0].Descriptor.GroupID)
			db, apply, err := openRF3SelectedLog(f.paths[0], log, f.bases[0], f.applies[0])
			if err != nil {
				t.Fatal(err)
			}
			base := &dynamicSchemaOwner{log: log, db: db, apply: apply, identity: dynamicSchemaIdentity(t, apply, 1)}
			owner := &electionSchemaOwner{dynamicSchemaOwner: base, term: 2,
				stopAfterElection: test.stopAfterElection, stopAfterCommit: test.stopAfterCommit}
			t.Cleanup(func() { _ = owner.apply.Close(); _ = owner.db.Close() })
			activator, err := newRF3SchemaActivator(owner, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			spec, root, identity := dynamicSchemaSpec(t, f, base), filepath.Dir(f.paths[0]), owner.identity
			if err := activator.RegisterDynamic(identity, apply, spec, root, log); err != nil {
				t.Fatal(err)
			}
			const sql = "ALTER TABLE docs ADD COLUMN marker TEXT"
			request := schemainstall.BuildRequest{Operation: [32]byte{81}, Group: identity.Group,
				AllocationGeneration: 1, FromSchemaGeneration: 1, FromRelationManifestDigest: identity.RelationManifestDigest,
				SourceApplied: apply.Applied(), SQLBytes: uint64(len(sql)), SQLDigest: sha256.Sum256([]byte(sql))}
			target, err := activator.BuildSchema(t.Context(), request, sql)
			if err != nil {
				t.Fatal(err)
			}
			artifact := filepath.Join(t.TempDir(), "catalog")
			if err := os.WriteFile(artifact, target.Catalog, 0600); err != nil {
				t.Fatal(err)
			}
			activator.files = dynamicSchemaArtifact(artifact)
			install := schemainstall.Request{Operation: request.Operation, Group: identity.Group, AllocationGeneration: 1,
				FromSchemaGeneration: 1, FromRelationManifestDigest: request.FromRelationManifestDigest,
				ToSchemaGeneration: target.Proof.Catalog.SchemaGeneration, ToRelationManifestDigest: target.Proof.Catalog.RelationManifestDigest,
				ApplyContractDigest: target.Proof.ApplyContract, BundleDigest: target.Proof.Catalog.Digest, BundleBytes: uint64(len(target.Catalog))}
			witness, err := activator.Stage(t.Context(), install, install.BundleDigest, "")
			if err != nil {
				t.Fatal(err)
			}
			installation := schemainstall.InstallationDigest(install, schemainstall.MaterializedArtifactDigest(install.BundleDigest, witness))
			authorization := schemainstall.Authorization{Operation: request.Operation, TargetCatalogGeneration: 2,
				TargetCatalogDigest: [32]byte{82}, PreparedGroupCount: 1, PreparedGroupRoot: [32]byte{83}, ContractDigest: schemainstall.ContractDigest()}
			err = activator.Activate(t.Context(), install, authorization, installation, "")
			stopped := test.stopAfterElection || test.stopAfterCommit
			if stopped != errors.Is(err, errSchemaSuffixCrash) || !stopped && err != nil {
				t.Fatalf("activation: %v", err)
			}
			if err := errors.Join(owner.apply.Close(), owner.db.Close()); err != nil {
				t.Fatal(err)
			}
			for reopen := range 2 {
				f.reopen(t)
				log, _ = f.store.GroupByID(identity.Group.GroupID)
				selected, _, db, apply, err := openRF3RetainedApply(f.paths[0], log, f.bases[0], f.applies[0])
				if err != nil {
					t.Fatalf("reopen %d: %v", reopen, err)
				}
				owner.db, owner.apply = db, apply
				want := install.ToSchemaGeneration
				if test.stopAfterElection {
					// Nothing committed yet: the source generation serves on and
					// the rollout stays pending.
					want = install.FromSchemaGeneration
				}
				if got := selected.Binding.Authority.SchemaGeneration; got != want {
					t.Fatalf("reopen %d selected schema generation %d, want %d", reopen, got, want)
				}
				if reopen == 1 && test.stopAfterElection {
					// The restarted member finishes the rollout it had recorded,
					// after one more election.
					owner.stopAfterElection = false
					activator, err := newRF3SchemaActivator(owner, nil, nil)
					if err != nil {
						t.Fatal(err)
					}
					owner.log = log
					if err := activator.RegisterDynamic(owner.identity, apply, spec, root, log); err != nil {
						t.Fatal(err)
					}
					activator.files = dynamicSchemaArtifact(artifact)
					if err := activator.Activate(t.Context(), install, authorization, installation, ""); err != nil {
						t.Fatalf("activation after restart: %v", err)
					}
					apply, db = owner.apply, owner.db
					profile, err := apply.CapacityQualificationProfile()
					if err != nil || profile.Binding.Authority.SchemaGeneration != install.ToSchemaGeneration {
						t.Fatalf("activation after restart: generation %d, %v", profile.Binding.Authority.SchemaGeneration, err)
					}
				}
				if err := errors.Join(apply.Close(), db.Close()); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
