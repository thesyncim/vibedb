package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
)

var errSchemaSuffixCrash = errors.New("process stopped")

// scriptedSchemaOwner decides what the log commits around the transition a
// member recorded and then proposed.
type scriptedSchemaOwner struct {
	*dynamicSchemaOwner
	t       *testing.T
	readyID uint64
	term    uint64
	propose func(o *scriptedSchemaOwner, raw []byte) error
	copies  []raftmodel.NormalApply // committed behind the transition
}

// commitAgain commits another copy of a transition behind the one that took
// effect. The old generation must leave it to the new one.
func (o *scriptedSchemaOwner) commitAgain(raw []byte) {
	o.t.Helper()
	meta := o.persist(uint64(len(o.copies))+1, raw, true)
	if len(o.copies) == 0 {
		if _, err := o.apply.ApplyNormal(meta, raw); !errors.Is(err, raftmodel.ErrApplyDeferred) {
			o.t.Fatalf("old generation applied a second copy: %v", err)
		}
	}
	o.copies = append(o.copies, raftmodel.NormalApply{Meta: meta, Data: raw})
}

// applyCopies applies the copies apply has not seen.
func (o *scriptedSchemaOwner) applyCopies(apply *clusterdriver.ReplicatedApply) {
	o.t.Helper()
	for _, entry := range o.copies {
		if entry.Meta.Index <= apply.Applied() {
			continue
		}
		if _, err := apply.ApplyNormal(entry.Meta, entry.Data); err != nil {
			o.t.Fatalf("new generation applies a second copy: %v", err)
		}
		if _, committed, err := apply.ObserveReplicatedSchemaTransition(entry.Data); err != nil || committed {
			o.t.Fatalf("second copy observed: committed=%v err=%v", committed, err)
		}
	}
}

func (o *scriptedSchemaOwner) InstallSchemaGeneration(ctx context.Context, group raftmember.GroupKey,
	db *sqldriver.Database, apply *clusterdriver.ReplicatedApply,
	base clusterdriver.ReplicatedShardStoreIdentity, applyID clusterdriver.ReplicatedApplyIdentity,
) error {
	o.applyCopies(apply)
	return o.dynamicSchemaOwner.InstallSchemaGeneration(ctx, group, db, apply, base, applyID)
}

// persist writes one log entry offset past the applied index, committed or
// only appended.
func (o *scriptedSchemaOwner) persist(offset uint64, data []byte, committed bool) raftmodel.ApplyMeta {
	o.t.Helper()
	o.readyID++
	index, kind := o.apply.Applied()+offset, pb.EntryNormal
	entry := &pb.Entry{Index: &index, Term: &o.term, Type: &kind}
	if data != nil {
		entry.Data = testStampedEntryData(data)
	}
	commit := index
	if !committed {
		commit--
	}
	if err := o.log.Persist(raftmodel.PersistBatch{NodeIncarnation: o.identity.NodeIncarnation,
		ReadyID: o.readyID, MustSync: true, HardState: &pb.HardState{Term: &o.term, Commit: &commit},
		Entries: []*pb.Entry{entry},
	}); err != nil {
		o.t.Fatal(err)
	}
	return raftmodel.ApplyMeta{Index: index, Term: o.term, Type: kind}
}

func (o *scriptedSchemaOwner) commit(data []byte) {
	o.t.Helper()
	if _, err := o.apply.ApplyNormal(o.persist(1, data, true), data); err != nil {
		o.t.Fatal(err)
	}
}

// checkpoint moves the start of the log to the applied state and reopens the
// store.
func (o *scriptedSchemaOwner) checkpoint(f *rf3NodeRecoveryFixture) {
	o.t.Helper()
	preparation, err := o.apply.CaptureWALBase(clusterdriver.WALBaseCaptureOptions{Workspace: make([]byte, 8<<20)})
	if err != nil {
		o.t.Fatal(err)
	}
	base, err := preparation.SnapshotBase()
	if err != nil {
		o.t.Fatal(err)
	}
	sequencer, err := raftstore.NewNodeSubmissionSequencer(f.store, 8)
	if err != nil {
		o.t.Fatal(err)
	}
	var checkpoint raftstore.Submission
	if err = checkpoint.Initialize(); err == nil {
		err = checkpoint.PrepareCheckpoint(1, base)
	}
	if err == nil {
		_, err = sequencer.TrySubmit(&checkpoint)
	}
	if err == nil {
		_, err = checkpoint.Wait()
	}
	if err = errors.Join(err, sequencer.Close(), o.apply.Close(), o.db.Close()); err != nil {
		o.t.Fatal(err)
	}
	f.reopen(o.t)
	o.log, _ = f.store.GroupByID(o.identity.Group.GroupID)
	_, _, o.db, o.apply, err = openRF3RetainedApply(f.paths[0], o.log, f.bases[0], f.applies[0])
	if err != nil {
		o.t.Fatal(err)
	}
	if first, err := o.log.FirstIndex(); err != nil || first != o.apply.Applied()+1 {
		o.t.Fatalf("log starts at %d after a checkpoint at %d: %v", first, o.apply.Applied(), err)
	}
}

func (o *scriptedSchemaOwner) ProposeSchemaTransition(_ context.Context, _ raftservice.ServingFence, raw []byte) error {
	err := o.propose(o, raw)
	o.committed = err == nil
	return err
}

func (o *scriptedSchemaOwner) FenceCommittedSchemaGeneration(context.Context, raftmember.GroupKey, []byte) error {
	return nil
}

// variant is raw proposed by another member, or for another change.
func variant(t *testing.T, raw []byte, edit func(*replicatedstate.SchemaTransition)) []byte {
	t.Helper()
	view, err := replicatedstate.OpenSchemaTransition(raw)
	if err != nil {
		t.Fatal(err)
	}
	transition := view.SchemaTransition
	edit(&transition)
	out, err := replicatedstate.AppendSchemaTransition(nil, transition)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func otherMember(s *replicatedstate.SchemaTransition) { s.CatalogCASDigest[0]++ }
func otherChange(s *replicatedstate.SchemaTransition) { s.RequestDigest[0]++ }

// A member records the index its transition should commit at before the
// transition is proposed, and other entries can commit first. The member must
// find its own change by identity, live and after a restart at any cut.
func TestRF3SchemaActivationFindsItsCommit(t *testing.T) {
	const (
		published = iota // the member serves the new generation
		pending          // it serves the old one and can finish the rollout
		conflict         // another change took effect, so it fails closed
	)
	for _, test := range []struct {
		name    string
		propose func(o *scriptedSchemaOwner, raw []byte) error
		// stopped is whether the activation itself is interrupted.
		stopped bool
		// checkpointed is whether a checkpoint already cut the log, so that
		// it no longer starts at the static bootstrap.
		checkpointed bool
		want         int
	}{
		{name: "after a checkpoint", want: published, checkpointed: true, propose: func(o *scriptedSchemaOwner, raw []byte) error {
			o.commit(raw)
			return nil
		}},
		{name: "leader change", want: published, propose: func(o *scriptedSchemaOwner, raw []byte) error {
			o.commit(nil)
			o.commit(raw)
			return nil
		}},
		{name: "leader change, restart after commit", want: published, stopped: true, propose: func(o *scriptedSchemaOwner, raw []byte) error {
			o.commit(nil)
			o.commit(raw)
			return errSchemaSuffixCrash
		}},
		{name: "leader change, restart before commit", want: pending, stopped: true, propose: func(o *scriptedSchemaOwner, raw []byte) error {
			o.commit(nil)
			return errSchemaSuffixCrash
		}},
		{name: "proposal never commits", want: pending, stopped: true, propose: func(o *scriptedSchemaOwner, raw []byte) error {
			o.commit(nil)
			o.persist(1, raw, false)
			return errSchemaSuffixCrash
		}},
		{name: "duplicate proposal", want: published, stopped: true, propose: func(o *scriptedSchemaOwner, raw []byte) error {
			o.commit(nil)
			o.commit(raw)
			o.commitAgain(raw)
			return errSchemaSuffixCrash
		}},
		{name: "duplicate proposal of another member", want: published, stopped: true, propose: func(o *scriptedSchemaOwner, raw []byte) error {
			o.commit(nil)
			o.commit(variant(o.t, raw, otherMember))
			o.commitAgain(raw)
			return errSchemaSuffixCrash
		}},
		{name: "copies applied by the new generation", want: published, propose: func(o *scriptedSchemaOwner, raw []byte) error {
			o.commit(raw)
			o.commitAgain(raw)
			o.commitAgain(variant(o.t, raw, otherMember))
			return nil
		}},
		{name: "another change refused first", want: published, propose: func(o *scriptedSchemaOwner, raw []byte) error {
			o.commit(variant(o.t, raw, func(s *replicatedstate.SchemaTransition) { otherChange(s); s.ExpectedReplicaSetVersion++ }))
			o.commit(raw)
			return nil
		}},
		{name: "another change refused first, restart after commit", want: published, stopped: true, propose: func(o *scriptedSchemaOwner, raw []byte) error {
			o.commit(variant(o.t, raw, func(s *replicatedstate.SchemaTransition) { otherChange(s); s.ExpectedReplicaSetVersion++ }))
			o.commit(raw)
			return errSchemaSuffixCrash
		}},
		{name: "another change refused, restart before commit", want: pending, stopped: true, propose: func(o *scriptedSchemaOwner, raw []byte) error {
			o.commit(variant(o.t, raw, func(s *replicatedstate.SchemaTransition) { otherChange(s); s.ExpectedReplicaSetVersion++ }))
			return errSchemaSuffixCrash
		}},
		{name: "another change took effect", want: conflict, stopped: true, propose: func(o *scriptedSchemaOwner, raw []byte) error {
			o.commit(variant(o.t, raw, otherChange))
			return errSchemaSuffixCrash
		}},
		{name: "another change took effect later", want: conflict, stopped: true, propose: func(o *scriptedSchemaOwner, raw []byte) error {
			o.commit(nil)
			o.commit(variant(o.t, raw, otherChange))
			return errSchemaSuffixCrash
		}},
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
			owner := &scriptedSchemaOwner{dynamicSchemaOwner: base, t: t, term: 2, propose: test.propose}
			t.Cleanup(func() { _ = owner.apply.Close(); _ = owner.db.Close() })
			if test.checkpointed {
				owner.commit(nil)
				owner.checkpoint(f)
				log, apply = owner.log, owner.apply
			}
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
			if test.stopped != errors.Is(err, errSchemaSuffixCrash) || !test.stopped && err != nil {
				t.Fatalf("activation: %v", err)
			}
			if err := errors.Join(owner.apply.Close(), owner.db.Close()); err != nil {
				t.Fatal(err)
			}
			for reopen := range 2 {
				f.reopen(t)
				log, _ = f.store.GroupByID(identity.Group.GroupID)
				selected, _, db, apply, err := openRF3RetainedApply(f.paths[0], log, f.bases[0], f.applies[0])
				if test.want == conflict {
					if err == nil {
						_ = errors.Join(apply.Close(), db.Close())
						t.Fatalf("reopen %d took another change for its own", reopen)
					}
					continue
				}
				if err != nil {
					t.Fatalf("reopen %d: %v", reopen, err)
				}
				owner.db, owner.apply = db, apply
				want := install.ToSchemaGeneration
				if test.want == pending {
					// Nothing committed yet: the source generation serves on and
					// the rollout stays pending.
					want = install.FromSchemaGeneration
				}
				if got := selected.Binding.Authority.SchemaGeneration; got != want {
					t.Fatalf("reopen %d selected schema generation %d, want %d", reopen, got, want)
				}
				if reopen == 1 && test.want == pending {
					// The restarted member finishes the rollout it had recorded,
					// after one more election.
					owner.term++
					owner.propose = func(o *scriptedSchemaOwner, raw []byte) error {
						o.commit(nil)
						o.commit(raw)
						return nil
					}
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
				if test.want == published {
					owner.applyCopies(apply)
				}
				if err := errors.Join(apply.Close(), db.Close()); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
