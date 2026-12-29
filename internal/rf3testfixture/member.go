// Package rf3testfixture provides narrowly scoped durable-member and credential
// preparation for cross-package RF3 process tests. It is not a serving API.
package rf3testfixture

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"path/filepath"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	pb "go.etcd.io/raft/v3/raftpb"
)

// MemberOptions is the complete prepared-member input retained by serve-rf3.
type MemberOptions struct {
	Root             string
	Table            string
	CreateTable      string
	SchemaStatements []string
	GlobalIndexes    []clusterdriver.ReplicatedGlobalIndexRelation
	Identity         raftstore.Identity
	Key              raftstore.Key
	WAL              raftstore.Options
	Bootstrap        raftstore.Bootstrap
	Authority        clusterdriver.ReplicatedAuthorityProfile
	Apply            clusterdriver.ReplicatedApplyOptions
	// SeedDocuments are inserted before the store is bound to replicated apply.
	// They let an external control-plane process start from an authenticated
	// catalog head without issuing an unsafe direct write after Raft ownership
	// has been installed.
	SeedDocuments [][]byte
}

// PreparedMember owns one open WAL/SQL/apply triple. Tests may either close it
// to leave exact retained artifacts for a command process, or transfer all
// three handles to raftmember.AdoptRuntime.
type PreparedMember struct {
	WAL           *raftstore.Store
	Database      *clusterdriver.Database
	Apply         *clusterdriver.ReplicatedApply
	Base          clusterdriver.ReplicatedShardStoreIdentity
	ApplyIdentity clusterdriver.ReplicatedApplyIdentity
	WALPath       string
	SQLPath       string
}

// PrepareMember creates and opens exactly one initial prepared member. It does
// not adopt a Raft runtime or mint a node incarnation.
func PrepareMember(options MemberOptions) (*PreparedMember, error) {
	return prepareMember(options, false)
}

// PrepareSnapshotTarget binds an empty target and reserves its exact apply
// identity using the intended immutable WAL identity. No WAL, WAL family,
// Raft state, or checkpoint is created before certified snapshot installation.
func PrepareSnapshotTarget(options MemberOptions) (*PreparedMember, error) {
	return prepareMember(options, true)
}

func prepareMember(options MemberOptions, coldSnapshot bool) (*PreparedMember, error) {
	if options.Root == "" || options.Table == "" || options.CreateTable == "" ||
		options.Bootstrap.Snapshot == nil || (coldSnapshot && len(options.SeedDocuments) != 0) {
		return nil, errors.New("rf3 test fixture: invalid prepared member")
	}
	walPath := filepath.Join(options.Root, "member.wal")
	sqlPath := filepath.Join(options.Root, "member.vdb")
	var wal *raftstore.Store
	var binding clusterdriver.ReplicatedShardStoreBinding
	var err error
	if coldSnapshot {
		binding, err = raftmember.BindingForNewWAL(options.Identity,
			options.Bootstrap.TopologyRecoveryEpoch, options.Authority)
	} else {
		wal, err = raftstore.Create(walPath, options.Identity, options.Key, options.Bootstrap, options.WAL)
	}
	if err != nil {
		return nil, err
	}
	closeWAL := func() error {
		if wal != nil {
			return wal.Close()
		}
		return nil
	}
	database, err := clusterdriver.InitializeShardStore(sqlPath, clusterdriver.ShardStoreBinding{
		Distribution: distribution.DistributionName(options.Identity.Distribution),
		Shard:        distribution.ShardID(options.Identity.Shard),
		AllocationGeneration: distribution.ShardAllocationGeneration(
			options.Identity.AllocationGeneration,
		),
	})
	if err != nil {
		return nil, errors.Join(err, closeWAL())
	}
	closeBoth := func(cause error) (*PreparedMember, error) {
		return nil, errors.Join(cause, database.Close(), closeWAL())
	}
	execWithSession := func(query string, run func(*sqldriver.Prepared) error) error {
		session, err := database.NewSession(context.Background())
		if err != nil {
			return err
		}
		statement, err := session.Prepare(context.Background(), query)
		if err == nil {
			err = run(statement)
		}
		if statement != nil {
			err = errors.Join(err, statement.Close())
		}
		return errors.Join(err, session.Close())
	}
	for _, schema := range append([]string{options.CreateTable}, options.SchemaStatements...) {
		if schema == "" {
			return closeBoth(errors.New("rf3 test fixture: empty schema statement"))
		}
		if err := execWithSession(schema, func(statement *sqldriver.Prepared) error {
			_, execErr := statement.Exec(context.Background(), nil)
			return execErr
		}); err != nil {
			return closeBoth(err)
		}
	}
	if len(options.SeedDocuments) != 0 {
		if err := execWithSession("INSERT INTO "+options.Table+" VALUES (?)", func(statement *sqldriver.Prepared) error {
			for _, document := range options.SeedDocuments {
				if len(document) == 0 {
					return errors.New("rf3 test fixture: empty seed document")
				}
				if _, execErr := statement.Exec(context.Background(), []any{document}); execErr != nil {
					return execErr
				}
			}
			return nil
		}); err != nil {
			return closeBoth(err)
		}
	}
	var base clusterdriver.ReplicatedShardStoreIdentity
	if !coldSnapshot {
		binding, err = raftmember.BindingFromWAL(wal, options.Authority)
	}
	if err == nil {
		if len(options.GlobalIndexes) == 0 {
			base, err = database.BindReplicatedShardStore(binding, options.Table)
		} else {
			base, err = database.BindReplicatedShardStoreBundle(
				binding, options.Table, options.GlobalIndexes,
			)
		}
	}
	if err != nil {
		return closeBoth(err)
	}
	if coldSnapshot {
		var storage, capture [32]byte
		if _, err = rand.Read(storage[:]); err != nil {
			return closeBoth(err)
		}
		if _, err = rand.Read(capture[:]); err != nil {
			return closeBoth(err)
		}
		reserved, reserveErr := clusterdriver.NewReplicatedChildApplyIdentity(
			base, hex.EncodeToString(storage[:]), hex.EncodeToString(capture[:]), options.Apply,
		)
		if reserveErr == nil {
			reserveErr = database.PrepareReplicatedSnapshotTarget(base, reserved)
		}
		if reserveErr != nil {
			return closeBoth(reserveErr)
		}
		return &PreparedMember{WAL: wal, Database: database, Base: base, ApplyIdentity: reserved,
			WALPath: walPath, SQLPath: sqlPath}, nil
	}
	apply, applyIdentity, err := raftmember.OpenPreparedApply(
		wal, database, options.Authority, base, options.Apply,
	)
	if err != nil {
		return closeBoth(err)
	}
	bootstrap, err := wal.Snapshot()
	if err == nil {
		_, err = apply.InstallSnapshot(bootstrap)
	}
	if err != nil {
		return nil, errors.Join(err, apply.Close(), database.Close(), wal.Close())
	}
	return &PreparedMember{
		WAL: wal, Database: database, Apply: apply,
		Base: base, ApplyIdentity: applyIdentity,
		WALPath: walPath, SQLPath: sqlPath,
	}, nil
}

// Close retains the prepared files while releasing every live claim.
func (member *PreparedMember) Close() error {
	if member == nil {
		return nil
	}
	var applyErr, databaseErr, walErr error
	if member.Apply != nil {
		applyErr = member.Apply.Close()
	}
	if member.Database != nil {
		databaseErr = member.Database.Close()
	}
	if member.WAL != nil {
		walErr = member.WAL.Close()
	}
	member.Apply, member.Database, member.WAL = nil, nil, nil
	return errors.Join(applyErr, databaseErr, walErr)
}

// InitialBootstrap returns the canonical index-one stable-voter base used by
// the command process gate.
func InitialBootstrap(voters []uint64) raftstore.Bootstrap {
	index, term := uint64(1), uint64(1)
	return raftstore.Bootstrap{TopologyRecoveryEpoch: 3, Snapshot: &pb.Snapshot{
		Data: []byte("rf3-command-bootstrap"),
		Metadata: &pb.SnapshotMetadata{
			Index: &index, Term: &term,
			ConfState: &pb.ConfState{Voters: append([]uint64(nil), voters...)},
		},
	}}
}
