package main

import (
	"errors"
	"fmt"
	"io"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
)

// openRF3RetainedApply settles an already Raft-authorized schema publication
// before a host, socket handler or result registry can use the old source.
// A source recovery handle is never adopted into Raft: after its exact final
// command is proved and the catalog CAS settles, only the target is opened.
func openRF3RetainedApply(path string, wal rf3RecoveryLog,
	base sqldriver.ReplicatedShardStoreIdentity, applyID sqldriver.ReplicatedApplyIdentity,
	opening ...sqldriver.ReplicatedOpenOptions,
) (sqldriver.ReplicatedShardStoreIdentity, sqldriver.ReplicatedApplyIdentity, *sqldriver.Database, *sqldriver.ReplicatedApply, error) {
	if err := validateRF3RecoveryLog(wal); err != nil {
		return base, applyID, nil, nil, err
	}
	targetSelected := false
	_, published, err := sqldriver.ObservePublishedReplicatedSchemaTransition(path)
	if err != nil {
		return base, applyID, nil, nil, fmt.Errorf("observe published schema transition: %w", err)
	}
	if published {
		targetBase, targetApply, selected, err := sqldriver.PublishedReplicatedSchemaActivationIdentity(path)
		if err != nil || !selected {
			return base, applyID, nil, nil, errors.Join(fmt.Errorf("read published schema activation identity: %w", err), fmt.Errorf("published schema activation is not selectable: selected=%t", selected), schemainstall.ErrConflict)
		}
		if mismatch := rf3SchemaSuccessorMismatch(base, applyID, targetBase, targetApply); mismatch != nil {
			return base, applyID, nil, nil, errors.Join(mismatch, schemainstall.ErrConflict)
		}
		base, applyID = targetBase, targetApply
		targetSelected = true
	} else {
		transition, found, err := sqldriver.ObservePersistedReplicatedSchemaTransition(path)
		if err != nil {
			return base, applyID, nil, nil, fmt.Errorf("observe retained schema transition: %w", err)
		}
		if found {
			sourceOpening, err := rf3SchemaSourceRecoveryOpening(path, wal, transition, opening)
			if err != nil {
				return base, applyID, nil, nil, err
			}
			database, source, err := openRF3SchemaSourceLog(path, wal, base, applyID, transition.Bytes(), sourceOpening...)
			if err != nil && !errors.Is(err, sqldriver.ErrSchemaSourceNotCommitted) {
				return base, applyID, nil, nil, fmt.Errorf("open retained schema source transition: %w", err)
			}
			if err == nil {
				if err := settleRF3SchemaSourceBeforeServing(source, database, transition.Bytes()); err != nil {
					return base, applyID, nil, nil, fmt.Errorf("settle retained schema source transition: %w", err)
				}
				targetBase, targetApply, selected, err := sqldriver.PublishedReplicatedSchemaActivationIdentity(path)
				if err != nil || !selected {
					return base, applyID, nil, nil, errors.Join(err, fmt.Errorf("settled schema activation is not selectable: selected=%t", selected), schemainstall.ErrConflict)
				}
				if mismatch := rf3SchemaSuccessorMismatch(base, applyID, targetBase, targetApply); mismatch != nil {
					return base, applyID, nil, nil, errors.Join(mismatch, schemainstall.ErrConflict)
				}
				base, applyID = targetBase, targetApply
				targetSelected = true
			}
		}
	}
	if targetSelected {
		opening, err = rf3SchemaTargetRecoveryOpening(path, wal, opening)
		if err != nil {
			return base, applyID, nil, nil, err
		}
	}
	database, apply, err := openRF3SelectedLog(path, wal, base, applyID, opening...)
	if err != nil {
		err = fmt.Errorf("open selected schema generation %d: %w", base.Binding.Authority.SchemaGeneration, err)
	}
	return base, applyID, database, apply, err
}

// rf3SchemaSourceRecoveryOpening reads what the log committed after the staged
// source cut. A committed transition is bound at its actual index; without one
// the source is proved uncommitted through the last committed entry.
func rf3SchemaSourceRecoveryOpening(
	path string, wal rf3RecoveryLog, transition replicatedstate.SchemaTransitionView,
	opening []sqldriver.ReplicatedOpenOptions,
) ([]sqldriver.ReplicatedOpenOptions, error) {
	result := append([]sqldriver.ReplicatedOpenOptions(nil), opening...)
	if len(result) == 0 {
		result = []sqldriver.ReplicatedOpenOptions{{}}
	}
	if len(result) != 1 {
		return nil, fmt.Errorf("retained schema source opening options: %w", schemainstall.ErrConflict)
	}
	source, _, err := sqldriver.ObservePersistedReplicatedSchemaCut(path, transition.Bytes())
	if err != nil {
		return nil, fmt.Errorf("observe retained schema cut: %w", err)
	}
	last, commit, err := wal.LogBounds()
	if err != nil {
		return nil, fmt.Errorf("inspect retained schema log bounds: %w", err)
	}
	if commit = min(commit, last); commit > source {
		index, committed, found, err := rf3SchemaFirstTransition(wal, source, commit, &transition)
		if err != nil {
			return nil, fmt.Errorf("inspect retained schema command: %w", err)
		}
		// A source still on its old generation has not made the change, even
		// past an entry that proposed it: apply refused that one.
		result[0].SchemaUncommittedThrough = commit
		if found {
			if err := bindRF3SchemaCommit(path, wal, transition, index); err != nil {
				return nil, fmt.Errorf("bind retained schema commit: %w", err)
			}
			result[0].SchemaCommittedTransition = string(committed.Bytes())
		}
	}
	preparedApplied, preCommandApplied, emptySuffix, err :=
		sqldriver.ObservePersistedReplicatedSchemaEmptySuffix(path, transition.Bytes())
	if err != nil {
		return nil, fmt.Errorf("observe retained schema empty suffix: %w", err)
	}
	if emptySuffix {
		result[0].SchemaEmptySuffixPreparedApplied = preparedApplied
		result[0].SchemaEmptySuffixPreCommandApplied = preCommandApplied
	}
	return result, nil
}

func rf3SchemaTargetRecoveryOpening(
	path string, wal rf3RecoveryLog, opening []sqldriver.ReplicatedOpenOptions,
) ([]sqldriver.ReplicatedOpenOptions, error) {
	transition, found, err := sqldriver.ObservePersistedReplicatedSchemaTransition(path)
	if err != nil {
		return opening, fmt.Errorf("observe selected schema transition: %w", err)
	}
	if !found {
		return opening, nil
	}
	preparedApplied, preCommandApplied, emptySuffix, err :=
		sqldriver.ObservePersistedReplicatedSchemaEmptySuffix(path, transition.Bytes())
	if err != nil {
		return opening, fmt.Errorf("observe selected schema empty suffix: %w", err)
	}
	_, committedApplied, err := sqldriver.ObservePersistedReplicatedSchemaCut(path, transition.Bytes())
	if err != nil {
		return nil, fmt.Errorf("observe selected schema committed cut: %w", err)
	}
	committed, err := rf3SchemaCommittedTransitionAlias(wal, committedApplied)
	if err != nil {
		return nil, fmt.Errorf("inspect selected schema committed command: %w", err)
	}
	// When the committed entry itself remains in the suffix, independently
	// prove every leader no-op between preparation and commit. If that entry is
	// compacted, all earlier suffix entries are behind the same certified
	// snapshot; target open's finalized membership proof is the retained
	// authority and rereading the discarded no-ops is neither possible nor
	// necessary.
	if emptySuffix && len(committed) != 0 {
		if err := rf3SchemaReplayNeutralSuffix(wal, preparedApplied, preCommandApplied,
			transition.RequestDigest, rf3SchemaTransitionGroup(transition.From)); err != nil {
			return nil, fmt.Errorf("verify selected schema empty suffix: %w", err)
		}
	}
	result := append([]sqldriver.ReplicatedOpenOptions(nil), opening...)
	if len(result) == 0 {
		result = []sqldriver.ReplicatedOpenOptions{{}}
	}
	if len(result) != 1 {
		return nil, schemainstall.ErrConflict
	}
	if len(committed) != 0 {
		result[0].SchemaCommittedTransition = string(committed)
	}
	return result, nil
}

// rf3SchemaCommittedTransitionAlias returns the exact RF3-wide command while
// its log entry is retained. Once a certified snapshot has compacted that
// entry, target open instead authenticates the replica-local activation command
// against the finalized checkpoint membership transition. ErrUnavailable is
// deliberately different: it cannot prove commit or compaction and fails
// closed, as do gaps and malformed reads.
func rf3SchemaCommittedTransitionAlias(wal rf3SchemaWALReader, committedApplied uint64) ([]byte, error) {
	if wal == nil || committedApplied == 0 {
		return nil, schemainstall.ErrConflict
	}
	entries, err := wal.Entries(committedApplied, committedApplied+1, 1<<20)
	if errors.Is(err, raft.ErrCompacted) {
		return nil, nil
	}
	if err != nil || len(entries) != 1 || entries[0].GetIndex() != committedApplied ||
		entries[0].GetType() != raftpb.EntryNormal || len(entries[0].GetData()) == 0 {
		return nil, errors.Join(err, schemainstall.ErrConflict)
	}
	_, command, err := raftmodel.SplitEntryData(entries[0].GetData())
	if err != nil || len(command) == 0 {
		// A clock tick carries no command, exactly like an empty entry.
		return nil, errors.Join(err, schemainstall.ErrConflict)
	}
	return append([]byte(nil), command...), nil
}

// rf3SchemaLiveTransitionAlias reads the entry at the live apply tip while a
// schema commit is still settling. Unlike startup recovery, the tip may
// legitimately be something other than the transition yet: nothing applied,
// a membership change, or a new leader's empty entry. Those mean "not
// committed here yet", not a conflict, and return no alias so the caller keeps
// waiting. A malformed or mismatched read still fails closed.
func rf3SchemaLiveTransitionAlias(wal rf3SchemaWALReader, applied uint64) ([]byte, error) {
	if wal == nil {
		return nil, schemainstall.ErrConflict
	}
	if applied == 0 {
		return nil, nil
	}
	entries, err := wal.Entries(applied, applied+1, 1<<20)
	if errors.Is(err, raft.ErrCompacted) {
		return nil, nil
	}
	if err != nil || len(entries) != 1 || entries[0].GetIndex() != applied {
		return nil, errors.Join(err, schemainstall.ErrConflict)
	}
	if entries[0].GetType() != raftpb.EntryNormal || len(entries[0].GetData()) == 0 {
		return nil, nil
	}
	_, command, err := raftmodel.SplitEntryData(entries[0].GetData())
	if err != nil {
		return nil, errors.Join(err, schemainstall.ErrConflict)
	}
	if len(command) == 0 {
		// A clock tick: not committed here yet, like an empty entry.
		return nil, nil
	}
	return append([]byte(nil), command...), nil
}

type rf3SchemaSourceRecovery interface {
	ObserveReplicatedSchemaTransition([]byte) (uint64, bool, error)
	PublishReplicatedSchemaCatalog() (bool, error)
	Close() error
}

func settleRF3SchemaSourceBeforeServing(source rf3SchemaSourceRecovery, database io.Closer, command []byte) (err error) {
	defer func() { err = errors.Join(err, source.Close(), database.Close()) }()
	applied, committed, err := source.ObserveReplicatedSchemaTransition(command)
	if err != nil || !committed || applied == 0 {
		return errors.Join(fmt.Errorf("observe committed transition: applied=%d committed=%t: %w", applied, committed, err), schemainstall.ErrConflict)
	}
	published, err := source.PublishReplicatedSchemaCatalog()
	if err != nil || !published {
		return errors.Join(fmt.Errorf("publish retained target catalog: published=%t: %w", published, err), schemainstall.ErrOutcomeUnknown)
	}
	return nil
}
