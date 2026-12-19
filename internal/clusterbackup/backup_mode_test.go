package clusterbackup

import (
	"bytes"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

// TestBackupIDRefusesTheOtherModeEitherWay pins that a backup ID published
// in one mode is never silently returned for a retry in the other: a
// consistent retry of a partial-transaction backup and a partial-transaction
// retry of a consistent backup are both refused, naming the mode.
func TestBackupIDRefusesTheOtherModeEitherWay(t *testing.T) {
	groups := []raftmember.GroupKey{backupGroup(1), backupGroup(2)}
	authority := CatalogCut{Generation: 7, Digest: filled32(8), PolicyGeneration: 9, Groups: groups}
	ts := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 1}
	payload := func(index int) []byte { return bytes.Repeat([]byte{byte(index + 1)}, 4096) }
	live := make([]LiveArtifactSource, len(groups))
	consistent := make([]ConsistentArtifactSource, len(groups))
	for index := range groups {
		live[index] = LiveArtifactSource{Group: groups[index], SourceMember: uint64(index + 1),
			Exporter: liveCollectExporter{payload: payload(index), cut: backupCut(byte(index + 1))}}
		consistent[index] = ConsistentArtifactSource{Group: groups[index], SourceMember: uint64(index + 1),
			Exporter:   consistentTestExporter{payload: payload(index), cut: backupCut(byte(index + 1))},
			ProbeClock: probeArmedAt(ts)}
	}
	repository, err := OpenBackupRepository(t.TempDir(), repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()

	partialID, consistentID := filled32(0x31), filled32(0x32)
	if _, err := repository.CollectLive(t.Context(), partialID, authority, live, acceptCuts); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.CollectConsistentLive(t.Context(), consistentID, authority, hlc.Timestamp{}, consistent, acceptCuts); err != nil {
		t.Fatal(err)
	}

	// Same mode: idempotent.
	if _, err := repository.CollectLive(t.Context(), partialID, authority, live, acceptCuts); err != nil {
		t.Fatalf("partial retry of a partial backup: %v", err)
	}
	if _, err := repository.CollectConsistentLive(t.Context(), consistentID, authority, hlc.Timestamp{}, consistent, acceptCuts); err != nil {
		t.Fatalf("consistent retry of a consistent backup: %v", err)
	}

	// Other mode: refused both ways.
	if _, err := repository.CollectConsistentLive(t.Context(), partialID, authority, hlc.Timestamp{}, consistent, acceptCuts); !errors.Is(err, ErrBackupMode) {
		t.Fatalf("consistent retry of a partial backup = %v, want ErrBackupMode", err)
	}
	if _, err := repository.CollectLive(t.Context(), consistentID, authority, live, acceptCuts); !errors.Is(err, ErrBackupMode) {
		t.Fatalf("partial retry of a consistent backup = %v, want ErrBackupMode", err)
	}
	if stats := repository.Stats(); stats.Backups != 2 {
		t.Fatalf("refused retries changed the repository: %+v", stats)
	}
}
