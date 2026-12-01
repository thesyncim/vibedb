package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

// memoryInteractiveStore is an in-memory stand-in for the RF3 groups behind
// interactive transactions. Reads resolve keys through the catalog exactly as
// the RF3 reader does; a commit applies one lowered request atomically with
// the replicated state machine's compare semantics for every mutation kind
// the lowering emits, so a failed compare aborts the whole request.
type memoryInteractiveStore struct {
	catalog *CatalogHolder

	mu   sync.Mutex
	rows map[string][]byte // distribution \x00 relation \x00 key -> value

	commits     atomic.Int64
	aborts      atomic.Int64
	reads       atomic.Int64
	lastTargets atomic.Int64
	readErr     func(table string) error
	applyErr    func([]ReplicatedTransactionTarget) error
}

func memoryRowKey(dist string, relation replication.RelationID, key []byte) string {
	return fmt.Sprintf("%s\x00%d\x00%s", dist, relation, key)
}

func (store *memoryInteractiveStore) ReadKey(ctx context.Context, key []byte) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	table, ordered, ok := decodeInteractiveKey(key)
	if !ok {
		return nil, false, fmt.Errorf("invalid key %q", key)
	}
	if store.readErr != nil {
		if err := store.readErr(table); err != nil {
			return nil, false, err
		}
	}
	snapshot := store.catalog.Current()
	var scratch [replication.MaxMutationKeyBytes + 16]byte
	resolved, ok := snapshot.ResolveReplicatedTableKey([]byte(table), ordered, scratch[:0], nil)
	if !ok {
		return nil, false, fmt.Errorf("key of %s does not resolve", table)
	}
	store.reads.Add(1)
	store.mu.Lock()
	defer store.mu.Unlock()
	value, found := store.rows[memoryRowKey(string(resolved.Route.Distribution), resolved.Profile.Relation, ordered)]
	if !found {
		return nil, false, nil
	}
	return bytes.Clone(value), true, nil
}

func (store *memoryInteractiveStore) ScanTableKeys(ctx context.Context, table string) ([][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if store.readErr != nil {
		if err := store.readErr(table); err != nil {
			return nil, err
		}
	}
	snapshot := store.catalog.Current()
	placement, _, _, ok := snapshot.plannerTableFor(table)
	if !ok {
		return nil, fmt.Errorf("table %s is not placed", table)
	}
	var relation replication.RelationID
	for _, profile := range snapshot.replicatedTableProfiles() {
		if profile.Table == table {
			relation = profile.Relation
		}
	}
	prefix := memoryRowKey(string(placement.Distribution), relation, nil)
	store.mu.Lock()
	defer store.mu.Unlock()
	var keys [][]byte
	for rowKey := range store.rows {
		if strings.HasPrefix(rowKey, prefix) {
			keys = append(keys, interactiveKey(table, []byte(rowKey[len(prefix):])))
		}
	}
	return keys, nil
}

func memoryCompareMatches(current []byte, found bool, mutation replication.Mutation) bool {
	return found && uint64(len(current)) == mutation.ExpectedValueLength &&
		replication.Digest(sha256.Sum256(current)) == mutation.ExpectedValueDigest
}

// apply commits one lowered request all-or-nothing.
func (store *memoryInteractiveStore) apply(_ context.Context, targets []ReplicatedTransactionTarget) error {
	if store.applyErr != nil {
		if err := store.applyErr(targets); err != nil {
			return err
		}
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	type write struct {
		key    string
		value  []byte
		delete bool
	}
	var writes []write
	for _, target := range targets {
		for _, batch := range target.Batches {
			for _, mutation := range batch.Mutations {
				key := memoryRowKey(string(target.Route.Distribution), batch.Relation, mutation.Key)
				current, found := store.rows[key]
				ok := true
				// The refusal code the shard reports for a failed mutation:
				// a present key under PutAbsent and a unique-index entry
				// another row owns are data refusals; a failed compare is a
				// concurrency conflict.
				code := replicatedstate.ResultIndexConflict
				switch mutation.Kind {
				case replication.MutationPutAbsent:
					ok = !found
					code = replicatedstate.ResultKeyExists
					writes = append(writes, write{key: key, value: mutation.Value})
				case replication.MutationPutAbsentOrEqual:
					ok = !found || bytes.Equal(current, mutation.Value)
					code = replicatedstate.ResultUniqueIndexViolation
					writes = append(writes, write{key: key, value: mutation.Value})
				case replication.MutationPutDigestEqual:
					ok = memoryCompareMatches(current, found, mutation)
					writes = append(writes, write{key: key, value: mutation.Value})
				case replication.MutationDeleteDigestEqual:
					ok = memoryCompareMatches(current, found, mutation)
					writes = append(writes, write{key: key, delete: true})
				case replication.MutationCheckDigestEqual:
					ok = memoryCompareMatches(current, found, mutation)
				case replication.MutationCheckAbsent:
					ok = !found
				default:
					return fmt.Errorf("memory store: unexpected mutation kind %d", mutation.Kind)
				}
				if !ok {
					store.aborts.Add(1)
					return durableSQLAborted(code)
				}
			}
		}
	}
	for _, w := range writes {
		if w.delete {
			delete(store.rows, w.key)
		} else {
			store.rows[w.key] = bytes.Clone(w.value)
		}
	}
	store.commits.Add(1)
	store.lastTargets.Store(int64(len(targets)))
	return nil
}

// relationRows returns the stored rows of one relation of one distribution,
// by key.
func (store *memoryInteractiveStore) relationRows(dist string, relation replication.RelationID) map[string]string {
	prefix := memoryRowKey(dist, relation, nil)
	store.mu.Lock()
	defer store.mu.Unlock()
	out := make(map[string]string)
	for key, value := range store.rows {
		if strings.HasPrefix(key, prefix) {
			out[key[len(prefix):]] = string(value)
		}
	}
	return out
}

func (store *memoryInteractiveStore) rowCount() int {
	store.mu.Lock()
	defer store.mu.Unlock()
	return len(store.rows)
}

func newMemoryInteractiveCommitter(t testing.TB, executor *Executor) (*InteractiveCommitter, *memoryInteractiveStore) {
	t.Helper()
	store := &memoryInteractiveStore{catalog: executor.catalog, rows: make(map[string][]byte)}
	if _, ok := executor.profiles[interactiveCommitClass]; !ok {
		t.Fatal("executor has no profile for interactive commits")
	}
	return &InteractiveCommitter{
		planner: executor, reader: store, tenant: []byte("interactive-memory-test"),
		apply: store.apply,
	}, store
}

// interactiveMemoryHarness serves PostgreSQL on a catalog whose rows live in
// a memoryInteractiveStore. Every statement, autocommit included, runs in an
// interactive transaction (the backend has no autocommit Write path).
type interactiveMemoryHarness struct {
	executor  *Executor
	committer *InteractiveCommitter
	store     *memoryInteractiveStore
	server    *pgwire.Server
}

func newInteractiveMemoryHarness(t *testing.T, executor *Executor) *interactiveMemoryHarness {
	t.Helper()
	committer, store := newMemoryInteractiveCommitter(t, executor)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	server, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: executor,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return authority, nil
			},
			DistributedTxn: committer,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return &interactiveMemoryHarness{executor: executor, committer: committer, store: store, server: server}
}

// shardKeys returns count primary keys of table that route to shard, in order.
func shardKeys(t testing.TB, snapshot *Snapshot, table, shard, prefix string, count int) []string {
	t.Helper()
	var keys []string
	var scratch [replication.MaxMutationKeyBytes + 16]byte
	for i := 0; i < 100000 && len(keys) < count; i++ {
		candidate := fmt.Sprintf("%s%04d", prefix, i)
		key, err := interactiveScalarKey(table, distribution.NewString(candidate))
		if err != nil {
			t.Fatal(err)
		}
		_, ordered, _ := decodeInteractiveKey(key)
		resolved, ok := snapshot.ResolveReplicatedTableKey([]byte(table), ordered, scratch[:0], nil)
		if !ok {
			t.Fatalf("key %s of %s does not resolve", candidate, table)
		}
		if string(resolved.Route.Shard) == shard {
			keys = append(keys, candidate)
		}
	}
	if len(keys) != count {
		t.Fatalf("found %d keys of %s on shard %s, want %d", len(keys), table, shard, count)
	}
	sort.Strings(keys)
	return keys
}
