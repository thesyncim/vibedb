package raftservice_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
	"github.com/thesyncim/vibedb/shardservice"
)

// txnHistoryApply is one transaction entry a group applied: the entry that
// prepared a participant (a stage-prepare or a coordinator begin that
// prepared the group's own participant), or the one that published it (an
// apply-release or a single-target direct apply, which is also its prepare).
type txnHistoryApply struct {
	Group       int
	Transaction distributedtxn.ID
	Index       uint64
	Prepare     bool
	Publish     bool
}

// txnHistoryDrain is one schema change on one group: the entry that began
// its drain and the entry that released it. The schema generation changes
// between the two, once the drain is active.
type txnHistoryDrain struct {
	Begin, Release uint64
}

// txnHistoryGenerationCheck checks that every participant published its
// rows under the schema generation it prepared under: no participant
// prepared while a drain of its group was pending or active, and none that
// prepared before a drain's release published after it.
func txnHistoryGenerationCheck(applies []txnHistoryApply, drains [][]txnHistoryDrain) []string {
	type participant struct {
		group       int
		transaction distributedtxn.ID
	}
	prepared := make(map[participant]uint64)
	published := make(map[participant]uint64)
	for _, apply := range applies {
		key := participant{apply.Group, apply.Transaction}
		if apply.Prepare {
			if index, ok := prepared[key]; !ok || apply.Index < index {
				prepared[key] = apply.Index
			}
		}
		if apply.Publish {
			published[key] = max(published[key], apply.Index)
			if index, ok := prepared[key]; !ok || apply.Index < index {
				prepared[key] = apply.Index
			}
		}
	}
	var violations []string
	keys := make([]participant, 0, len(prepared))
	for key := range prepared {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b participant) int { return int(prepared[a]) - int(prepared[b]) })
	for _, key := range keys {
		p := prepared[key]
		q, publishedOK := published[key]
		for _, drain := range drains[key.group] {
			if drain.Begin < p && p < drain.Release {
				violations = append(violations, fmt.Sprintf(
					"group %d transaction %x prepared at %d while the drain %d..%d was pending or active",
					key.group, key.transaction[:4], p, drain.Begin, drain.Release))
			}
			if publishedOK && p < drain.Release && drain.Release < q {
				violations = append(violations, fmt.Sprintf(
					"group %d transaction %x prepared at %d and published at %d, across the schema change released at %d",
					key.group, key.transaction[:4], p, q, drain.Release))
			}
		}
	}
	return violations
}

func (client *multiGroupRequestLedgerRF3RoundTripper) recordTransactionApply(group int, command, completionBytes []byte) {
	outer, err := replication.OpenCommand(command)
	if err != nil || outer.Kind() != replication.CommandTransaction {
		return
	}
	control, err := distributedtxn.OpenReplicatedCommand(outer.TransactionBytes())
	completion, completionErr := replication.OpenCompletion(completionBytes)
	if err != nil || completionErr != nil || completion.ResultCode != replicatedstate.ResultApplied {
		return
	}
	apply := txnHistoryApply{Group: group, Transaction: control.ID, Index: completion.AppliedSequence}
	switch control.Operation {
	case distributedtxn.ReplicatedStagePrepareTarget, distributedtxn.ReplicatedBeginPrepareCoordinator,
		distributedtxn.ReplicatedBeginPrepareManifestCoordinator:
		apply.Prepare = true
	case distributedtxn.ReplicatedApplyReleaseTarget, distributedtxn.ReplicatedApplySingleTarget:
		apply.Publish = true
	default:
		return
	}
	client.mu.Lock()
	client.applies = append(client.applies, apply)
	client.mu.Unlock()
}

func (client *multiGroupRequestLedgerRF3RoundTripper) transactionApplies() []txnHistoryApply {
	client.mu.Lock()
	defer client.mu.Unlock()
	return slices.Clone(client.applies)
}

// releaseDrain proposes the release of the drain beginDrain began with tag
// and returns the index of its entry.
func (fixture intentConflictRF3) releaseDrain(t testing.TB, ctx context.Context, group int, tag byte, sequence uint64, epoch uint64) uint64 {
	t.Helper()
	cluster := fixture.cluster
	status := fixture.routeGate(t, ctx, group)
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
	gate, err := routegate.AppendCommand(nil, routegate.Command{
		Operation: routegate.OperationReleaseExclusive, Epoch: status.Epoch,
		Identity: routegate.Identity(sha256.Sum256([]byte{'d', 'r', 'a', 'i', 'n', tag})),
		Binding:  routegate.Binding(sha256.Sum256([]byte{'c', 'a', 't', 'a', 'l', 'o', 'g', tag})),
	})
	if err != nil {
		t.Fatal(err)
	}
	release := rf3Command(cluster.groups[group].bases[leader], replication.CommandRouteGate, epoch, sequence, nil)
	release.AuthorityClass, release.ClientID, release.RouteGate = replication.CommandAuthorityTopology, replication.ID128{0xd7, tag}, gate
	release.Fingerprint = sha256.Sum256(append([]byte("route-gate/release/"), gate...))
	result, err := cluster.submit(ctx, group, leader, appendRF3Command(t, release), multiGroupRF3NoFault)
	if err != nil {
		t.Fatalf("group %d release drain: %v", group, err)
	}
	completion, err := replication.OpenCompletion(result.Completion)
	if err != nil || completion.ResultCode != replicatedstate.ResultRouteGate {
		t.Fatalf("group %d release drain completion=%+v err=%v", group, completion, err)
	}
	return completion.AppliedSequence
}

// TestRF3MultiGroupTransactionHistoryAcrossSchemaChanges runs concurrent
// two-group and single-group writes on real RF3 owners while a schema
// changer repeatedly drains both data groups, waits for the drains to be
// active, and releases them; the schema generation of a group changes
// between its drain's activation and its release, which is where a real
// schema change installs its transition. Writes take no route-gate pin. The
// generation checker then requires every participant to publish under the
// generation it prepared under, every write to be committed on both groups
// or on neither, and no request to stay open.
func TestRF3MultiGroupTransactionHistoryAcrossSchemaChanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	fixture := newIntentConflictRF3(t, ctx)
	const clients, writes, changes = 3, 6, 4
	type write struct {
		id, single string
		pair       [2]string
		committed  bool
	}
	var mu sync.Mutex
	var done []write
	var drains [multiGroupRF3Groups][]txnHistoryDrain
	var wg sync.WaitGroup
	start := make(chan struct{})
	lane := byte(0x40)
	for client := 0; client < clients; client++ {
		keys := make([]byte, writes)
		for index := range keys {
			keys[index] = lane
			fixture.openLane(t, ctx, fixture.requestKey(lane, 1))
			lane++
		}
		wg.Add(1)
		go func(client int) {
			defer wg.Done()
			<-start
			for index, laneByte := range keys {
				key := fixture.requestKey(laneByte, 1)
				id := fmt.Sprintf("gen-%d-%d", client, index)
				outcome := write{id: id, pair: [2]string{id + "-a", id + "-b"}}
				var err error
				for attempt := 0; attempt < 16; attempt++ {
					if index%3 == 2 {
						outcome.single = id + "-s"
						_, err = fixture.gateway.sql.Execute(fixture.callerContext(t, ctx, key), key, fixture.tenant, []gateway.Query{{
							SQL: `INSERT INTO orders_a VALUES (?)`, Class: gateway.ClassInteractive,
							Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"` + outcome.single + `","group":0}`)},
						}})
					} else {
						_, err = fixture.insertBoth(t, ctx, key, outcome.pair[0], outcome.pair[1])
					}
					if err == nil || errors.Is(err, gateway.ErrDurableSQLAborted) || ctx.Err() != nil {
						break
					}
				}
				if err != nil && !errors.Is(err, gateway.ErrDurableSQLAborted) {
					t.Errorf("client %d write %d: %v", client, index, err)
				}
				outcome.committed = err == nil
				mu.Lock()
				done = append(done, outcome)
				mu.Unlock()
			}
		}(client)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for change := 0; change < changes; change++ {
			var begun [multiGroupRF3Groups]uint64
			var epochs [multiGroupRF3Groups]uint64
			for group := 0; group < multiGroupRF3Groups; group++ {
				tag := byte(0x80 + change*multiGroupRF3Groups + group)
				begun[group], epochs[group] = fixture.beginDrainAt(t, ctx, group, tag)
			}
			for group := 0; group < multiGroupRF3Groups; group++ {
				for fixture.routeGate(t, ctx, group).Drain.State != routegate.DrainActive {
					if ctx.Err() != nil {
						t.Errorf("change %d: group %d drain never activated", change, group)
						return
					}
				}
			}
			for group := 0; group < multiGroupRF3Groups; group++ {
				tag := byte(0x80 + change*multiGroupRF3Groups + group)
				released := fixture.releaseDrain(t, ctx, group, tag, 3, epochs[group])
				mu.Lock()
				drains[group] = append(drains[group], txnHistoryDrain{Begin: begun[group], Release: released})
				mu.Unlock()
			}
		}
	}()
	close(start)
	wg.Wait()
	if t.Failed() {
		return
	}
	committed := 0
	for _, outcome := range done {
		if outcome.single != "" {
			if _, found := fixture.pointIntent(t, ctx, 0, outcome.single); found != outcome.committed {
				t.Errorf("single-group write %s committed=%v row found=%v", outcome.id, outcome.committed, found)
			}
		} else {
			for group, row := range outcome.pair {
				if intent, found := fixture.pointIntent(t, ctx, group, row); intent || found != outcome.committed {
					t.Errorf("write %s committed=%v: group %d intent=%v found=%v", outcome.id, outcome.committed, group, intent, found)
				}
			}
		}
		if outcome.committed {
			committed++
		}
	}
	if open := fixture.openRequests(t, ctx); len(open) != 0 {
		t.Errorf("open requests after the history=%+v", open)
	}
	applies := fixture.gateway.client.transactionApplies()
	if violations := txnHistoryGenerationCheck(applies, drains[:]); len(violations) != 0 {
		t.Errorf("generation violations:\n%s", violations)
	}
	t.Logf("%d of %d writes committed across %d schema changes; %d transaction entries checked",
		committed, len(done), changes, len(applies))
}
