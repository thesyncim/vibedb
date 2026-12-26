package gatewayruntime

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/promotionbatch"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/snapshot"
	"github.com/thesyncim/vibedb/store/durable"
)

// runPrivateTail runs before opening any public listener. Only the supervisor
// can request a cut, and only the retained journal defines what to write.
func (r *Runtime) runPrivateTail() error {
	cfg := r.config
	ctx, err := serviceauthz.WithAuthority(r.ctx, cfg.InternalAuthority)
	if err != nil {
		return err
	}
	var changes snapshot.JournalChanges
	defer changes.Close()
	ack := cfg.PromotionAck
	if ack == nil {
		return errors.New("missing promotion pipe")
	}
	defer ack.Close()
	var peer promotionbatch.Peer
	defer peer.Close()
	// A replacement may replay part of a cut. Absolute puts/deletes converge
	// even across a lost ACK. Use a fresh lane to avoid reusing earlier sequences.
	tenant := []byte(cfg.PromotionJob)
	digest := sha256.Sum256(tenant)
	var window promotionbatch.Window
	var targets []gateway.ReplicatedTransactionTarget
	var timed []bool                        // per target: its rows carry statement times
	var layouts []*durable.TypedTupleSchema // per target: how its table stores binary rows
	var index bytemap.Table[uint32]
	job, err := dbimage.ReadJob(cfg.PromotionRoot)
	if err != nil || !job.RaftTail || job.ID != cfg.PromotionJob || job.Phase != "prepared" || len(job.Images) == 0 {
		return errors.Join(err, errors.New("invalid promotion job"))
	}
	index.Reserve(len(job.Images))
	snap := r.holder.Current()
	for _, profile := range snap.ReplicatedTableProfiles() {
		image, yes := job.Images[profile.Table]
		if !yes {
			continue
		}
		placement, ok := snap.Placement(profile.Table)
		if !ok {
			return errors.New("missing promotion placement")
		}
		spec, ok := snap.Spec(placement.Distribution)
		if !ok {
			return errors.New("missing promotion distribution")
		}
		manifest, ok := snap.Manifest(placement.Distribution)
		if !ok || manifest.ShardCount() != 1 {
			return errors.New("invalid promotion shard count")
		}
		shard, ok := manifest.ShardMetadataAt(0)
		if !ok {
			return errors.New("missing promotion shard")
		}
		route, ok := snap.ResolveReplicatedRoute(placement.Distribution, shard.ID, nil)
		if !ok {
			return errors.New("missing promotion route")
		}
		file := filepath.Base(image.Path) + ".rjournal"
		if index.HasString(file) {
			return errors.New("duplicate promotion route")
		}
		index.PutString(file, uint32(len(targets)))
		timed = append(timed, snap.TableReadsClock(profile.Table))
		layouts = append(layouts, snap.TableRowSchema(profile.Table))
		bits := spec.EffectiveBucketBits()
		targets = append(targets, gateway.ReplicatedTransactionTarget{
			Route: route, BucketBits: bits,
			IntentScopes: []distributedtxn.IntentScope{{Start: 0, End: 1 << bits}},
			Batches:      []replication.RelationMutationBatch{{Relation: profile.Relation}},
		})
	}
	if len(targets) != len(job.Images) {
		return errors.New("incomplete promotion routes")
	}
	makeWorker := func() func(uint32, []storeio.RecoveryBatchEntry) error {
		var seq uint64
		var lane requestledger.IssuerLane
		rand.Read(lane[:])
		key := requestledger.RequestKey{Scope: requestledger.ScopeAuthenticated, TenantDigest: digest, Principal: requestledger.PrincipalID(digest[:16]), IssuerEpoch: 1, IssuerLane: lane}
		var mutations []replication.Mutation
		var documents []byte
		return func(id uint32, rows []storeio.RecoveryBatchEntry) error {
			target := targets[id]
			var times *hlc.StatementTimes
			if timed[id] {
				now := time.Now().UnixMicro()
				at := hlc.NewStatementTimes(now, now, now)
				times = &at
			}
			for len(rows) > 0 {
				n := min(len(rows), replicatedstate.MaxDistinctMutations)
				size := 0
				mutations, documents = mutations[:0], documents[:0]
				for i, row := range rows[:n] {
					// The journal holds rows as the local table stored them.
					// Replicated mutations carry JSON.
					if durable.IsTypedTuple(row.Value) {
						start := len(documents)
						var err error
						if documents, err = durable.AppendRowDocument(documents, layouts[id], row.Value); err != nil {
							return err
						}
						row.Value = documents[start:len(documents):len(documents)]
					}
					size += len(row.Key) + len(row.Value)
					if i > 0 && size > 64<<10 {
						n = i
						break
					}
					m := replication.Mutation{Key: row.Key, Value: row.Value, Kind: replication.MutationPut, Times: times}
					if row.Kind == storeio.RecoveryRecordKindDelete {
						m.Kind, m.Times = replication.MutationDelete, nil
					} else if row.Kind != storeio.RecoveryRecordKindPut {
						return storeio.ErrJournalGap
					}
					mutations = append(mutations, m)
				}
				target.Batches[0].Mutations = mutations
				sum, err := replication.TransactionMutationDigest(target.Batches)
				if err != nil {
					return err
				}
				var result gateway.ReplicatedDirectMutationResult
				for {
					seq++
					key.IssuerSequence = seq
					// The begin prefix is stamped fresh for each sequence, which
					// is issued exactly once; the lane and sequence fill the rest.
					gateway.StampNewRequestID(&key.Request)
					binary.LittleEndian.PutUint64(key.Request[8:], seq)
					result, err = r.replicated.DirectMutate(ctx, gateway.ReplicatedDirectMutation{Key: key, Tenant: tenant, RequestDigest: replication.Digest(sum), Target: target})
					// A begin below the group's reclaim floor is refused; the
					// stamp clock has absorbed that floor, so the batch is issued
					// again under the next sequence. Reapplying the batch in
					// place is harmless: it replays the same journal rows before
					// any later batch.
					if result.ResultCode != replicatedstate.ResultTransactionReclaimed || ctx.Err() != nil {
						break
					}
				}
				clear(mutations)
				if err != nil || !result.Committed || result.ResultCode != replicatedstate.ResultApplied {
					return errors.Join(fmt.Errorf("promotion group %v result %d", target.Route.Group.GroupID, result.ResultCode), err)
				}
				rows = rows[n:]
			}
			return nil
		}
	}
	apply := makeWorker()
	var second func(uint32, []storeio.RecoveryBatchEntry) error
	if len(targets) > 1 {
		second = makeWorker()
	}
	visit := func(name string, rows []storeio.RecoveryBatchEntry) error {
		id, ok := index.GetString(name)
		if !ok {
			return fmt.Errorf("unknown promotion table %s", name)
		}
		return window.Add(id, rows, apply)
	}
	close(cfg.Prepared)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-cfg.Activation:
			return ctx.Err()
		case <-cfg.PromotionAdvance:
			job, err := dbimage.ReadJob(cfg.PromotionRoot)
			if err != nil || !job.RaftTail || job.ID != cfg.PromotionJob || job.Phase != "prepared" || job.Pending == "" {
				return errors.Join(err, errors.New("invalid promotion cut"))
			}
			base := job.CaughtUp
			if base == "" {
				base = job.Online
			}
			from, err := snapshot.ParsePosition(base)
			if err != nil {
				return err
			}
			to, err := snapshot.ParsePosition(job.Pending)
			if err != nil {
				return err
			}
			if err = changes.VisitCheckpoint(filepath.Join(filepath.Dir(job.Root), "mirror"), from, to, &job.JournalCheckpoint, visit); err != nil {
				return err
			}
			if err = peer.Flush(&window, apply, second); err != nil {
				return err
			}
			if _, err = ack.Write(job.JournalCheckpoint[:]); err != nil {
				return err
			}
		}
	}
}
