package replicatedstate

// Second-round review probe: the same random entry stream applied entry by
// entry and through the batch lane must give identical state and rows.

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
)

type lifecycleRec struct{ entries []raftmodel.NormalApply }

func (rec *lifecycleRec) apply(r *executionSessionReclaim, wall int64, cmd []byte) {
	rec.entries = append(rec.entries, raftmodel.NormalApply{
		Meta: stampedMeta(r.index, absoluteStamp(wall, 0)), Data: cmd,
	})
	r.apply(wall, cmd)
}

func (rec *lifecycleRec) open(r *executionSessionReclaim, wall int64, client replication.ID128) {
	encoded := encodeCommand(r.t, sessionOpenFor(executionSessionPrototype(r.fixture.binding, client)))
	rec.apply(r, wall, encoded)
}

func TestExecutionSessionBatchLaneMatchesSingletonOnRandomStreams(t *testing.T) {
	seeds := 20
	if testing.Short() {
		seeds = 4
	}
	for seed := 0; seed < seeds; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(seed)*104729 + 7))
			single := newMinimumProfileBatchFixture(t)
			if _, err := single.machine.InstallSnapshot(single.bootstrap); err != nil {
				t.Fatal(err)
			}
			r := &executionSessionReclaim{t: t, index: 2, fixture: single.machineFixture}
			rec := &lifecycleRec{}
			clients := []replication.ID128{id128(0x11), id128(0x22), id128(0x33), id128(0x44), id128(0x55), id128(0x66)}
			var bindings [3]executionpin.Binding
			var pins [3]executionpin.PinID
			for i := range pins {
				bindings[i], pins[i] = r.lifecyclePin(byte(i + 1))
			}
			wall := int64(1_000)
			for step := 0; step < 160; step++ {
				switch rng.Intn(5) {
				case 0:
					wall += int64(executionpin.MaxLeaseTermNanos)/2 + rng.Int63n(int64(executionpin.MaxLeaseTermNanos))
				case 1:
					wall += ExecutionSessionLapse + rng.Int63n(ExecutionSessionLapse)
				default:
					wall += 1 + rng.Int63n(2_000)
				}
				c := clients[rng.Intn(len(clients))]
				pi := rng.Intn(len(pins))
				switch rng.Intn(9) {
				case 0, 1, 2: // open (several in a row exercise batched reclaim)
					if _, found := r.session(c); !found {
						rec.open(r, wall, c)
					}
				case 3, 4:
					for _, op := range []executionpin.Operation{
						executionpin.OperationAcquire, executionpin.OperationRenew, executionpin.OperationRecover,
					}[rng.Intn(3):] {
						if cmd, ok := r.lifecyclePinCommand(c, bindings[pi], pins[pi], op, wall, rng); ok {
							rec.apply(r, wall, cmd)
							break
						}
					}
				case 5:
					op := executionpin.OperationRelease
					if rng.Intn(2) == 0 {
						op = executionpin.OperationExpire
					}
					if cmd, ok := r.lifecyclePinCommand(c, bindings[pi], pins[pi], op, wall, rng); ok {
						rec.apply(r, wall, cmd)
					}
				case 6:
					if view, found := r.session(c); found && view.Status == SessionActive {
						base := executionSessionPrototype(r.fixture.binding, c)
						base.ClientEpoch, base.ClientSequence = view.ClientEpoch, view.HighSequence+1
						base.Fingerprint = lifecycleFingerprint("retire", view.ClientEpoch)
						rec.apply(r, wall, encodeCommand(t, sessionRetirement(base)))
					}
				case 7, 8:
					if view, found := r.session(c); found && view.Status == SessionRetired {
						base := executionSessionPrototype(r.fixture.binding, c)
						base.ClientEpoch, base.ClientSequence = view.ClientEpoch, view.HighSequence
						base.Fingerprint = lifecycleFingerprint("retire", view.ClientEpoch)
						rec.apply(r, wall, encodeCommand(t, sessionRelease(sessionRetirement(base))))
					}
				}
			}
			batched := newMinimumProfileBatchFixture(t)
			if _, err := batched.machine.InstallSnapshot(batched.bootstrap); err != nil {
				t.Fatal(err)
			}
			for i := range pins {
				lifecycleSeal(t, batched.machine, batched.binding, uint64(2+i), byte(i+1))
			}
			batchEntries, singles := 0, 0
			for done := 0; done < len(rec.entries); {
				rest := rec.entries[done:]
				n, _, err := batched.machine.ApplyNormalBatch(rest, make([][32]byte, len(rest)))
				if err != nil {
					t.Fatalf("batch lane at %d: %v", done, err)
				}
				if n == 0 {
					if _, err := batched.machine.ApplyNormal(rest[0].Meta, rest[0].Data); err != nil {
						t.Fatalf("fallback singleton at %d: %v", done, err)
					}
					n = 1
					singles++
				} else {
					batchEntries += n
				}
				done += n
			}
			if !equalState(single.machine.state, batched.machine.state) {
				t.Fatalf("states differ after %d entries (%d via batch lane, %d singles):\nsingle  %+v\nbatched %+v",
					len(rec.entries), batchEntries, singles, single.machine.state, batched.machine.state)
			}
			a, b := systemRowImage(t, single.machineFixture), systemRowImage(t, batched.machineFixture)
			if len(a) != len(b) {
				t.Fatalf("row counts %d vs %d", len(a), len(b))
			}
			for k, v := range a {
				if b[k] != v {
					t.Fatalf("row %x differs", k)
				}
			}
		})
	}
}
