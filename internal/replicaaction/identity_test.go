package replicaaction

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
)

// The journaled identity of an action excludes every runtime observation: the
// replica's runtime incarnation, the leader's term for an ownership
// transition, and retirement locators. A controller retry of one operation
// after a restart, a term change, or a lost reply is therefore the same
// operation; only a change of durable identity is a conflict.

func TestOwnershipRetryIsTheSameOperationAcrossRuntimeChanges(t *testing.T) {
	for name, between := range map[string]func(*fakeOwner, Request){
		"leader restart": func(owner *fakeOwner, request Request) { owner.host(request, 30, 31) },
		"term change":    func(owner *fakeOwner, request Request) { owner.host(request, 29, 32) },
		"restart and term change": func(owner *fakeOwner, request Request) {
			owner.host(request, 30, 33)
		},
	} {
		t.Run(name, func(t *testing.T) {
			request := actionFixture(t, OwnershipTransition)
			owner := ownerFor(request)
			journal := &memoryJournal{records: make(map[[32]byte]Record)}
			service := testService(t, journal, owner)
			if _, err := service.Execute(t.Context(), request); !errors.Is(err, ErrOutcomeUnknown) {
				t.Fatalf("first attempt err=%v, want outcome unknown", err)
			}
			between(owner, request)
			owner.applyOnPropose = true
			record, err := service.Execute(t.Context(), request)
			if err != nil || record.State != Complete || record.Revision != 2 {
				t.Fatalf("retry=%+v err=%v", record, err)
			}
			if owner.proposals != 2 {
				t.Fatalf("proposals=%d, want 2", owner.proposals)
			}
			last := owner.fences[1]
			if last.NodeIncarnation != owner.identity.NodeIncarnation || last.Term != owner.term {
				t.Fatalf("retry proposed under incarnation=%d term=%d, live %d/%d",
					last.NodeIncarnation, last.Term, owner.identity.NodeIncarnation, owner.term)
			}
			stored, err := journal.ReadReplicaAction(t.Context(), request.Operation, request.Kind)
			if err != nil || !equalRequest(stored.Request, request) || stored.Request.Fence.NodeIncarnation != 0 ||
				stored.Request.Fence.Term != 0 {
				t.Fatalf("journal holds runtime fields: %+v err=%v", stored.Request.Fence, err)
			}
		})
	}
}

func TestOwnershipLostReplySettlesWithoutReproposal(t *testing.T) {
	request := actionFixture(t, OwnershipTransition)
	owner := ownerFor(request)
	owner.applyOnPropose = true
	journal := &memoryJournal{records: make(map[[32]byte]Record)}
	service := testService(t, journal, owner)
	if record, err := service.Execute(t.Context(), request); err != nil || record.State != Complete {
		t.Fatalf("first attempt=%+v err=%v", record, err)
	}
	// The reply is lost; the leader then restarts in a new term.
	owner.host(request, 30, 32)
	record, err := service.Execute(t.Context(), request)
	if err != nil || record.State != Complete || record.Revision != 2 || owner.proposals != 1 {
		t.Fatalf("retry=%+v proposals=%d err=%v", record, owner.proposals, err)
	}
}

func TestOwnershipRetryWithChangedIdentityConflicts(t *testing.T) {
	for name, mutate := range map[string]func(*testing.T, *Request){
		"foreign store":  func(_ *testing.T, request *Request) { request.Fence.StoreID[0]++ },
		"foreign member": func(_ *testing.T, request *Request) { request.Fence.MemberID++ },
		"changed step":   func(_ *testing.T, request *Request) { request.Step[1]++ },
		// The same move re-planned at another replica-set version: a new
		// command and command fence.
		"changed command": func(t *testing.T, request *Request) {
			replanned := actionFixtureAt(t, OwnershipTransition, 44)
			request.Fence.Command, request.Command = replanned.Fence.Command, replanned.Command
		},
	} {
		t.Run(name, func(t *testing.T) {
			request := actionFixture(t, OwnershipTransition)
			owner := ownerFor(request)
			journal := &memoryJournal{records: make(map[[32]byte]Record)}
			service := testService(t, journal, owner)
			if _, err := service.Execute(t.Context(), request); !errors.Is(err, ErrOutcomeUnknown) {
				t.Fatalf("first attempt err=%v", err)
			}
			changed := request
			changed.Command = append([]byte(nil), request.Command...)
			mutate(t, &changed)
			if _, err := service.Execute(t.Context(), changed); !errors.Is(err, ErrConflict) {
				t.Fatalf("changed identity err=%v, want conflict", err)
			}
			if owner.proposals != 1 {
				t.Fatalf("changed identity reached the owner: proposals=%d", owner.proposals)
			}
		})
	}
}

func TestOwnershipOnAForeignLocalReplicaIsRefusedBeforeProposal(t *testing.T) {
	request := actionFixture(t, OwnershipTransition)
	owner := ownerFor(request)
	foreign := request
	foreign.Fence.StoreID[0]++
	owner.host(foreign, 29, 31)
	service := testService(t, &memoryJournal{records: make(map[[32]byte]Record)}, owner)
	if _, err := service.Execute(t.Context(), request); !errors.Is(err, raftservice.ErrServingFence) {
		t.Fatalf("foreign local replica err=%v, want stale serving fence", err)
	}
	if owner.proposals != 0 {
		t.Fatalf("foreign local replica proposed %d times", owner.proposals)
	}
}

// retirementOwner hosts the source and records the fence every validation and
// close was bound to.
func retirementOwner(t *testing.T, request Request, validateErr *error) (*retirementBoundaryOwner, *[]raftservice.ServingFence, *int) {
	t.Helper()
	var fences []raftservice.ServingFence
	closes := 0
	owner := &retirementBoundaryOwner{}
	owner.validate = func(_ context.Context, retirement raftservice.ReplicaRetirementRequest) error {
		fences = append(fences, retirement.Fence)
		if retirement.Fence.NodeIncarnation != owner.identity.NodeIncarnation {
			return raftservice.ErrServingFence
		}
		return *validateErr
	}
	owner.retire = func(_ context.Context, retirement raftservice.ReplicaRetirementRequest) error {
		if owner.identity.NodeIncarnation == 0 {
			return multiraft.ErrGroupNotFound
		}
		if !retirement.Authorized || retirement.Fence.NodeIncarnation != owner.identity.NodeIncarnation {
			t.Fatalf("close fence=%+v authorized=%t live incarnation=%d", retirement.Fence,
				retirement.Authorized, owner.identity.NodeIncarnation)
		}
		closes++
		return nil
	}
	owner.host(request, 29, 31)
	return owner, &fences, &closes
}

func TestRetirementRetryIsTheSameOperationAcrossSourceRestarts(t *testing.T) {
	for name, between := range map[string]func(*fakeOwner, Request){
		"source restart":          func(owner *fakeOwner, request Request) { owner.host(request, 30, 31) },
		"source term change":      func(owner *fakeOwner, request Request) { owner.host(request, 29, 35) },
		"restart and term change": func(owner *fakeOwner, request Request) { owner.host(request, 31, 36) },
	} {
		t.Run(name, func(t *testing.T) {
			journal, err := OpenFileJournal(t.TempDir(), 1)
			if err != nil {
				t.Fatal(err)
			}
			defer journal.Close()
			request := retirementServiceRequest(t, "127.0.0.1:1234")
			busy := error(multiraft.ErrGroupBusy)
			owner, fences, closes := retirementOwner(t, request, &busy)
			service := testService(t, journal, owner)
			service.retirementProof = func(context.Context, Request) (raftservice.ReplicaRetirementProof, error) {
				return raftservice.ReplicaRetirementProof{}, nil
			}
			if _, err := service.Execute(t.Context(), request); !errors.Is(err, multiraft.ErrGroupBusy) {
				t.Fatalf("first attempt err=%v", err)
			}
			between(&owner.fakeOwner, request)
			busy = nil
			retry := retirementServiceRequest(t, "127.0.0.1:4321")
			record, err := service.Execute(t.Context(), retry)
			if err != nil || record.State != Complete || *closes != 1 {
				t.Fatalf("retry=%+v closes=%d err=%v", record, *closes, err)
			}
			if got := (*fences)[len(*fences)-1].NodeIncarnation; got != owner.identity.NodeIncarnation {
				t.Fatalf("retry validated incarnation %d, live %d", got, owner.identity.NodeIncarnation)
			}
		})
	}
}

func TestRetirementLostReplySettlesForAnUnhostedSource(t *testing.T) {
	for _, interrupted := range []bool{true, false} {
		t.Run(map[bool]string{true: "authorized", false: "complete"}[interrupted], func(t *testing.T) {
			journal, err := OpenFileJournal(t.TempDir(), 1)
			if err != nil {
				t.Fatal(err)
			}
			defer journal.Close()
			request := retirementServiceRequest(t, "127.0.0.1:1234")
			var ok error
			owner, fences, closes := retirementOwner(t, request, &ok)
			service := testService(t, journal, owner)
			service.retirementProof = func(context.Context, Request) (raftservice.ReplicaRetirementProof, error) {
				return raftservice.ReplicaRetirementProof{}, nil
			}
			fault := errors.New("source stopped before completion")
			service.retired = func(context.Context, Request) error {
				if interrupted {
					return fault
				}
				return nil
			}
			if _, err := service.Execute(t.Context(), request); interrupted != errors.Is(err, fault) ||
				!interrupted && err != nil {
				t.Fatalf("first attempt err=%v", err)
			}
			// The reply is lost and the source restarts without adopting the
			// retired group again.
			owner.identity = raftmember.RuntimeIdentity{}
			service.retired = func(context.Context, Request) error { return nil }
			record, err := service.Execute(t.Context(), request)
			if err != nil || record.State != Complete || record.Revision != 3 || len(*fences) != 1 || *closes != 1 {
				t.Fatalf("retry=%+v validations=%d closes=%d err=%v", record, len(*fences), *closes, err)
			}
		})
	}
}

func TestRetirementRetryWithChangedIdentityConflicts(t *testing.T) {
	for name, mutate := range map[string]func(*Request){
		"foreign store":   func(request *Request) { request.Fence.StoreID[0]++ },
		"changed step":    func(request *Request) { request.Step[1]++ },
		"changed term":    func(request *Request) { request.Fence.Term++ },
		"changed command": func(request *Request) { request.Fence.Command.OwnershipEpoch++ },
		"changed target":  func(request *Request) { request.TargetMember++ },
	} {
		t.Run(name, func(t *testing.T) {
			journal, err := OpenFileJournal(t.TempDir(), 1)
			if err != nil {
				t.Fatal(err)
			}
			defer journal.Close()
			request := retirementServiceRequest(t, "127.0.0.1:1234")
			busy := error(multiraft.ErrGroupBusy)
			owner, fences, _ := retirementOwner(t, request, &busy)
			service := testService(t, journal, owner)
			service.retirementProof = func(context.Context, Request) (raftservice.ReplicaRetirementProof, error) {
				return raftservice.ReplicaRetirementProof{}, nil
			}
			if _, err := service.Execute(t.Context(), request); !errors.Is(err, multiraft.ErrGroupBusy) {
				t.Fatalf("first attempt err=%v", err)
			}
			owner.host(request, 30, 31)
			changed := request
			mutate(&changed)
			if _, err := service.Execute(t.Context(), changed); !errors.Is(err, ErrConflict) {
				t.Fatalf("changed identity err=%v, want conflict", err)
			}
			if len(*fences) != 1 {
				t.Fatalf("changed identity reached the owner: validations=%d", len(*fences))
			}
		})
	}
}

func TestRetirementOnAForeignLocalReplicaIsRefusedBeforeValidation(t *testing.T) {
	journal, err := OpenFileJournal(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	request := retirementServiceRequest(t, "127.0.0.1:1234")
	var ok error
	owner, fences, closes := retirementOwner(t, request, &ok)
	foreign := request
	foreign.Fence.StoreID[0]++
	owner.host(foreign, 29, 31)
	service := testService(t, journal, owner)
	service.retirementProof = func(context.Context, Request) (raftservice.ReplicaRetirementProof, error) {
		t.Fatal("foreign local replica fetched a retirement proof")
		return raftservice.ReplicaRetirementProof{}, ErrControl
	}
	if _, err := service.Execute(t.Context(), request); !errors.Is(err, raftservice.ErrServingFence) {
		t.Fatalf("foreign local replica err=%v, want stale serving fence", err)
	}
	if len(*fences) != 0 || *closes != 0 {
		t.Fatalf("foreign local replica validations=%d closes=%d", len(*fences), *closes)
	}
	requireRetirementJournalState(t, journal, request, Running, 1)
}

func TestRequestRejectsRuntimeFieldsInIdentity(t *testing.T) {
	ownership := actionFixture(t, OwnershipTransition)
	retirement := actionFixture(t, SourceRetirement)
	for name, request := range map[string]Request{
		"ownership incarnation":  withFence(ownership, func(f *raftservice.ServingFence) { f.NodeIncarnation = 1 }),
		"ownership leader term":  withFence(ownership, func(f *raftservice.ServingFence) { f.Term = 1 }),
		"retirement incarnation": withFence(retirement, func(f *raftservice.ServingFence) { f.NodeIncarnation = 1 }),
		"retirement no term":     withFence(retirement, func(f *raftservice.ServingFence) { f.Term = 0 }),
	} {
		if _, err := AppendRequest(nil, request); !errors.Is(err, ErrControl) {
			t.Fatalf("%s encoded: %v", name, err)
		}
	}
}

func withFence(request Request, mutate func(*raftservice.ServingFence)) Request {
	mutate(&request.Fence)
	return request
}

// A conflict names the identity field that differs, so a stalled retry is
// diagnosable from the executing node's log alone.
func TestIdentityConflictNamesTheDifferingField(t *testing.T) {
	for field, mutate := range map[string]func(*Request){
		"step":          func(r *Request) { r.Step[1]++ },
		"store":         func(r *Request) { r.Fence.StoreID[0]++ },
		"command fence": func(r *Request) { r.Fence.Command.RelationManifestDigest[1]++ },
		"target member": func(r *Request) { r.TargetMember++ },
	} {
		t.Run(field, func(t *testing.T) {
			request := actionFixture(t, SourceRetirement)
			journal := &memoryJournal{records: make(map[[32]byte]Record)}
			owner := new(fakeOwner)
			service := testService(t, journal, owner)
			if _, err := service.Execute(t.Context(), request); !errors.Is(err, multiraft.ErrGroupNotFound) {
				t.Fatalf("first attempt err=%v", err)
			}
			changed := request
			mutate(&changed)
			_, err := service.Execute(t.Context(), changed)
			if !errors.Is(err, ErrConflict) || !strings.Contains(err.Error(), "request "+field+" differs") {
				t.Fatalf("conflict err=%v, want it to name %q", err, field)
			}
		})
	}
}
