package distributedtxn

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"testing"
)

func pagedTestCommand(operation ReplicatedOperation, index uint64) ReplicatedCommand {
	command := replicatedTestTarget()
	command.Operation = operation
	command.Page = TargetPage{Index: index, Paged: true}
	if index != 0 {
		command.ExpectedRevision = index
	}
	return command
}

// The page index is a full uint64: every index but the reserved ^0 round
// trips, so the wire never bounds how many pages a target stages.
func TestReplicatedPageIndexIsAFullUint64(t *testing.T) {
	scratch := make([]IntentScope, MaxIntentScopes)
	for _, index := range []uint64{1, math.MaxUint32, math.MaxUint32 + 1, math.MaxUint64 - 1} {
		command := pagedTestCommand(ReplicatedStagePrepareTargetPage, index)
		command.ExpectedRevision = 1
		encoded, err := AppendReplicatedCommand(nil, command)
		if err != nil {
			t.Fatalf("index %d: %v", index, err)
		}
		if err := ValidateReplicatedCommand(encoded); err != nil {
			t.Fatalf("index %d validation: %v", index, err)
		}
		view, err := OpenReplicatedCommandInto(encoded, scratch)
		if err != nil || !view.Page.Paged || view.Page.Index != index || len(view.Payload) != 0 {
			t.Fatalf("index %d round trip = %+v err=%v", index, view.Page, err)
		}
		reencoded, err := AppendReplicatedCommand(nil, view.Command())
		if err != nil || !bytes.Equal(reencoded, encoded) {
			t.Fatalf("index %d re-encode differs: %v", index, err)
		}
	}
	reserved := pagedTestCommand(ReplicatedStagePrepareTargetPage, math.MaxUint64)
	if _, err := AppendReplicatedCommand(nil, reserved); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("reserved index error = %v", err)
	}
}

func TestReplicatedPagedShapes(t *testing.T) {
	for name, command := range map[string]ReplicatedCommand{
		"final prepare at page 0": pagedTestCommand(ReplicatedStagePrepareTarget, 0),
		"page op unpaged": func() ReplicatedCommand {
			c := pagedTestCommand(ReplicatedStagePrepareTargetPage, 0)
			c.Page.Paged = false
			return c
		}(),
		"index on unpaged": func() ReplicatedCommand {
			c := replicatedTestTarget()
			c.Page.Index = 3
			return c
		}(),
	} {
		if _, err := AppendReplicatedCommand(nil, command); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s error = %v", name, err)
		}
	}
	// Unpaged commands keep their exact bytes: the page index adds nothing.
	unpaged, err := AppendReplicatedCommand(nil, replicatedTestTarget())
	if err != nil || unpaged[10] != 0 || len(unpaged) != replicatedCommandHeaderBytes+len(replicatedTestTarget().Target.IntentScopes)*8+4 {
		t.Fatalf("unpaged encoding changed: len=%d err=%v", len(unpaged), err)
	}
}

// Golden digests freeze the paged command grammar and the page chain.
func TestReplicatedPagedGolden(t *testing.T) {
	encoded, err := AppendReplicatedCommand(nil, pagedTestCommand(ReplicatedStagePrepareTargetPage, 7))
	if err != nil {
		t.Fatal(err)
	}
	commandDigest := sha256.Sum256(encoded)
	id := testID()
	chain := TargetPageChainSeed(id)
	for index := range uint64(3) {
		chain = AdvanceTargetPageChain(chain, index, Digest(sha256.Sum256([]byte{byte(index)})))
	}
	root := FinishTargetPageChain(chain, 3)
	for name, got := range map[string][]byte{
		"command": commandDigest[:], "root": root[:],
	} {
		want := pagedGolden[name]
		if hex.EncodeToString(got) != want {
			t.Fatalf("%s golden = %x, want %s; update only for an intentional grammar change", name, got, want)
		}
	}
}

var pagedGolden = map[string]string{
	"command": "b91dd33b18e6a35d338c05fa23c7ce1b40136b149c15265097b3b09a966b4fdf",
	"root":    "a3cc37b7c1cf047f3017cded1860a34aa2266fdecc6e220ee3ec1ab6df608a1c",
}
