package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
)

func assertManifestCreationCorruptionRejected(
	t *testing.T, fixture machineFixture, id distributedtxn.ID, coordinator []byte, pages [][]byte,
) {
	t.Helper()
	controlKey, _ := TransactionControlStorageKey(distributedtxn.ReplicatedRoleCoordinator, id)
	controlRaw, found, err := fixture.system.Collection.AppendRaw(nil, controlKey[:])
	if err != nil || !found {
		t.Fatalf("read control: found=%t err=%v", found, err)
	}
	control, err := OpenTransactionControl(controlRaw)
	if err != nil {
		t.Fatal(err)
	}
	for name, digest := range map[string]distributedtxn.Digest{
		"coordinator-only-digest":   sha256.Sum256(coordinator),
		"arbitrary-creation-digest": transactionCodecDigest(99),
	} {
		altered := control.TransactionControl
		altered.PayloadDigest = digest
		encoded, err := AppendTransactionControl(nil, altered)
		if err != nil {
			t.Fatal(err)
		}
		t.Run(name, func(t *testing.T) {
			assertManifestRowCorruptionRejected(t, fixture, controlKey[:], encoded)
		})
	}
	initialPages := min(len(pages), distributedtxn.MaxManifestSegmentsPerCommand)
	if initialPages != len(pages) || initialPages > 1 {
		wrongPrefix := len(pages)
		if initialPages == len(pages) {
			wrongPrefix--
		}
		altered := control.TransactionControl
		altered.PayloadDigest = sha256.Sum256(appendManifestPageBytes(bytes.Clone(coordinator), pages[:wrongPrefix]))
		encoded, err := AppendTransactionControl(nil, altered)
		if err != nil {
			t.Fatal(err)
		}
		t.Run("wrong-initial-prefix-count", func(t *testing.T) {
			assertManifestRowCorruptionRejected(t, fixture, controlKey[:], encoded)
		})
	}
	t.Run("creation-seed", func(t *testing.T) {
		altered := control.TransactionControl
		altered.MutationDigest[0] ^= 1
		encoded, err := AppendTransactionControl(nil, altered)
		if err != nil {
			t.Fatal(err)
		}
		assertManifestRowCorruptionRejected(t, fixture, controlKey[:], encoded)
	})
	t.Run("canonical-coordinator-substitution", func(t *testing.T) {
		record, err := distributedtxn.OpenManifestCoordinator(coordinator)
		if err != nil {
			t.Fatal(err)
		}
		record.RecoveryDeadline++
		altered, err := distributedtxn.AppendManifestCoordinator(nil, record)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := AppendTransactionCoordinatorPayload(nil, id, distributedtxn.ReplicatedPayloadManifestCoordinator, altered)
		if err != nil {
			t.Fatal(err)
		}
		key, _ := TransactionCoordinatorPayloadStorageKey(id)
		assertManifestRowCorruptionRejected(t, fixture, key[:], encoded)
	})
	t.Run("canonical-first-page-substitution", func(t *testing.T) {
		page, err := distributedtxn.OpenManifestSegment(pages[0],
			make([]distributedtxn.TransactionTargetRef, distributedtxn.MaxManifestPageTargets),
			make([]byte, distributedtxn.MaxManifestPageTargets*distributedtxn.MaxShardIdentityBytes*2))
		if err != nil {
			t.Fatal(err)
		}
		page.Targets[0].MutationDigest[0] ^= 0x80
		var encoded []byte
		builder, err := distributedtxn.NewManifestBuilder(make([]byte, distributedtxn.ManifestSegmentBytes),
			func(segment distributedtxn.ManifestSegment) error {
				var encodeErr error
				encoded, encodeErr = AppendTransactionManifestPage(nil, id, segment)
				return encodeErr
			})
		if err != nil {
			t.Fatal(err)
		}
		for _, target := range page.Targets {
			if err := builder.Append(target); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := builder.Seal(); err != nil {
			t.Fatal(err)
		}
		key, _ := TransactionManifestPageStorageKey(id, 0)
		assertManifestRowCorruptionRejected(t, fixture, key[:], encoded)
	})
}

func assertManifestRowCorruptionRejected(t *testing.T, fixture machineFixture, key, altered []byte) {
	t.Helper()
	original, found, err := fixture.system.Collection.AppendRaw(nil, key)
	if err != nil || !found || len(original) != len(altered) {
		t.Fatalf("substitution must preserve accounting: found=%t bytes=%d/%d err=%v", found, len(original), len(altered), err)
	}
	if _, err := fixture.system.Collection.Put(key, altered); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := fixture.system.Collection.Put(key, original); err != nil {
			t.Error(err)
		}
	})
	if _, err := Open(fixture.binding, fixture.bootstrap, fixture.system,
		UserCollection{Name: "docs", Target: fixture.user}, fixture.log, fixture.machine.options); !errors.Is(err, ErrTransactionStateCorrupt) {
		t.Fatalf("corrupt manifest creation reopened: %v", err)
	}
}
