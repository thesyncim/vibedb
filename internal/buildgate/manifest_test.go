package buildgate

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/buildgate/manifestgen"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

var buildgateAt1AEB86A = Profile{
	WireGrammar: GrammarID{0xb6, 0x92, 0x36, 0x3d, 0x9c, 0x0b, 0x49, 0x22, 0x9e, 0xb4, 0x35, 0xe5, 0x0d, 0xba, 0xb8, 0xdd},
	DiskGrammar: GrammarID{0x71, 0xe5, 0xf4, 0x45, 0xb2, 0x45, 0x4a, 0x66, 0x8e, 0x68, 0xd4, 0x47, 0x2e, 0x26, 0xe1, 0x49},
	Provided:    CapabilitySet{1 << CapabilityRaftTransport},
	Required:    CapabilitySet{1 << CapabilityRaftTransport},
}

// buildgateBeforeSQLParameterTypes freezes the immediately preceding grammar
// identities. Parameter-analysis metadata extends both shard SQL requests and
// the durable target mutation batch, so neither identity may silently
// remain compatible with a build that predates those fields.
var buildgateBeforeSQLParameterTypes = Profile{
	WireGrammar: GrammarID{0x5b, 0x58, 0x5a, 0x02, 0xd6, 0xc4, 0x83, 0x52, 0x31, 0xd8, 0x75, 0x9c, 0x62, 0x10, 0x36, 0xe2},
	DiskGrammar: GrammarID{0x2c, 0x3e, 0x04, 0xe1, 0xfb, 0xa7, 0xd8, 0xd9, 0xc6, 0x6a, 0x10, 0x03, 0x2c, 0xb3, 0xed, 0xb8},
	Provided: CapabilitySet{
		1<<CapabilityRaftTransport | 1<<CapabilityGatewayShardTransport,
	},
	Required: CapabilitySet{
		1<<CapabilityRaftTransport | 1<<CapabilityGatewayShardTransport,
	},
}

// buildgateBeforeMutationImagesAndPostimages freezes the grammar identities
// that accidentally remained current after mutation-image marker 0xe4 and the
// replicated postimage/prepare-conflict semantics were introduced.
var buildgateBeforeMutationImagesAndPostimages = Profile{
	WireGrammar: GrammarID{0x71, 0x13, 0xcc, 0xdb, 0xf9, 0xc2, 0xa3, 0xcd, 0xac, 0x3d, 0x57, 0x96, 0xb9, 0x64, 0x21, 0xdf},
	DiskGrammar: GrammarID{0xde, 0xce, 0x27, 0xa5, 0x8f, 0xe9, 0xf3, 0x8d, 0xb5, 0x14, 0xd1, 0x41, 0xba, 0x23, 0x6e, 0x34},
	Provided: CapabilitySet{
		1<<CapabilityRaftTransport | 1<<CapabilityGatewayShardTransport,
	},
	Required: CapabilitySet{
		1<<CapabilityRaftTransport | 1<<CapabilityGatewayShardTransport,
	},
}

// buildgateBeforePrimaryRankAffine freezes the disk identity immediately
// before the primary-stripe physical-rank grammar was admitted. The wire
// grammar is intentionally unchanged by that disk-only addition.
var buildgateBeforePrimaryRankAffineDisk = GrammarID{
	0x60, 0x33, 0x21, 0x03, 0x4f, 0x46, 0xef, 0x54,
	0xb8, 0xb1, 0xe5, 0xc8, 0xc0, 0x6e, 0x35, 0x0b,
}

// buildgateBeforeLinearizableFollowerReads freezes the wire identity
// immediately before the ReplicatedReadBarrier operation, its result kind and
// the ReadFollower policy with its applied-floor marker were admitted.
var buildgateBeforeLinearizableFollowerReadsWire = GrammarID{
	0x80, 0xb3, 0xe9, 0x29, 0x54, 0x2d, 0xde, 0xb0,
	0x22, 0xd7, 0x6d, 0xcb, 0xbe, 0xb9, 0x7f, 0xee,
}

// buildgateBeforeOverflowLZ4AndAdaptiveJournalDisk freezes the disk identity
// immediately before PageOverflow LZ4 compression (OverflowFlagLZ4 bit 0) and
// adaptive growable recovery journals (flag bit 2 + MaxCapacity/InitialCapacity)
// were admitted. The wire grammar is intentionally unchanged.
var buildgateBeforeOverflowLZ4AndAdaptiveJournalDisk = GrammarID{
	0x53, 0x83, 0x9f, 0x6b, 0x01, 0x07, 0x8c, 0xb9,
	0xba, 0xeb, 0x70, 0x26, 0x43, 0x06, 0x1b, 0x28,
}

func TestPreLinearizableFollowerReadWireGrammarIsRejected(t *testing.T) {
	current := CurrentProfile()
	if current.WireGrammar == buildgateBeforeLinearizableFollowerReadsWire {
		t.Fatal("current manifest retained the pre-follower-read wire grammar")
	}
	legacy := current
	legacy.WireGrammar = buildgateBeforeLinearizableFollowerReadsWire
	// A peer that cannot decode the barrier op or the ReadFollower floor must
	// be refused at the preface, before either side sends one.
	if _, err := CheckCompatibility(current, legacy); !errors.Is(err, ErrWireGrammar) {
		t.Fatalf("pre-follower-read/current peer compatibility = %v, want ErrWireGrammar", err)
	}
	if _, err := CheckCompatibility(legacy, current); !errors.Is(err, ErrWireGrammar) {
		t.Fatalf("current/pre-follower-read peer compatibility = %v, want ErrWireGrammar", err)
	}
}

// buildgateBeforeRowLocksWire freezes the wire identity immediately before the
// ReplicatedRowLock operation (Op-18), ReplicatedRowLockResult (Kind-19), and
// row-lock/deadlock refusals (22, 23) were admitted.
var buildgateBeforeRowLocksWire = GrammarID{
	0xbd, 0x61, 0xb4, 0xd6, 0xe5, 0x59, 0x37, 0x0c,
	0x8f, 0xaa, 0x75, 0xa8, 0x0a, 0x49, 0x91, 0x09,
}

func TestPreRowLocksWireGrammarIsRejected(t *testing.T) {
	current := CurrentProfile()
	if current.WireGrammar == buildgateBeforeRowLocksWire {
		t.Fatal("current manifest retained the pre-row-locks wire grammar")
	}
	legacy := current
	legacy.WireGrammar = buildgateBeforeRowLocksWire
	if _, err := CheckCompatibility(current, legacy); !errors.Is(err, ErrWireGrammar) {
		t.Fatalf("pre-row-locks/current peer compatibility = %v, want ErrWireGrammar", err)
	}
	if _, err := CheckCompatibility(legacy, current); !errors.Is(err, ErrWireGrammar) {
		t.Fatalf("current/pre-row-locks peer compatibility = %v, want ErrWireGrammar", err)
	}
}

// TestCurrentProfileDerivesFromManifestAndLedgerSemantics reads the manifest
// from disk, independently of the embedded copy, and proves the current
// identities are exactly its derivation under the live request-ledger
// semantics digest.
func TestCurrentProfileDerivesFromManifestAndLedgerSemantics(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("manifest", "current.txt"))
	if err != nil {
		t.Fatal(err)
	}
	wire, disk, err := manifestgen.Derive(raw, [32]byte(requestledger.SemanticsDigest()))
	if err != nil {
		t.Fatal(err)
	}
	current := CurrentProfile()
	if current.WireGrammar != GrammarID(wire) || current.DiskGrammar != GrammarID(disk) {
		t.Fatalf("current identities = %x/%x, manifest derives %x/%x",
			current.WireGrammar, current.DiskGrammar, wire, disk)
	}
	if !current.Valid() {
		t.Fatalf("current profile is invalid: %#v", current)
	}
	if !current.Required.Has(CapabilityRaftTransport) ||
		!current.Required.Has(CapabilityGatewayShardTransport) {
		t.Fatalf("current mandatory capabilities = %#v", current.Required)
	}
}

func TestPortableSidecarsRejectPreviousDiskGrammar(t *testing.T) {
	current := CurrentProfile()
	previous := current
	previous.DiskGrammar = GrammarID{0xa7, 0xa8, 0x38, 0x0d, 0x94, 0x18, 0xd4, 0xcc, 0x0b, 0xf4, 0x39, 0x95, 0x9e, 0x54, 0xb4, 0xc4}
	if _, err := CheckCompatibility(current, previous); !errors.Is(err, ErrDiskGrammar) {
		t.Fatalf("pre-portable peer admission = %v, want disk grammar mismatch", err)
	}
	gate, err := NewCurrentDiskGate(current)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gate.AuthorizeDiskAdoption(DiskIdentity{Grammar: previous.DiskGrammar, Required: previous.Required}); !errors.Is(err, ErrDiskGrammar) {
		t.Fatalf("pre-portable disk adoption = %v, want disk grammar mismatch", err)
	}
}

func TestPreRankAffineDiskGrammarIsRejected(t *testing.T) {
	current := CurrentProfile()

	if current.DiskGrammar == buildgateBeforePrimaryRankAffineDisk {
		t.Fatal("current manifest retained the pre-rank-affine disk grammar")
	}
	legacy := current
	legacy.DiskGrammar = buildgateBeforePrimaryRankAffineDisk
	if _, err := CheckCompatibility(current, legacy); !errors.Is(err, ErrDiskGrammar) {
		t.Fatalf("pre-rank-affine/current peer compatibility = %v, want ErrDiskGrammar", err)
	}
	gate, err := NewCurrentDiskGate(current)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gate.AuthorizeDiskAdoption(DiskIdentity{
		Grammar:  buildgateBeforePrimaryRankAffineDisk,
		Required: current.Required,
	}); !errors.Is(err, ErrDiskGrammar) {
		t.Fatalf("pre-rank-affine disk adoption = %v, want ErrDiskGrammar", err)
	}
}

func TestBuildAt1AEB86AIsIncompatibleWithCurrentBeforeWireOrDiskAdmission(t *testing.T) {
	current := CurrentProfile()
	if current.WireGrammar == buildgateAt1AEB86A.WireGrammar ||
		current.DiskGrammar == buildgateAt1AEB86A.DiskGrammar {
		t.Fatal("current manifest retained a pre-request-ledger grammar identity")
	}
	if _, err := CheckCompatibility(current, buildgateAt1AEB86A); !errors.Is(err, ErrWireGrammar) {
		t.Fatalf("old/current peer compatibility = %v, want ErrWireGrammar", err)
	}
	gate, err := NewCurrentDiskGate(current)
	if err != nil {
		t.Fatal(err)
	}
	legacyDisk := DiskIdentity{
		Grammar: buildgateAt1AEB86A.DiskGrammar, Required: buildgateAt1AEB86A.Required,
	}
	if _, err := gate.AuthorizeDiskAdoption(legacyDisk); !errors.Is(err, ErrDiskGrammar) {
		t.Fatalf("old/current disk compatibility = %v, want ErrDiskGrammar", err)
	}
}

func TestBuildBeforeSQLParameterTypesIsIncompatibleBeforeWireOrDiskAdmission(t *testing.T) {
	current := CurrentProfile()
	if current.WireGrammar == buildgateBeforeSQLParameterTypes.WireGrammar ||
		current.DiskGrammar == buildgateBeforeSQLParameterTypes.DiskGrammar {
		t.Fatal("current manifest retained the pre-parameter-metadata grammar identity")
	}
	if _, err := CheckCompatibility(current, buildgateBeforeSQLParameterTypes); !errors.Is(err, ErrWireGrammar) {
		t.Fatalf("pre-parameter-metadata/current peer compatibility = %v, want ErrWireGrammar", err)
	}
	gate, err := NewCurrentDiskGate(current)
	if err != nil {
		t.Fatal(err)
	}
	legacyDisk := DiskIdentity{
		Grammar:  buildgateBeforeSQLParameterTypes.DiskGrammar,
		Required: buildgateBeforeSQLParameterTypes.Required,
	}
	if _, err := gate.AuthorizeDiskAdoption(legacyDisk); !errors.Is(err, ErrDiskGrammar) {
		t.Fatalf("pre-parameter-metadata/current disk compatibility = %v, want ErrDiskGrammar", err)
	}
}

func TestBuildBeforeMutationImagesAndPostimagesIsIncompatibleBeforeAdmission(t *testing.T) {
	current := CurrentProfile()
	legacy := buildgateBeforeMutationImagesAndPostimages
	if current.WireGrammar == legacy.WireGrammar || current.DiskGrammar == legacy.DiskGrammar {
		t.Fatal("current manifest retained the pre-mutation-image/postimage grammar identity")
	}
	if _, err := CheckCompatibility(current, legacy); !errors.Is(err, ErrWireGrammar) {
		t.Fatalf("legacy/current peer compatibility = %v, want ErrWireGrammar", err)
	}
	gate, err := NewCurrentDiskGate(current)
	if err != nil {
		t.Fatal(err)
	}
	legacyDisk := DiskIdentity{Grammar: legacy.DiskGrammar, Required: legacy.Required}
	if _, err := gate.AuthorizeDiskAdoption(legacyDisk); !errors.Is(err, ErrDiskGrammar) {
		t.Fatalf("legacy/current disk compatibility = %v, want ErrDiskGrammar", err)
	}
}

func FuzzCanonicalManifestDerivation(f *testing.F) {
	raw, err := os.ReadFile(filepath.Join("manifest", "current.txt"))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(raw)
	f.Add([]byte(nil))
	semantics := [32]byte(requestledger.SemanticsDigest())
	f.Fuzz(func(t *testing.T, candidate []byte) {
		wire, disk, err := manifestgen.Derive(candidate, semantics)
		if err == nil && (wire == ([16]byte{}) || disk == ([16]byte{})) {
			t.Fatal("accepted manifest derived a zero identity")
		}
	})
}

func TestBeforeAtomicTerminalReleaseGrammarIsRejected(t *testing.T) {
	current := CurrentProfile()
	previous := current
	previous.WireGrammar = GrammarID{0x4c, 0x17, 0xf8, 0x6e, 0x78, 0x19, 0x93, 0x02, 0x41, 0x95, 0x88, 0x90, 0xe6, 0x68, 0xbc, 0x2d}
	previous.DiskGrammar = GrammarID{0x6e, 0x23, 0xb5, 0xc9, 0x2d, 0xf5, 0x70, 0x81, 0x55, 0x4f, 0x7d, 0x03, 0x01, 0xb3, 0x7a, 0x7b}
	if _, err := CheckCompatibility(current, previous); !errors.Is(err, ErrWireGrammar) {
		t.Fatalf("old release protocol accepted: %v", err)
	}
	gate, err := NewCurrentDiskGate(current)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gate.AuthorizeDiskAdoption(DiskIdentity{Grammar: previous.DiskGrammar, Required: previous.Required}); !errors.Is(err, ErrDiskGrammar) {
		t.Fatalf("old release state accepted: %v", err)
	}
}

func TestPreOverflowLZ4AndAdaptiveJournalDiskGrammarIsRejected(t *testing.T) {
	current := CurrentProfile()
	if current.DiskGrammar == buildgateBeforeOverflowLZ4AndAdaptiveJournalDisk {
		t.Fatal("current manifest retained the pre-overflow-LZ4/adaptive-journal disk grammar")
	}
	legacy := current
	legacy.DiskGrammar = buildgateBeforeOverflowLZ4AndAdaptiveJournalDisk
	if _, err := CheckCompatibility(current, legacy); !errors.Is(err, ErrDiskGrammar) {
		t.Fatalf("pre-overflow-LZ4/current peer compatibility = %v, want ErrDiskGrammar", err)
	}
	gate, err := NewCurrentDiskGate(current)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gate.AuthorizeDiskAdoption(DiskIdentity{
		Grammar:  buildgateBeforeOverflowLZ4AndAdaptiveJournalDisk,
		Required: current.Required,
	}); !errors.Is(err, ErrDiskGrammar) {
		t.Fatalf("pre-overflow-LZ4 disk adoption = %v, want ErrDiskGrammar", err)
	}
}

// buildgateBeforeCompositePKAndColumnar freezes the wire and disk identities
// immediately before composite PRIMARY KEY (arity 1..4) placement/wire frames
// and VCSB columnar primary-stripe storage were admitted.
var buildgateBeforeCompositePKAndColumnar = Profile{
	WireGrammar: GrammarID{
		0x67, 0x78, 0xc8, 0xaf, 0xa1, 0xfd, 0x28, 0x6d,
		0x60, 0x8d, 0x29, 0x44, 0xd9, 0x79, 0x76, 0xa1,
	},
	DiskGrammar: GrammarID{
		0x64, 0x7c, 0xcc, 0x17, 0xf0, 0x8b, 0xa6, 0x02,
		0x2d, 0x35, 0xea, 0xd1, 0x86, 0x67, 0x5c, 0xab,
	},
	Provided: CapabilitySet{
		1<<CapabilityRaftTransport | 1<<CapabilityGatewayShardTransport,
	},
	Required: CapabilitySet{
		1<<CapabilityRaftTransport | 1<<CapabilityGatewayShardTransport,
	},
}

func TestPreCompositePKAndColumnarGrammarIsRejected(t *testing.T) {
	current := CurrentProfile()
	legacy := buildgateBeforeCompositePKAndColumnar
	if current.WireGrammar == legacy.WireGrammar || current.DiskGrammar == legacy.DiskGrammar {
		t.Fatal("current manifest retained the pre-composite-pk/columnar grammar identity")
	}
	if _, err := CheckCompatibility(current, legacy); !errors.Is(err, ErrWireGrammar) {
		t.Fatalf("pre-composite-pk/current peer compatibility = %v, want ErrWireGrammar", err)
	}
	diskOnlyLegacy := current
	diskOnlyLegacy.DiskGrammar = legacy.DiskGrammar
	if _, err := CheckCompatibility(current, diskOnlyLegacy); !errors.Is(err, ErrDiskGrammar) {
		t.Fatalf("pre-composite-pk disk-only compatibility = %v, want ErrDiskGrammar", err)
	}
	gate, err := NewCurrentDiskGate(current)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gate.AuthorizeDiskAdoption(DiskIdentity{
		Grammar:  legacy.DiskGrammar,
		Required: legacy.Required,
	}); !errors.Is(err, ErrDiskGrammar) {
		t.Fatalf("pre-composite-pk disk adoption = %v, want ErrDiskGrammar", err)
	}
}
