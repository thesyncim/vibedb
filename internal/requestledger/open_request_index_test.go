package requestledger

import (
	"bytes"
	"encoding/hex"
	"testing"
)

func openRequestFixture() OpenRequest {
	return OpenRequest{
		Key: RequestKey{
			Scope: ScopeAuthenticated, Principal: PrincipalID{0x11}, Request: RequestID{0x22},
			TenantDigest: Digest{0x33}, IssuerEpoch: 4, IssuerSequence: 5, IssuerLane: IssuerLane{0x66},
		},
		RequestDigest: Digest{0x77}, Phase: PhaseSealed,
		Revision: 8, NextStepOrdinal: 9, PlanningLeaseExpiryIndex: 10, PinDigest: Digest{0x88},
	}
}

func TestOpenRequestPhaseSet(t *testing.T) {
	for phase := PhaseInvalid; phase <= PhaseAcked+1; phase++ {
		want := phase == PhasePlanning || phase == PhaseExpired || phase == PhaseSealed || phase == PhasePrepared
		if PhaseOpen(phase) != want {
			t.Fatalf("PhaseOpen(%d)=%v", phase, !want)
		}
	}
}

func TestOpenRequestEntryGoldenTruncationAndCorruption(t *testing.T) {
	entry := openRequestFixture()
	raw, err := AppendOpenRequest(nil, entry)
	if err != nil {
		t.Fatal(err)
	}
	const golden = "01" + // scope
		"11000000000000000000000000000000" + // principal
		"22000000000000000000000000000000" + // request
		"3300000000000000000000000000000000000000000000000000000000000000" + // tenant
		"0000000000000004" + "0000000000000005" + "6600000000000000" + // issuer
		"7700000000000000000000000000000000000000000000000000000000000000" + // request digest
		"03" + // phase
		"0000000000000008" + "0000000000000009" + "000000000000000a" + // revision, ordinal, expiry
		"8800000000000000000000000000000000000000000000000000000000000000" // pin digest
	if got := hex.EncodeToString(raw); got != golden || len(raw) != OpenRequestBytes {
		t.Fatalf("entry encoding=%s (%d bytes), want %s", got, len(raw), golden)
	}
	opened, err := OpenOpenRequest(raw)
	if err != nil || opened != entry {
		t.Fatalf("round trip=%+v err=%v", opened, err)
	}
	for length := 0; length < len(raw); length++ {
		if _, err := OpenOpenRequest(raw[:length]); err == nil {
			t.Fatalf("truncated entry of %d bytes accepted", length)
		}
	}
	if _, err := OpenOpenRequest(append(bytes.Clone(raw), 0)); err == nil {
		t.Fatal("trailing byte accepted")
	}
	for name, mutate := range map[string]func([]byte){
		"zero scope":          func(b []byte) { b[0] = 0 },
		"zero request digest": func(b []byte) { clear(b[RequestKeyBytes : RequestKeyBytes+32]) },
		"zero pin digest":     func(b []byte) { clear(b[OpenRequestBytes-32:]) },
		"terminal phase":      func(b []byte) { b[RequestKeyBytes+32] = byte(PhaseTerminal) },
		"acked phase":         func(b []byte) { b[RequestKeyBytes+32] = byte(PhaseAcked) },
		"invalid phase":       func(b []byte) { b[RequestKeyBytes+32] = byte(PhaseInvalid) },
		"zero revision":       func(b []byte) { clear(b[RequestKeyBytes+33 : RequestKeyBytes+41]) },
	} {
		corrupt := bytes.Clone(raw)
		mutate(corrupt)
		if _, err := OpenOpenRequest(corrupt); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	invalid := entry
	invalid.Phase = PhaseAcked
	if _, err := AppendOpenRequest(nil, invalid); err == nil {
		t.Fatal("encoded an entry for a closed head")
	}
}

func TestOpenRequestKeyGoldenOrderAndCorruption(t *testing.T) {
	key := openRequestFixture().Key
	raw, err := AppendOpenRequestKey(nil, key)
	if err != nil {
		t.Fatal(err)
	}
	home, err := Home(key)
	if err != nil {
		t.Fatal(err)
	}
	canonical, _ := AppendRequestKey(nil, key)
	want := append(append([]byte{0x46}, home[:]...), canonical...)
	if !bytes.Equal(raw, want) || len(raw) != OpenRequestKeyBytes {
		t.Fatalf("index key=%x, want prefix|home|key %x", raw, want)
	}
	openedHome, openedKey, err := OpenOpenRequestKey(raw)
	if err != nil || openedHome != home || openedKey != key {
		t.Fatalf("open=%x/%+v err=%v", openedHome, openedKey, err)
	}
	for length := 0; length < len(raw); length++ {
		if _, _, err := OpenOpenRequestKey(raw[:length]); err == nil {
			t.Fatalf("truncated key of %d bytes accepted", length)
		}
	}
	for name, at := range map[string]int{"prefix": 0, "home": 5, "key": 40} {
		corrupt := bytes.Clone(raw)
		corrupt[at] ^= 0x01
		if _, _, err := OpenOpenRequestKey(corrupt); err == nil {
			t.Fatalf("corrupt %s accepted", name)
		}
	}
	if !ValidOpenRequestValue([]byte{OpenRequestValueMarker}) || ValidOpenRequestValue(nil) ||
		ValidOpenRequestValue([]byte{0}) {
		t.Fatal("open-request value grammar")
	}
	// Index order is home first: comparing keys agrees with comparing rows.
	other := key
	other.Request[0] ^= 0xff
	otherRaw, _ := AppendOpenRequestKey(nil, other)
	order, err := CompareOpenRequestKeys(key, other)
	if err != nil || order != bytes.Compare(raw, otherRaw) || order == 0 {
		t.Fatalf("order=%d err=%v", order, err)
	}
	if _, err := CompareOpenRequestKeys(key, RequestKey{}); err == nil {
		t.Fatal("compared against an invalid key")
	}
}

// TestReservationResidentNowCountsAnInlinePlanOnce pins the exact resident
// bytes of an inline-plan head: its key, the encoded head (which carries the
// plan), and the open-request index row. AppendedPlanBytes also records the
// inline length but names no page row.
func TestReservationResidentNowCountsAnInlinePlanOnce(t *testing.T) {
	head, _, _ := testHead(t, false)
	if head.PlanPageCount != 0 || len(head.InlinePlan) == 0 || head.AppendedPlanBytes != uint64(len(head.InlinePlan)) {
		t.Fatalf("fixture is not an inline-plan head: %+v", head)
	}
	raw, err := AppendHead(nil, head)
	if err != nil {
		t.Fatal(err)
	}
	residentNow, _, err := Reservation(head)
	if want := uint64(FixedStorageKeyBytes+len(raw)) + OpenRequestResidentBytes; err != nil || residentNow != want {
		t.Fatalf("inline residentNow=%d err=%v, want %d", residentNow, err, want)
	}
}
