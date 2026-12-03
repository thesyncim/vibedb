package routegate

import (
	"bytes"
	"testing"
)

func TestDurableHeadPinRestoreRoundTripAndCorruption(t *testing.T) {
	machine, ok := NewMachine(7, 16)
	if !ok {
		t.Fatal("NewMachine")
	}
	identity := testIdentity(31)
	binding := testBinding(67)
	pin := PinRecord{Identity: identity, Binding: binding, Epoch: 7, State: PinHeld}
	seedPins(t, machine, pin)
	head, err := AppendHead(make([]byte, 0, HeadBytes), machine.Status())
	if err != nil || len(head) != HeadBytes {
		t.Fatalf("AppendHead = %d, %v", len(head), err)
	}
	status, err := OpenHead(head)
	if err != nil || status != machine.Status() {
		t.Fatalf("OpenHead = %+v, %v", status, err)
	}
	stored, err := AppendStoredPin(make([]byte, 0, StoredPinBytes), pin)
	if err != nil || len(stored) != StoredPinBytes {
		t.Fatalf("AppendStoredPin = %d, %v", len(stored), err)
	}
	opened, err := OpenStoredPin(identity, stored)
	if err != nil || opened != pin {
		t.Fatalf("OpenStoredPin = %+v, %v", opened, err)
	}
	restored, err := RestoreMachine(status, 16, []PinRecord{opened})
	if err != nil || restored.Status() != machine.Status() {
		t.Fatalf("RestoreMachine = %+v, %v", restored, err)
	}
	if restoredPins := restored.Records(nil); len(restoredPins) != 1 || restoredPins[0] != pin {
		t.Fatalf("restored pins = %+v", restoredPins)
	}

	for name, raw := range map[string][]byte{
		"head-checksum": append(bytes.Clone(head[:HeadBytes-1]), head[HeadBytes-1]^1),
		"pin-checksum":  append(bytes.Clone(stored[:StoredPinBytes-1]), stored[StoredPinBytes-1]^1),
	} {
		t.Run(name, func(t *testing.T) {
			if name == "head-checksum" {
				if _, err := OpenHead(raw); err == nil {
					t.Fatal("accepted corrupt head")
				}
				return
			}
			if _, err := OpenStoredPin(identity, raw); err == nil {
				t.Fatal("accepted corrupt pin")
			}
		})
	}
	if _, err := RestoreMachine(status, 16, []PinRecord{opened, opened}); err == nil {
		t.Fatal("accepted duplicate restored pin")
	}
}

func TestDurableCodecsAreAllocationFreeWithCallerStorage(t *testing.T) {
	machine, _ := NewMachine(1, 8)
	identity, binding := testIdentity(9), testBinding(17)
	pin := PinRecord{Identity: identity, Binding: binding, Epoch: 1, State: PinHeld}
	seedPins(t, machine, pin)
	var head [HeadBytes]byte
	var stored [StoredPinBytes]byte
	if allocs := testing.AllocsPerRun(1000, func() {
		encoded, err := AppendHead(head[:0], machine.Status())
		if err != nil {
			panic(err)
		}
		if _, err = OpenHead(encoded); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("head allocs = %v", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		encoded, err := AppendStoredPin(stored[:0], pin)
		if err != nil {
			panic(err)
		}
		if _, err = OpenStoredPin(identity, encoded); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("pin allocs = %v", allocs)
	}
}

func FuzzDurableCodecsRejectNoncanonicalBytes(f *testing.F) {
	machine, _ := NewMachine(1, 8)
	identity, binding := testIdentity(21), testBinding(33)
	pin := PinRecord{Identity: identity, Binding: binding, Epoch: 1, State: PinHeld}
	seedPins(f, machine, pin)
	head, _ := AppendHead(nil, machine.Status())
	stored, _ := AppendStoredPin(nil, pin)
	f.Add(head)
	f.Add(stored)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, raw []byte) {
		if status, err := OpenHead(raw); err == nil {
			reencoded, encodeErr := AppendHead(nil, status)
			if encodeErr != nil || !bytes.Equal(reencoded, raw) {
				t.Fatalf("noncanonical head accepted")
			}
		}
		if record, err := OpenStoredPin(identity, raw); err == nil {
			reencoded, encodeErr := AppendStoredPin(nil, record)
			if encodeErr != nil || !bytes.Equal(reencoded, raw) {
				t.Fatalf("noncanonical pin accepted")
			}
		}
	})
}
