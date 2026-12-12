package routegate

import "testing"

func BenchmarkNewMachineEmpty(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		m, ok := NewMachine(1, 16)
		if !ok || m == nil {
			b.Fatal("NewMachine")
		}
	}
}

func BenchmarkOpenSnapshotEmpty(b *testing.B) {
	m, _ := NewMachine(1, 16)
	raw, err := AppendSnapshot(nil, m, nil)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		restored, err := OpenSnapshot(raw, 16)
		if err != nil || restored == nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMachinePreviewDrain(b *testing.B) {
	m, _ := NewMachine(1, 16)
	cmd := testCommand(OperationBeginExclusive, 1, 9)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out := m.Preview(cmd)
		if out.Reason != ReasonDrainAcquired {
			b.Fatal(out)
		}
	}
}
