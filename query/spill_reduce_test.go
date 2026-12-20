package query

import (
	"testing"
)

func TestSpillReductionCarriesSingleton(t *testing.T) {
	for _, kind := range []string{"rows", "groups"} {
		t.Run(kind, func(t *testing.T) {
			m := newSpillManager(t.TempDir(), nil, nil, 0, nil, -1, nil)
			defer m.cleanup()
			p := new(plan)
			var input [maxSpillFanIn + 1]spillRun
			for i := range input {
				var err error
				if kind == "rows" {
					input[i], err = m.writeRows(p, nil)
				} else {
					input[i], err = m.writeGroups(nil)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			last := input[maxSpillFanIn]
			var got []spillRun
			var err error
			if kind == "rows" {
				got, err = m.reduceRowRuns(p, input[:])
			} else {
				got, err = m.reduceGroupRuns(input[:])
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 2 || &got[0] != &input[0] || got[1] != last || len(m.files) != 2 || m.live != got[0].size+last.size {
				t.Fatal(got, len(m.files), m.live)
			}
			for _, r := range input[2:] {
				if r != (spillRun{}) {
					t.Fatal("retained consumed run")
				}
			}
			for _, r := range got {
				if err := m.remove(r); err != nil {
					t.Fatal(err)
				}
			}
			if len(m.files) != 0 || m.live != 0 {
				t.Fatal("unreleased spill")
			}
		})
	}
}

// Measure only the reduction bookkeeping, excluding file I/O and codecs.
func BenchmarkSpillReductionMetadata(b *testing.B) {
	m := spillManager{removeFile: func(string) error { return nil }}
	const n = maxSpillFanIn*maxSpillFanIn + 1
	input := make([]spillRun, n)
	merge := func(batch []spillRun) (spillRun, error) {
		return spillRun{size: batch[0].size * int64(len(batch))}, nil
	}
	b.ReportAllocs()
	for b.Loop() {
		for i := range input {
			input[i].size = 1
		}
		got, err := m.reduceRuns(input, merge)
		if err != nil || len(got) != 2 || got[0].size != n-1 || got[1].size != 1 {
			b.Fatal(got, err)
		}
	}
}
