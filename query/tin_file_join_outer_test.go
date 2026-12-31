package query

import "testing"

func TestSortFileTinJoinedSemanticR2(t *testing.T) {
	p := &plan{
		order: []planOrder{{dir: Asc, sem: semanticInterval}},
	}
	res := &Result{
		RowCount: 3,
		Columns: []ResultColumn{{
			Cells: []Cell{
				{kind: TypeString, text: "2 days"},
				{kind: TypeString, text: "23 hours"},
				{kind: TypeString, text: "1 day"},
			},
		}},
	}
	in := &fileTinJoinInner{
		orderKeys: []scalar{
			{kind: kindString, sval: "2 days"},
			{kind: kindString, sval: "23 hours"},
			{kind: kindString, sval: "1 day"},
		},
	}
	if err := res.sortFileTinJoined(p, in, nil); err != nil {
		t.Fatal(err)
	}
	want := []string{"23 hours", "1 day", "2 days"}
	for i, w := range want {
		if got := res.Columns[0].Cells[i].text; got != w {
			t.Fatalf("row %d = %q, want %q", i, got, w)
		}
	}
}
