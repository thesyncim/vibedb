package columnbatch

import "testing"

func TestResetWorkspaceBounds(t *testing.T) {
	b := Batch{Cols: []Column{{Name: "id"}, {Name: "hidden", Arena: make([]byte, 128)}}, Sel: []uint16{0}, HasSel: true}
	b.Cols = b.Cols[:1]
	b.ResetWorkspace(256, false)
	if cap(b.Cols) != 2 || b.Sel != nil || b.HasSel {
		t.Fatal("unexpected reset")
	}
	for _, col := range b.Cols[:2] {
		if col.Name != "" {
			t.Fatal("borrowed name retained")
		}
	}
	b.Cols[:2][1].Name = "owned"
	b.ResetWorkspace(256, true)
	if b.Cols[:2][1].Name != "owned" {
		t.Fatal("owned name discarded")
	}
	b.ResetWorkspace(130, true)
	if b.Cols != nil {
		t.Fatal("oversized hidden column retained")
	}
}
