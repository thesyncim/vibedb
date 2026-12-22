package sql

import "testing"

func TestIsPointerAgreesWithAppendPointer(t *testing.T) {
	paths := []*PathExpr{
		nil,
		{Segments: []Segment{{Key: "id"}}},
		{Segments: []Segment{{Key: ""}}},
		{Segments: []Segment{{Key: "a/b~c"}}},
		{Segments: []Segment{{Key: "a"}, {IsIndex: true, Index: 12}, {Key: "b"}}},
		{Segments: []Segment{{Key: "a"}, {Key: "12"}}},
	}
	for _, p := range paths {
		for _, q := range paths {
			pointer := string(q.AppendPointer(nil))
			if got, want := p.IsPointer(pointer), string(p.AppendPointer(nil)) == pointer; got != want {
				t.Errorf("%q.IsPointer(%q) = %v", p.AppendPointer(nil), pointer, got)
			}
		}
		if p != nil && p.IsPointer(string(p.AppendPointer(nil))+"x") {
			t.Errorf("%q matched a longer pointer", p.AppendPointer(nil))
		}
	}
}
