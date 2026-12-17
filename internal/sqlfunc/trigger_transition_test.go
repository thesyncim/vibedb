package sqlfunc

import "testing"

func TestTriggerJoinCanonical(t *testing.T) {
	for _, tc := range []struct {
		query string
		old   bool
	}{
		{"before.id,before.n,after.n FROM added AS after INNER JOIN gone AS before ON after.id=before.id", false},
		{"id,gone.n,added.n FROM gone JOIN added USING(id)", true},
	} {
		tr, err := CompileTrigger("BEGIN INSERT INTO delta(id,prior,current_n) SELECT " + tc.query + "; RETURN NULL; END;")
		if err != nil {
			t.Fatal(err)
		}
		text := tr.BindTransition(tc.old)
		canonical, err := CompileTrigger(text)
		if err != nil {
			t.Fatal(text, err)
		}
		if canonical.Join == nil || canonical.Join.Key != "id" || canonical.Transition != "old" || canonical.Join.Right != "new" || canonical.BindTransition(true) != text {
			t.Fatal(text)
		}
		paired, err := CompileTrigger(canonical.TransitionValues(true))
		if err != nil || len(paired.OldColumns) != 3 || !paired.OldColumns[0] || !paired.OldColumns[1] || paired.OldColumns[2] {
			t.Fatal(paired, err)
		}
	}
}
