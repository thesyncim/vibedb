package query

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func TestDocumentReusableTextSlot(t *testing.T) {
	var stmt DMLStatement
	param := sqlast.Operand{Kind: sqlast.OperandParam}
	var slot string
	args := []any{&slot}
	for _, doc := range []string{`{"beta":true}`, `{"beta":false}`, "null"} {
		slot = doc
		got, err := stmt.Document(param, args)
		if err != nil || string(got) != doc {
			t.Fatalf("Document(%q) = %q, %v", doc, got, err)
		}
	}
	args[0] = (*string)(nil)
	if _, err := stmt.Document(param, args); err == nil {
		t.Fatal("accepted SQL NULL as a document")
	}
}
