package query

import (
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"testing"
)

func TestBorrowedByteParameter(t *testing.T) {
	var stmt Statement
	var join statementRelationJoin
	var dml DMLStatement
	op := sqlast.Operand{Kind: sqlast.OperandParam}
	var absent *[]byte
	if _, known, err := stmt.argument(absent); err != nil || known {
		t.Fatalf("NULL literal: %t %v", known, err)
	}
	if _, _, known, err := setSQLParameterInput(absent); err != nil || known {
		t.Fatalf("NULL set argument: %t %v", known, err)
	}
	if _, known, err := join.joinArgument(absent); err != nil || known {
		t.Fatalf("NULL join argument: %t %v", known, err)
	}
	if _, err := dml.Document(op, []any{absent}); err == nil {
		t.Fatal("bound a NULL document")
	}
	if c, ok := paramToExtAggCell(absent); !ok || !c.IsNull() {
		t.Fatal("expected NULL aggregate input")
	}
	frame := []byte("abc")
	v, ok, err := stmt.argument(&frame)
	if err != nil || !ok {
		t.Fatalf("literal: %t %v", ok, err)
	}
	if kind, text, known, err := setSQLParameterInput(&frame); err != nil || !known || kind != kindString || text != "abc" {
		t.Fatal("invalid set input")
	}
	if s, known, err := join.joinArgument(&frame); err != nil || !known || s.sval != "abc" {
		t.Fatal("invalid join argument")
	}
	if b, err := appendGoValueJSON(nil, &frame); err != nil || string(b) != `"abc"` {
		t.Fatalf("array element: %s %v", b, err)
	}
	copy(frame, "123")
	if got := *v.(*string); got != "abc" {
		t.Fatalf("compiled literal retained request bytes: %q", got)
	}
	if c, ok := paramToExtAggCell(&frame); !ok || c.String() != "123" {
		t.Fatal("invalid aggregate argument")
	}
	frame = append(frame[:0], "[1,2]"...)
	if vals, _, null, err := stmt.c.parseArrayParamValues(&frame); err != nil || null || len(vals) != 2 {
		t.Fatalf("array: %v %v", vals, err)
	}
	if doc, err := dml.Document(op, []any{&frame}); err != nil || string(doc) != "[1,2]" || cap(doc) != len(doc) {
		t.Fatalf("document: %s %v", doc, err)
	}
}
