package sql

import (
	"errors"
	"strings"
	"testing"
)

func TestTypeModifiersAreRecorded(t *testing.T) {
	var p Parser
	for typ, want := range map[string]string{
		"VARCHAR": "", "VARCHAR(12)": "VARCHAR(12)", "character varying": "", "character varying(3)": "VARCHAR(3)",
		"CHAR": "BPCHAR(1)", "character(3)": "BPCHAR(3)", "bpchar": "", "TEXT": "",
		"NUMERIC": "NUMERIC", "numeric(5)": "NUMERIC(5,0)", "DECIMAL(5, 2)": "NUMERIC(5,2)", "numeric(3,-2)": "NUMERIC(3,-2)",
		"varchar(3)[]": "",
	} {
		var stmt Statement
		if err := p.ParseStatement(&stmt, "CREATE TABLE t (id INT PRIMARY KEY, v "+typ+")"); err != nil {
			t.Errorf("%s: %v", typ, err)
		} else if got := stmt.CreateTable.Columns[1].SQLType; got != want {
			t.Errorf("%s recorded as %q, want %q", typ, got, want)
		}
	}
	for typ, want := range map[string]string{
		"varchar(0)":        "length for type varchar must be at least 1",
		"char(99999999)":    "length for type char cannot exceed 10485760",
		"numeric(1001,2)":   "NUMERIC precision 1001 must be between 1 and 1000",
		"numeric(0)":        "NUMERIC precision 0 must be between 1 and 1000",
		"numeric(10,-1001)": "NUMERIC scale -1001 must be between -1000 and 1000",
	} {
		var stmt Statement
		err := p.ParseStatement(&stmt, "CREATE TABLE t (id INT PRIMARY KEY, v "+typ+")")
		var invalid *InvalidParameterError
		if !errors.As(err, &invalid) || !strings.Contains(invalid.Msg, want) {
			t.Errorf("%s: %v, want %q", typ, err, want)
		}
	}
}
