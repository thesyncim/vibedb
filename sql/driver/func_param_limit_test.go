package driver

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func TestCreateFunction100ParamsAndWideArray(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "funcs.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// 20-param function with an array parameter past slot 8 (position 15).
	params := make([]string, 20)
	args := make([]string, 20)
	for i := range 20 {
		if i == 14 {
			params[i] = fmt.Sprintf("a%d INTEGER[]", i)
			args[i] = "'[10,20]'"
		} else {
			params[i] = fmt.Sprintf("a%d INTEGER", i)
			args[i] = fmt.Sprintf("%d", i+1)
		}
	}
	ddl := fmt.Sprintf("CREATE FUNCTION fn20(%s) RETURNS INTEGER LANGUAGE sql AS $$ SELECT $1 + $10 + $20 $$", strings.Join(params, ", "))
	if _, err := db.Exec(ddl); err != nil {
		t.Fatalf("CREATE FUNCTION 20 params: %v", err)
	}
	var got int64
	if err := db.QueryRow("SELECT fn20(" + strings.Join(args, ", ") + ")").Scan(&got); err != nil {
		t.Fatalf("SELECT fn20: %v", err)
	}
	if got != 1+10+20 {
		t.Fatalf("fn20 = %d, want 31", got)
	}

	// 100-param function.
	p100 := make([]string, 100)
	a100 := make([]string, 100)
	for i := range 100 {
		p100[i] = fmt.Sprintf("p%d INTEGER", i)
		a100[i] = fmt.Sprintf("%d", i+1)
	}
	ddl100 := fmt.Sprintf("CREATE FUNCTION fn100(%s) RETURNS INTEGER LANGUAGE sql AS $$ SELECT $1 + $50 + $100 $$", strings.Join(p100, ", "))
	if _, err := db.Exec(ddl100); err != nil {
		t.Fatalf("CREATE FUNCTION 100 params: %v", err)
	}
	if err := db.QueryRow("SELECT fn100(" + strings.Join(a100, ", ") + ")").Scan(&got); err != nil {
		t.Fatalf("SELECT fn100: %v", err)
	}
	if got != 1+50+100 {
		t.Fatalf("fn100 = %d, want 151", got)
	}
}
