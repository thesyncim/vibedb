package sqlfunc

import (
	"errors"
	"strings"
	"testing"
)

func TestTriggerBlockBranches(t *testing.T) {
	p, err := CompileTrigger(`BEGIN
 IF OLD.name = 'THEN ; END IF' THEN
 INSERT INTO changes(id,n) VALUES (NEW.id,'then ;--');
 INSERT INTO changes_archive(id,n) VALUES (OLD.id,'else');
 ELSIF NEW.id IS NULL THEN RAISE EXCEPTION 'missing';
 ELSE RAISE EXCEPTION 'invalid';
 END IF;
 RETURN NULL;
 END;`)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Steps) != 8 || p.Steps[0].Jump != 4 || p.Steps[3].Jump != 8 || p.Steps[4].Jump != 7 || p.Steps[6].Jump != 8 || !p.UsesOld || !p.ReturnNull || p.Steps[2].Action.InsertTable != "changes_archive" {
		t.Fatalf("invalid flow %+v", p.Steps)
	}
}

func TestTriggerBlockInvalid(t *testing.T) {
	for _, body := range []string{
		"IF NEW.id=1 THEN END IF;",
		"IF NEW.id=1 THEN NEW.id:=2; ELSE END IF;",
		"IF NEW.id=1 THEN NEW.id:=2; ELSE NEW.id:=3;",
		"IF NEW.id=1 THEN NEW.id:=2; END IF; EXECUTE 'SELECT 1';",
		"NEW.id:=2; INSERT INTO audit(id) VALUES(NEW.id);",
		"NEW.id:=2; RAISE EXCEPTION 'invalid %';",
		"IF NEW.id=1 THEN NEW.id:=2; RETURN NEW; END IF;",
		strings.Repeat("IF NEW.id=1 THEN ", 66) + "NEW.id:=2;" + strings.Repeat("END IF;", 66),
	} {
		if _, err := CompileTrigger("BEGIN " + body + " RETURN NEW; END;"); !errors.Is(err, ErrCompile) {
			t.Fatalf("compiled %s: %v", body, err)
		}
	}
}
