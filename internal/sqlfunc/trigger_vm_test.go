package sqlfunc

import "testing"

func TestTriggerVMCompiler(t *testing.T) {
	tr, err := CompileTrigger(`DECLARE amount INTEGER:=NEW.amount-OLD.amount;
 BEGIN FOR i IN 1..3 LOOP INSERT INTO audit(id, n, label) VALUES(i,amount,'NEW.amount'); END LOOP; RETURN NULL; END;`)
	if err != nil {
		t.Fatal(err)
	}
	if tr.VM == nil || len(tr.VM.Inserts) != 1 || !tr.UsesOld || len(tr.Columns) != 2 || len(tr.VM.Inserts[0].Order) != 2 || tr.VM.Inserts[0].Text != "INSERT INTO audit(id, n, label) VALUES(?,?,'NEW.amount')" {
		t.Fatalf("compiled %+v", tr)
	}
	for _, body := range []string{
		"DECLARE k INTEGER; BEGIN OLD.x := 1; RETURN NEW; END;",
		"DECLARE k INTEGER; BEGIN OLD.x = 1; RETURN NEW; END;",
		"DECLARE k INTEGER; BEGIN NEW.x = 1; RETURN NEW; END;",
		"DECLARE k INTEGER; BEGIN NEW.x := 1; NEW.y := 2; RETURN NEW; END;",
		"DECLARE k INTEGER; BEGIN NEW.x := $1; RETURN NEW; END;",
		"DECLARE k INTEGER; BEGIN NEW.x := 3; INSERT INTO audit(id) VALUES(NEW.id); RETURN NEW; END;",
		"DECLARE k INTEGER; BEGIN UPDATE audit SET n=0; RETURN NEW; END;",
		"DECLARE __vdb_image_0 INTEGER; BEGIN NEW.x := 1; RETURN NEW; END;",
	} {
		if _, err := CompileTrigger(body); err == nil {
			t.Fatalf("accepted %q", body)
		}
	}
}

func TestTriggerVMOuterException(t *testing.T) {
	tr, err := CompileTrigger(`BEGIN INSERT INTO audit(id) VALUES(NEW.id); RETURN NULL;
 EXCEPTION WHEN unique_violation THEN INSERT INTO alt(id) VALUES(NEW.id); RETURN NULL; END;`)
	if err != nil {
		t.Fatal(err)
	}
	if !tr.ReturnNull || tr.VM == nil || len(tr.VM.Inserts) != 2 {
		t.Fatalf("compiled %+v", tr)
	}
}
