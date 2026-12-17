package sqlfunc

import "testing"

func TestTriggerContextBind(t *testing.T) {
	const body = "INSERT INTO audit(tg_name,b,c,d,e) VALUES ('TG_NAME',OLD.TG_NAME,tg_name,TG_OP,TG_LEVEL);"
	ctx := TriggerContext{Name: "o'brien", Statement: true}
	got, err := ctx.Bind(body)
	if err != nil || got != "INSERT INTO audit(tg_name,b,c,d,e) VALUES ('TG_NAME',OLD.TG_NAME,'o''brien',TG_OP,'STATEMENT');" {
		t.Fatalf("binding: %s (%v)", got, err)
	}
	ctx.Operation = "DELETE"
	got, err = ctx.Bind(got)
	if err != nil || got != "INSERT INTO audit(tg_name,b,c,d,e) VALUES ('TG_NAME',OLD.TG_NAME,'o''brien','DELETE','STATEMENT');" {
		t.Fatalf("event: %s (%v)", got, err)
	}
}
