package sqlfunc

import (
	"fmt"
	"strings"
)

// recordLayout is immutable after compilation. Only fields referenced in the
// program get slots. One layout may receive different row shapes on each FETCH.
type recordLayout struct {
	fields []recordField
}
type recordField struct {
	name        string
	slot, stage uint32
}

const missingRecordField ValueKind = 255

func (c *compiler) ensureRecordField(b localBinding, name string) recordField {
	r := b.record
	for _, f := range r.fields {
		if f.name == name {
			return f
		}
	}
	f := recordField{name: name, slot: c.allocLocal(), stage: c.allocLocal()}
	r.fields = append(r.fields, f)
	return f
}

func (c *compiler) loadRecordField(b localBinding, name string) {
	f := c.ensureRecordField(b, name)
	c.emit(opRecordLoad, f.slot, b.slot)
}

// StageRecord copies named result fields before closing the query. Commit is
// a separate VM instruction so a cardinality or close error leaves the previous
// record intact. An empty result still establishes the field names.
func (t IntoTargets) StageRecord(locals []Value, columns []string, found bool, get func(int) (Value, error)) error {
	for _, f := range t.record.fields {
		v := Value{Kind: missingRecordField}
		for i, name := range columns {
			if strings.EqualFold(name, f.name) {
				v = NullValue()
				if found {
					var err error
					v, err = get(i)
					if err != nil {
						return err
					}
				}
				break
			}
		}
		locals[f.stage] = v
	}
	return nil
}
func (t IntoTargets) IsRecord() bool { return t.record != nil }

func (c *compiler) emitRecordExpr(base, name string) error {
	b, ok := c.lookupLocal(base)
	if !ok || b.record == nil {
		return fmt.Errorf("%w: %q is not a record", ErrCompile, base)
	}
	c.loadRecordField(b, name)
	return nil
}
