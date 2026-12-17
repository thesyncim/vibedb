package driver

import (
	"fmt"
	"strconv"
)

// A protected trigger consumes the diagnostic synchronously. Keep formatted
// bytes separate from both the row scratch and the VM arena. If an error
// escapes the VM, detach the buffer even when rollback wrapped the error.
type triggerDiagnostic struct{ message []byte }

func (d *triggerDiagnostic) Error() string           { return string(d.message) }
func (d *triggerDiagnostic) Unwrap() error           { return ErrDuplicatePrimaryKey }
func (d *triggerDiagnostic) SQLMessageBytes() []byte { return d.message }

func (c *conn) duplicateKey(key string) error {
	f := c.triggerFrame
	if f == nil {
		return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, key)
	}
	if f.duplicate == nil {
		f.duplicate = new(triggerDiagnostic)
	}
	d := f.duplicate
	b := append(d.message[:0], ErrDuplicatePrimaryKey.Error()...)
	b = append(b, ':', ' ')
	d.message = strconv.AppendQuote(b, key)
	return d
}
