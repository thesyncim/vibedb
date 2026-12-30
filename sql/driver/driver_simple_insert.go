package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// CheckNamedValue preserves exact query.Number decimal parameters. Returning
// the native exact-number type before database/sql's default converter sees it
// keeps it numeric. The remaining ordinary Go numeric/Valuer forms run through
// the standard converter here, avoiding an ErrSkip round trip per parameter.
func (c *conn) CheckNamedValue(value *sqldriver.NamedValue) error {
	if value.Name != "" {
		return errors.New("vibedb: named parameters are not supported; use '?'")
	}
	switch number := value.Value.(type) {
	case query.Number:
		return checkSQLParameterBytes(len(number))
	case vibejson.RawValue:
		raw, ok := flatInsertRawValueBytes(number)
		if !ok {
			return errors.New("vibedb: raw scalar parameters must be JSON numbers, objects, or arrays")
		}
		return checkSQLParameterBytes(len(raw))
	case float64:
		return checkFiniteFloatParam(number)
	case string:
		return checkSQLParameterBytes(len(number))
	case []byte:
		return checkSQLParameterBytes(len(number))
	case time.Time:
		value.Value = formatCanonicalTimestampUTC(number)
		return nil
	case nil, bool, int64:
		return nil
	default:
		return convertAndCheckNamedValue(value)
	}
}

func checkFiniteFloatParam(v float64) error {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return errors.New("vibedb: numeric parameters must be finite JSON numbers")
	}
	return nil
}

func convertAndCheckNamedValue(value *sqldriver.NamedValue) error {
	converted, err := sqldriver.DefaultParameterConverter.ConvertValue(value.Value)
	if err != nil {
		return err
	}
	switch v := converted.(type) {
	case float64:
		if err := checkFiniteFloatParam(v); err != nil {
			return err
		}
	case string:
		if err := checkSQLParameterBytes(len(v)); err != nil {
			return err
		}
	case []byte:
		if err := checkSQLParameterBytes(len(v)); err != nil {
			return err
		}
	case time.Time:
		converted = formatCanonicalTimestampUTC(v)
	}
	value.Value = converted
	return nil
}

func checkSQLParameterBytes(size int) error {
	if size <= maxSQLParameterBytes {
		return nil
	}
	return fmt.Errorf(
		"vibedb: SQL parameter is %d bytes, maximum is %d: %w",
		size, maxSQLParameterBytes, durable.ErrDocumentTooLarge,
	)
}

func sqlArgumentBytes(value any) int {
	switch value := value.(type) {
	case string:
		return len(value)
	case []byte:
		return len(value)
	case query.Number:
		return len(value)
	case time.Time:
		return len(time.RFC3339Nano)
	case vibejson.RawValue:
		return len(value.Bytes())
	case nil:
		return 4
	default:
		return 8
	}
}

func addSQLArgumentBytes(total *int, size int) error {
	if err := checkSQLParameterBytes(size); err != nil {
		return err
	}
	if size > maxSQLArgumentsBytes-*total {
		return fmt.Errorf(
			"%w: payload exceeds %d bytes",
			ErrArgumentsTooLarge, maxSQLArgumentsBytes,
		)
	}
	*total += size
	return nil
}

func checkSQLValues(values []sqldriver.Value) error {
	total := 0
	for _, value := range values {
		if err := addSQLArgumentBytes(&total, sqlArgumentBytes(value)); err != nil {
			return err
		}
	}
	return nil
}

func checkSQLNamedValues(values []sqldriver.NamedValue) error {
	total := 0
	for i := range values {
		if err := addSQLArgumentBytes(&total, sqlArgumentBytes(values[i].Value)); err != nil {
			return err
		}
	}
	return nil
}

func (c *conn) resetArgs(n int) []any {
	if cap(c.args) < n {
		c.args = make([]any, n)
	} else if len(c.args) > n {
		clear(c.args[n:])
	}
	c.args = c.args[:n]
	return c.args
}

func (c *conn) values(args []sqldriver.NamedValue) ([]any, error) {
	out := c.resetArgs(len(args))
	for i, arg := range args {
		if arg.Name != "" {
			clear(out)
			return nil, errors.New("vibedb: named parameters are not supported; use '?'")
		}
		if arg.Ordinal != i+1 {
			clear(out)
			return nil, errors.New(
				"vibedb: argument ordinals must be contiguous and ordered from one")
		}
		out[arg.Ordinal-1] = normalizeDriverParamValue(arg.Value)
	}
	return out, nil
}

func (c *conn) positionalValues(args []sqldriver.Value) []any {
	out := c.resetArgs(len(args))
	for i := range args {
		out[i] = normalizeDriverParamValue(args[i])
	}
	return out
}

func (c *conn) ExecContext(ctx context.Context, src string, args []sqldriver.NamedValue) (sqldriver.Result, error) {
	if len(args) == 0 && c.tx == nil && c.memory == nil {
		if res, ok, err := c.tryExecSimpleInsertLiteral(ctx, src); ok {
			return res, err
		}
	}
	s, err := c.PrepareContext(ctx, src)
	if err != nil {
		return nil, err
	}
	prepared := s.(*stmt)
	defer prepared.Close()
	return prepared.ExecContext(ctx, args)
}

func (c *conn) tryExecSimpleInsertLiteral(ctx context.Context, src string) (sqldriver.Result, bool, error) {
	var spec simpleInsertSpec
	if !parseSimpleInsertLiteral(src, &spec) {
		return nil, false, nil
	}
	if err := c.usable(ctx); err != nil {
		return nil, true, err
	}
	// A temporary table shadows the permanent table of the same name.
	if c.open || c.isTempName(spec.table) {
		return nil, false, nil
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, false, nil
	}
	d := c.db
	if d == nil {
		return nil, false, nil
	}
	for {
		if err := rlockContext(ctx, &d.mu); err != nil {
			return nil, true, err
		}
		if d.closed {
			d.mu.RUnlock()
			return nil, false, nil
		}
		if d.catalogNeedsSettleLocked() {
			d.mu.RUnlock()
			break
		}
		t := d.tables.get(spec.table)
		if t == nil || t.meta == nil {
			d.mu.RUnlock()
			return nil, false, nil
		}
		if c.activeRole != "" ||
			t.collection == nil ||
			!t.meta.tableCaps().Has(TableCapSimpleInsertEligible) ||
			d.stageHasDerivedIndexesLocked(spec.table) ||
			t.meta.Schema == nil ||
			spec.nCols != len(t.meta.Schema.Fields) {
			if res, handled, retry, derr := c.tryExecSimpleInsertWithGenRLock(ctx, d, t, &spec); retry {
				continue
			} else if handled {
				return res, true, derr
			}
			d.mu.RUnlock()
			break
		}
		if !matchSimpleInsertFields(t.meta.Schema.Fields, &spec) {
			d.mu.RUnlock()
			return nil, false, nil
		}
		// Encode canonical JSON object directly into reusable connection buffer.
		buf := appendSimpleInsertJSON(c.flatInsertBuf[:0], &spec)
		c.flatInsertBuf = buf
		limits, err := t.mutationLimits()
		if err != nil {
			d.mu.RUnlock()
			return nil, true, err
		}
		if len(buf) > limits.MaxDocumentBytes {
			d.mu.RUnlock()
			return nil, true, durable.ErrDocumentTooLarge
		}
		key, _, err := appendDocumentKey(c.insertKeyRaw[:0], buf, t.meta.PrimaryKey, t.primary, limits.MaxKeyBytes)
		if err != nil {
			d.mu.RUnlock()
			return nil, false, nil
		}
		c.insertKeyRaw = key
		d.claimTable(t)
		col := t.collection
		drainNow := false
		found, err := col.LatestContainsKey(key)
		if err == nil && found {
			err = fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, key)
		}
		if err == nil {
			_, err = col.Put(key, buf)
			if (err == nil || errors.Is(err, durable.ErrCommitOutcomeUnknown)) &&
				(len(t.conflicts.clock.Active) != 0 || t.conflicts.driverArmed) {
				drainNow = d.enqueuePendingConflict(t, key, nil, 0)
			}
		}
		ack := t.releaseTable()
		d.mu.RUnlock()
		if drainNow {
			d.mu.Lock()
			d.drainPendingConflictsLocked()
			d.mu.Unlock()
		}
		if ackErr := ack.Wait(); err == nil {
			err = ackErr
		}
		if err != nil {
			return nil, true, mapDurableUniqueConstraintError(err)
		}
		return affectedResult(1), true, nil
	}
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, true, err
	}
	locked := true
	defer func() {
		if locked {
			d.mu.Unlock()
		}
	}()
	d.drainPendingConflictsLocked()
	if d.closed {
		return nil, false, nil
	}
	if err := d.settleCatalogLocked(); err != nil {
		return nil, true, err
	}
	t := d.tables.get(spec.table)
	if t == nil || t.meta == nil {
		return nil, false, nil
	}
	if res, handled, derr := c.tryExecSimpleInsertWithGenLocked(ctx, d, t, &spec); handled {
		return res, true, derr
	}
	meta := t.meta
	epoch := d.layoutEpoch.Load()
	locked = false
	d.mu.Unlock()
	return c.execSimpleInsertTemplate(ctx, &spec, meta, epoch)
}

func matchSimpleInsertFields(fields []schemaFieldMeta, spec *simpleInsertSpec) bool {
	var seen [simpleInsertMaxCols]bool
	for fi := range fields {
		f := &fields[fi]
		if len(f.Path) < 2 || f.Path[0] != '/' {
			return false
		}
		colName := f.Path[1:]
		if strings.IndexByte(colName, '/') >= 0 || strings.IndexByte(colName, '"') >= 0 {
			return false
		}
		matched := -1
		for si := range spec.nCols {
			if spec.cols[si] == colName {
				matched = si
				break
			}
		}
		if matched < 0 || seen[matched] {
			return false
		}
		seen[matched] = true
		lit := &spec.values[matched]
		switch lit.kind {
		case simpleInsertLitInt:
			kind, _ := classifyTypedSQLType(f.SQLType)
			if f.SQLType != "" && kind != typedFloat8 && !strings.EqualFold(f.SQLType, "int") &&
				!strings.EqualFold(f.SQLType, "integer") &&
				!strings.EqualFold(f.SQLType, "bigint") &&
				!strings.EqualFold(f.SQLType, "smallint") {
				return false
			}
			if kind == typedFloat8 && !isPlainFloatInt(lit.i64) {
				return false
			}
		case simpleInsertLitText:
			if f.SQLType != "" && !strings.EqualFold(f.SQLType, "text") &&
				!strings.EqualFold(f.SQLType, "varchar") {
				return false
			}
			// Bail out if JSON escaping is required or text is invalid UTF-8.
			for k := 0; k < len(lit.text); k++ {
				b := lit.text[k]
				if b < 0x20 || b == '"' || b == '\\' || b >= 0x80 {
					return false
				}
			}
		default:
			return false
		}
	}
	return true
}

func appendSimpleInsertJSON(dst []byte, spec *simpleInsertSpec) []byte {
	dst = append(dst, '{')
	for si := range spec.nCols {
		if si > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, '"')
		dst = append(dst, spec.cols[si]...)
		dst = append(dst, '"', ':')
		lit := &spec.values[si]
		if lit.kind == simpleInsertLitInt {
			dst = strconv.AppendInt(dst, lit.i64, 10)
		} else {
			dst = append(dst, '"')
			dst = append(dst, lit.text...)
			dst = append(dst, '"')
		}
	}
	return append(dst, '}')
}
