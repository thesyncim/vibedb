package gateway

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/rowkey"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// EncodeDistributedKey encodes the row key of a single-column string primary
// key. Every primary key is stored as table, NUL, NUL, then the typed
// orderedkey tuple the memory and file engines use, so a key alone names its
// row and its shard.
func EncodeDistributedKey(table, pk string) []byte {
	ordered, _ := orderedkey.AppendStringString(nil, pk, orderedkey.Ascending)
	return EncodeDistributedOrderedKey(table, ordered)
}

// EncodeDistributedNumberKey encodes the row key of a single-column numeric
// primary key spelled as number.
func EncodeDistributedNumberKey(table, number string) []byte {
	ordered, _ := orderedkey.AppendNumberString(nil, number, orderedkey.Ascending)
	return EncodeDistributedOrderedKey(table, ordered)
}

// AppendDistributedOrderedKey appends (table, orderedKey) to dst, where
// orderedKey is the orderedkey tuple of the row's primary key. The NUL after
// the table separator keeps every row key inside AppendDistributedTablePrefix(dst, table).
func AppendDistributedOrderedKey(dst []byte, table string, orderedKey []byte) []byte {
	dst = append(dst, table...)
	dst = append(dst, 0, 0)
	return append(dst, orderedKey...)
}

// EncodeDistributedOrderedKey encodes (table, orderedKey), where orderedKey is
// the orderedkey tuple of the row's primary key. The NUL after the table
// separator keeps every row key inside EncodeDistributedTablePrefix(table).
func EncodeDistributedOrderedKey(table string, orderedKey []byte) []byte {
	return AppendDistributedOrderedKey(make([]byte, 0, len(table)+2+len(orderedKey)), table, orderedKey)
}

// AppendDistributedTablePrefix appends the byte prefix matching all keys of table to dst.
func AppendDistributedTablePrefix(dst []byte, table string) []byte {
	dst = append(dst, table...)
	return append(dst, 0)
}

// EncodeDistributedTablePrefix returns the byte prefix matching all keys of table.
func EncodeDistributedTablePrefix(table string) []byte {
	return AppendDistributedTablePrefix(make([]byte, 0, len(table)+1), table)
}

// DecodeDistributedKey splits an encoded row key into its table and, for a
// single-column primary key, the key's text (a string or a number's canonical
// spelling). A composite key reports ok with an empty pk.
func DecodeDistributedKey(encoded []byte) (table, pk string, ok bool) {
	name, raw, ok := splitDistributedKey(encoded)
	if !ok {
		return "", "", false
	}
	comp, text, next, err := orderedkey.DecodeComponent(nil, raw, 0)
	if err != nil {
		return "", "", false
	}
	if next == len(raw) {
		pk = string(text[comp.PayloadStart:comp.PayloadEnd])
	}
	return strings.Clone(name), pk, true
}

// splitDistributedKey splits table, NUL, NUL, tuple. Both results borrow
// encoded until the caller reuses its buffer.
func splitDistributedKey(encoded []byte) (table string, orderedKey []byte, ok bool) {
	sep := bytes.IndexByte(encoded, 0)
	if sep <= 0 || sep+2 >= len(encoded) || encoded[sep+1] != 0 {
		return "", nil, false
	}
	return byteview.String(encoded[:sep]), encoded[sep+2:], true
}

func appendOrderedTupleKey(dst []byte, scalars []distribution.Scalar) ([]byte, error) {
	key, ok := appendReplicatedSQLTupleKey(dst, scalars)
	if !ok || len(key) == len(dst) {
		return dst, ErrReplicatedTransaction
	}
	return key, nil
}

// appendTableDistributedKey appends the stored key of a row to dst and returns
// the appended key and the "\x00"+tuple string rows are matched by.
func appendTableDistributedKey(dst []byte, table string, orderedKey []byte) ([]byte, string, error) {
	if len(orderedKey) == 0 {
		return dst, "", ErrReplicatedTransaction
	}
	start := len(dst)
	dst = AppendDistributedOrderedKey(dst, table, orderedKey)
	key := dst[start:]
	return dst, byteview.String(key[len(table)+1:]), nil
}

// encodeTableDistributedKey returns the stored key of a row and the
// "\x00"+tuple string rows are matched by. Every primary key, single-column
// included, is stored in the one typed orderedkey encoding the memory and file
// engines use, so a key alone names its row and its shard.
func encodeTableDistributedKey(table string, orderedKey []byte) ([]byte, string, error) {
	if len(orderedKey) == 0 {
		return nil, "", ErrReplicatedTransaction
	}
	key := EncodeDistributedOrderedKey(table, orderedKey)
	return key, byteview.String(key[len(table)+1:]), nil
}

// appendPrimaryKeyScalars decodes a tuple into placement scalars with
// canonical number spellings. Boolean and malformed components are refused.
func appendPrimaryKeyScalars(scalars []distribution.Scalar, orderedKey []byte) ([]distribution.Scalar, error) {
	base := len(scalars)
	var scratch [128]byte
	text := scratch[:0]
	for off := 0; off < len(orderedKey); {
		c, out, next, err := orderedkey.DecodeComponent(text[:0], orderedKey, off)
		if err != nil {
			return nil, err
		}
		text = out
		payload := string(out[c.PayloadStart:c.PayloadEnd])
		switch {
		case c.Descending:
			return nil, orderedkey.ErrMalformedKey
		case c.Kind == orderedkey.KindString:
			scalars = append(scalars, distribution.NewString(payload))
		case c.Kind == orderedkey.KindNumber:
			sc, err := distribution.NewNumber(payload)
			if err != nil {
				return nil, err
			}
			scalars = append(scalars, sc)
		default:
			return nil, ErrReplicatedTransaction
		}
		off = next
	}
	if len(scalars) == base {
		return nil, ErrReplicatedTransaction
	}
	return scalars, nil
}

// pointForOrderedCompositeKey routes a row's orderedkey tuple. The tuple is
// already the placement mapper's canonical encoding, so routing hashes the
// key bytes in place: no decode, no scalars, no allocation.
func pointForOrderedCompositeKey(orderedKey []byte, arity int, bucketBits uint8) (distribution.KeyspacePoint, error) {
	point, consumed, ok := distribution.NativePointForEncodedTuplePrefix(orderedKey, arity, bucketBits)
	if !ok || consumed != len(orderedKey) {
		return distribution.KeyspacePoint{}, ErrReplicatedTransaction
	}
	return point, nil
}

// exactPrimaryKeyFromExpr returns the orderedkey tuple an expression pins the
// primary key to, if it pins every key column to one value.
func exactPrimaryKeyFromExpr(expr *sqlast.Expr, pkCols []string, args []any) ([]byte, bool) {
	var buf [replication.MaxMutationKeyBytes]byte
	key, ok := appendExactPrimaryKeyFromExpr(buf[:0], expr, pkCols, args)
	if !ok {
		return nil, false
	}
	return bytes.Clone(key), true
}

// appendExactPrimaryKeyFromExpr appends the orderedkey tuple an expression pins
// the primary key to into dst, avoiding heap allocation when dst is stack-backed.
func appendExactPrimaryKeyFromExpr(dst []byte, expr *sqlast.Expr, pkCols []string, args []any) ([]byte, bool) {
	if expr == nil || len(pkCols) == 0 || len(pkCols) > distribution.KeyspaceWidth {
		return dst, false
	}
	if len(pkCols) == 1 {
		scalar, _, ok := extractExactPKFromExpr(expr, pkCols[0], args)
		if !ok {
			return dst, false
		}
		var one [1]distribution.Scalar
		one[0] = scalar
		orderedKey, err := appendOrderedTupleKey(dst, one[:])
		if err != nil {
			return dst, false
		}
		return orderedKey, true
	}
	var scalarsBuf [distribution.KeyspaceWidth]distribution.Scalar
	var foundBuf [distribution.KeyspaceWidth]bool
	scalars := scalarsBuf[:len(pkCols)]
	found := foundBuf[:len(pkCols)]
	conflict := false
	var collect func(e *sqlast.Expr)
	collect = func(e *sqlast.Expr) {
		if e == nil || conflict {
			return
		}
		if path, value, ok := sqlast.NullSafeEqualityPathOperand(e); ok {
			if path == nil {
				return
			}
			for i, col := range pkCols {
				if matchesDistributedPKPath(path, col) {
					sc, _, valOK := operandToDistributedScalar(value, args)
					if !valOK {
						return
					}
					if found[i] && scalars[i] != sc {
						conflict = true
						return
					}
					scalars[i] = sc
					found[i] = true
					return
				}
			}
			return
		}
		switch e.Kind {
		case sqlast.ExprAnd:
			for _, kid := range e.Kids {
				collect(kid)
			}
		case sqlast.ExprCompare:
			if e.Op != sqlast.OpEq || e.Negated || e.Path == nil || e.RightPath != nil {
				return
			}
			for i, col := range pkCols {
				if matchesDistributedPKPath(e.Path, col) {
					sc, _, valOK := operandToDistributedScalar(e.Value, args)
					if !valOK {
						return
					}
					if found[i] && scalars[i] != sc {
						conflict = true
						return
					}
					scalars[i] = sc
					found[i] = true
					return
				}
			}
		}
	}
	collect(expr)
	if conflict {
		return dst, false
	}
	for _, ok := range found {
		if !ok {
			return dst, false
		}
	}
	orderedKey, err := appendOrderedTupleKey(dst, scalars)
	if err != nil {
		return dst, false
	}
	return orderedKey, true
}

func matchesDistributedPKPath(path *sqlast.PathExpr, col string) bool {
	if path == nil {
		return false
	}
	var scratch [96]byte
	spec := byteview.String(path.AppendSpec(scratch[:0]))
	return spec == col || len(spec) > 0 && spec[0] == '/' && spec[1:] == col
}

func extractExactPKFromExpr(expr *sqlast.Expr, pkCol string, args []any) (distribution.Scalar, string, bool) {
	if expr == nil || pkCol == "" {
		return distribution.Scalar{}, "", false
	}
	if path, value, ok := sqlast.NullSafeEqualityPathOperand(expr); ok {
		if !matchesDistributedPKPath(path, pkCol) {
			return distribution.Scalar{}, "", false
		}
		return operandToDistributedScalar(value, args)
	}
	switch expr.Kind {
	case sqlast.ExprAnd:
		for _, kid := range expr.Kids {
			if scalar, pk, ok := extractExactPKFromExpr(kid, pkCol, args); ok {
				return scalar, pk, true
			}
		}
		return distribution.Scalar{}, "", false
	case sqlast.ExprCompare:
		if expr.Op != sqlast.OpEq || expr.Negated || expr.Path == nil || expr.RightPath != nil {
			return distribution.Scalar{}, "", false
		}
		if !matchesDistributedPKPath(expr.Path, pkCol) {
			return distribution.Scalar{}, "", false
		}
		return operandToDistributedScalar(expr.Value, args)
	default:
		return distribution.Scalar{}, "", false
	}
}

func operandToDistributedScalar(op sqlast.Operand, args []any) (distribution.Scalar, string, bool) {
	switch op.Kind {
	case sqlast.OperandString:
		return distribution.NewString(op.Text), op.Text, true
	case sqlast.OperandNumber:
		if s, err := distribution.NewNumber(op.Text); err == nil {
			return s, op.Text, true
		}
		return distribution.NewString(op.Text), op.Text, true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return distribution.Scalar{}, "", false
		}
		val := args[op.Ordinal]
		switch v := val.(type) {
		case *string:
			if v == nil {
				return distribution.Scalar{}, "", false
			}
			val = *v
		case *[]byte:
			if v == nil {
				return distribution.Scalar{}, "", false
			}
			val = string(*v)
		case *int64:
			if v == nil {
				return distribution.Scalar{}, "", false
			}
			val = *v
		case *query.Number:
			if v == nil {
				return distribution.Scalar{}, "", false
			}
			val = *v
		}
		switch v := val.(type) {
		case string:
			return distribution.NewString(v), v, true
		case []byte:
			s := string(v)
			return distribution.NewString(s), s, true
		case int64:
			raw := strconv.FormatInt(v, 10)
			if s, err := distribution.NewNumber(raw); err == nil {
				return s, raw, true
			}
			return distribution.NewString(raw), raw, true
		case query.Number:
			raw := string(v)
			if s, err := distribution.NewNumber(raw); err == nil {
				return s, raw, true
			}
			return distribution.NewString(raw), raw, true
		default:
			return distribution.Scalar{}, "", false
		}
	default:
		return distribution.Scalar{}, "", false
	}
}

// A compiled pointer keeps its source string. Keep a bounded, owned copy
// of the last binding so a cached encoder never pins a catalog or SQL text.
type pooledRowKey struct {
	rowkey.Encoder
	paths     [distribution.KeyspaceWidth]string
	oversized bool
}

var rowKeyEncoders = memlife.NewPool(nil, func(e *pooledRowKey) bool {
	return !e.oversized
})

func borrowRowKey(pkPointers []string) (*pooledRowKey, error) {
	if len(pkPointers) == 0 || len(pkPointers) > distribution.KeyspaceWidth {
		return nil, fmt.Errorf("gateway: invalid primary key arity %d", len(pkPointers))
	}
	enc := rowKeyEncoders.Get()
	if slices.Equal(enc.paths[:enc.Arity()], pkPointers) {
		return enc, nil
	}
	*enc = pooledRowKey{}
	for i, path := range pkPointers {
		if len(path) > 1024 {
			enc.oversized = true
		}
		enc.paths[i] = strings.Clone(path)
	}
	if err := enc.Bind(enc.paths[:len(pkPointers)]); err != nil {
		return nil, err
	}
	return enc, nil
}

func (e *pooledRowKey) Append(dst, doc []byte, maxKeyBytes int) ([]byte, error) {
	// The private index can grow to one entry per input byte.
	if len(doc) > maxPooledInsertBytes/indexEntryBytes {
		e.oversized = true
	}
	return e.Encoder.Append(dst, doc, maxKeyBytes)
}

// appendDistributedPrimaryKey appends doc's primary key, the orderedkey
// tuple every engine stores the row under, to dst.
func appendDistributedPrimaryKey(dst, doc []byte, pkPointers []string) ([]byte, error) {
	enc, err := borrowRowKey(pkPointers)
	if err != nil {
		return dst, err
	}
	defer rowKeyEncoders.Put(enc)
	return enc.Append(dst, doc, math.MaxInt)
}

// extractDistributedPrimaryKey returns doc's primary key as an owned
// orderedkey tuple and as the "\x00"+tuple string rows are matched by. The
// tuple is a read-only view of the string.
func extractDistributedPrimaryKey(doc []byte, pkPointers []string) ([]byte, string, error) {
	var buf [128]byte
	key, err := appendDistributedPrimaryKey(buf[:0], doc, pkPointers)
	if err != nil {
		return nil, "", err
	}
	pk := "\x00" + string(key)
	return byteview.Bytes(pk[1:]), pk, nil
}
