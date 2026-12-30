package pgwire

import (
	"slices"
	"unsafe"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	// Every prepared plan owns parser/compiler objects and the first chunks of
	// several pointer-stable arenas even when its SQL is terse.
	preparedPlanFixedBytes = 8 << 10
	// SQL structure cannot grow without source tokens. This deliberately loose
	// multiplier covers AST nodes, lowered plan nodes, path registries, output
	// metadata, arena geometric slack, and worst-case JSON literal escaping.
	// It is an admission bound, not a claim about a Go struct's exact size.
	preparedPlanByteMultiplier = 128
)

// derivedCharge conservatively accounts client-shaped storage created
// by parsing/lowering and by adapting PostgreSQL placeholders to the shared SQL
// runtime.
//
// Numbered parameters retain an occurrence-to-wire mapping. Their rewritten
// SQL also remains reachable through the prepared AST/plan, alongside the
// original SQL retained for diagnostics. Both are selected by client input and
// therefore belong under the aggregate prepared-input bound rather than being
// waved away as implementation metadata. Capacity, not length, is charged for
// slices because that is what the garbage collector keeps reachable.
func (p *prepared) derivedCharge() int {
	if p == nil {
		return 0
	}
	// The named protocol index copies the key when the plan is published.
	// Charge it here, after the cancellable input copy and before publication.
	charge := preparedChargeAdd(preparedPlanFixedBytes, len(p.name))
	if retained, ok := p.backendRetainedBytes(); ok {
		// A backend-owned statement can replace the generic SQL-derived
		// estimate only when it accounts its complete reachable representation.
		// Unknown or compiled shapes stay on the conservative multiplier path.
		charge = preparedChargeAdd(charge, retained)
	} else {
		charge = preparedChargeMul(charge, len(p.sql), preparedPlanByteMultiplier)
		if p.paramOrder != nil {
			// rewriteNumberedParameters preserves byte length.
			charge = preparedChargeAdd(charge, len(p.sql))
		}
	}
	charge = preparedChargeMul(charge, cap(p.paramKinds), int(unsafe.Sizeof(sqldriver.ParamKind(0))))
	charge = preparedChargeMul(charge, cap(p.paramTypes), int(unsafe.Sizeof(sqldriver.ParamType(0))))
	charge = preparedChargeMul(charge, cap(p.paramTypePositions), int(unsafe.Sizeof(int(0))))
	charge = preparedChargeMul(charge, cap(p.paramPositions), int(unsafe.Sizeof(int(0))))
	charge = preparedChargeMul(charge, cap(p.paramOrder), int(unsafe.Sizeof(int(0))))
	charge = preparedChargeMul(charge, cap(p.colParamOIDs), 4)
	return preparedChargeMul(charge, cap(p.dmlValueParams), 1)
}

func (p *prepared) backendRetainedBytes() (int, bool) {
	if p == nil || p.runtime == nil {
		return 0, false
	}
	reporter, ok := p.runtime.(BackendStatementRetainedBytes)
	if !ok {
		return 0, false
	}
	return reporter.RetainedBytes()
}

func saturatingChargeMul(total, n, multiplier, limit int) int {
	if total < 0 || n < 0 || multiplier <= 0 || total > limit || n > (limit-total)/multiplier {
		return limit + 1
	}
	return total + n*multiplier
}

func saturatingChargeAdd(total, n, limit int) int {
	if total < 0 || n < 0 || total > limit || n > limit-total {
		return limit + 1
	}
	return total + n
}

func preparedChargeMul(total, n, multiplier int) int {
	return saturatingChargeMul(total, n, multiplier, maxPreparedInputBytes)
}

func preparedChargeAdd(total, n int) int {
	return saturatingChargeAdd(total, n, maxPreparedInputBytes)
}

// preparedInputCharge is the exact byte count of client-selected storage a
// prepared statement retains. The parser/compiler's derived representation is
// bounded separately; this charge closes the easy aggregate-retention path
// through a tiny SQL string carrying tens of thousands of copied OIDs.
func preparedInputCharge(name, query string, oidCount int) int {
	return preparedChargeMul(len(name)+len(query), oidCount, 4)
}

// ownPreparedTextCancelable copies a Parse message's name and SQL into one
// allocation. Both returned strings view that one immutable backing block. The
// prepared object and its map key retain them together, so separate allocations
// would buy no lifetime advantage.
func ownPreparedTextCancelable(
	name string,
	sql string,
	check func() error,
) (string, string, error) {
	if check != nil {
		if err := check(); err != nil {
			return "", "", err
		}
	}
	if len(name)+len(sql) == 0 {
		return "", "", nil
	}
	buf := make([]byte, len(name)+len(sql))
	copyAt := func(at int, src string) error {
		for len(src) != 0 {
			chunk := min(len(src), protocolCancelByteInterval)
			copy(buf[at:at+chunk], src[:chunk])
			at += chunk
			src = src[chunk:]
			if len(src) != 0 && check != nil {
				if err := check(); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := copyAt(0, name); err != nil {
		return "", "", err
	}
	if err := copyAt(len(name), sql); err != nil {
		return "", "", err
	}
	text := byteview.String(buf)
	return text[:len(name)], text[len(name):], nil
}

func portalSlotCharge(nameLen, formatSlots, storeBytes, decodeBytes, wireArgs, valueSlots, args, charges int) int {
	return 2*nameLen + 2*formatSlots + storeBytes + decodeBytes +
		16*wireArgs + 64*valueSlots + 16*args + 8*charges
}

// charge conservatively accounts everything a bound portal retains.
//
// The portal and its index each own the name. Each placeholder occupies one
// interface slot in args, each wire parameter one in wireArgs and one
// 64-byte-conservative stable scalar slot, and the per-wire literal charge
// cache one machine word. These deliberately conservative sizes work on both
// 32- and 64-bit targets without importing unsafe merely to reproduce one
// toolchain's current layouts.
func (p *portal) charge(m *frontendMessage, stmt *prepared) int {
	rawBytes := 0
	for _, raw := range m.params {
		rawBytes += len(raw)
	}
	args := len(m.params)
	if stmt.paramOrder != nil {
		args = len(stmt.paramOrder)
	}
	return portalSlotCharge(
		max(len(m.portal), len(p.name)),
		max(len(m.resultFormats), cap(p.formats)),
		max(cap(p.argStore), rawBytes),
		max(cap(p.decodeStore), m.paramDecodeReserve(stmt)),
		max(len(m.params), cap(p.wireArgs)),
		max(len(m.params), cap(p.valueSlots)),
		max(args, cap(p.args)),
		max(len(m.params), cap(p.literalCharges)),
	)
}

func (p *portal) capacityCharge() int {
	return portalSlotCharge(
		len(p.name),
		cap(p.formats),
		cap(p.argStore),
		cap(p.decodeStore),
		cap(p.wireArgs),
		cap(p.valueSlots),
		cap(p.args),
		cap(p.literalCharges),
	)
}

// fillLiteralCharges computes one compiler high-water upper bound per decoded
// wire value. Repeated numbered parameters then reuse the cached integer rather
// than rescanning a large string once per $1 occurrence.
func fillLiteralCharges(dst []int, values []any) []int {
	return fillStatementLiteralCharges(dst, values, nil)
}

func fillStatementLiteralCharges(
	dst []int,
	values []any,
	stmt *prepared,
) []int {
	dst = slices.Grow(dst[:0], len(values))
	for i, value := range values {
		if stmt != nil && stmt.paramKind(i) == sqldriver.ParamDocument {
			// A whole document is validated and written directly. It never
			// enters the predicate compiler's retained literal arenas; its
			// bytes are already charged exactly by the portal store.
			dst = append(dst, 0)
			continue
		}
		dst = append(dst, compilerLiteralCharge(value))
	}
	return dst
}

// compilerLiteralCharge conservatively bounds all storage a single bound
// occurrence can make the reusable compiler retain.
//
// A string can be interned and also rendered as a JSON equality needle.
// encodedJSONStringLen is exact; four times the decoded length covers its text
// arena reservation and geometric chunk slack, and eight times the encoded
// length covers both the needle arena and reusable formatting scratch with the
// same slack. An exact Number can occupy three digit runs, so twelve times its
// spelling covers them. The fixed kibibyte covers pointer boxes, predicate and
// tape entries, primitive numeric renderings, and arena first-chunk slack.
//
// The estimate intentionally describes the worst comparison shape because the
// public Statement does not expose which parameter occurs under equality. It
// may reject an unusually huge value early, but it never admits a value on the
// assumption that a cheaper operator will remain cheaper in a future lowering.
func compilerLiteralCharge(value any) int {
	const fixed = 1 << 10
	total := fixed
	switch value := value.(type) {
	case string:
		total = bindChargeMul(total, len(value), 4)
		total = bindChargeMul(total, encodedJSONStringLen(value), 8)
	case *string:
		total = bindChargeMul(total, len(*value), 4)
		total = bindChargeMul(total, encodedJSONStringLen(*value), 8)
	case query.Number:
		total = bindChargeMul(total, len(value), 12)
	case *query.Number:
		total = bindChargeMul(total, len(*value), 12)
	}
	return total
}

// encodedJSONStringLen is the exact number of bytes appendJSONString in the
// query compiler emits, saturating once the bind budget has already been
// exceeded. Bind has validated UTF-8 before this point; JSON escaping is
// byte-oriented for ASCII control characters and preserves every other byte.
func encodedJSONStringLen(value string) int {
	total := 2 // surrounding quotes
	for i := 0; i < len(value); i++ {
		n := 1
		switch value[i] {
		case '"', '\\', '\n', '\r', '\t':
			n = 2
		default:
			if value[i] < 0x20 {
				n = 6
			}
		}
		total = bindChargeAdd(total, n)
		if total > maxPreparedBindBytes {
			return total
		}
	}
	return total
}

func bindChargeMul(total, n, multiplier int) int {
	return saturatingChargeMul(total, n, multiplier, maxPreparedBindBytes)
}

func bindChargeAdd(total, n int) int {
	return saturatingChargeAdd(total, n, maxPreparedBindBytes)
}

// boundLiteralCharge sums cached per-wire bounds in placeholder-occurrence
// order. A repeated $1 therefore stores and scans its bytes once in the portal
// but is charged once per compiler occurrence, exactly where the compiler's
// reusable arenas expand.
func boundLiteralCharge(charges []int, stmt *prepared) int {
	total := 0
	if stmt.paramOrder == nil {
		for _, charge := range charges {
			total = bindChargeAdd(total, charge)
			if total > maxPreparedBindBytes {
				break
			}
		}
		return total
	}
	for _, wire := range stmt.paramOrder {
		total = bindChargeAdd(total, charges[wire-1])
		if total > maxPreparedBindBytes {
			break
		}
	}
	return total
}
