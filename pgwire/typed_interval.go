package pgwire

import (
	"encoding/binary"
	"time"

	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

// intervalCellBinary parses an interval cell into PostgreSQL's binary
// interval_send form: microseconds (int64), days (int32), months (int32).
func intervalCellBinary(cell query.Cell) ([16]byte, error) {
	var out [16]byte
	text, ok := cell.TextBytes()
	if !ok {
		return out, newError(sqlstateInternalError, "a column declared interval produced a non-string value")
	}
	iv, err := pginput.ParseInterval(byteview.String(trimASCIIBytes(text)))
	if err != nil {
		return out, newError(sqlstateInvalidTextRepresentation, "invalid interval value for binary wire format")
	}
	binary.BigEndian.PutUint64(out[0:8], uint64(iv.Micros))
	binary.BigEndian.PutUint32(out[8:12], uint32(iv.Days))
	binary.BigEndian.PutUint32(out[12:16], uint32(iv.Months))
	return out, nil
}

// timeTZCellBinary parses a time with time zone cell into timetz_send's
// form: microseconds since midnight (int64), then the zone in seconds
// west of UTC (int32).
func timeTZCellBinary(cell query.Cell) ([12]byte, error) {
	var out [12]byte
	text, ok := cell.TextBytes()
	if !ok {
		return out, newError(sqlstateInternalError, "a column declared timetz produced a non-string value")
	}
	micros, zone, err := pginput.ParseTime(byteview.String(trimASCIIBytes(text)), true, time.Time{})
	if err != nil {
		return out, newError(sqlstateInvalidTextRepresentation, "invalid timetz value for binary wire format")
	}
	binary.BigEndian.PutUint64(out[0:8], uint64(micros))
	binary.BigEndian.PutUint32(out[8:12], uint32(int32(-zone)))
	return out, nil
}

func textOrFixedCellWireSize(cell query.Cell, format int16, oid int32) (int, error) {
	if format == formatText {
		text, ok := cell.TextBytes()
		if !ok {
			return 0, newError(sqlstateInternalError, "a column declared a date/time type produced a non-string value")
		}
		return len(text), nil
	}
	if oid == oidInterval {
		_, err := intervalCellBinary(cell)
		return 16, err
	}
	_, err := timeTZCellBinary(cell)
	return 12, err
}

func appendTextOrFixedCell(dst []byte, cell query.Cell, format int16, rem int, oid int32) ([]byte, int, error) {
	var body []byte
	var fixed [16]byte
	if format == formatText {
		text, ok := cell.TextBytes()
		if !ok {
			return dst, rem, newError(sqlstateInternalError, "a column declared a date/time type produced a non-string value")
		}
		body = text
	} else if oid == oidInterval {
		b, err := intervalCellBinary(cell)
		if err != nil {
			return dst, rem, err
		}
		fixed = b
		body = fixed[:16]
	} else {
		b, err := timeTZCellBinary(cell)
		if err != nil {
			return dst, rem, err
		}
		copy(fixed[:], b[:])
		body = fixed[:12]
	}
	if len(body) > rem {
		return dst, rem, newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
	}
	rem -= len(body)
	dst = appendUint32(dst, uint32(len(body)))
	return append(dst, body...), rem, nil
}
