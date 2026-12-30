package pgwire

import (
	"encoding/binary"
	"time"

	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/pgv3enc"
)

// intervalBinary returns interval_send's form of an interval: microseconds
// (int64), days (int32), months (int32).
func intervalBinary(text []byte) (out [16]byte, err error) {
	iv, err := pginput.ParseInterval(byteview.String(pgv3enc.TrimASCIIBytes(text)))
	if err != nil {
		return out, cellNotBinary()
	}
	binary.BigEndian.PutUint64(out[0:8], uint64(iv.Micros))
	binary.BigEndian.PutUint32(out[8:12], uint32(iv.Days))
	binary.BigEndian.PutUint32(out[12:16], uint32(iv.Months))
	return out, nil
}

// timeTZBinary returns timetz_send's form of a time with time zone:
// microseconds since midnight (int64), then the zone in seconds west of UTC
// (int32).
func timeTZBinary(text []byte) (out [12]byte, err error) {
	micros, zone, err := pginput.ParseTime(byteview.String(pgv3enc.TrimASCIIBytes(text)), true, time.Time{})
	if err != nil {
		return out, cellNotBinary()
	}
	binary.BigEndian.PutUint64(out[0:8], uint64(micros))
	binary.BigEndian.PutUint32(out[8:12], uint32(int32(-zone)))
	return out, nil
}
