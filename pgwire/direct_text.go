package pgwire

import (
	"encoding/binary"
	"slices"

	"github.com/thesyncim/vibedb/internal/fastconv"
)

// timestampTextCache reuses the YYYY-MM-DD HH:MM:SS prefix for consecutive
// rows in the same second. Each column starts with second set to math.MinInt64.
type timestampTextCache struct {
	second int64
	prefix [19]byte
}

// appendField writes a length-prefixed UTC timestamp with optional +00 suffix.
func (c *timestampTextCache) appendField(dst []byte, unixMicros int64, withTZ bool) []byte {
	sec := unixMicros / 1_000_000
	micros := int(unixMicros - sec*1_000_000)
	if micros < 0 {
		micros += 1_000_000
		sec--
	}
	at := len(dst)
	dst = slices.Grow(dst, 36)[:at+23]
	if sec != c.second {
		days := sec / 86_400
		secOfDay := int(sec - days*86_400)
		if secOfDay < 0 {
			secOfDay += 86_400
			days--
		}
		y, m, d := civilFromDays(days)
		if y >= 0 && y <= 9999 {
			hi := (y / 100) * 2
			lo := (y % 100) * 2
			mm := m * 2
			dd := d * 2
			hh := (secOfDay / 3600) * 2
			mi := ((secOfDay % 3600) / 60) * 2
			se := (secOfDay % 60) * 2
			c.prefix = [19]byte{
				fastconv.DigitPairs[hi], fastconv.DigitPairs[hi+1],
				fastconv.DigitPairs[lo], fastconv.DigitPairs[lo+1],
				'-',
				fastconv.DigitPairs[mm], fastconv.DigitPairs[mm+1],
				'-',
				fastconv.DigitPairs[dd], fastconv.DigitPairs[dd+1],
				' ',
				fastconv.DigitPairs[hh], fastconv.DigitPairs[hh+1],
				':',
				fastconv.DigitPairs[mi], fastconv.DigitPairs[mi+1],
				':',
				fastconv.DigitPairs[se], fastconv.DigitPairs[se+1],
			}
			c.second = sec
		} else {
			dst = dst[:at+4]
			dst = append(appendISODate(dst, y, m, d), ' ')
			dst = appendISOTime(dst, secOfDay/3600, secOfDay%3600/60, secOfDay%60, 0)
		}
	}
	if sec == c.second {
		copy(dst[at+4:at+23], c.prefix[:])
	}
	if micros > 0 {
		pos := len(dst)
		if micros%1000 == 0 {
			ms := micros / 1000
			d0 := ms / 100
			d12 := (ms - d0*100) * 2
			dst = dst[:pos+4]
			dst[pos] = '.'
			dst[pos+1] = byte('0' + d0)
			dst[pos+2], dst[pos+3] = fastconv.DigitPairs[d12], fastconv.DigitPairs[d12+1]
			end := pos + 4
			if dst[end-1] == '0' {
				end--
				if dst[end-1] == '0' {
					end--
				}
			}
			dst = dst[:end]
		} else {
			d01 := (micros / 10000) * 2
			d23 := ((micros / 100) % 100) * 2
			d45 := (micros % 100) * 2
			dst = dst[:pos+7]
			dst[pos] = '.'
			dst[pos+1], dst[pos+2] = fastconv.DigitPairs[d01], fastconv.DigitPairs[d01+1]
			dst[pos+3], dst[pos+4] = fastconv.DigitPairs[d23], fastconv.DigitPairs[d23+1]
			dst[pos+5], dst[pos+6] = fastconv.DigitPairs[d45], fastconv.DigitPairs[d45+1]
			end := pos + 7
			for end > pos+1 && dst[end-1] == '0' {
				end--
			}
			dst = dst[:end]
		}
	}
	if withTZ {
		pos := len(dst)
		dst = dst[:pos+3]
		dst[pos], dst[pos+1], dst[pos+2] = '+', '0', '0'
	}
	binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
	return dst
}

var ipv4Octets = func() [256][4]byte {
	var lut [256][4]byte
	for i := range 256 {
		switch {
		case i < 10:
			lut[i][0] = 1
			lut[i][1] = byte('0' + i)
		case i < 100:
			lut[i][0] = 2
			lut[i][1] = byte('0' + i/10)
			lut[i][2] = byte('0' + i%10)
		default:
			lut[i][0] = 3
			lut[i][1] = byte('0' + i/100)
			lut[i][2] = byte('0' + (i/10)%10)
			lut[i][3] = byte('0' + i%10)
		}
	}
	return lut
}()

func appendIPv4Field(dst []byte, ip [4]byte, quoted, jsonb bool) []byte {
	at := len(dst)
	need := 19 // length prefix and up to 15 bytes for dotted decimal
	if quoted || jsonb {
		need = 22
	}
	dst = slices.Grow(dst, need)[:at+need]
	out := dst[at:]
	_ = out[18]
	pos := 4
	if jsonb {
		out[pos] = 1
		pos++
	}
	if quoted {
		out[pos] = '"'
		pos++
	}
	lut := &ipv4Octets
	e0 := lut[ip[0]]
	out[pos], out[pos+1], out[pos+2] = e0[1], e0[2], e0[3]
	pos += int(e0[0])
	out[pos] = '.'
	pos++
	e1 := lut[ip[1]]
	out[pos], out[pos+1], out[pos+2] = e1[1], e1[2], e1[3]
	pos += int(e1[0])
	out[pos] = '.'
	pos++
	e2 := lut[ip[2]]
	out[pos], out[pos+1], out[pos+2] = e2[1], e2[2], e2[3]
	pos += int(e2[0])
	out[pos] = '.'
	pos++
	e3 := lut[ip[3]]
	out[pos], out[pos+1], out[pos+2] = e3[1], e3[2], e3[3]
	pos += int(e3[0])
	if quoted {
		out[pos] = '"'
		pos++
	}
	binary.BigEndian.PutUint32(out[0:4], uint32(pos-4))
	return dst[:at+pos]
}
