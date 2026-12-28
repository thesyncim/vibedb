package codec

import (
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const frameCRCLen = 4

// The header and body are separate CRC32C domains. Each ends in its own
// little-endian checksum, including when the body is empty.
func putFrameCRCs(frame []byte, headerLen int) {
	bodyEnd := len(frame) - frameCRCLen
	headerEnd := headerLen - frameCRCLen
	binary.LittleEndian.PutUint32(frame[headerEnd:], storeio.PageChecksum(frame[:headerEnd]))
	binary.LittleEndian.PutUint32(frame[bodyEnd:], storeio.PageChecksum(frame[headerLen:bodyEnd]))
}

func validCRC(block []byte) bool {
	end := len(block) - frameCRCLen
	return end >= 0 && storeio.PageChecksum(block[:end]) == binary.LittleEndian.Uint32(block[end:])
}

func validFrameHeader(frame []byte, magic string, version byte, headerLen int) bool {
	return len(frame) >= headerLen+frameCRCLen &&
		string(frame[:4]) == magic && frame[4] == version && validCRC(frame[:headerLen])
}

// checkedFrameBody accepts only the exact length declared by the verified
// header. Compare before converting the untrusted length to a machine int.
func checkedFrameBody(frame []byte, headerLen int, bodyLen uint32) ([]byte, bool) {
	end := len(frame) - frameCRCLen
	if uint64(bodyLen) != uint64(end-headerLen) || !validCRC(frame[headerLen:]) {
		return nil, false
	}
	return frame[headerLen:end], true
}

// Conditional models and columns use a single CRC over the appended frame.
func appendFrameCRC(dst []byte, start int) []byte {
	return binary.LittleEndian.AppendUint32(dst, storeio.PageChecksum(dst[start:]))
}

// resizeScratch returns space for n values that the caller will overwrite.
func resizeScratch[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}
