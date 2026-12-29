package rafttransport

import "encoding/binary"

func (cache *boundedFrameBufferCache) getFramed(frameSize int) (*pooledFrameBuffer, error) {
	return cache.getFramedShard(frameSize, -1)
}

func appendStreamRecord(dst, frame []byte) ([]byte, error) {
	if len(frame) < FrameHeaderBytes || len(frame) > MaxFrameBytes {
		return dst, ErrFrameTooLarge
	}
	if len(dst) > int(^uint(0)>>1)-StreamRecordHeaderBytes-len(frame) {
		return dst, ErrFrameTooLarge
	}
	start := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	binary.BigEndian.PutUint32(dst[start:start+StreamRecordHeaderBytes], uint32(len(frame)))
	dst = append(dst, frame...)
	return dst, nil
}
