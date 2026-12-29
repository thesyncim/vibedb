package storeio

import (
	"os"

	"github.com/thesyncim/vibemem/pagecache"
)

// ringAsyncReader adapts Ring to pagecache.AsyncReader so speculative prefetch
// uses io_uring on supported Linux kernels without coupling vibemem to Ring.
type ringAsyncReader struct {
	file        *os.File
	ring        *Ring
	completions []pagecache.AsyncCompletion
}

func (r *ringAsyncReader) Open(arena []byte, queueDepth int) error {
	ring, err := Open(Config{
		Entries:      uint32(queueDepth),
		SingleIssuer: true,
	})
	if err == nil {
		if registerErr := ring.RegisterFiles([]int{int(r.file.Fd())}); registerErr != nil {
			err = classifyRingSetupError("register read file", registerErr)
		}
	}
	if err == nil && !ring.Features().AsyncRead {
		err = ErrUnsupported
	}
	if err == nil {
		err = ring.UseReadArena(arena)
	}
	if err != nil {
		if ring != nil {
			_ = ring.Close()
		}
		return err
	}
	r.ring = ring
	r.completions = make([]pagecache.AsyncCompletion, 0, queueDepth)
	return nil
}

func (r *ringAsyncReader) PrepareRead(arenaOffset, length int, fileOffset int64, userData uint64) error {
	return r.ring.PrepareReadArena(0, arenaOffset, length, fileOffset, userData)
}

func (r *ringAsyncReader) SubmitAndWait(count uint32) error {
	return r.ring.SubmitAndWait(count)
}

func (r *ringAsyncReader) PopBatch(max uint32) ([]pagecache.AsyncCompletion, error) {
	raw, err := r.ring.PopBatch(max)
	if err != nil {
		return nil, err
	}
	out := r.completions[:0]
	for _, c := range raw {
		out = append(out, pagecache.AsyncCompletion{
			UserData: c.UserData,
			Bytes:    int(c.Result),
			Err:      completionErr(c),
		})
	}
	r.completions = out
	return out, nil
}

func (r *ringAsyncReader) Close() error {
	if r.ring == nil {
		return nil
	}
	err := r.ring.Close()
	r.ring = nil
	return err
}
