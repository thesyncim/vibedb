package snapshot

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Cursor follows the existing synchronous journal. It owns one repository
// writer lock until Close. Only the publisher needs a live SQL session.
type Cursor struct {
	step          sync.Mutex
	mu            sync.Mutex // published position and waiting readers only
	pos           Position
	posSnap       atomic.Pointer[Position]
	private       bool // a promotion mirror may have skipped an applied prefix
	stopped       bool
	cancel        context.CancelFunc
	watchers      []chan struct{}
	onError       func(error)
	root          string
	unlock        func()
	local         *driver.Session
	tail          driver.JournalCursor
	peer          snapshotPeer
	response      io.ReadCloser
	log           walLog
	fault         error
	checkpointKey [32]byte
}

// OpenCursor establishes a verified base or resumes an HTTPS follower.
// Use a dedicated root, a stable Name on the publisher, and one idle local
// session. Run Next or CatchUp on both ends. No goroutine is started.
func (s Source) OpenCursor(ctx context.Context, root string) (*Cursor, error) {
	return s.openCursor(ctx, root, Position{})
}

// OpenPromotionCursor resumes a private HTTPS mirror from a trusted,
// checksummed job. Ordinary cursors and restores verify the full WAL.
// A pending cut must be replayed before its position can be used here.
func (s Source) OpenPromotionCursor(ctx context.Context, root string, job *dbimage.Job) (*Cursor, error) {
	if s.DB != nil || job == nil || job.Phase != "prepared" || job.Pending != "" {
		return nil, errors.New("expected a prepared promotion with no pending cut")
	}
	var applied Position
	if job.CaughtUp != "" {
		pos, err := ParsePosition(job.CaughtUp)
		if err != nil {
			return nil, err
		}
		if _, ok := checkpointMarker(pos, &job.JournalCheckpoint); ok {
			applied = pos
		}
	}
	return s.openCursor(ctx, root, applied)
}

func (s Source) openCursor(ctx context.Context, root string, applied Position) (*Cursor, error) {
	if ctx == nil || root == "" || s.Path != "" || s.Ledger != nil {
		return nil, errors.New("expected a local session or a journal publisher")
	}
	abs, e := filepath.Abs(root)
	if e != nil {
		return nil, e
	}
	c := &Cursor{root: abs, onError: s.OnError, private: applied.End > 0}
	var binding string
	if s.DB != nil {
		var ok bool
		c.local, ok = s.DB.(*driver.Session)
		if !ok || s.Name == "" || s.URL != "" {
			return nil, errors.New("local cursor requires one named session")
		}
		binding = "session:" + s.Name
	} else {
		c.peer, e = s.peer()
		if e != nil {
			return nil, e
		}
	}
	c.unlock, e = dbimage.LockRoot(abs)
	if e != nil {
		return nil, e
	}
	if e = initSnapshotRoot(abs); e == nil {
		e = bindSnapshotSource(abs, binding, c.peer.url, time.Second)
	}
	if e == nil && c.local != nil {
		var ok bool
		ok, e = c.resumePublisher(ctx)
		if ok {
			return c, nil
		}
	}
	if e == nil {
		e = c.rebase(ctx, applied)
	}
	if e != nil {
		c.Close()
		return nil, e
	}
	return c, nil
}

func (c *Cursor) rebase(ctx context.Context, applied Position) error {
	var id string
	var err error
	var tail driver.JournalCursor
	defer tail.Close()
	if c.local != nil {
		id, err = stageSnapshot(ctx, c.local, c.root, &tail)
	} else {
		id, err = c.peer.pull(ctx, c.root)
	}
	if err != nil {
		return err
	}
	var log walLog
	if err = log.openAfter(c.root, id, applied); err != nil {
		if log.f != nil {
			log.f.Close()
		}
		return err
	}
	if c.local != nil && log.pos.End != 0 {
		log.f.Close()
		return errors.New("base already has a different journal history")
	}
	if c.log.f != nil {
		c.log.f.Close()
	}
	c.tail.Close()
	c.log, c.tail = log, tail
	c.checkpointKey = [32]byte{}
	if c.local != nil {
		c.tail.SetOverflowWriter(&c.log)
	}
	tail = driver.JournalCursor{} // move ownership to c
	c.publish(false)
	return nil
}

// Position returns the last successfully synced cut. An idle Next leaves it unchanged.
func (c *Cursor) Position() Position {
	if p := c.posSnap.Load(); p != nil {
		return *p
	}
	return Position{}
}

// Next persists a single commit, or a fresh atomic cut when the journal has
// rolled over or cannot express the change independently. False means idle.
func (c *Cursor) Next(ctx context.Context) (bool, error) {
	return c.next(ctx, false)
}

// CatchUp persists one finite backlog. A local publisher captures the
// current cut in one frame, so intermediate commits share one restore
// position. An HTTPS mirror syncs the verified frames of one response
// together. Later writes belong to a subsequent call. As with Next,
// use one consumer per cursor.
func (c *Cursor) CatchUp(ctx context.Context) (bool, error) {
	return c.advance(ctx, false, captureBacklog)
}

func (c *Cursor) next(ctx context.Context, follow bool) (bool, error) {
	return c.advance(ctx, follow, captureNext)
}

func (c *Cursor) closeResponse() {
	if c.response != nil {
		c.response.Close()
		c.response = nil
	}
}

// A batch advances log.pos for chain verification before its sync. Never
// let Close or waiting downstream readers observe an unsynced position.
func (c *Cursor) failCapture(err error) (bool, error) {
	c.fault = err
	c.log.pos = c.Position()
	c.publish(true)
	c.closeResponse()
	return false, err
}

func (c *Cursor) advance(ctx context.Context, follow bool, mode captureMode) (bool, error) {
	c.step.Lock()
	defer c.step.Unlock()
	if c.unlock == nil {
		return false, os.ErrClosed
	}
	if c.fault != nil {
		return false, c.fault
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if c.local != nil {
		return c.captureLocal(ctx, mode)
	}
	if mode == captureBacklog {
		// Resume a finite request at the durable cut, even after Follow.
		c.closeResponse()
	}
	ok, err := c.receive(ctx, follow)
	if err != nil || !ok || c.response == nil {
		return ok, err
	}
	if mode == captureBacklog {
		return c.syncResponse(ctx)
	}
	if err = c.log.append(); err != nil {
		return c.failCapture(err)
	}
	c.publish(false)
	return true, nil
}

func (c *Cursor) syncResponse(ctx context.Context) (bool, error) {
	var err error
	defer c.closeResponse()
	for {
		if e := c.log.writeFrame(); e != nil {
			return c.failCapture(e)
		}
		c.log.advance()
		if err = ctx.Err(); err != nil {
			break
		}
		if err = c.log.readFrame(c.response, walReceive); err != nil {
			if errors.Is(err, errWALRollback) {
				return c.failCapture(err)
			}
			if err == io.EOF {
				err = nil
			}
			break
		}
	}
	// Even a failed network read can follow a complete verified prefix.
	// Publish only after its barrier. A failed disk write or sync requires
	// reopening the log and validating the chain before any further read.
	if e := c.log.f.Sync(); e != nil {
		return c.failCapture(errors.Join(err, e))
	}
	c.publish(false)
	return true, err
}

type captureMode uint8

const (
	captureNext captureMode = iota
	captureBacklog
	captureHandoff
)

// The caller holds step. The driver owns the borrowed frame until
// appendRecord has synced it. Handoff keeps its stricter gap policy.
func (c *Cursor) captureLocal(ctx context.Context, mode captureMode) (bool, error) {
	var name string
	var off uint64
	var b []byte
	var e error
	// A rotation can invalidate a borrowed prefix after the writer
	// gates open. The driver allows one retry per affected journal.
	// Always truncate a partial frame before starting another one.
	for {
		if mode != captureNext {
			name, off, b, e = c.tail.ReadCut(ctx)
		} else {
			name, off, b, e = c.tail.Read(ctx)
		}
		if e != nil && c.log.staging() {
			e = c.log.abortGroup(e)
			if errors.Is(e, errWALRollback) {
				return c.failCapture(e)
			}
		}
		if e != storeio.ErrImageReused {
			break
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	if e == driver.ErrColumnarImageChanged || mode != captureHandoff && errors.Is(e, storeio.ErrJournalGap) {
		if e = c.rebase(ctx, Position{}); e != nil {
			return false, e
		}
		return true, nil
	}
	if e != nil || len(b) == 0 && !c.log.staging() {
		return false, e
	}
	if e = c.log.appendRecord(name, off, b); e != nil {
		c.tail.Close()
		return c.failCapture(e)
	}
	c.tail.Advance()
	c.publish(false)
	return true, nil
}

func (c *Cursor) receive(ctx context.Context, follow bool) (bool, error) {
	for {
		fresh := c.response == nil
		if fresh {
			pos := c.log.pos
			u := c.peer.url + "/wal?base=" + pos.Base + "&start=" + strconv.FormatInt(pos.End, 10)
			if follow {
				u += "&follow=1"
			}
			req, e := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
			if e != nil {
				return false, e
			}
			req.Header.Set("Authorization", "Bearer "+c.peer.token)
			resp, e := c.peer.client.Do(req)
			if e != nil {
				return false, e
			}
			switch resp.StatusCode {
			case http.StatusNoContent:
				resp.Body.Close()
				return false, nil
			case http.StatusConflict:
				resp.Body.Close()
				if e = c.rebase(ctx, Position{}); e != nil {
					return false, e
				}
				if c.log.pos == pos {
					return false, errWAL
				}
				return true, nil
			case http.StatusOK:
				c.response = resp.Body
			default:
				resp.Body.Close()
				if resp.StatusCode == http.StatusServiceUnavailable {
					return false, ErrPublisherUnavailable
				}
				return false, fmt.Errorf("journal publisher returned %d", resp.StatusCode)
			}
		}
		err := c.log.readFrame(c.response, walReceive)
		if err == nil {
			return true, nil
		}
		if errors.Is(err, errWALRollback) {
			return c.failCapture(err)
		}
		c.closeResponse()
		if fresh && err == io.EOF {
			if follow {
				return false, nil
			}
			return false, errWAL
		}
		if err != io.EOF {
			return false, err
		}
	}
}

// Handler serves immutable base objects and only the synced WAL prefix.
// Mount behind TLS just like Handler. HTTP clients can resume at a frame boundary.
func (c *Cursor) Handler(token string) http.Handler {
	if c.private {
		return http.NotFoundHandler()
	}
	objects := Handler(c.root, token)
	auth := "Bearer " + token
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/wal" {
			objects.ServeHTTP(w, r)
			return
		}
		if token == "" || subtle.ConstantTimeCompare([]byte(auth), []byte(r.Header.Get("Authorization"))) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		q := r.URL.Query()
		start, err := strconv.ParseInt(q.Get("start"), 10, 64)
		if err != nil || start < 0 || r.Method != "GET" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		c.mu.Lock()
		pos := c.pos
		closed := c.stopped
		var wake chan struct{}
		if q.Get("follow") == "1" {
			wake = make(chan struct{}, 1)
			c.watchers = append(c.watchers, wake)
			defer func() {
				c.mu.Lock()
				for i, w := range c.watchers {
					if w == wake {
						last := len(c.watchers) - 1
						c.watchers[i] = c.watchers[last]
						c.watchers[last] = nil
						c.watchers = c.watchers[:last]
						break
					}
				}
				c.mu.Unlock()
			}()
		}
		c.mu.Unlock()
		if closed {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		if pos.Base != q.Get("base") || start > pos.End {
			w.WriteHeader(http.StatusConflict)
			return
		}
		if wake == nil && start == pos.End {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		f, e := openSnapshotObject(filepath.Join(c.root, pos.Base+".wal"))
		if e != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		defer f.Close()
		w.Header().Set("Content-Type", "application/octet-stream")
		if wake != nil {
			// Frames already carry length and digest. On HTTP/1 let the
			// connection delimit this indefinite stream, avoiding a second
			// chunk header and allocation on each commit.
			if r.ProtoMajor == 1 {
				w.Header().Set("Transfer-Encoding", "identity")
			}
			ctl := http.NewResponseController(w)
			for {
				if err := writeWALRange(w, f, start, pos.End); err != nil {
					if errors.Is(err, http.ErrAbortHandler) {
						panic(err)
					}
					return
				}
				start = pos.End
				if ctl.Flush() != nil {
					return
				}
				select {
				case <-r.Context().Done():
					return
				case <-wake:
				}
				c.mu.Lock()
				next, done := c.pos, c.stopped
				c.mu.Unlock()
				if done || next.Base != pos.Base {
					return
				}
				pos = next
			}
		}
		w.Header().Set("Content-Length", strconv.FormatInt(pos.End-start, 10))
		if e = writeWALRange(w, f, start, pos.End); e != nil {
			panic(http.ErrAbortHandler)
		}
	})
}

// writeWALRange borrows scratch only while sending a published prefix.
// An idle follower retains no block. A short file read must abort the HTTP
// stream so the client never treats an incomplete prefix as a clean EOF.
func writeWALRange(w io.Writer, f io.ReaderAt, start, end int64) error {
	if start == end {
		return nil
	}
	buf := imageblock.Borrow()
	defer buf.Release()
	for start < end {
		part := buf[:min(int64(len(buf)), end-start)]
		if n, err := f.ReadAt(part, start); err != nil || n != len(part) {
			return http.ErrAbortHandler
		}
		n, err := w.Write(part)
		if err != nil {
			return err
		}
		if n != len(part) {
			return io.ErrShortWrite
		}
		start += int64(n)
	}
	return nil
}

func (c *Cursor) publish(stop bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pos = c.log.pos
	snap := c.pos
	c.posSnap.Store(&snap)
	c.stopped = c.stopped || stop
	for _, wake := range c.watchers {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

var ErrPublisherUnavailable = errors.New("journal publisher unavailable")

// Follow drains commits in order until cancellation or failure. Local
// publishers wait idle between empty polls. HTTPS mirrors keep one response
// open. Transient network errors retry after idle and are reported to Source.OnError.
// Use one consumer per cursor. The callback may inspect Position.
func (c *Cursor) Follow(ctx context.Context, idle time.Duration, published func(Position)) error {
	if idle <= 0 {
		return errors.New("expected a positive idle interval")
	}
	ctx, cancel := context.WithCancel(ctx)
	c.mu.Lock()
	if c.cancel != nil || c.stopped {
		c.mu.Unlock()
		cancel()
		return errors.New("cursor closed or following")
	}
	c.cancel = cancel
	c.mu.Unlock()
	defer func() {
		cancel()
		c.step.Lock()
		c.closeResponse()
		c.step.Unlock()
		c.mu.Lock()
		c.cancel = nil
		c.mu.Unlock()
	}()
	var timer *time.Timer
	for {
		ok, e := c.next(ctx, true)
		if e != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			var transport net.Error
			if c.local != nil || (!errors.As(e, &transport) && !errors.Is(e, io.ErrUnexpectedEOF) && !errors.Is(e, ErrPublisherUnavailable)) {
				return e
			}
			if c.onError != nil {
				c.onError(e)
			}
		}
		if ok {
			if published != nil {
				published(c.Position())
			}
			continue
		}
		if timer == nil {
			timer = time.NewTimer(idle)
			defer timer.Stop()
		} else {
			timer.Reset(idle)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *Cursor) Close() error {
	c.mu.Lock()
	c.stopped = true
	if c.cancel != nil {
		c.cancel()
	}
	c.mu.Unlock()
	c.step.Lock()
	defer c.step.Unlock()
	if c.unlock == nil {
		return nil
	}
	var retain [32]byte
	if c.local != nil && c.fault == nil && c.log.f != nil {
		// An unread split can prevent a new checkpoint. Preserve the old
		// transfer key in that case. Resume checks the exact WAL tip.
		if err := c.checkpoint(context.Background(), c.checkpointKey != ([32]byte{})); err == nil || errors.Is(err, storeio.ErrJournalGap) {
			retain = c.checkpointKey
		}
	}
	c.closeResponse()
	c.publish(true)
	var err error
	if c.log.f != nil {
		err = c.log.f.Close()
	}
	c.tail.Detach(retain)
	c.unlock()
	c.unlock = nil
	return err
}
