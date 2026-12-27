package query

import (
	"bufio"
	"errors"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

type spillRun struct {
	section *groupSection
	path    string
	size    int64
}

type spillManager struct {
	batch        [2]*groupBatch
	phase        int
	output       *spillOutput
	dir          string
	files        *bytemap.Set
	columns      []planColumn
	groupScalars int
	budget       *aggregateBudget
	limit        int64
	live         int64
	cancel       *CancelFlag
	// removeFile is a test seam for hostile-filesystem cleanup failures. A nil
	// hook is the production fast path and calls os.Remove directly.
	removeFile func(string) error
	// runs and size tally what this execution spilled, and are folded into
	// ExecStats when it ends. The manager counts into itself rather than
	// through a pointer to the caller's ExecStats because that pointer was the
	// last thing forcing a warm execution to allocate: an ExecStats is a
	// quarter-kilobyte struct, and addressing the local one made escape
	// analysis move it to the heap on every single call, spilling or not.
	runs uint64
	size int64
}

// newSpillManager reuses files as its live-run set. An execution that never
// spills — the overwhelming majority — must not pay for a map it never writes
// to, so the set is created on the first create and handed back by cleanup for
// the next execution to reuse.
func newSpillManager(
	dir string,
	files *bytemap.Set,
	columns []planColumn,
	groupScalars int,
	budget *aggregateBudget,
	limit int64,
	cancel *CancelFlag,
) spillManager {
	manager := spillManager{
		dir: dir, files: files, columns: columns, groupScalars: groupScalars,
		budget: budget, limit: limit, cancel: cancel,
	}
	if files != nil && files.Len() > 0 {
		var missing []string
		files.Iterate(func(key []byte) bool {
			path := string(key)
			info, err := os.Stat(path)
			switch {
			case err == nil:
				manager.live = saturatedBytes(manager.live, info.Size())
			case errors.Is(err, os.ErrNotExist):
				missing = append(missing, path)
			default:
				// An unstatable leftover still consumes unknown storage. Charge
				// the whole quota so another run cannot be admitted on the
				// assumption that it disappeared.
				if limit >= 0 {
					manager.live = limit
				}
			}
			return true
		})
		for _, path := range missing {
			files.DeleteString(path)
		}
	}
	return manager
}

type spillQuotaWriter struct {
	dst       io.Writer
	remaining int64
	limit     int64
	cancel    *CancelFlag
}

func (w *spillQuotaWriter) Write(src []byte) (int, error) {
	if err := cancellationError(w.cancel); err != nil {
		return 0, err
	}
	if w.limit >= 0 && int64(len(src)) > w.remaining {
		return 0, &SpillBudgetError{
			Bytes: saturatedBytes(w.limit, 1),
			Limit: w.limit,
		}
	}
	n, err := w.dst.Write(src)
	if w.limit >= 0 {
		w.remaining -= int64(n)
	}
	return n, err
}

// A manager writes one run at a time. Allocate the writer only on first
// spill and reset its budget after each merge changes the live byte count.
type spillOutput struct {
	buf   *bufio.Writer
	quota spillQuotaWriter
}

func (s *spillManager) writer(file *os.File) io.Writer {
	if s.limit < 0 && s.cancel == nil {
		return file
	}
	if s.output == nil {
		s.output = new(spillOutput)
	}
	s.output.quota = spillQuotaWriter{
		dst: file, remaining: max(s.limit-s.live, 0), limit: s.limit,
		cancel: s.cancel,
	}
	return &s.output.quota
}

func (s *spillManager) runWriter(f *os.File, size int) *bufio.Writer {
	if s.output == nil {
		s.output = new(spillOutput)
	}
	dst := s.writer(f)
	if s.output.buf == nil {
		s.output.buf = bufio.NewWriterSize(dst, size)
	} else {
		s.output.buf.Reset(dst)
	}
	return s.output.buf
}

func (s *spillManager) create(pattern string) (*os.File, error) {
	if err := cancellationError(s.cancel); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(s.dir, pattern)
	if err == nil {
		if s.files == nil {
			s.files = bytemap.NewSet(8)
		}
		s.files.AddString(f.Name())
	}
	return f, err
}

func (s *spillManager) unlink(path string) error {
	if s.removeFile != nil {
		return s.removeFile(path)
	}
	return os.Remove(path)
}

func (s *spillManager) finish(f *os.File) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	// A run is scratch that dies with the statement: it is never synced.
	info, err := f.Stat()
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return spillRun{}, err
	}
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	run := spillRun{path: f.Name(), size: info.Size()}
	if s.limit >= 0 && (run.size > s.limit-s.live) {
		budgetErr := &SpillBudgetError{
			Bytes: saturatedBytes(s.live, run.size),
			Limit: s.limit,
		}
		if removeErr := s.unlink(run.path); removeErr != nil &&
			!errors.Is(removeErr, os.ErrNotExist) {
			// The rejected run still occupies disk. Keep it tracked and charge
			// its actual size so cleanup and the next execution cannot pretend
			// the quota was reclaimed.
			s.live = saturatedBytes(s.live, run.size)
			return spillRun{}, errors.Join(budgetErr, removeErr)
		}
		if s.files != nil {
			s.files.DeleteString(run.path)
		}
		return spillRun{}, budgetErr
	}
	s.runs++
	s.size = saturatedBytes(s.size, run.size)
	s.live = saturatedBytes(s.live, run.size)
	return run, nil
}

func (s *spillManager) remove(run spillRun) error {
	if run.section != nil {
		b := run.section.batch
		b.live--
		if b.live == 0 {
			s.live = max(0, s.live-b.file.offset)
			return b.file.close()
		}
		return nil
	}
	if err := s.unlink(run.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if s.files != nil {
		s.files.DeleteString(run.path)
	}
	s.live = max(s.live-run.size, 0)
	return nil
}

// cleanup removes every run this execution left behind and returns the emptied
// set so the next execution can reuse its buckets.
func (s *spillManager) cleanup() (*bytemap.Set, error) {
	var cleanupErr error
	for phase, b := range s.batch {
		if b != nil {
			if err := b.release(phase); err != nil {
				cleanupErr = errors.Join(cleanupErr, err)
			}
			s.batch[phase] = nil
		}
	}
	if s.files != nil && s.files.Len() > 0 {
		var removed []string
		s.files.Iterate(func(key []byte) bool {
			path := string(key)
			if err := s.unlink(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				cleanupErr = errors.Join(cleanupErr, err)
				return true
			}
			removed = append(removed, path)
			return true
		})
		if cleanupErr == nil {
			s.files.Reset()
		} else {
			for _, path := range removed {
				s.files.DeleteString(path)
			}
		}
	}
	if cleanupErr == nil {
		s.live = 0
	}
	return s.files, cleanupErr
}

func (s *spillManager) writeRows(p *plan, rows []fileRow) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	slices.SortStableFunc(rows, p.compareFileRows)
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	f, err := s.create("vibejson-query-rows-*")
	if err != nil {
		return spillRun{}, err
	}
	w := s.runWriter(f, 64<<10)
	if _, err := w.Write(spillRowsMagic[:]); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	buf := make([]byte, 4, 4096)
	for i := range rows {
		if err := cancellationCheckpoint(s.cancel, i); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
		buf = appendSpillRow(buf[:4], rows[i])
		if err := writeSpillFrame(w, buf); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	return s.finish(f)
}

// writeGroups sorts the group frontier by key and streams it to a run file.
//
// The sort is in place, which invalidates the caller's key-to-position index —
// so every caller either clears that index immediately after a success or is
// abandoning the execution on a failure. Sorting a copy instead would cost one
// allocation per spill for a frontier the caller is about to drop anyway.
func (s *spillManager) writeGroups(groups []fileGroup) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	if b := s.batch[s.phase]; b != nil && b.heap.order != nil {
		slices.SortFunc(groups, b.heap.order.compareFileGroups)
	} else {
		slices.SortFunc(groups, func(a, b fileGroup) int { return strings.Compare(a.key, b.key) })
	}
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	if b := s.batch[s.phase]; b != nil && b.used < maxSpillFanIn {
		return b.write(s, groups)
	}
	f, err := s.create("vibejson-query-groups-*")
	if err != nil {
		return spillRun{}, err
	}
	w := s.runWriter(f, 16<<10)
	if _, err := w.Write(spillGroupsMagic[:]); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	buf := make([]byte, 4, 4096)
	var numScratch []byte
	for i := range groups {
		if err := cancellationCheckpoint(s.cancel, i); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
		buf = appendSpillGroup(buf[:4], groups[i], &numScratch)
		if err := writeSpillFrame(w, buf); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	return s.finish(f)
}
