package query

import (
	"bufio"
	"errors"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb-ext/filespill"
	"github.com/thesyncim/vibekit/bytemap"
)

type spillRun struct {
	section *groupSection
	path    string
	size    int64
}

func (r spillRun) ext() filespill.Run { return filespill.Run{Path: r.path, Size: r.size} }

func mapFilespillErr(err error) error {
	if err == nil {
		return nil
	}
	var be *filespill.BudgetError
	if errors.As(err, &be) {
		budgetErr := &SpillBudgetError{Bytes: be.Bytes, Limit: be.Limit}
		if errors.Is(err, filespill.ErrCorrupt) {
			return errors.Join(budgetErr, err)
		}
		return budgetErr
	}
	if errors.Is(err, filespill.ErrCanceled) {
		return ErrCanceled
	}
	if errors.Is(err, filespill.ErrCorrupt) || errors.Is(err, filespill.ErrFrameTooLarge) {
		return ErrSpillCorrupt
	}
	return err
}

type spillManager struct {
	batch        [2]*groupBatch
	phase        int
	fm           *filespill.Manager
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
	// ExecStats when it ends without addressing a caller's ExecStats struct.
	runs uint64
	size int64
}

// newSpillManager reuses files as its live-run set. Non-spilling executions
// avoid allocating filespill.Manager or touching the filesystem until first use.
func newSpillManager(
	dir string,
	files *bytemap.Set,
	columns []planColumn,
	groupScalars int,
	budget *aggregateBudget,
	limit int64,
	cancel *CancelFlag,
) spillManager {
	m := spillManager{
		dir: dir, files: files, columns: columns, groupScalars: groupScalars,
		budget: budget, limit: limit, cancel: cancel,
	}
	if files != nil && files.Len() > 0 {
		m.ensureManager()
	}
	return m
}

func (s *spillManager) ensureManager() *filespill.Manager {
	if s.fm == nil {
		s.fm = filespill.NewManager(filespill.Options{
			Dir:        s.dir,
			Files:      s.files,
			Limit:      s.limit,
			RemoveFile: s.removeFile,
		})
		s.syncFromManager()
	}
	return s.fm
}

func (s *spillManager) syncFromManager() {
	if s.fm == nil {
		return
	}
	s.files = s.fm.Files()
	s.live = s.fm.LiveBytes()
	s.runs = s.fm.Runs()
	s.size = s.fm.SpilledBytes()
}

type mappedSpillWriter struct{ w io.Writer }

func (m mappedSpillWriter) Write(p []byte) (int, error) {
	n, err := m.w.Write(p)
	return n, mapFilespillErr(err)
}

func (s *spillManager) writer(file *os.File) io.Writer {
	if s.limit < 0 && s.cancel == nil {
		return file
	}
	return mappedSpillWriter{w: s.ensureManager().Writer(file)}
}

func (s *spillManager) runWriter(f *os.File, size int) *bufio.Writer {
	return s.ensureManager().RunWriter(f, size)
}

func (s *spillManager) create(pattern string) (*os.File, error) {
	if err := s.cancel.err(); err != nil {
		return nil, err
	}
	f, err := s.ensureManager().Create(pattern)
	s.syncFromManager()
	return f, mapFilespillErr(err)
}

func (s *spillManager) finish(f *os.File) (spillRun, error) {
	if err := s.cancel.err(); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	run, err := s.ensureManager().Finish(f)
	s.syncFromManager()
	if err != nil {
		return spillRun{}, mapFilespillErr(err)
	}
	return spillRun{path: run.Path, size: run.Size}, nil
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
	if s.fm == nil && s.files == nil && s.removeFile != nil {
		if err := s.removeFile(run.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		s.live = max(s.live-run.size, 0)
		return nil
	}
	err := s.ensureManager().Remove(run.ext())
	s.syncFromManager()
	return err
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
	if s.fm == nil && (s.files == nil || s.files.Len() == 0) {
		if cleanupErr == nil {
			s.live = 0
		}
		return s.files, cleanupErr
	}
	files, err := s.ensureManager().Cleanup()
	s.syncFromManager()
	s.files = files
	if err != nil {
		cleanupErr = errors.Join(cleanupErr, err)
	}
	if cleanupErr == nil {
		s.live = 0
	}
	return s.files, cleanupErr
}

func (s *spillManager) createRunWriter(prefix string, bufSize int, magic [4]byte) (*os.File, *bufio.Writer, error) {
	if err := s.cancel.err(); err != nil {
		return nil, nil, err
	}
	f, w, err := s.ensureManager().CreateRunWriter(prefix, bufSize, magic)
	s.syncFromManager()
	return f, w, mapFilespillErr(err)
}

func (s *spillManager) writeSpillStream(prefix string, bufSize int, magic [4]byte, count int, encode func([]byte, int) []byte) (spillRun, error) {
	f, w, err := s.createRunWriter(prefix, bufSize, magic)
	if err != nil {
		return spillRun{}, err
	}
	buf := make([]byte, 4, 4096)
	for i := range count {
		if err := s.cancel.checkpoint(i); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
		buf = encode(buf[:4], i)
		if err := writeSpillFrame(w, buf); err != nil {
			_ = f.Close()
			return spillRun{}, mapFilespillErr(err)
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		return spillRun{}, mapFilespillErr(err)
	}
	return s.finish(f)
}

func (s *spillManager) writeRows(p *plan, rows []fileRow) (spillRun, error) {
	if err := s.cancel.err(); err != nil {
		return spillRun{}, err
	}
	slices.SortStableFunc(rows, p.compareFileRows)
	if err := s.cancel.err(); err != nil {
		return spillRun{}, err
	}
	return s.writeSpillStream("vibejson-query-rows-*", 64<<10, spillRowsMagic, len(rows), func(buf []byte, i int) []byte {
		return appendSpillRow(buf, rows[i])
	})
}

// writeGroups sorts the group frontier by key and streams it to a run file.
func (s *spillManager) writeGroups(groups []fileGroup) (spillRun, error) {
	if err := s.cancel.err(); err != nil {
		return spillRun{}, err
	}
	if b := s.batch[s.phase]; b != nil && b.heap.order != nil {
		slices.SortFunc(groups, b.heap.order.compareFileGroups)
	} else {
		slices.SortFunc(groups, func(a, b fileGroup) int { return strings.Compare(a.key, b.key) })
	}
	if err := s.cancel.err(); err != nil {
		return spillRun{}, err
	}
	if b := s.batch[s.phase]; b != nil && b.used < maxSpillFanIn {
		return b.write(s, groups)
	}
	var numScratch []byte
	return s.writeSpillStream("vibejson-query-groups-*", 16<<10, spillGroupsMagic, len(groups), func(buf []byte, i int) []byte {
		return appendSpillGroup(buf, groups[i], &numScratch)
	})
}
