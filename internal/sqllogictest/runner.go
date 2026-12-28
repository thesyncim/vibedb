package sqllogictest

import (
	"context"
	"crypto/md5"
	stdsql "database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	_ "github.com/thesyncim/vibedb/sql/driver"
)

const (
	defaultMaxFailures = 20
	maxDiffPreview     = 16
)

// Options configures a SQLLogicTest Runner.
type Options struct {
	// OpenDB opens a fresh *sql.DB for each executed script.
	// If nil, DefaultOpenDB is used (a fresh temporary VibeDB database).
	OpenDB func(ctx context.Context) (db *stdsql.DB, cleanup func() error, err error)

	// Dialects lists the active dialect names matched against skipif/onlyif.
	// Defaults to ["vibedb", "postgresql"].
	Dialects []string

	// FailFast stops executing a script upon the first assertion failure.
	FailFast bool

	// MaxFailures caps the number of recorded failures per script (default 20).
	MaxFailures int
}

// Failure captures a single failed statement or query assertion with full
// file:line, SQL, and expected-vs-actual diagnostics.
type Failure struct {
	File     string
	Line     int
	SQL      string
	Expected string
	Actual   string
	Message  string
}

func (f Failure) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s:%d: %s", f.File, f.Line, f.Message)
	if f.SQL != "" {
		b.WriteString("\n  SQL:\n    ")
		b.WriteString(strings.ReplaceAll(strings.TrimSpace(f.SQL), "\n", "\n    "))
	}
	if f.Expected != "" || f.Actual != "" {
		b.WriteString("\n  Expected:\n    ")
		b.WriteString(strings.ReplaceAll(f.Expected, "\n", "\n    "))
		b.WriteString("\n  Actual:\n    ")
		b.WriteString(strings.ReplaceAll(f.Actual, "\n", "\n    "))
	}
	return b.String()
}

// Report summarizes the execution of a single SQLLogicTest script.
type Report struct {
	File          string
	Executed      int
	Skipped       int
	Statements    int
	Queries       int
	HashThreshold int
	Halted        bool
	Failures      []Failure
}

// Err returns nil if the report has no failures, or a formatted error listing
// all recorded failures.
func (r *Report) Err() error {
	if r == nil || len(r.Failures) == 0 {
		return nil
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s: %d SQLLogicTest failure(s):", r.File, len(r.Failures))
	for _, f := range r.Failures {
		b.WriteString("\n\n")
		b.WriteString(f.Error())
	}
	return errors.New(b.String())
}

// Runner executes SQLLogicTest scripts against a *sql.DB.
type Runner struct {
	openDB      func(ctx context.Context) (*stdsql.DB, func() error, error)
	dialects    bytemap.Set
	failFast    bool
	maxFailures int
}

// NewRunner constructs a Runner with the given Options.
func NewRunner(opts Options) *Runner {
	openDB := opts.OpenDB
	if openDB == nil {
		openDB = DefaultOpenDB
	}
	var dialects bytemap.Set
	if len(opts.Dialects) == 0 {
		dialects.AddString("vibedb")
		dialects.AddString("postgresql")
	} else {
		var buf [32]byte
		for _, d := range opts.Dialects {
			if d = strings.TrimSpace(d); d != "" {
				n := buf[:0]
				for i := range len(d) {
					c := d[i]
					if c >= 'A' && c <= 'Z' {
						c += 'a' - 'A'
					}
					n = append(n, c)
				}
				dialects.Add(n)
			}
		}
	}
	maxFailures := opts.MaxFailures
	if maxFailures <= 0 {
		maxFailures = defaultMaxFailures
	}
	return &Runner{
		openDB:      openDB,
		dialects:    dialects,
		failFast:    opts.FailFast,
		maxFailures: maxFailures,
	}
}

// DefaultOpenDB opens a fresh VibeDB *sql.DB stored in a temporary directory.
func DefaultOpenDB(_ context.Context) (*stdsql.DB, func() error, error) {
	dir, err := os.MkdirTemp("", "vibedb-slt-*")
	if err != nil {
		return nil, nil, fmt.Errorf("create temp dir: %w", err)
	}
	db, err := stdsql.Open("vibedb", filepath.Join(dir, "slt.vdb"))
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, nil, fmt.Errorf("open vibedb: %w", err)
	}
	db.SetMaxOpenConns(1)
	cleanup := func() error {
		closeErr := db.Close()
		rmErr := os.RemoveAll(dir)
		if closeErr != nil {
			return closeErr
		}
		return rmErr
	}
	return db, cleanup, nil
}

// RunFile parses and executes a single .test file using the default Runner.
func RunFile(ctx context.Context, path string) (*Report, error) {
	return NewRunner(Options{}).RunFile(ctx, path)
}

// RunDir discovers and executes all .test files under dir using the default Runner.
func RunDir(ctx context.Context, dir string) ([]*Report, error) {
	return NewRunner(Options{}).RunDir(ctx, dir)
}

// RunFS discovers and executes all .test files matching pattern in fsys using
// the default Runner.
func RunFS(ctx context.Context, fsys fs.FS, pattern string) ([]*Report, error) {
	return NewRunner(Options{}).RunFS(ctx, fsys, pattern)
}

// RunFile parses and executes a single .test file from disk.
func (r *Runner) RunFile(ctx context.Context, path string) (*Report, error) {
	script, err := ParseFile(path)
	if err != nil {
		return nil, err
	}
	return r.RunScript(ctx, script)
}

// RunReader parses and executes a .test script from rd.
func (r *Runner) RunReader(ctx context.Context, name string, rd io.Reader) (*Report, error) {
	script, err := Parse(name, rd)
	if err != nil {
		return nil, err
	}
	return r.RunScript(ctx, script)
}

// RunDir walks dir recursively and executes every .test file in sorted order.
func (r *Runner) RunDir(ctx context.Context, dir string) ([]*Report, error) {
	var files []string
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".test") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(files)

	reports := make([]*Report, 0, len(files))
	var errs []error
	for _, f := range files {
		if r.recordRun(ctx, &reports, &errs, func() (*Report, error) {
			return r.RunFile(ctx, f)
		}) {
			break
		}
	}
	return reports, errors.Join(errs...)
}

func (r *Runner) recordRun(ctx context.Context, reports *[]*Report, errs *[]error, run func() (*Report, error)) bool {
	if err := ctx.Err(); err != nil {
		*errs = append(*errs, err)
		return true
	}
	rep, runErr := run()
	if rep != nil {
		*reports = append(*reports, rep)
	}
	if runErr != nil {
		*errs = append(*errs, runErr)
		return r.failFast
	}
	return false
}

// RunFS executes every file matching pattern (via fs.Glob) in fsys in sorted order.
// If pattern is empty, all *.test files found by walking fsys are executed.
func (r *Runner) RunFS(ctx context.Context, fsys fs.FS, pattern string) ([]*Report, error) {
	var matches []string
	if pattern != "" {
		var err error
		matches, err = fs.Glob(fsys, pattern)
		if err != nil {
			return nil, err
		}
	} else {
		err := fs.WalkDir(fsys, ".", func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if !d.IsDir() && strings.HasSuffix(d.Name(), ".test") {
				matches = append(matches, path)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	sort.Strings(matches)

	reports := make([]*Report, 0, len(matches))
	var errs []error
	for _, name := range matches {
		if r.recordRun(ctx, &reports, &errs, func() (*Report, error) {
			data, err := fs.ReadFile(fsys, name)
			if err != nil {
				return nil, fmt.Errorf("%s: read: %w", name, err)
			}
			script, err := ParseBytes(name, data)
			if err != nil {
				return nil, err
			}
			return r.RunScript(ctx, script)
		}) {
			break
		}
	}
	return reports, errors.Join(errs...)
}

type labelEntry struct {
	count int
	hash  [md5.Size]byte
	line  int
}

type labelTable struct {
	index   bytemap.Table[uint32]
	entries []labelEntry
}

type execSession struct {
	conn *stdsql.Conn
	tx   *stdsql.Tx
}

func (s *execSession) close() error {
	var txErr error
	if s.tx != nil {
		txErr = s.tx.Rollback()
		s.tx = nil
	}
	connErr := s.conn.Close()
	if txErr != nil && !errors.Is(txErr, stdsql.ErrTxDone) {
		return txErr
	}
	return connErr
}

func (s *execSession) execContext(ctx context.Context, query string) (stdsql.Result, error) {
	switch classifyTxControl(query) {
	case txControlBegin:
		if s.tx != nil {
			return nil, errors.New("transaction already active")
		}
		tx, err := s.conn.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		s.tx = tx
		return nil, nil
	case txControlCommit:
		if s.tx == nil {
			return nil, errors.New("no active transaction to commit")
		}
		tx := s.tx
		s.tx = nil
		return nil, tx.Commit()
	case txControlRollback:
		if s.tx == nil {
			return nil, errors.New("no active transaction to rollback")
		}
		tx := s.tx
		s.tx = nil
		return nil, tx.Rollback()
	default:
		if s.tx != nil {
			return s.tx.ExecContext(ctx, query)
		}
		return s.conn.ExecContext(ctx, query)
	}
}

func (s *execSession) queryContext(ctx context.Context, query string) (*stdsql.Rows, error) {
	if s.tx != nil {
		return s.tx.QueryContext(ctx, query)
	}
	return s.conn.QueryContext(ctx, query)
}

// RunScript executes a parsed Script against a fresh database opened by r.openDB.
func (r *Runner) RunScript(ctx context.Context, script *Script) (report *Report, retErr error) {
	if script == nil {
		return nil, errors.New("sqllogictest: nil script")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	db, cleanup, err := r.openDB(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: open db: %w", script.File, err)
	}
	defer func() {
		if cleanup != nil {
			if cerr := cleanup(); cerr != nil && retErr == nil {
				retErr = fmt.Errorf("%s: cleanup db: %w", script.File, cerr)
			}
		}
	}()

	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: acquire conn: %w", script.File, err)
	}
	sess := &execSession{conn: conn}
	defer func() {
		if cerr := sess.close(); cerr != nil && retErr == nil {
			retErr = fmt.Errorf("%s: close conn: %w", script.File, cerr)
		}
	}()

	report = &Report{File: script.File}
	var labels labelTable

	for i := range script.Records {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		rec := &script.Records[i]
		if !r.shouldExecute(rec) {
			report.Skipped++
			continue
		}

		switch rec.Kind {
		case RecordHalt:
			report.Halted = true
			return report, report.Err()

		case RecordHashThreshold:
			report.HashThreshold = rec.HashThreshold

		case RecordStatement:
			report.Executed++
			report.Statements++
			if fail := r.execStatement(ctx, sess, script.File, rec); fail != nil {
				report.Failures = append(report.Failures, *fail)
				if r.failFast || len(report.Failures) >= r.maxFailures {
					return report, report.Err()
				}
			}

		case RecordQuery:
			report.Executed++
			report.Queries++
			if fail := r.execQuery(ctx, sess, script.File, rec, &labels); fail != nil {
				report.Failures = append(report.Failures, *fail)
				if r.failFast || len(report.Failures) >= r.maxFailures {
					return report, report.Err()
				}
			}
		}
	}

	return report, report.Err()
}

func (r *Runner) shouldExecute(rec *Record) bool {
	for _, d := range rec.SkipIf {
		if r.dialects.HasString(d) {
			return false
		}
	}
	if len(rec.OnlyIf) > 0 {
		matched := false
		for _, d := range rec.OnlyIf {
			if r.dialects.HasString(d) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func (r *Runner) execStatement(ctx context.Context, sess *execSession, file string, rec *Record) *Failure {
	_, err := sess.execContext(ctx, rec.SQL)
	if rec.ExpectError {
		if err == nil {
			exp := "an error"
			if rec.ErrorRegex != "" {
				exp = fmt.Sprintf("error matching /%s/", rec.ErrorRegex)
			}
			return &Failure{
				File:     file,
				Line:     rec.Line,
				SQL:      rec.SQL,
				Expected: exp,
				Actual:   "statement succeeded (nil error)",
				Message:  "expected statement to fail, but it succeeded",
			}
		}
		if rec.ErrorRegex != "" {
			re := rec.errorRe
			if re == nil {
				var compErr error
				re, compErr = regexp.Compile(rec.ErrorRegex)
				if compErr != nil {
					return &Failure{
						File:    file,
						Line:    rec.Line,
						SQL:     rec.SQL,
						Message: fmt.Sprintf("invalid error regex %q: %v", rec.ErrorRegex, compErr),
					}
				}
			}
			if !re.MatchString(err.Error()) {
				return &Failure{
					File:     file,
					Line:     rec.Line,
					SQL:      rec.SQL,
					Expected: fmt.Sprintf("error matching /%s/", rec.ErrorRegex),
					Actual:   err.Error(),
					Message:  "statement error did not match expected regex",
				}
			}
		}
		return nil
	}

	if err != nil {
		return &Failure{
			File:     file,
			Line:     rec.Line,
			SQL:      rec.SQL,
			Expected: "statement ok",
			Actual:   err.Error(),
			Message:  "statement failed unexpectedly",
		}
	}
	return nil
}

func (r *Runner) execQuery(
	ctx context.Context,
	sess *execSession,
	file string,
	rec *Record,
	labels *labelTable,
) *Failure {
	rows, err := sess.queryContext(ctx, rec.SQL)
	if err != nil {
		return &Failure{
			File:     file,
			Line:     rec.Line,
			SQL:      rec.SQL,
			Expected: "query ok",
			Actual:   err.Error(),
			Message:  "query failed unexpectedly",
		}
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return &Failure{
			File:    file,
			Line:    rec.Line,
			SQL:     rec.SQL,
			Message: fmt.Sprintf("read result columns: %v", err),
		}
	}
	nCols := len(rec.ColTypes)
	if len(cols) != nCols {
		return &Failure{
			File:     file,
			Line:     rec.Line,
			SQL:      rec.SQL,
			Expected: fmt.Sprintf("%d column(s) (%s)", nCols, rec.ColTypes),
			Actual:   fmt.Sprintf("%d column(s) (%v)", len(cols), cols),
			Message:  "column count mismatch",
		}
	}

	scanVals := make([]any, nCols)
	scanPtrs := make([]any, nCols)
	for i := range scanVals {
		scanPtrs[i] = &scanVals[i]
	}

	// Fast streaming O(1)-memory path when nosort and only hash/label verification is needed.
	if rec.Sort == SortNone && (rec.ExpectedHash != "" || !rec.HasResults) {
		h := md5.New()
		count, _, fail := scanFormattedCells(rows, file, rec, scanVals, scanPtrs, h, nil)
		if fail != nil {
			return fail
		}
		var sumBuf [md5.Size]byte
		h.Sum(sumBuf[:0])
		if rec.ExpectedHash != "" {
			if fail := checkQueryHash(file, rec, count, sumBuf); fail != nil {
				return fail
			}
		}
		return verifyLabel(file, rec, count, sumBuf, labels)
	}

	// Materialize formatted values for sorting or literal comparison.
	_, actualValues, fail := scanFormattedCells(rows, file, rec, scanVals, scanPtrs, nil, nil)
	if fail != nil {
		return fail
	}

	applySort(actualValues, nCols, rec.Sort)

	if rec.ExpectedHash != "" {
		digest := hashValuesRaw(actualValues)
		if fail := checkQueryHash(file, rec, len(actualValues), digest); fail != nil {
			return fail
		}
		return verifyLabel(file, rec, len(actualValues), digest, labels)
	}

	if rec.HasResults {
		expected := rec.ExpectedValues
		if rec.Sort != SortNone && len(expected) > 0 {
			expected = slices.Clone(expected)
			applySort(expected, nCols, rec.Sort)
		}
		if !slices.Equal(actualValues, expected) {
			return &Failure{
				File:     file,
				Line:     rec.Line,
				SQL:      rec.SQL,
				Expected: formatValueList(expected, nCols),
				Actual:   formatValueList(actualValues, nCols),
				Message:  describeMismatch(expected, actualValues, nCols),
			}
		}
	}

	if rec.Label != "" {
		digest := hashValuesRaw(actualValues)
		return verifyLabel(file, rec, len(actualValues), digest, labels)
	}
	return nil
}

func scanFormattedCells(
	rows *stdsql.Rows,
	file string,
	rec *Record,
	scanVals, scanPtrs []any,
	h io.Writer,
	values []string,
) (int, []string, *Failure) {
	count := 0
	for rows.Next() {
		if err := rows.Scan(scanPtrs...); err != nil {
			return 0, nil, &Failure{
				File:    file,
				Line:    rec.Line,
				SQL:     rec.SQL,
				Message: fmt.Sprintf("scan row: %v", err),
			}
		}
		for i := range len(rec.ColTypes) {
			formatted, ferr := formatValue(rec.ColTypes[i], scanVals[i])
			if ferr != nil {
				return 0, nil, &Failure{
					File:    file,
					Line:    rec.Line,
					SQL:     rec.SQL,
					Message: fmt.Sprintf("format column %d (%c): %v", i, rec.ColTypes[i], ferr),
				}
			}
			if h != nil {
				_, _ = io.WriteString(h, formatted)
				_, _ = io.WriteString(h, "\n")
				count++
			} else {
				values = append(values, formatted)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return 0, nil, &Failure{
			File:    file,
			Line:    rec.Line,
			SQL:     rec.SQL,
			Message: fmt.Sprintf("rows iteration error: %v", err),
		}
	}
	return count, values, nil
}
