// Command vibedb-verify is the offline verify and salvage tool for vibedb store
// files and database directories. It is read-only against its input and wants a
// quiescent file, directory, or a copy: it does not take the writer lock and
// does not apply the in-place materialization rollback that opening the store
// would, so a concurrent writer may retire and reuse the extents it reads.
// Database-directory verify runs the full store verifier on every table
// primary, opens txn.vtm and table journals only to scan (it never
// appends, syncs, recycles, or removes residue), reports a table whose
// journal or decisions remain but whose primary is absent, and lists every
// unrecognized entry.
//
// Usage:
//
//	vibedb-verify verify  <store-file|database-dir|sql-catalog>
//	vibedb-verify salvage <store-file> <output-file>
//	vibedb-verify repack  <store-file> <output-file>
//	vibedb-verify backup  [--json] [--strict-single-keyspace] [--allow-foreign-build] [--fail-on-orphans] <backup-repository-dir>
//	vibedb-verify pitr    [--json] [--max-hlc-gap <duration>] [--monotonic-timestamps] [--fail-on-orphans] <pitr-archive-dir|uri>
//
// Output is one line per finding followed by a machine-parseable summary. verify
// exits non-zero on any violation; salvage and repack exit non-zero on failure
// to write their fresh store.
//
// repack reads a quiescent store through the ordinary snapshot/read path in
// lexical order and rewrites it clustered, restoring perfect scan locality and
// reclaiming the free space churn left behind. It is inline-primary only.
package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tablename"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	txnMarkerFilename    = "txn.vtm"
	txnMarkerRegionStart = 2 * storeio.TxnMarkerHeaderSize
)

func main() {
	os.Exit(run(os.Args))
}

func run(args []string) int {
	if len(args) < 2 {
		usage()
		return 2
	}
	switch args[1] {
	case "verify":
		if len(args) != 3 {
			usage()
			return 2
		}
		return runVerify(args[2])
	case "salvage":
		if len(args) != 4 {
			usage()
			return 2
		}
		return runSalvage(args[2], args[3])
	case "repack":
		if len(args) != 4 {
			usage()
			return 2
		}
		return runRepack(args[2], args[3])
	case "backup":
		return runVerifyBackup(args[2:])
	case "pitr":
		return runVerifyPITR(args[2:])
	default:
		usage()
		return 2
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage:")
	fmt.Fprintln(os.Stderr, "  vibedb-verify verify  <store-file|database-dir|sql-catalog>")
	fmt.Fprintln(os.Stderr, "  vibedb-verify salvage <store-file> <output-file>")
	fmt.Fprintln(os.Stderr, "  vibedb-verify repack  <store-file> <output-file>")
	fmt.Fprintln(os.Stderr, "  vibedb-verify backup  [--json] [--strict-single-keyspace] [--allow-foreign-build] [--fail-on-orphans] [--rate-limit-bytes <n>] <backup-repository-dir>")
	fmt.Fprintln(os.Stderr, "  vibedb-verify pitr    [--json] [--max-hlc-gap <duration>] [--monotonic-timestamps] [--fail-on-orphans] [--rate-limit-bytes <n>] [--s3-endpoint <url>] [--s3-region <region>] [--s3-path-style] <pitr-archive-dir|uri>")
}

func runVerify(path string) int {
	info, err := os.Stat(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error open=%q: %v\n", path, err)
		return 1
	}
	// A SQL catalog is the catalog file plus its <catalog>.tables directory;
	// either path verifies every table the catalog names.
	if catalog, ok := sqlCatalogPath(path, info.IsDir()); ok {
		return runVerifySQLCatalog(catalog)
	}
	if info.IsDir() {
		return runVerifyDatabase(path)
	}
	return runVerifyStore(path)
}

// sqlCatalogPath reports the SQL catalog file that path names: the catalog
// itself when <path>.tables is a directory, or the catalog beside a
// <catalog>.tables directory.
func sqlCatalogPath(path string, isDir bool) (string, bool) {
	catalog := path
	if isDir {
		trimmed, ok := strings.CutSuffix(filepath.Clean(path), sqlTablesSuffix)
		if !ok {
			return "", false
		}
		catalog = trimmed
		if info, err := os.Stat(catalog); err != nil || !info.Mode().IsRegular() {
			return "", false
		}
		return catalog, true
	}
	if info, err := os.Stat(catalog + sqlTablesSuffix); err != nil || !info.IsDir() {
		return "", false
	}
	return catalog, true
}

// verifyFile runs the full offline store verifier over one store file.
func verifyFile(path string) (durable.VerifyReport, error) {
	file, err := os.Open(path)
	if err != nil {
		return durable.VerifyReport{}, err
	}
	report, err := durable.Verify(file)
	return report, errors.Join(err, file.Close())
}

func runVerifyStore(path string) int {
	report, err := verifyFile(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error verify=%q: %v\n", path, err)
		return 1
	}
	report.Findings = append(report.Findings, journalPairingFindings(path)...)
	for _, finding := range report.Findings {
		fmt.Printf(
			"finding kind=%s offset=%d logical=%d detail=%q\n",
			finding.Kind, finding.Offset, finding.LogicalID, finding.Detail,
		)
	}
	kinds := make([]string, 0, len(report.PageCounts))
	for kind := range report.PageCounts {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	for _, kind := range kinds {
		fmt.Printf("pages kind=%s count=%d\n", kind, report.PageCounts[kind])
	}
	if report.IndexCheck != "" {
		fmt.Printf(
			"index check=%q row_terms=%d postings=%d\n",
			report.IndexCheck, report.IndexRowTerms, report.IndexPostings,
		)
	}
	fmt.Printf(
		"summary root_slot=%d generation=%d file_end=%d documents=%d free_extents=%d findings=%d unlisted=%d\n",
		report.RootSlot, report.Generation, report.FileEnd,
		report.Documents, report.FreeExtents, len(report.Findings), report.UnlistedFindings,
	)
	return printVerifyResult(report.OK(), len(report.Findings))
}

// txnVerifyFinding is one machine-parseable violation for a database
// directory. Kind values are stable diagnostics the tests pin. Member names
// the table whose store file the full store verifier rejected.
type txnVerifyFinding struct {
	Member  string
	Kind    string
	Offset  int64
	Logical uint64
	Detail  string
}

// memberVerifyReport is the full store verification of one table primary.
type memberVerifyReport struct {
	Table  string
	File   string
	Report durable.VerifyReport
}

// unknownEntry is a directory entry that is not a table primary, a
// table journal, or txn.vtm. It is listed, not treated as a violation.
type unknownEntry struct {
	Name string
	Type string
}

// journalPairingFindings applies the recovery gate open applies to the store
// file at path and its sibling recovery journal: a root that names a journal
// needs that journal, with the same identity and geometry, and a base
// generation no newer than the root. A torn newest superblock legitimately
// falls back to the older root, so only a journal that has moved past the
// selected root proves the file lost acknowledged state (open fails with
// "recovery journal is ahead of the store root").
func journalPairingFindings(path string) []durable.VerifyFinding {
	_, findings := journalPairingFindingsWithID(path)
	return findings
}

func journalPairingFindingsWithID(path string) (primaryIdentity, []durable.VerifyFinding) {
	finding := func(kind, detail string) []durable.VerifyFinding {
		return []durable.VerifyFinding{{Kind: kind, Detail: fmt.Sprintf("%s: %s", filepath.Base(path), detail)}}
	}
	id, err := readPrimaryIdentity(path)
	if err != nil {
		return primaryIdentity{}, finding("primary_unreadable", err.Error())
	}
	if id.JournalID == ([16]byte{}) {
		return id, nil
	}
	journalPath := durable.RecoveryJournalPath(path)
	file, err := os.Open(journalPath)
	if errors.Is(err, os.ErrNotExist) {
		return id, finding("journal_missing", fmt.Sprintf("root generation %d names journal %x but %s is absent",
			id.Generation, id.JournalID, filepath.Base(journalPath)))
	}
	if err != nil {
		return id, finding("journal_unreadable", err.Error())
	}
	defer file.Close()
	journal, err := storeio.InspectRecoveryJournal(file)
	if err != nil {
		return id, finding("journal_unreadable", fmt.Sprintf("%s: %v", filepath.Base(journalPath), err))
	}
	defer journal.Close()
	err = journal.Pair(storeio.RecoveryJournalPairing{
		StoreID: id.StoreID, JournalID: id.JournalID, PageSize: id.PageSize, RootGeneration: id.Generation,
	})
	switch {
	case err == nil:
		return id, nil
	case errors.Is(err, storeio.ErrRecoveryJournalEpoch):
		return id, finding("journal_ahead", fmt.Sprintf(
			"recovery journal base generation %d is ahead of the store root (slot %d, generation %d): the file lost state the journal acknowledged",
			journal.BaseGeneration(), id.RootSlot, id.Generation))
	case errors.Is(err, storeio.ErrRecoveryJournalIdentity):
		return id, finding("journal_identity", fmt.Sprintf("%s does not pair with the store root", filepath.Base(journalPath)))
	default:
		return id, finding("journal_geometry", err.Error())
	}
}

type txnVerifyReport struct {
	TxnLog    string
	Decisions int
	Journals  int
	Members   []memberVerifyReport
	Unknown   []unknownEntry
	Findings  []txnVerifyFinding
}

func (r txnVerifyReport) OK() bool { return len(r.Findings) == 0 }

func runVerifyDatabase(dir string) int {
	report, err := verifyDatabaseTxn(dir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error verify=%q: %v\n", dir, err)
		return 1
	}
	if len(report.Members) == 0 && report.Journals == 0 && report.TxnLog == "absent" {
		// Nothing here is a table store: a "result ok" would claim a check
		// that never ran.
		fmt.Fprintf(os.Stderr, "error verify=%q: no table stores found; pass a store file, a database directory or a SQL catalog (the catalog file or its %s directory)\n", dir, sqlTablesSuffix)
		return 1
	}
	return printDatabaseReport(report)
}

func printDatabaseReport(report txnVerifyReport) int {
	for _, member := range report.Members {
		result := "ok"
		if !member.Report.OK() {
			result = "fail"
		}
		fmt.Printf(
			"member table=%q file=%s documents=%d index_check=%q row_terms=%d postings=%d findings=%d unlisted=%d result=%s\n",
			member.Table, member.File, member.Report.Documents, member.Report.IndexCheck,
			member.Report.IndexRowTerms, member.Report.IndexPostings, len(member.Report.Findings),
			member.Report.UnlistedFindings, result,
		)
	}
	for _, entry := range report.Unknown {
		fmt.Printf("unknown entry=%q type=%s\n", entry.Name, entry.Type)
	}
	for _, finding := range report.Findings {
		if finding.Member != "" {
			fmt.Printf(
				"finding member=%q kind=%s offset=%d logical=%d detail=%q\n",
				finding.Member, finding.Kind, finding.Offset, finding.Logical, finding.Detail,
			)
			continue
		}
		fmt.Printf(
			"finding kind=%s offset=%d logical=%d detail=%q\n",
			finding.Kind, finding.Offset, finding.Logical, finding.Detail,
		)
	}
	fmt.Printf(
		"summary txn_log=%s decisions=%d journals=%d members=%d unknown=%d findings=%d\n",
		report.TxnLog, report.Decisions, report.Journals, len(report.Members),
		len(report.Unknown), len(report.Findings),
	)
	return printVerifyResult(report.OK(), len(report.Findings))
}

// sqlTablesSuffix names the directory that holds a SQL catalog's table
// stores beside the catalog file.
const sqlTablesSuffix = ".tables"

func appendMemberVerification(report *txnVerifyReport, name, path string) (primaryIdentity, error) {
	member, err := verifyFile(path)
	if err != nil {
		return primaryIdentity{}, err
	}
	id, pairingFindings := journalPairingFindingsWithID(path)
	member.Findings = append(member.Findings, pairingFindings...)
	report.Members = append(report.Members, memberVerifyReport{Table: name, File: filepath.Base(path), Report: member})
	for _, finding := range member.Findings {
		report.Findings = append(report.Findings, txnVerifyFinding{
			Member: name, Kind: finding.Kind, Offset: int64(finding.Offset),
			Logical: finding.LogicalID, Detail: finding.Detail,
		})
	}
	return id, nil
}

func dirEntryType(entry os.DirEntry) string {
	if entry.IsDir() {
		return "directory"
	}
	if !entry.Type().IsRegular() {
		return "other"
	}
	return "file"
}

// runVerifySQLCatalog verifies every table store a SQL catalog names, each
// with its recovery journal, reports a cataloged table whose store is
// absent, and lists the other entries of the tables directory.
func runVerifySQLCatalog(catalog string) int {
	files, _, err := sqldriver.CatalogTableFiles(catalog)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error verify=%q: %v\n", catalog, err)
		return 1
	}
	report := txnVerifyReport{TxnLog: "absent"}
	known := make(map[string]bool, 2*len(files))
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		path := files[name]
		base := filepath.Base(path)
		known[base], known[filepath.Base(durable.RecoveryJournalPath(path))] = true, true
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			report.Findings = append(report.Findings, txnVerifyFinding{
				Kind:   "missing_table",
				Detail: fmt.Sprintf("catalog names table %q but its store %s is absent", name, base),
			})
			continue
		}
		if _, err := appendMemberVerification(&report, name, path); err != nil {
			fmt.Fprintf(os.Stderr, "error verify=%q: %v\n", path, err)
			return 1
		}
	}
	entries, err := os.ReadDir(catalog + sqlTablesSuffix)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error verify=%q: %v\n", catalog, err)
		return 1
	}
	for _, entry := range entries {
		if known[entry.Name()] {
			if _, ok := strings.CutSuffix(entry.Name(), tablename.JournalSuffix); ok {
				report.Journals++
			}
			continue
		}
		report.Unknown = append(report.Unknown, unknownEntry{Name: entry.Name(), Type: dirEntryType(entry)})
	}
	return printDatabaseReport(report)
}

func verifyDatabaseTxn(dir string) (txnVerifyReport, error) {
	report := txnVerifyReport{TxnLog: "absent"}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return report, err
	}

	primaries := make(map[[16]byte]primaryIdentity)
	journals := make(map[[16]byte]journalIdentity)
	var conditionals []conditionalRecord

	for _, entry := range entries {
		base := entry.Name()
		if entry.IsDir() {
			report.Unknown = append(report.Unknown, unknownEntry{Name: base, Type: "directory"})
			continue
		}
		path := filepath.Join(dir, base)
		if name, ok := tablename.Decode(base); ok {
			id, err := appendMemberVerification(&report, name, path)
			if err != nil {
				return report, err
			}
			if id.Path != "" {
				primaries[id.StoreID] = id
			}
			continue
		}
		if _, ok := tablename.DecodeJournal(base); ok {
			id, conds, err := scanJournalPairing(path)
			if err != nil {
				report.Findings = append(report.Findings, txnVerifyFinding{
					Kind:   "journal_unreadable",
					Detail: fmt.Sprintf("%s: %v", base, err),
				})
				continue
			}
			journals[id.JournalID] = id
			report.Journals++
			conditionals = append(conditionals, conds...)
			continue
		}
		if base != txnMarkerFilename {
			report.Unknown = append(report.Unknown, unknownEntry{Name: base, Type: dirEntryType(entry)})
		}
	}
	// A clean close leaves no orphan journal: database open removes them. A
	// journal whose primary is absent therefore names a table the copy
	// lost.
	for _, journal := range journals {
		if _, ok := primaries[journal.StoreID]; ok {
			continue
		}
		name, _ := tablename.DecodeJournal(filepath.Base(journal.Path))
		report.Findings = append(report.Findings, txnVerifyFinding{
			Kind: "missing_table",
			Detail: fmt.Sprintf(
				"journal %s names table %q (store %x) but its primary is absent",
				filepath.Base(journal.Path), name, journal.StoreID,
			),
		})
	}

	markerPath := filepath.Join(dir, txnMarkerFilename)
	markerInfo, statErr := os.Stat(markerPath)
	if statErr != nil {
		if !os.IsNotExist(statErr) {
			return report, statErr
		}
		report.TxnLog = "absent"
		if len(conditionals) > 0 {
			for _, cond := range conditionals {
				report.Findings = append(report.Findings, txnVerifyFinding{
					Kind:    "in_doubt",
					Logical: cond.TxnID,
					Detail: fmt.Sprintf(
						"journal %x holds conditional txn=%d but decision log is absent",
						cond.JournalID, cond.TxnID,
					),
				})
			}
		}
		return report, nil
	}
	if !markerInfo.Mode().IsRegular() {
		report.Findings = append(report.Findings, txnVerifyFinding{
			Kind:   "txn_log_corrupt",
			Detail: "txn.vtm is not a regular file",
		})
		report.TxnLog = "unusable"
		return report, nil
	}

	marker, decisions, openErr := storeio.InspectTxnMarker(markerPath)
	if openErr != nil {
		if len(conditionals) > 0 {
			report.TxnLog = "unusable"
			report.Findings = append(report.Findings, txnVerifyFinding{
				Kind: "in_doubt",
				Detail: fmt.Sprintf(
					"decision log unusable (%v) while journals hold conditional records",
					openErr,
				),
			})
			return report, nil
		}
		if errors.Is(openErr, storeio.ErrTxnMarkerNoValidHeader) {
			// L2 mint residue: remintable when no journal holds conditionals.
			report.TxnLog = "absent"
			return report, nil
		}
		report.TxnLog = "unusable"
		report.Findings = append(report.Findings, txnVerifyFinding{
			Kind:   "txn_log_corrupt",
			Detail: openErr.Error(),
		})
		return report, nil
	}
	defer marker.Close()
	report.TxnLog = "present"

	if offset, torn := txnMarkerTornTail(markerPath, marker); torn {
		report.Findings = append(report.Findings, txnVerifyFinding{
			Kind:   "torn_decision",
			Offset: offset,
			Detail: "decision log record region ends in a torn append",
		})
	}

	markerID := decisions.MarkerID()
	epoch := decisions.Epoch()
	decisions.RangeDecisions(func(
		txnID uint64, targets []storeio.TxnTableRef) bool {
		report.Decisions++
		for _, p := range targets {
			if decisions.Retired(p.StoreID) {
				continue
			}
			primary, hasPrimary := primaries[p.StoreID]
			journal, hasJournal := journals[p.JournalID]
			switch {
			case !hasPrimary:
				report.Findings = append(report.Findings, txnVerifyFinding{
					Kind:    "missing_participant",
					Logical: txnID,
					Detail: fmt.Sprintf(
						"decision txn=%d names missing store %x",
						txnID, p.StoreID,
					),
				})
			case primary.JournalID != p.JournalID:
				report.Findings = append(report.Findings, txnVerifyFinding{
					Kind:    "missing_participant",
					Logical: txnID,
					Detail: fmt.Sprintf(
						"decision txn=%d store %x journal identity mismatch",
						txnID, p.StoreID,
					),
				})
			case !hasJournal:
				report.Findings = append(report.Findings, txnVerifyFinding{
					Kind:    "missing_participant",
					Logical: txnID,
					Detail: fmt.Sprintf(
						"decision txn=%d names missing journal %x for store %x",
						txnID, p.JournalID, p.StoreID,
					),
				})
			case journal.StoreID != p.StoreID:
				report.Findings = append(report.Findings, txnVerifyFinding{
					Kind:    "missing_participant",
					Logical: txnID,
					Detail: fmt.Sprintf(
						"decision txn=%d journal %x store identity mismatch",
						txnID, p.JournalID,
					),
				})
			}
		}
		return true
	})

	for _, cond := range conditionals {
		if cond.MarkerID != markerID || cond.MarkerEpoch != epoch {
			report.Findings = append(report.Findings, txnVerifyFinding{
				Kind:    "epoch_mismatch",
				Logical: cond.TxnID,
				Detail: fmt.Sprintf(
					"journal %x conditional txn=%d marker/epoch (%x,%d) != log (%x,%d)",
					cond.JournalID, cond.TxnID,
					cond.MarkerID, cond.MarkerEpoch,
					markerID, epoch,
				),
			})
			continue
		}
		targets, ok := decisions.Lookup(markerID, epoch, cond.TxnID)
		if !ok {
			report.Findings = append(report.Findings, txnVerifyFinding{
				Kind:    "in_doubt",
				Logical: cond.TxnID,
				Detail: fmt.Sprintf(
					"journal %x holds same-epoch conditional txn=%d with no decision",
					cond.JournalID, cond.TxnID,
				),
			})
			continue
		}
		bound := false
		for _, p := range targets {
			if p.StoreID == cond.StoreID && p.JournalID == cond.JournalID {
				bound = true
				break
			}
		}
		if !bound {
			report.Findings = append(report.Findings, txnVerifyFinding{
				Kind:    "in_doubt",
				Logical: cond.TxnID,
				Detail: fmt.Sprintf(
					"journal %x holds conditional txn=%d not named by the decision",
					cond.JournalID, cond.TxnID,
				),
			})
		}
	}
	return report, nil
}

type primaryIdentity struct {
	StoreID    [16]byte
	JournalID  [16]byte
	PageSize   uint32
	Generation uint64 // of the root recovery selects
	RootSlot   int
	Path       string
}

type journalIdentity struct {
	StoreID   [16]byte
	JournalID [16]byte
	Path      string
}

type conditionalRecord struct {
	StoreID     [16]byte
	JournalID   [16]byte
	MarkerID    [16]byte
	MarkerEpoch uint64
	TxnID       uint64
	Generation  uint64
}

func readPrimaryIdentity(path string) (primaryIdentity, error) {
	file, err := os.Open(path)
	if err != nil {
		return primaryIdentity{}, err
	}
	defer file.Close()
	bootstrap, err := storeio.DiscoverMutableInlineBootstrap(file)
	if err != nil {
		return primaryIdentity{}, err
	}
	scratch := make([]byte, bootstrap.MaxPageSize)
	_, root, slot, _, err := storeio.RecoverInlineStateRootWithFallback(
		file, bootstrap.PageSize, scratch,
	)
	if err != nil {
		return primaryIdentity{}, err
	}
	return primaryIdentity{
		StoreID: root.StoreID, JournalID: root.JournalID, PageSize: root.PageSize,
		Generation: root.Generation, RootSlot: slot, Path: path,
	}, nil
}

func scanJournalPairing(
	path string,
) (journalIdentity, []conditionalRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return journalIdentity{}, nil, err
	}
	defer file.Close()
	journal, err := storeio.InspectRecoveryJournal(file)
	if err != nil {
		return journalIdentity{}, nil, err
	}
	defer journal.Close()
	header := journal.Header()
	id := journalIdentity{
		StoreID: header.StoreID, JournalID: header.JournalID, Path: path,
	}
	if journal.Cursor() == 0 {
		return id, nil, nil
	}
	var conds []conditionalRecord
	err = journal.Replay(journal.BaseGeneration(), func(rec storeio.RecoveryRecord) error {
		if rec.Kind != storeio.RecoveryRecordKindConditionalBatch {
			return nil
		}
		conds = append(conds, conditionalRecord{
			StoreID:     header.StoreID,
			JournalID:   header.JournalID,
			MarkerID:    rec.Conditional.MarkerID,
			MarkerEpoch: rec.Conditional.MarkerEpoch,
			TxnID:       rec.Conditional.TxnID,
			Generation:  rec.Generation,
		})
		return nil
	})
	return id, conds, err
}

// txnMarkerTornTail reports whether the live record region contains non-zero
// bytes past the scanned cursor — the offline signature of a truncatable torn
// append that OpenTxnMarker leaves in place without mutating the file.
func txnMarkerTornTail(path string, marker *storeio.TxnMarkerInspection) (int64, bool) {
	if marker == nil {
		return 0, false
	}
	cursor := marker.Cursor()
	capacity := marker.Header().Capacity
	if cursor >= capacity {
		return 0, false
	}
	file, err := os.Open(path)
	if err != nil {
		return 0, false
	}
	defer file.Close()
	offset := int64(txnMarkerRegionStart) + int64(cursor)
	remain := capacity - cursor
	if remain > storeio.TxnMarkerMinSectorSize {
		remain = storeio.TxnMarkerMinSectorSize
	}
	buf := make([]byte, remain)
	n, err := file.ReadAt(buf, offset)
	if err != nil && n == 0 {
		return 0, false
	}
	for i := 0; i < n; i++ {
		if buf[i] != 0 {
			return offset, true
		}
	}
	return 0, false
}

// writeFreshStore creates outPath exclusively, invokes build to populate it,
// fsyncs the file and its parent directory, and removes outPath if any step fails.
func writeFreshStore(outPath string, build func(out *os.File) error) error {
	out, err := os.OpenFile(outPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(outPath)
		}
	}()
	buildErr := build(out)
	var syncErr error
	if buildErr == nil {
		syncErr = out.Sync()
	}
	closeErr := out.Close()
	if err := errors.Join(buildErr, syncErr, closeErr); err != nil {
		return err
	}
	if err := dbimage.SyncDir(filepath.Dir(outPath)); err != nil {
		return err
	}
	committed = true
	return nil
}

func runSalvage(srcPath, outPath string) int {
	src, err := os.Open(srcPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error open=%q: %v\n", srcPath, err)
		return 1
	}
	defer src.Close()

	var report durable.SalvageReport
	if err := writeFreshStore(outPath, func(out *os.File) error {
		var serr error
		report, serr = durable.Salvage(src, out, durable.Options{
			Backend: durable.BackendPortable,
		})
		return serr
	}); err != nil {
		fmt.Fprintf(os.Stderr, "error salvage=%q: %v\n", srcPath, err)
		return 1
	}
	fmt.Printf(
		"salvage leaves_scanned=%d buckets=%d documents=%d overflow_skipped=%d duplicate_skipped=%d output_file_end=%d\n",
		report.LeavesScanned, report.BucketsKept, report.Documents,
		report.OverflowSkipped, report.DuplicateSkipped, report.OutputFileEnd,
	)
	fmt.Println("result ok")
	return 0
}

func runRepack(srcPath, outPath string) int {
	// Repack opens the source through the ordinary read path, which needs write
	// access for its lock and any pending in-place rollback; the file itself is
	// otherwise left as it was.
	src, err := os.OpenFile(srcPath, os.O_RDWR, 0)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error open=%q: %v\n", srcPath, err)
		return 1
	}
	defer src.Close()

	var report durable.RepackReport
	if err := writeFreshStore(outPath, func(out *os.File) error {
		var rerr error
		report, rerr = durable.Repack(src, out, durable.Options{
			Backend: durable.BackendPortable,
		})
		return rerr
	}); err != nil {
		fmt.Fprintf(os.Stderr, "error repack=%q: %v\n", srcPath, err)
		return 1
	}
	fmt.Printf(
		"repack documents=%d source_file_end=%d output_file_end=%d\n",
		report.Documents, report.SourceFileEnd, report.OutputFileEnd,
	)
	fmt.Println("result ok")
	return 0
}
