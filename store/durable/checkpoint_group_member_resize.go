package durable

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Growing and shrinking a WAL-backed group are device-silent, like every other
// structural change of its members: AddMemberAt and RemoveMemberAt record the
// replicated index at which the member joins or leaves, and the next group
// checkpoint whose cut reaches that index publishes the root vector with (or
// without) it. A vector at cut names a member iff joinedAt <= cut < leftAt, so
// the members a recovery opens always match the replicated state at its cut,
// whichever checkpoint (budget, pressure or explicit) publishes it. Neither
// call checkpoints, so applying the index never waits on a group fold.
//
// The member files are what the root vector cannot describe. A joined
// member's file is linked before any vector names it, and a departed member's
// file is unlinked only after a vector stops naming it; in between, the
// directory-membership proof on open would reject the file. The member intent
// file lists exactly those files (name and store identity). It is rewritten
// durably before a file enters that state and trimmed when a checkpoint
// settles it. On open, a listed file the selected vector does not name is
// dead (the recovery cut does not include it) and is removed; one the vector
// names is kept.
const (
	checkpointMemberIntentFilename = "checkpoint-member.intent"
	checkpointMemberIntentTemp     = ".checkpoint-member.intent.tmp"
	checkpointMemberStagingSuffix  = ".grow"
	checkpointMemberIntentMaxBase  = 255
)

// memberDepartureTestHook runs after a published vector dropped departing
// members and before their files are unlinked. Tests only.
var memberDepartureTestHook func()

var checkpointMemberIntentMagic = [8]byte{'V', 'I', 'B', 'E', 'C', 'M', 'I', 0}

type checkpointMemberIntent struct {
	storeID [16]byte
	base    string
}

// memberStagingName is the reserved name a new member file is created under
// before it is linked at base. Only AddMemberAt creates names of this shape,
// and a staged file is never a member, so open removes any it finds.
func memberStagingName(base string) string {
	return "." + base + checkpointMemberStagingSuffix
}

func encodeCheckpointMemberIntents(intents []checkpointMemberIntent) ([]byte, error) {
	buf := make([]byte, 0, 12+len(intents)*(16+2+64)+sha256.Size)
	buf = append(buf, checkpointMemberIntentMagic[:]...)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(intents)))
	for _, intent := range intents {
		if intent.base == "" || len(intent.base) > checkpointMemberIntentMaxBase ||
			intent.base != filepath.Base(intent.base) || intent.storeID == ([16]byte{}) {
			return nil, fmt.Errorf("%w: member intent %q", ErrCheckpointGroupCorrupt, intent.base)
		}
		buf = append(buf, intent.storeID[:]...)
		buf = binary.LittleEndian.AppendUint16(buf, uint16(len(intent.base)))
		buf = append(buf, intent.base...)
	}
	sum := sha256.Sum256(buf)
	return append(buf, sum[:]...), nil
}

func decodeCheckpointMemberIntents(src []byte) ([]checkpointMemberIntent, error) {
	corrupt := fmt.Errorf("%w: member intent", ErrCheckpointGroupCorrupt)
	if len(src) < 12+sha256.Size || !bytes.Equal(src[:8], checkpointMemberIntentMagic[:]) {
		return nil, corrupt
	}
	body := src[:len(src)-sha256.Size]
	if sum := sha256.Sum256(body); !bytes.Equal(sum[:], src[len(body):]) {
		return nil, corrupt
	}
	count := binary.LittleEndian.Uint32(body[8:12])
	rest := body[12:]
	intents := make([]checkpointMemberIntent, 0, min(int(count), len(rest)/19))
	for range count {
		if len(rest) < 18 {
			return nil, corrupt
		}
		var intent checkpointMemberIntent
		copy(intent.storeID[:], rest[:16])
		n := int(binary.LittleEndian.Uint16(rest[16:18]))
		if n == 0 || n > checkpointMemberIntentMaxBase || len(rest) < 18+n {
			return nil, corrupt
		}
		intent.base = string(rest[18 : 18+n])
		if intent.base != filepath.Base(intent.base) || intent.storeID == ([16]byte{}) {
			return nil, corrupt
		}
		intents = append(intents, intent)
		rest = rest[18+n:]
	}
	if len(rest) != 0 {
		return nil, corrupt
	}
	return intents, nil
}

// writeCheckpointMemberIntents durably replaces the intent file (write and
// sync a temporary, rename it over, sync the directory); an empty list
// removes it.
func writeCheckpointMemberIntents(log *TxnLog, intents []checkpointMemberIntent) error {
	if len(intents) == 0 {
		if err := log.root.Remove(checkpointMemberIntentFilename); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	}
	encoded, err := encodeCheckpointMemberIntents(intents)
	if err != nil {
		return err
	}
	file, err := log.root.OpenFile(checkpointMemberIntentTemp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(encoded)
	if writeErr == nil {
		writeErr = file.Sync()
	}
	if err := errors.Join(writeErr, file.Close()); err != nil {
		_ = log.root.Remove(checkpointMemberIntentTemp)
		return err
	}
	if err := log.root.Rename(checkpointMemberIntentTemp, checkpointMemberIntentFilename); err != nil {
		_ = log.root.Remove(checkpointMemberIntentTemp)
		return err
	}
	return syncTxnLogDirectory(log.root)
}

// settleCheckpointMemberIntents runs on open, after the root vector is
// selected and before the directory-membership proof. It removes staged
// member files, and every listed member file the vector does not name.
func settleCheckpointMemberIntents(log *TxnLog, members []storeio.RootVectorMember) error {
	removed := false
	remove := func(name string) error {
		for _, entry := range []string{name, filepath.Base(RecoveryJournalPath(name))} {
			if err := log.root.Remove(entry); err == nil {
				removed = true
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		return nil
	}
	entries, err := fs.ReadDir(log.root.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") && strings.HasSuffix(name, checkpointMemberStagingSuffix) {
			if err := remove(name); err != nil {
				return err
			}
		}
	}
	_ = log.root.Remove(checkpointMemberIntentTemp)

	file, err := log.root.Open(checkpointMemberIntentFilename)
	if errors.Is(err, os.ErrNotExist) {
		if removed {
			return syncTxnLogDirectory(log.root)
		}
		return nil
	}
	if err != nil {
		return err
	}
	encoded, readErr := io.ReadAll(file)
	if err := errors.Join(readErr, file.Close()); err != nil {
		return err
	}
	intents, err := decodeCheckpointMemberIntents(encoded)
	if err != nil {
		return err
	}
	for _, intent := range intents {
		if slices.ContainsFunc(members, func(m storeio.RootVectorMember) bool {
			return m.StoreID == intent.storeID
		}) {
			continue
		}
		member, openErr := log.root.Open(intent.base)
		if errors.Is(openErr, os.ErrNotExist) {
			if err := remove(intent.base); err != nil {
				return err
			}
			continue
		}
		if openErr != nil {
			return openErr
		}
		bootstrap, discoverErr := storeio.DiscoverMutableInlineBootstrap(member)
		if err := errors.Join(discoverErr, member.Close()); err != nil {
			return fmt.Errorf("%w: member intent file %q: %w", ErrCheckpointGroupCorrupt, intent.base, err)
		}
		if bootstrap.StoreID != intent.storeID {
			// The name was reused by a later member; this entry is stale.
			continue
		}
		if err := remove(intent.base); err != nil {
			return err
		}
	}
	if removed {
		if err := syncTxnLogDirectory(log.root); err != nil {
			return err
		}
	}
	return writeCheckpointMemberIntents(log, nil)
}

// walBackedVectorMembers returns the members a root vector at cut names. With
// nothing pending it is members itself; otherwise the subset, built in dst.
func walBackedVectorMembers(dst, members []checkpointGroupMember, cut uint64) []checkpointGroupMember {
	included := func(m checkpointGroupMember) bool {
		return m.joinedAt <= cut && (m.leftAt == 0 || cut < m.leftAt)
	}
	pending := false
	for _, m := range members {
		if !included(m) {
			pending = true
			break
		}
	}
	if !pending {
		return members
	}
	dst = dst[:0]
	for _, m := range members {
		if included(m) {
			dst = append(dst, m)
		}
	}
	return dst
}

// walBackedMembershipCrossesCut reports whether a vector at cut names a
// different member set than the last published one: some pending join or
// leave reaches cut. Settling clears both once published, so a pending index
// at or below the cut has not been published yet.
func walBackedMembershipCrossesCut(members []checkpointGroupMember, cut uint64) bool {
	for _, m := range members {
		if (m.joinedAt != 0 && m.joinedAt <= cut) || (m.leftAt != 0 && m.leftAt <= cut) {
			return true
		}
	}
	return false
}

// settleWALBackedMembershipLocked runs after a checkpoint published a vector
// at g.applied. Joins the cut reached become ordinary members; members whose
// leave it reached are dropped from the group and returned for the caller to
// close and unlink once the log's commit mutex is released. The caller holds
// g.mu and g.log.commitMu.
func (g *CheckpointGroup) settleWALBackedMembershipLocked() []checkpointGroupMember {
	cut := g.applied
	changed := false
	var departed []checkpointGroupMember
	for i := range g.members {
		m := &g.members[i]
		if m.leftAt != 0 && m.leftAt <= cut {
			departed = append(departed, *m)
			changed = true
		} else if m.joinedAt != 0 && m.joinedAt <= cut {
			m.joinedAt = 0
			changed = true
		}
	}
	if !changed {
		return nil
	}
	if len(departed) != 0 {
		next := g.members[:0]
		for _, m := range g.members {
			if m.leftAt == 0 || m.leftAt > cut {
				next = append(next, m)
			}
		}
		clear(g.members[len(next):])
		g.members = next
		g.namedMembers = checkpointNamedMembers(next)
		for _, m := range departed {
			m.collection.writer.Lock()
			m.collection.checkpointGroupRetired.Store(true)
			m.collection.checkpointGroup.Store(nil)
			m.collection.writer.Unlock()
			g.log.unregisterTableLocked(m.collection)
		}
	}
	return departed
}

// finishWALBackedMembershipLocked closes and unlinks departed members, then
// trims the intents every settled member no longer needs. The caller holds
// g.mu only.
func (g *CheckpointGroup) finishWALBackedMembershipLocked(departed []checkpointGroupMember) error {
	if len(departed) != 0 && memberDepartureTestHook != nil {
		memberDepartureTestHook()
	}
	var errs []error
	unlinked := false
	for _, m := range departed {
		c := m.collection
		path := c.file.Name()
		file := c.file
		errs = append(errs, c.Close())
		_ = file.Close()
		for _, name := range []string{filepath.Base(path), filepath.Base(RecoveryJournalPath(path))} {
			if err := g.log.root.Remove(name); err == nil {
				unlinked = true
			} else if !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, err)
			}
		}
	}
	if unlinked {
		errs = append(errs, syncTxnLogDirectory(g.log.root))
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	// Keep only intents whose member is still pending (joining or leaving).
	keep := g.memberIntents[:0]
	for _, intent := range g.memberIntents {
		if slices.ContainsFunc(g.members, func(m checkpointGroupMember) bool {
			return m.storeID == intent.storeID && (m.joinedAt != 0 || m.leftAt != 0)
		}) {
			keep = append(keep, intent)
		}
	}
	if len(keep) == len(g.memberIntents) {
		return nil
	}
	clear(g.memberIntents[len(keep):])
	g.memberIntents = keep
	return writeCheckpointMemberIntents(g.log, keep)
}

// AddMemberAt grows the WAL-backed group by one fresh empty member at the
// replicated index applied. Call it while applying that index, before its
// group update (AppliedIndex() == applied-1); the update may already write the
// new member. The join is device-silent: the next checkpoint whose cut reaches
// applied names the member in the root vector, so a recovery at any cut opens
// exactly the members its replicated state names.
//
// The call is replay-safe. Retrying it returns the member already added, and a
// crash before a vector names the member leaves its file listed in the member
// intents, which the next open removes, so re-applying the index creates it
// again.
func (g *CheckpointGroup) AddMemberAt(
	applied uint64, name, path string, options Options,
) (*os.File, *Table, error) {
	if g == nil {
		return nil, nil, ErrCheckpointGroupOwned
	}
	if name == "" {
		return nil, nil, ErrTableName
	}
	if path == "" || filepath.Base(path) == "." || filepath.Base(path) == ".." {
		return nil, nil, fmt.Errorf("%w: invalid member path %q", ErrTxnTable, path)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return nil, nil, err
	}
	if !g.walBacked {
		return nil, nil, fmt.Errorf("%w: AddMemberAt requires a WAL-backed group", ErrDatabaseTransactionUnsupportedLane)
	}
	if existing := g.byName[name]; existing != nil {
		if existing.file == nil || filepath.Base(existing.file.Name()) != filepath.Base(path) {
			return nil, nil, fmt.Errorf("%w: member %q already exists at another path", ErrCheckpointGroupOwned, name)
		}
		return existing.file, existing, nil
	}
	if applied == 0 || g.applied != applied-1 {
		return nil, nil, fmt.Errorf("%w: add member at %d, group applied %d", ErrCheckpointGroupSequence, applied, g.applied)
	}
	if len(g.members)+1 > storeio.RootVectorMaxMembers {
		return nil, nil, fmt.Errorf("%w: root vector member bound", ErrTxnTable)
	}
	if g.log == nil || g.log.root == nil || g.log.dir == "" {
		return nil, nil, ErrCheckpointGroupCorrupt
	}
	dirInfo, err := os.Stat(filepath.Dir(path))
	if err != nil {
		return nil, nil, err
	}
	if !os.SameFile(dirInfo, g.log.rootInfo) {
		return nil, nil, ErrTransactionLogDirectoryMismatch
	}
	base := filepath.Base(path)
	path = filepath.Join(g.log.dir, base)
	if _, statErr := g.log.root.Lstat(base); statErr == nil {
		return nil, nil, fmt.Errorf("%w: member %q already exists on disk", ErrTxnTable, base)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, nil, statErr
	}
	nameDigest := sha256.Sum256([]byte(name))
	for _, m := range g.members {
		if m.nameDigest == nameDigest {
			// A departing member keeps its name until a checkpoint settles it.
			return nil, nil, fmt.Errorf("%w: member name %q still departing", ErrCheckpointGroupOwned, name)
		}
	}

	staging := memberStagingName(base)
	removeStaging := func() {
		_ = g.log.root.Remove(staging)
		_ = g.log.root.Remove(filepath.Base(RecoveryJournalPath(staging)))
	}
	removeStaging()
	stagingFile, err := g.log.root.OpenFile(staging, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, nil, err
	}
	created, err := createTableWithNamespace(stagingFile, options, true)
	if err != nil {
		_ = stagingFile.Close()
		removeStaging()
		return nil, nil, err
	}
	storeID := created.storeID
	if err := errors.Join(created.Close(), stagingFile.Close()); err != nil {
		removeStaging()
		return nil, nil, err
	}
	intents := append(slices.Clone(g.memberIntents), checkpointMemberIntent{storeID: storeID, base: base})
	if err := writeCheckpointMemberIntents(g.log, intents); err != nil {
		removeStaging()
		return nil, nil, err
	}
	g.memberIntents = intents
	// From here a failure leaves the file listed in the intents; the next
	// checkpoint (or open) that does not see the member settles it.
	stagingJournal := filepath.Base(RecoveryJournalPath(staging))
	if _, statErr := g.log.root.Lstat(stagingJournal); statErr == nil {
		if err := g.log.root.Rename(stagingJournal, filepath.Base(RecoveryJournalPath(path))); err != nil {
			removeStaging()
			return nil, nil, err
		}
	}
	if err := g.log.root.Rename(staging, base); err != nil {
		removeStaging()
		return nil, nil, err
	}
	if err := syncTxnLogDirectory(g.log.root); err != nil {
		return nil, nil, journalCommitOutcomeUnknown(err)
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, nil, err
	}
	openOpts := options
	openOpts.Indexes = nil
	c, err := openTable(file, openOpts, collectionOpenConfig{checkpointGroupRecovery: true})
	if err != nil {
		_ = file.Close()
		return nil, nil, err
	}
	fail := func(err error) (*os.File, *Table, error) {
		_ = c.Close()
		_ = file.Close()
		return nil, nil, err
	}
	if !walBackedCheckpointLaneSupported(c) {
		return fail(fmt.Errorf("%w: member %q is not a journal-less buffered table", ErrDatabaseTransactionUnsupportedLane, name))
	}
	for _, m := range g.members {
		if m.storeID == c.storeID || (c.journalID != ([16]byte{}) && m.journalID == c.journalID) {
			return fail(fmt.Errorf("%w: duplicate member identity for %q", ErrTxnTable, name))
		}
	}

	g.log.commitMu.Lock()
	defer g.log.commitMu.Unlock()
	if g.log.checkpointGroup != g {
		return fail(ErrCheckpointGroupOwned)
	}
	if g.log.poison != nil {
		return fail(fmt.Errorf("%w: %w", ErrTxnLogPoisoned, g.log.poison))
	}
	next := make([]checkpointGroupMember, len(g.members), len(g.members)+1)
	copy(next, g.members)
	next = append(next, checkpointGroupMember{
		name:       strings.Clone(name),
		nameDigest: nameDigest,
		collection: c,
		storeID:    c.storeID,
		journalID:  c.journalID,
		joinedAt:   applied,
	})
	slices.SortFunc(next, func(a, b checkpointGroupMember) int {
		return strings.Compare(a.name, b.name)
	})
	g.log.registerTableLocked(c)
	c.checkpointGroup.Store(g)
	c.walBackedRetiredBaseline.Store(c.reclaimer.Stats().RetiredBytes)
	g.members = next
	g.namedMembers = checkpointNamedMembers(next)
	g.byName[next[slices.IndexFunc(next, func(m checkpointGroupMember) bool { return m.collection == c })].name] = c
	return file, c, nil
}

// RemoveMemberAt shrinks the WAL-backed group by the named member at the
// replicated index applied. Call it while applying that index, before its
// group update (AppliedIndex() == applied-1); nothing may write the member
// afterwards. The leave is device-silent: vectors at cuts before applied still
// name the member (and checkpoints keep flushing it), the first checkpoint
// whose cut reaches applied drops it, then closes the member and unlinks its
// file. The caller's handles to the member are closed then.
//
// The call is replay-safe: removing a member the group does not have succeeds,
// and a crash after the vector drops the member but before the unlink leaves
// the file listed in the member intents, which the next open removes.
func (g *CheckpointGroup) RemoveMemberAt(applied uint64, name string) error {
	if g == nil {
		return ErrCheckpointGroupOwned
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return err
	}
	if !g.walBacked {
		return fmt.Errorf("%w: RemoveMemberAt requires a WAL-backed group", ErrDatabaseTransactionUnsupportedLane)
	}
	c := g.byName[name]
	if c == nil {
		return nil
	}
	if applied == 0 || g.applied != applied-1 {
		return fmt.Errorf("%w: remove member at %d, group applied %d", ErrCheckpointGroupSequence, applied, g.applied)
	}
	staying := 0
	index := -1
	for i, m := range g.members {
		if m.collection == c {
			index = i
		} else if m.leftAt == 0 {
			staying++
		}
	}
	if index < 0 || c.file == nil {
		return ErrCheckpointGroupCorrupt
	}
	if staying == 0 {
		return fmt.Errorf("%w: cannot remove the last member %q", ErrTxnTable, name)
	}
	intents := append(slices.Clone(g.memberIntents), checkpointMemberIntent{
		storeID: c.storeID, base: filepath.Base(c.file.Name()),
	})
	if err := writeCheckpointMemberIntents(g.log, intents); err != nil {
		return err
	}
	g.memberIntents = intents
	g.members[index].leftAt = applied
	delete(g.byName, name)
	return nil
}
