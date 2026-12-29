package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/splitartifact"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	"github.com/thesyncim/vibedb/internal/storeio"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// This is a materialized inventory of certified live groups, not an operation
// journal. Entries survive split operation GC. An entry identifies an exact
// immutable preparation receipt under a manifest-owned root; startup never
// scans historical directories or guesses a SQL/WAL path.
const rf3AdoptedInventoryEntryBytes = 192
const rf3AdoptedInventoryBytes = 64 + maxRF3ManifestGroups*rf3AdoptedInventoryEntryBytes + sha256.Size

type rf3AdoptedGroupEntry struct {
	operation, receipt, plan, certificate, cutover [32]byte
	group, child                                   uint64
}

type rf3AdoptedGroupInventory struct {
	readers         [4]receiptReader
	receiptMu       sync.Mutex
	receiptTransfer splitartifact.ReceiptTransfer // guarded by receiptMu
	mu              sync.Mutex
	manifest        rf3Manifest
	root            *os.Root
	lock            *os.File
	templates       *rf3DynamicChildTemplateCatalog
	entries         [maxRF3ManifestGroups]rf3AdoptedGroupEntry
	failed          bool
	runtimes        map[raftmember.GroupKey]rf3AdoptedRuntime
	nativeChildren  atomic.Pointer[rf3NativeChildren]
}

type rf3AdoptedRuntime struct {
	identity raftmember.RuntimeIdentity
	apply    *sqldriver.ReplicatedApply
	// log and entry are retained only for a runtime checkpointed by
	// CheckpointChildAdoption: the exact recovery log adopted into the
	// runtime and the durable entry that certifies it. Registration derives
	// the child's hosted-group state from them as restart recovery would.
	log   rf3RecoveryLog
	entry rf3AdoptedGroupEntry
}

func openRF3AdoptedGroupInventory(manifest rf3Manifest) (*rf3AdoptedGroupInventory, error) {
	if manifest.Digest == ([32]byte{}) || len(manifest.groupBundles()) > maxRF3ManifestGroups {
		return nil, errRF3Serving
	}
	path := manifest.ReplicaControl.SourceDataRoot
	root, lock, err := openRF3LockedRoot(path, "adopted-groups.lock")
	if err != nil {
		return nil, err
	}
	result := &rf3AdoptedGroupInventory{manifest: manifest, root: root, lock: lock}
	fail := func(cause error) (*rf3AdoptedGroupInventory, error) { return nil, errors.Join(cause, result.Close()) }
	// Only the exclusive inventory owner may discard an interrupted transfer.
	if err = discardReceiptStage(root); err != nil {
		return fail(err)
	}
	result.templates, err = openRF3DynamicChildTemplateCatalog(manifest)
	if err != nil {
		return fail(err)
	}
	info, err := root.Lstat("adopted-groups.state")
	if errors.Is(err, os.ErrNotExist) {
		if err = result.save(&result.entries); err != nil {
			return fail(err)
		}
		return result, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() != rf3AdoptedInventoryBytes {
		return fail(errors.Join(errRF3Serving, err))
	}
	file, err := root.Open("adopted-groups.state")
	if err != nil {
		return fail(err)
	}
	raw := make([]byte, rf3AdoptedInventoryBytes)
	_, err = io.ReadFull(file, raw)
	if err = errors.Join(err, file.Close()); err != nil {
		return fail(err)
	}
	if !bytes.Equal(raw[:8], []byte("VDBLIVEG")) ||
		!bytes.Equal(raw[48:64], make([]byte, 16)) || sha256.Sum256(raw[:len(raw)-32]) != [32]byte(raw[len(raw)-32:]) {
		return fail(errRF3Serving)
	}
	rebind := !bytes.Equal(raw[8:40], manifest.Digest[:])
	if rebind {
		previous, err := loadRF3Manifest(filepath.Join(path, "prepared-manifests", hex.EncodeToString(raw[8:40])+".vibejson"))
		if err != nil || !bytes.Equal(previous.Digest[:], raw[8:40]) || validateRF3GroupTransition(previous, manifest) != nil {
			return fail(errors.Join(errRF3Serving, err))
		}
		result.manifest = previous
	}
	if binary.LittleEndian.Uint64(raw[40:48]) != uint64(len(result.manifest.groupBundles())) {
		return fail(errRF3Serving)
	}
	for index := range result.entries {
		rawEntry := raw[64+index*rf3AdoptedInventoryEntryBytes : 64+(index+1)*rf3AdoptedInventoryEntryBytes]
		entry := &result.entries[index]
		copy(entry.operation[:], rawEntry[:32])
		copy(entry.receipt[:], rawEntry[32:64])
		copy(entry.plan[:], rawEntry[64:96])
		copy(entry.certificate[:], rawEntry[96:128])
		copy(entry.cutover[:], rawEntry[128:160])
		entry.group, entry.child = binary.LittleEndian.Uint64(rawEntry[160:168]), binary.LittleEndian.Uint64(rawEntry[168:176])
		if !bytes.Equal(rawEntry[176:], make([]byte, 16)) || !result.validEntry(*entry) {
			return fail(errRF3Serving)
		}
		for prior := 0; prior < index; prior++ {
			if entry.operation != ([32]byte{}) && (result.entries[prior].certificate == entry.certificate ||
				result.entries[prior].operation == entry.operation && result.entries[prior].child == entry.child) {
				return fail(errRF3Serving)
			}
		}
	}
	if result.liveCount()+len(manifest.groupBundles()) > maxRF3ManifestGroups {
		return fail(errRF3Serving)
	}
	if rebind {
		result.manifest = manifest
		if err := result.save(&result.entries); err != nil {
			return fail(err)
		}
	}
	return result, nil
}

func (inventory *rf3AdoptedGroupInventory) validEntry(entry rf3AdoptedGroupEntry) bool {
	if entry.operation == ([32]byte{}) {
		return entry == (rf3AdoptedGroupEntry{})
	}
	if entry.receipt == ([32]byte{}) || entry.plan == ([32]byte{}) || entry.certificate == ([32]byte{}) ||
		entry.cutover == ([32]byte{}) || entry.child >= autosplit.MaxSplitChildren {
		return false
	}
	if entry.group == rf3DynamicTemplateSlot {
		resources, found, err := inventory.templates.Read(entry.operation, uint8(entry.child))
		return err == nil && found && resources.Preparation.ReplicaTarget().CertificateDigest == entry.certificate
	}
	return entry.group < uint64(len(inventory.manifest.groupBundles()))
}

func (inventory *rf3AdoptedGroupInventory) liveCount() int {
	count := 0
	for _, entry := range inventory.entries {
		if entry.operation != ([32]byte{}) {
			count++
		}
	}
	return count
}

func (inventory *rf3AdoptedGroupInventory) save(entries *[maxRF3ManifestGroups]rf3AdoptedGroupEntry) error {
	if inventory == nil || inventory.root == nil || inventory.failed || entries == nil {
		return errRF3Serving
	}
	raw := make([]byte, rf3AdoptedInventoryBytes)
	copy(raw[:8], "VDBLIVEG")
	copy(raw[8:40], inventory.manifest.Digest[:])
	binary.LittleEndian.PutUint64(raw[40:48], uint64(len(inventory.manifest.groupBundles())))
	for index, entry := range *entries {
		if !inventory.validEntry(entry) {
			return errRF3Serving
		}
		part := raw[64+index*rf3AdoptedInventoryEntryBytes : 64+(index+1)*rf3AdoptedInventoryEntryBytes]
		copy(part[:32], entry.operation[:])
		copy(part[32:64], entry.receipt[:])
		copy(part[64:96], entry.plan[:])
		copy(part[96:128], entry.certificate[:])
		copy(part[128:160], entry.cutover[:])
		binary.LittleEndian.PutUint64(part[160:168], entry.group)
		binary.LittleEndian.PutUint64(part[168:176], entry.child)
	}
	digest := sha256.Sum256(raw[:len(raw)-32])
	copy(raw[len(raw)-32:], digest[:])
	inventory.failed = true
	if err := writeRF3RootAtomic(inventory.root, "adopted-groups.tmp", "adopted-groups.state", raw); err != nil {
		return err
	}
	inventory.entries, inventory.failed = *entries, false
	return nil
}

func openRF3LockedRoot(path, lockName string) (*os.Root, *os.File, error) {
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, nil, errors.Join(errRF3Serving, err)
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, nil, err
	}
	if info, err := root.Lstat(lockName); err == nil && !info.Mode().IsRegular() || err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, nil, errors.Join(errRF3Serving, err, root.Close())
	}
	lock, err := root.OpenFile(lockName, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, nil, errors.Join(err, root.Close())
	}
	if err = storeio.LockWriter(lock); err != nil {
		return nil, nil, errors.Join(err, lock.Close(), root.Close())
	}
	return root, lock, nil
}

func writeRF3RootAtomic(root *os.Root, tmpName, dstName string, raw []byte) error {
	return writeRF3RootAtomicWithSync(root, tmpName, dstName, raw, syncRF3TemplateDirectory)
}

func writeRF3RootAtomicWithSync(root *os.Root, tmpName, dstName string, raw []byte, syncDir func(*os.Root) error) error {
	if err := root.Remove(tmpName); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	file, err := root.OpenFile(tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	n, err := file.Write(raw)
	if err == nil && n != len(raw) {
		err = io.ErrShortWrite
	}
	if err = errors.Join(err, file.Sync(), file.Close()); err != nil {
		return err
	}
	if err = root.Rename(tmpName, dstName); err != nil {
		return err
	}
	return syncDir(root)
}

func (inventory *rf3AdoptedGroupInventory) Close() error {
	if inventory == nil {
		return nil
	}
	// Keep the writer lease until the last transfer has closed its stage.
	inventory.receiptMu.Lock()
	defer inventory.receiptMu.Unlock()
	// Close cached archive descriptors after releasing inventory.mu.
	defer func() {
		for i := range inventory.readers {
			r := &inventory.readers[i]
			r.mu.Lock()
			r.reset()
			r.mu.Unlock()
		}
	}()
	inventory.mu.Lock()
	defer inventory.mu.Unlock()
	inventory.nativeChildren.Store(nil)
	var err error
	if inventory.templates != nil {
		err = inventory.templates.Close()
		inventory.templates = nil
	}
	if inventory.lock != nil {
		err = errors.Join(err, storeio.UnlockWriter(inventory.lock), inventory.lock.Close())
		inventory.lock = nil
	}
	if inventory.root != nil {
		err = errors.Join(err, inventory.root.Close())
		inventory.root = nil
	}
	return err
}

func (inventory *rf3AdoptedGroupInventory) CheckpointChildAdoption(ctx context.Context, proof splitcontroller.CertifiedChildAdoption, prepared splitcontroller.PreparedChildRuntime) error {
	if inventory == nil || ctx == nil || prepared.Runtime == nil || prepared.Apply == nil {
		return errRF3Serving
	}
	// Exactly one recovery log was adopted into the runtime: a per-group WAL
	// or a view of the shared node log.
	var log rf3RecoveryLog
	switch {
	case prepared.WAL != nil && prepared.NodeGroup == nil:
		log = prepared.WAL
	case prepared.NodeGroup != nil && prepared.WAL == nil:
		log = prepared.NodeGroup
	default:
		return errRF3Serving
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	inventory.mu.Lock()
	defer inventory.mu.Unlock()
	if inventory.root == nil || inventory.failed {
		return errRF3Serving
	}
	target := proof.ReplicaTarget()
	var index int
	var registry rf3ManifestSplitChildRegistry
	var found bool
	// A committed dynamic template also supersedes an old startup template
	// whose paths still match after the source roster or schema has changed.
	if inventory.templates != nil {
		resources, resolved, err := inventory.templates.Resolve([32]byte(proof.OperationID()), proof.Child(), target)
		if err != nil {
			return err
		}
		if resolved {
			index, registry, found = resources.Slot, resources.Registry, true
		}
	}
	if !found {
		index, registry, found = rf3SplitChildRegistryForTarget(inventory.manifest, [32]byte(proof.OperationID()), proof.Child(), target)
	}
	if !found || proof.PlanDigest() == ([32]byte{}) || proof.CutoverDigest() == ([32]byte{}) {
		return errRF3Serving
	}
	raw, err := readRF3AdoptedReceiptWithWALPolicy(registry, [32]byte(proof.OperationID()), proof.Child(), inventory.manifest.NodeLog == nil && prepared.NodeGroup == nil)
	if err != nil {
		return err
	}
	receipt, err := splitcontroller.OpenChildPrepareReceipt(raw)
	if err != nil || receipt.Operation != proof.OperationID() || receipt.Child != proof.Child() ||
		receipt.Target.CertificateDigest != target.CertificateDigest || !receipt.Target.SQL.Equal(target.SQL) {
		return errors.Join(errRF3Serving, err)
	}
	if index == rf3DynamicTemplateSlot {
		resources, found, err := inventory.templates.Resolve([32]byte(proof.OperationID()), proof.Child(), target)
		if err != nil || !found || resources.PreparationDigest != receipt.RequestDigest {
			return errors.Join(errRF3Serving, err)
		}
	}
	identity := prepared.Runtime.Identity()
	if identity.Group != groupFromBinding(target.SQL.Binding) || identity.MemberID != target.Member || identity.StoreID != target.StoreID ||
		target.NodeIncarnation != 0 && identity.NodeIncarnation != target.NodeIncarnation {
		return errRF3Serving
	}
	entry := rf3AdoptedGroupEntry{operation: [32]byte(proof.OperationID()), receipt: receipt.ReceiptDigest,
		plan: proof.PlanDigest(), certificate: target.CertificateDigest, cutover: proof.CutoverDigest(), group: uint64(index), child: uint64(proof.Child())}
	return inventory.recordNativeChild(entry, rf3AdoptedRuntime{identity: identity, apply: prepared.Apply, log: log})
}

// Caller holds mu. An uncertain publication poisons all retries until reopen.
func (inventory *rf3AdoptedGroupInventory) record(entry rf3AdoptedGroupEntry) error {
	if inventory.root == nil || inventory.failed || !inventory.validEntry(entry) {
		return errRF3Serving
	}
	empty := -1
	for index, prior := range inventory.entries {
		if prior.operation == ([32]byte{}) {
			if empty < 0 {
				empty = index
			}
			continue
		}
		if prior.certificate == entry.certificate || prior.operation == entry.operation && prior.child == entry.child {
			if prior == entry {
				return nil
			}
			return errRF3Serving
		}
	}
	if empty < 0 || inventory.liveCount()+len(inventory.manifest.groupBundles()) >= maxRF3ManifestGroups {
		return errRF3SplitChildRegistryBound
	}
	next := inventory.entries
	next[empty] = entry
	return inventory.save(&next)
}

// The preparer's durable slots already reserve not-yet-adopted groups. Count
// their union with live certificates so activation cannot double-count a slot
// or make concurrent preparation exceed the process's serving group ceiling.
func (inventory *rf3AdoptedGroupInventory) checkCapacity(slots [maxRF3SplitChildOperations]rf3GroupChildPrepareSlot) error {
	if inventory == nil {
		return nil
	}
	inventory.mu.Lock()
	defer inventory.mu.Unlock()
	if inventory.root == nil || inventory.failed {
		return errRF3Serving
	}
	count := len(inventory.manifest.groupBundles()) + inventory.liveCount()
	for _, slot := range slots {
		for _, certificate := range slot.certificates {
			if certificate == ([32]byte{}) {
				continue
			}
			live := false
			for _, entry := range inventory.entries {
				if entry.certificate == certificate {
					live = true
					break
				}
			}
			if !live {
				count++
				if count > maxRF3ManifestGroups {
					return errRF3SplitChildRegistryBound
				}
			}
		}
	}
	return nil
}
