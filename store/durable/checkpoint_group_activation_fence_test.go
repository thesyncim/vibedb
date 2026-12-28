package durable

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestCheckpointGroupCloseLeavesTerminalGenericMutationFence(t *testing.T) {
	_, members, log, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "one")
	if err := group.Close(); err != nil {
		t.Fatalf("CheckpointGroup.Close: %v", err)
	}
	stats := group.Stats()
	if stats.CheckpointAppliedIndex != 1 ||
		stats.BarrierSyncs != uint64(len(members)+1) || stats.MarkerSyncs != 0 {
		t.Fatalf("close checkpoint stats = %+v", stats)
	}
	for _, member := range members {
		if _, err := member.Table.Put(
			[]byte("post-close"), []byte(`{"n":2}`),
		); !errors.Is(err, ErrCheckpointGroupOwned) {
			t.Fatalf("member %q post-close Put = %v", member.Name, err)
		}
		if err := member.Table.Flush(); !errors.Is(err, ErrCheckpointGroupOwned) {
			t.Fatalf("member %q post-close Flush = %v", member.Name, err)
		}
	}
	if err := UpdateTables(
		log, members, defaultTxnLimits(), func(*DatabaseBatch) error { return nil },
	); !errors.Is(err, ErrCheckpointGroupOwned) {
		t.Fatalf("post-close UpdateTables = %v", err)
	}
	if err := log.EnsureMinted(); !errors.Is(err, ErrCheckpointGroupOwned) {
		t.Fatalf("post-close TxnLog.EnsureMinted = %v", err)
	}
	if _, err := NewCheckpointGroup(
		log, members, CheckpointGroupOptions{},
	); !errors.Is(err, ErrCheckpointGroupOwned) {
		t.Fatalf("post-close NewCheckpointGroup = %v", err)
	}
	for _, member := range members {
		if err := member.Table.Close(); err != nil {
			t.Fatalf("member %q resource Close = %v", member.Name, err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatalf("TxnLog resource Close = %v", err)
	}
}

func TestCheckpointGroupCloseRacesGenericMutationFence(t *testing.T) {
	_, members, log, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "one")
	start := make(chan struct{})
	errorsOut := make(chan error, 64)
	var wait sync.WaitGroup
	for i := 0; i < cap(errorsOut); i++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			_, err := members[0].Table.Put(
				[]byte("racing"), []byte(`{"n":2}`),
			)
			errorsOut <- err
		}()
	}
	close(start)
	if err := group.Close(); err != nil {
		t.Fatalf("CheckpointGroup.Close: %v", err)
	}
	wait.Wait()
	close(errorsOut)
	for err := range errorsOut {
		if !errors.Is(err, ErrCheckpointGroupOwned) {
			t.Fatalf("racing generic Put = %v", err)
		}
	}
	for _, member := range members {
		if _, ok := collectionDoc(t, member.Table, "racing"); ok {
			t.Fatal("racing generic mutation crossed the terminal fence")
		}
		if err := member.Table.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointGroupQualifyMintedRacesClose(t *testing.T) {
	_, _, log, group := newCheckpointGroupTestStore(t, 8)
	const qualifiers = 32
	start := make(chan struct{})
	errorsOut := make(chan error, qualifiers)
	var wait sync.WaitGroup
	for range qualifiers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			for attempt := 0; attempt < 64; attempt++ {
				err := log.QualifyMinted()
				if err == nil {
					continue
				}
				errorsOut <- err
				return
			}
			errorsOut <- nil
		}()
	}
	close(start)
	if err := group.Close(); err != nil {
		t.Fatalf("CheckpointGroup.Close: %v", err)
	}
	wait.Wait()
	close(errorsOut)
	for err := range errorsOut {
		if err != nil && !errors.Is(err, ErrCheckpointGroupOwned) {
			t.Fatalf("concurrent QualifyMinted = %v", err)
		}
	}
	if err := log.QualifyMinted(); !errors.Is(err, ErrCheckpointGroupOwned) {
		t.Fatalf("post-close QualifyMinted = %v", err)
	}
}

func TestCheckpointGroupStandaloneOpenRechecksAtNamespaceAdmission(t *testing.T) {
	dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
	file, err := os.OpenFile(filepath.Join(dir, "system.vjc"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	prechecked := make(chan struct{})
	resume := make(chan struct{})
	previousHook := checkpointGroupGenericOpenBeforeNamespaceHook
	checkpointGroupGenericOpenBeforeNamespaceHook = func() {
		close(prechecked)
		<-resume
	}
	t.Cleanup(func() { checkpointGroupGenericOpenBeforeNamespaceHook = previousHook })
	type openResult struct {
		collection *Table
		err        error
	}
	result := make(chan openResult, 1)
	go func() {
		collection, openErr := Open(file, txnTestOptions())
		result <- openResult{collection: collection, err: openErr}
	}()
	<-prechecked

	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := group.Close(); err != nil {
		t.Fatal(err)
	}
	for _, member := range members {
		if err := member.Table.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	wantBytes := checkpointGroupDirectoryBytes(t, dir)
	close(resume)
	opened := <-result
	if opened.collection != nil {
		_ = opened.collection.Close()
		t.Fatal("standalone Open crossed activation fence")
	}
	if !errors.Is(opened.err, ErrCheckpointGroupRecoveryRequired) {
		t.Fatalf("standalone Open after activation = %v", opened.err)
	}
	requireCheckpointGroupDirectoryBytes(t, dir, wantBytes)
}

func TestCheckpointGroupGenericCatalogRechecksAfterActivation(t *testing.T) {
	dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
	requests, files := checkpointGroupTestOpenRequests(t, dir)
	defer func() {
		for _, file := range files {
			_ = file.Close()
		}
	}()
	prechecked := make(chan struct{})
	resume := make(chan struct{})
	previousHook := checkpointGroupGenericCatalogAfterPrecheckHook
	checkpointGroupGenericCatalogAfterPrecheckHook = func() {
		close(prechecked)
		<-resume
	}
	t.Cleanup(func() { checkpointGroupGenericCatalogAfterPrecheckHook = previousHook })
	type catalogResult struct {
		collections []*Table
		log         *TxnLog
		err         error
	}
	result := make(chan catalogResult, 1)
	go func() {
		collections, openedLog, openErr := OpenTablesWithTransactions(
			dir, TxnLogOptions{}, requests,
		)
		result <- catalogResult{collections: collections, log: openedLog, err: openErr}
	}()
	<-prechecked
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := group.Close(); err != nil {
		t.Fatal(err)
	}
	for _, member := range members {
		if err := member.Table.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	wantBytes := checkpointGroupDirectoryBytes(t, dir)
	close(resume)
	opened := <-result
	if opened.log != nil {
		_ = opened.log.Close()
	}
	for _, collection := range opened.collections {
		_ = collection.Close()
	}
	if len(opened.collections) != 0 || opened.log != nil ||
		!errors.Is(opened.err, ErrCheckpointGroupRecoveryRequired) {
		t.Fatalf("generic catalog after activation = %+v", opened)
	}
	requireCheckpointGroupDirectoryBytes(t, dir, wantBytes)
}

func TestCheckpointGroupOpenDatabaseRechecksAfterActivation(t *testing.T) {
	db, err := OpenDatabase(
		t.TempDir(), DatabaseOptions{Options: txnTestOptions()},
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"system", "user"} {
		if _, err := db.CreateTable(name, txnTestOptions()); err != nil {
			t.Fatal(err)
		}
	}
	log, err := db.ensureTxnLog()
	if err != nil {
		t.Fatal(err)
	}
	members := make([]NamedTable, 0, 2)
	for _, name := range []string{"system", "user"} {
		collection, ok := db.Table(name)
		if !ok {
			t.Fatalf("missing table %q", name)
		}
		members = append(members, NamedTable{Name: name, Table: collection})
	}

	prechecked := make(chan struct{})
	resume := make(chan struct{})
	previousHook := checkpointGroupGenericDatabaseAfterPrecheckHook
	checkpointGroupGenericDatabaseAfterPrecheckHook = func() {
		close(prechecked)
		<-resume
	}
	t.Cleanup(func() { checkpointGroupGenericDatabaseAfterPrecheckHook = previousHook })
	type openResult struct {
		database *Database
		err      error
	}
	result := make(chan openResult, 1)
	go func() {
		reopened, openErr := OpenDatabase(
			db.Dir(), DatabaseOptions{Options: txnTestOptions()},
		)
		result <- openResult{database: reopened, err: openErr}
	}()
	<-prechecked
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := group.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	wantBytes := checkpointGroupDirectoryBytes(t, db.Dir())
	close(resume)
	opened := <-result
	if opened.database != nil {
		_ = opened.database.Close()
		t.Fatal("OpenDatabase crossed activation fence")
	}
	if !errors.Is(opened.err, ErrCheckpointGroupRecoveryRequired) {
		t.Fatalf("OpenDatabase after activation = %v", opened.err)
	}
	requireCheckpointGroupDirectoryBytes(t, db.Dir(), wantBytes)
}

func TestCheckpointGroupActivationRevalidatesExactRegisteredCatalog(t *testing.T) {
	dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
	validated := make(chan struct{})
	resume := make(chan struct{})
	previousHook := checkpointGroupAfterInitialValidationHook
	checkpointGroupAfterInitialValidationHook = func() {
		close(validated)
		<-resume
	}
	t.Cleanup(func() { checkpointGroupAfterInitialValidationHook = previousHook })
	type groupResult struct {
		group *CheckpointGroup
		err   error
	}
	result := make(chan groupResult, 1)
	go func() {
		group, groupErr := NewCheckpointGroup(log, members, CheckpointGroupOptions{})
		result <- groupResult{group: group, err: groupErr}
	}()
	<-validated
	extra := openTxnNamedTable(t, dir, "extra", txnTestOptions())
	if err := log.AdoptTable(extra.Table); err != nil {
		t.Fatal(err)
	}
	close(resume)
	activated := <-result
	if activated.group != nil {
		_ = activated.group.Close()
		t.Fatal("activation accepted an extra registered table")
	}
	if !errors.Is(activated.err, ErrTxnTable) {
		t.Fatalf("activation with extra registration = %v", activated.err)
	}
	if _, err := os.Stat(filepath.Join(dir, checkpointGroupFilename)); !os.IsNotExist(err) {
		t.Fatalf("definite pre-publication refusal left certificate: %v", err)
	}
	if _, err := members[0].Table.Put(
		[]byte("ordinary"), []byte(`{"n":1}`),
	); err != nil {
		t.Fatalf("definite refusal terminally fenced ordinary member: %v", err)
	}
}

func TestCheckpointGroupActivationRejectsUnregisteredEngineFile(t *testing.T) {
	dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
	extra := openTxnNamedTable(t, dir, "unregistered", txnTestOptions())
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{})
	if group != nil {
		_ = group.Close()
		t.Fatal("activation accepted an unregistered engine file")
	}
	if !errors.Is(err, ErrTxnTable) {
		t.Fatalf("activation with unregistered engine file = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, checkpointGroupFilename)); !os.IsNotExist(err) {
		t.Fatalf("unregistered-file refusal left certificate: %v", err)
	}
	if _, err := extra.Table.Put(
		[]byte("ordinary"), []byte(`{"n":1}`),
	); err != nil {
		t.Fatalf("pre-publication refusal fenced extra handle: %v", err)
	}
}

func TestCheckpointGroupActivationDiscoversArbitraryNamedEngineFile(t *testing.T) {
	dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
	file, err := os.OpenFile(
		filepath.Join(dir, "opaque-engine.data"),
		os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	extra, err := Create(file, txnTestOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = extra.Close() })
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{})
	if group != nil {
		_ = group.Close()
		t.Fatal("activation accepted an arbitrary-named format-0 engine")
	}
	if !errors.Is(err, ErrTxnTable) {
		t.Fatalf("activation with arbitrary-named engine = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, checkpointGroupFilename)); !os.IsNotExist(err) {
		t.Fatalf("arbitrary-engine refusal left certificate: %v", err)
	}
}

func TestCheckpointGroupActivationLeaseClosesDirectoryScanRace(t *testing.T) {
	dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
	scanned := make(chan struct{})
	resumeActivation := make(chan struct{})
	previousScanHook := checkpointGroupAfterDirectoryMembershipHook
	checkpointGroupAfterDirectoryMembershipHook = func() {
		close(scanned)
		<-resumeActivation
	}
	t.Cleanup(func() { checkpointGroupAfterDirectoryMembershipHook = previousScanHook })
	type groupResult struct {
		group *CheckpointGroup
		err   error
	}
	activation := make(chan groupResult, 1)
	go func() {
		group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{})
		activation <- groupResult{group: group, err: err}
	}()
	<-scanned

	extraPath := filepath.Join(dir, "late.vjc")
	extraFile, err := os.OpenFile(
		extraPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
	)
	if err != nil {
		t.Fatal(err)
	}
	createPrechecked := make(chan struct{})
	previousCreateHook := checkpointGroupGenericCreateBeforeNamespaceHook
	checkpointGroupGenericCreateBeforeNamespaceHook = func() { close(createPrechecked) }
	t.Cleanup(func() { checkpointGroupGenericCreateBeforeNamespaceHook = previousCreateHook })
	type createResult struct {
		collection *Table
		err        error
	}
	created := make(chan createResult, 1)
	go func() {
		collection, createErr := Create(extraFile, txnTestOptions())
		created <- createResult{collection: collection, err: createErr}
	}()
	<-createPrechecked
	close(resumeActivation)
	activated := <-activation
	if activated.err != nil || activated.group == nil {
		t.Fatalf("activation after directory scan = %v", activated.err)
	}
	late := <-created
	if late.collection != nil {
		_ = late.collection.Close()
		t.Fatal("late Create retained a generic nonmember handle")
	}
	if !errors.Is(late.err, ErrCheckpointGroupRecoveryRequired) {
		t.Fatalf("late Create after activation = %v", late.err)
	}
	if info, err := extraFile.Stat(); err != nil || info.Size() != 0 {
		t.Fatalf("late Create changed extra file: size/info %v, error %v", info, err)
	}
	if err := extraFile.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(extraPath); err != nil {
		t.Fatal(err)
	}
	if err := activated.group.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointGroupActivationPostRenameFailureSettlesExactCertificate(t *testing.T) {
	db, err := OpenDatabase(
		t.TempDir(), DatabaseOptions{Options: txnTestOptions()},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	names := []string{"system", "user"}
	members := make([]NamedTable, len(names))
	basenames := make([]string, len(names))
	for i, name := range names {
		collection, createErr := db.CreateTable(name, txnTestOptions())
		if createErr != nil {
			t.Fatal(createErr)
		}
		members[i] = NamedTable{Name: name, Table: collection}
		basenames[i] = filepath.Base(collection.file.Name())
	}
	log, err := db.ensureTxnLog()
	if err != nil {
		t.Fatal(err)
	}
	injected := errors.New("injected checkpoint certificate directory sync")
	previousHook := checkpointGroupFaultHook
	fired := false
	checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
		if !fired && point == checkpointGroupAfterCertificateRename {
			fired = true
			return injected
		}
		return nil
	}
	group, activationErr := NewCheckpointGroup(
		log, members, CheckpointGroupOptions{},
	)
	checkpointGroupFaultHook = previousHook
	if !fired || group == nil || activationErr != nil {
		t.Fatalf("post-rename activation = group %v, error %v", group, activationErr)
	}
	t.Cleanup(func() { _ = group.Close() })
	if _, err := os.Stat(filepath.Join(db.Dir(), checkpointGroupFilename)); err != nil {
		t.Fatalf("published certificate is not visible: %v", err)
	}
	for _, member := range members {
		if _, err := member.Table.Put(
			[]byte("forbidden"), []byte(`{"n":1}`),
		); !errors.Is(err, ErrCheckpointGroupOwned) {
			t.Fatalf("member %q Put after settled activation = %v", member.Name, err)
		}
		if err := member.Table.Flush(); !errors.Is(err, ErrCheckpointGroupOwned) {
			t.Fatalf("member %q Flush after settled activation = %v", member.Name, err)
		}
	}
	if err := UpdateTables(
		log, members, defaultTxnLimits(), func(*DatabaseBatch) error { return nil },
	); !errors.Is(err, ErrCheckpointGroupOwned) {
		t.Fatalf("UpdateTables after settled activation = %v", err)
	}
	if _, err := db.CreateTable("extra", txnTestOptions()); !errors.Is(err, ErrCheckpointGroupOwned) {
		t.Fatalf("CreateTable after settled activation = %v", err)
	}
	directPath := filepath.Join(db.Dir(), "direct.vjc")
	direct, err := os.OpenFile(directPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, createErr := Create(direct, txnTestOptions())
	closeErr := direct.Close()
	removeErr := os.Remove(directPath)
	if !errors.Is(createErr, ErrCheckpointGroupRecoveryRequired) || closeErr != nil || removeErr != nil {
		t.Fatalf("direct Create after uncertain activation = create %v close %v remove %v",
			createErr, closeErr, removeErr)
	}
	if err := log.EnsureMinted(); !errors.Is(err, ErrCheckpointGroupOwned) {
		t.Fatalf("EnsureMinted after uncertain activation = %v", err)
	}

	crashPresent := copyCheckpointGroupDirectory(t, db.Dir())
	crashAbsent := copyCheckpointGroupDirectory(t, crashPresent)
	if err := os.Remove(filepath.Join(crashAbsent, checkpointGroupFilename)); err != nil {
		t.Fatal(err)
	}
	if err := group.Close(); err != nil {
		t.Fatalf("settled group close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("resource close after settled activation: %v", err)
	}

	openRequests := func(dir string) ([]TransactionTableOpen, []*os.File) {
		requests := make([]TransactionTableOpen, len(basenames))
		files := make([]*os.File, len(basenames))
		for i, base := range basenames {
			file, openErr := os.OpenFile(filepath.Join(dir, base), os.O_RDWR, 0)
			if openErr != nil {
				t.Fatal(openErr)
			}
			files[i] = file
			requests[i] = TransactionTableOpen{File: file, Options: txnTestOptions()}
		}
		return requests, files
	}
	requests, files := openRequests(crashPresent)
	collections, reopenedLog, reopenedGroup, err := OpenTablesWithCheckpointGroup(
		crashPresent, TxnLogOptions{}, requests, names, CheckpointGroupOptions{},
	)
	if err != nil {
		t.Fatalf("present-certificate crash reopen: %v", err)
	}
	if reopenedGroup.AppliedIndex() != 0 || reopenedGroup.CheckpointAppliedIndex() != 0 {
		t.Fatalf("present-certificate crash cut = %d/%d",
			reopenedGroup.AppliedIndex(), reopenedGroup.CheckpointAppliedIndex())
	}
	presentFiles := files
	t.Cleanup(func() {
		_ = reopenedGroup.Close()
		for _, collection := range collections {
			_ = collection.Close()
		}
		_ = reopenedLog.Close()
		for _, file := range presentFiles {
			_ = file.Close()
		}
	})

	requests, files = openRequests(crashAbsent)
	_, _, _, err = OpenTablesWithCheckpointGroup(
		crashAbsent, TxnLogOptions{}, requests, names, CheckpointGroupOptions{},
	)
	for _, file := range files {
		_ = file.Close()
	}
	if !errors.Is(err, ErrCheckpointGroupMissing) {
		t.Fatalf("absent-certificate crash special reopen = %v", err)
	}
	requests, files = openRequests(crashAbsent)
	generic, genericLog, err := OpenTablesWithTransactions(
		crashAbsent, TxnLogOptions{}, requests,
	)
	if err != nil {
		t.Fatalf("absent-certificate generic fallback: %v", err)
	}
	genericMembers := make([]NamedTable, len(generic))
	for i := range generic {
		genericMembers[i] = NamedTable{Name: names[i], Table: generic[i]}
	}
	reactivated, err := NewCheckpointGroup(
		genericLog, genericMembers, CheckpointGroupOptions{},
	)
	if err != nil {
		t.Fatalf("absent-certificate reactivation: %v", err)
	}
	t.Cleanup(func() {
		_ = reactivated.Close()
		for _, collection := range generic {
			_ = collection.Close()
		}
		_ = genericLog.Close()
		for _, file := range files {
			_ = file.Close()
		}
	})
}

func TestCheckpointGroupActivationCorruptFixedEntryFailsClosed(t *testing.T) {
	dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
	if err := os.WriteFile(
		filepath.Join(dir, checkpointGroupFilename), []byte("torn"), 0o600,
	); err != nil {
		t.Fatal(err)
	}
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{})
	if group != nil || !errors.Is(err, ErrCheckpointGroupCorrupt) {
		t.Fatalf("activation beside corrupt fixed entry = group %v, error %v", group, err)
	}
	for _, member := range members {
		if _, err := member.Table.Put(
			[]byte("forbidden"), []byte(`{"n":1}`),
		); !errors.Is(err, ErrCheckpointGroupOwned) {
			t.Fatalf("member %q mutation beside corrupt fixed entry = %v", member.Name, err)
		}
		if err := member.Table.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointGroupCloseReturnsStickyCertificateCloseError(t *testing.T) {
	_, members, log, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "one")
	injected := errors.New("injected certificate close")
	previousHook := checkpointGroupCertificateCloseHook
	checkpointGroupCertificateCloseHook = func(file *os.File) error {
		return errors.Join(injected, file.Close())
	}
	t.Cleanup(func() { checkpointGroupCertificateCloseHook = previousHook })
	first := group.Close()
	second := group.Close()
	if !errors.Is(first, injected) || !errors.Is(second, injected) || first.Error() != second.Error() {
		t.Fatalf("Close results = first %v, second %v", first, second)
	}
	stats := group.Stats()
	if stats.BarrierSyncs != uint64(len(members)+1) || stats.MarkerSyncs != 0 {
		t.Fatalf("close-error checkpoint stats = %+v", stats)
	}
	for _, member := range members {
		if _, err := member.Table.Put(
			[]byte("forbidden"), []byte(`{"n":2}`),
		); !errors.Is(err, ErrCheckpointGroupOwned) {
			t.Fatalf("post-close-error Put = %v", err)
		}
		if err := member.Table.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
}
