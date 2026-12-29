//go:build !norepl

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/pkg/dbimage"
	"github.com/thesyncim/vibedb/pkg/imageblock"
	"github.com/thesyncim/vibedb/pkg/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

const promotionName = dbimage.Directory

func savePromotion(j dbimage.Job) error {
	b, err := j.Encode()
	if err != nil {
		return err
	}
	return replaceDevFile(filepath.Join(j.Root, promotionName, "job"), b)
}

func runPromotion(args []string) int {
	fs := flag.NewFlagSet("cluster promote", flag.ContinueOnError)
	root := fs.String("root", "", "new managed cluster directory, or existing job to resume")
	from := fs.String("from", "", "live HTTPS journal publisher")
	handoff := fs.String("handoff", "", "unique handoff name")
	ledger := fs.String("ledger", "", "native SQL control endpoint over TLS")
	path := fs.String("db", "", "offline local SQL catalog")
	listen := fs.String("pg-listen", "", "loopback endpoint")
	binary := fs.String("shard-binary", "", "vibedb-shard executable")
	cancel := fs.Bool("cancel", false, "cancel an interrupted promotion before cutover")
	standby := fs.Bool("standby", false, "wait for ownership and resume a retained job")
	serve := fs.Bool("serve", false, "serve RF3, keeping an activated receiver alive after disconnect")
	resumeVoter := fs.Int("resume-voter", 0, "restart a retained standby voter (2 or 3) without a supervisor")
	receive := fs.Int("receive-voter", 0, "private supervised voter input (2 or 3)")
	status := fs.Bool("status", false, "print retained job")
	var schemas []string
	fs.Func("table-schema", "one table declaration and local indexes per file", func(s string) error { schemas = append(schemas, s); return nil })
	const cmd = "cluster promote"
	if !parseCommandFlags(os.Stderr, fs, cmd, args) {
		return 2
	}
	if *root == "" {
		return usageError(os.Stderr, cmd, "--root is required")
	}
	if *resumeVoter != 0 {
		if fs.NFlag() != 7 || *resumeVoter < 2 || *resumeVoter > 3 || !*serve || !*standby || *binary == "" || *ledger == "" || *handoff == "" {
			return usageError(os.Stderr, cmd, "--resume-voter requires --root --shard-binary --serve --standby --ledger --handoff")
		}
		if err := resumePromotionVoter(*root, *binary, *resumeVoter, voterRecovery{serve: true, standby: true, addr: *ledger, name: *handoff}); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}
	if *receive != 0 {
		flags := 3
		if *serve {
			flags++
		}
		if *ledger != "" && *handoff != "" && *serve {
			flags += 2
			if *standby {
				flags++
			}
		}
		if fs.NFlag() != flags || *binary == "" || *receive < 2 || *receive > 3 {
			return usageError(os.Stderr, cmd, "--receive-voter requires --root and --shard-binary and accepts --serve [--ledger <address> --handoff <name> [--standby]]")
		}
		if err := receivePromotionVoter(*root, *binary, *receive, voterRecovery{serve: *serve, standby: *standby, addr: *ledger, name: *handoff}); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}
	if *from != "" || *handoff != "" || *ledger != "" {
		switch {
		case *path != "" || *status || *cancel:
			return usageError(os.Stderr, cmd, "online promotion (--from, --handoff, --ledger) does not take --db, --status or --cancel")
		case *from == "" || *handoff == "" || *ledger == "":
			return usageError(os.Stderr, cmd, "online promotion requires all of --from, --handoff and --ledger")
		case len(schemas) == 0:
			return usageError(os.Stderr, cmd, "online promotion requires --table-schema")
		}
		if os.Getenv(voterEnv) != "" && !*serve {
			return usageError(os.Stderr, cmd, "remote voters require --serve")
		}
		return runOnlinePromotion(*root, *from, *ledger, *handoff, *listen, *binary, schemas, *standby, *serve)
	}
	switch {
	case *serve:
		return usageError(os.Stderr, cmd, "--serve applies only to online promotion (--from, --handoff, --ledger)")
	case *status && *cancel || *standby && (*status || *cancel):
		return usageError(os.Stderr, cmd, "--status, --cancel and --standby are mutually exclusive")
	case (*status || *cancel || *standby) && (*path != "" || *listen != "" || len(schemas) != 0):
		return usageError(os.Stderr, cmd, "--status, --cancel and --standby do not take --db, --pg-listen or --table-schema")
	}
	abs, err := filepath.Abs(*root)
	if err == nil && *cancel {
		err = cancelPromotion(abs)
	} else if err == nil && !*status {
		var shard string
		shard, err = resolveDevBinary(*binary, "vibedb-shard")
		if err == nil {
			if *standby {
				err = awaitPromotion(context.Background(), abs, shard)
			} else {
				err = promote(abs, *path, *listen, shard, schemas, nil)
			}
		}
	}
	if err == nil {
		var j dbimage.Job
		j, err = dbimage.ReadJob(abs)
		if err == nil {
			fmt.Printf("%s %s %d/%d replicas %s -> %s\n", j.ID, j.Phase, j.Completed, 3*len(j.Schemas), j.Source, j.Root)
			return 0
		}
	}
	fmt.Fprintln(os.Stderr, "cluster promote", err)
	return 1
}

func awaitPromotion(ctx context.Context, root, shard string) error {
	for {
		_, err := os.Stat(filepath.Join(root, promotionName, "job"))
		if err == nil {
			return superviseRoot(ctx, root, true, func() error { return promoteLocked(root, "", "", shard, nil, nil) })
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func cancelPromotion(root string) error {
	unlock, err := lockClusterRoot(root)
	if err != nil {
		return err
	}
	defer unlock()
	j, err := dbimage.ReadJob(root)
	if err != nil {
		return err
	}
	switch j.Phase {
	case "cancelled":
		return nil
	case "preparing", "seeding":
	case "prepared":
		// Prove the source is still locally writable. Never undo a fence.
		if _, e := os.Stat(j.Source); e != nil {
			return e
		}
		db, e := sqldriver.Open(j.Source)
		if e != nil {
			return errors.Join(errors.New("cannot establish local ownership"), e)
		}
		if e = db.Close(); e != nil {
			return e
		}
	default:
		return errors.New("promotion already active or invalid")
	}
	j.Phase = "cancelled"
	return savePromotion(j)
}

func promote(root, path, listen, shard string, schemas []string, hook func(string) error) error {
	return superviseRoot(context.Background(), root, false, func() error { return promoteLocked(root, path, listen, shard, schemas, hook) })
}

func promoteLocked(root, path, listen, shard string, schemas []string, hook func(string) error) error {
	return seedPromotion(root, path, listen, shard, schemas, hook, nil)
}
func seedPromotion(root, path, listen, shard string, schemas []string, hook func(string) error, online *onlineCut) error {
	dir := filepath.Join(root, promotionName)
	var declarations []devTableProvision
	j, err := dbimage.ReadJob(root)
	if errors.Is(err, os.ErrNotExist) {
		if (path == "" && online == nil) || len(schemas) == 0 {
			return errors.New("new promotion requires --db and --table-schema")
		}
		entries, e := os.ReadDir(root)
		if online != nil && e == nil && len(entries) == 2 {
			// A coordinator may exit after mkdir but before the first job
			// rename. Recover only the still-empty private job directory.
			if files, readErr := os.ReadDir(dir); readErr == nil && len(files) == 0 {
				if e = os.Remove(dir); e == nil {
					entries, e = os.ReadDir(root)
				}
			}
		}
		if e != nil || len(entries) != 1 || entries[0].Name() != devClusterLockName {
			return errors.Join(e, errors.New("promotion requires an empty root"))
		}
		if online != nil {
			path = filepath.Join(dir, "image", "data.vdb")
		} else {
			path, e = filepath.EvalSymlinks(path)
			if e != nil {
				return e
			}
			path, e = filepath.Abs(path)
			if e != nil {
				return e
			}
		}
		var id [32]byte
		rand.Read(id[:])
		j = dbimage.Job{ID: fmt.Sprintf("%x", id), Root: root, Source: path, Listen: listen, Phase: "preparing"}
		if online != nil {
			j.Online = online.position.String()
		}
		j.Schemas = make([]string, len(schemas))
		declarations = make([]devTableProvision, len(schemas))
		for i, file := range schemas {
			b, e := readDevFile(file, clusterdriver.ReplicatedChildSchemaMaxBytes)
			if e != nil {
				return e
			}
			j.Schemas[i] = string(b)
			decl, e := declareDevTableSchema(j.Schemas[i], nil)
			if e != nil || len(decl.GlobalIndexes) != 0 {
				return errors.Join(e, errors.New("expected local indexes only"))
			}
			declarations[i] = decl
		}
		encoded, e := j.Encode()
		if e != nil {
			return e
		}
		if _, e = devPhysicalPGListens(j.Listen, "", 3, 3); e != nil {
			return e
		}
		if e = os.Mkdir(dir, 0700); e != nil {
			return e
		}
		if e = replaceDevFile(filepath.Join(dir, "job"), encoded); e != nil {
			return e
		}
		if e = syncDevDir(root); e != nil {
			return e
		}
		if e = syncDevDir(filepath.Dir(root)); e != nil {
			return e
		}
	} else if err != nil {
		return err
	} else if online == nil && (path != "" || listen != "" || len(schemas) != 0) {
		return errors.New("resume using --root alone")
	}
	if (online == nil) != (j.Online == "") || online != nil && j.Online != online.position.String() {
		return errors.New("resume online promotion with its original supervisor")
	}
	if j.Phase == "cancelled" {
		return errors.New("promotion cancelled")
	}
	if j.Phase == "active" {
		return nil
	}
	if online != nil && j.Phase == "preparing" {
		if _, e := os.Lstat(j.Source); errors.Is(e, os.ErrNotExist) {
			if e = online.restore(j); e != nil {
				return e
			}
		} else if e != nil {
			return e
		}
	}
	listeners, err := devPhysicalPGListens(j.Listen, "", 3, 3)
	if err != nil {
		return err
	}
	var placement [3]string
	if online != nil {
		placement, err = promotionHosts()
		if err == nil && placement[0] != "" {
			listeners, err = devPhysicalPGListens(j.Listen, os.Getenv("VIBEDB_PROMOTION_PG_LISTENS"), 3, 3)
		}
		if err != nil {
			return err
		}
	}
	cluster, err := ensureDevCluster(devClusterOptions{root: root, shardBinary: shard, replicas: 3, physicalNodes: 3, pgListen: j.Listen, pgListens: listeners, promotion: true, promotionHosts: placement})
	if err != nil {
		return err
	}
	verified := false
	err = sqldriver.WithLocalImage(j.Source, j.ID, func(tables map[string]sqldriver.ImageTable, definitions sqldriver.ImageProcedures, triggers map[string]string) error {
		if len(tables) != len(j.Schemas) {
			return errors.New("provide one declaration per local table")
		}
		procedures, err := gateway.EncodePromotionRoutines(j.ID, definitions, triggers)
		if err != nil {
			return err
		}
		if j.Images != nil && !bytes.Equal(j.Procedures, procedures) {
			return errors.New("routine definitions changed after interruption, use a fresh root")
		}
		j.Procedures = procedures
		j.Phase = "seeding"
		j.Completed = 0
		if err := savePromotion(j); err != nil {
			return err
		}

		// A resumed job revalidates the durable SQL. The fresh job has
		// already parsed those exact bytes before publishing its manifest.
		if declarations == nil {
			declarations = make([]devTableProvision, len(j.Schemas))
			for i, ddl := range j.Schemas {
				decl, e := declareDevTableSchema(ddl, nil)
				if e != nil || len(decl.GlobalIndexes) != 0 {
					return errors.Join(e, errors.New("expected local indexes only"))
				}
				declarations[i] = decl
			}
		}
		images := make(map[string]dbimage.File, len(j.Schemas))
		for i, decl := range declarations {
			src, ok := tables[decl.Table]
			if !ok {
				return fmt.Errorf("missing local table %q", decl.Table)
			}
			if bindings := src.Triggers(); len(bindings) != 0 {
				stmt, err := sqlast.ParseStatement(decl.CreateTable)
				if err != nil {
					return err
				}
				for _, tr := range bindings {
					name, check, err := sqldriver.ReplicatedTriggerCheck(tr)
					if err != nil {
						return err
					}
					stmt.CreateTable.CheckNames = append(stmt.CreateTable.CheckNames, name)
					stmt.CreateTable.CheckSQLs = append(stmt.CreateTable.CheckSQLs, check)
				}
				decl, err = declareDevTable(gateway.RenderReplicatedCreateTable(stmt.CreateTable), decl.Indexes, nil)
				if err != nil {
					return err
				}
			}
			if err := clusterdriver.ImageTableVerifyDeclaration(src, decl.CreateTable, tables); err != nil {
				return fmt.Errorf("table %q: %w", decl.Table, err)
			}
			image := src.File
			if j.Images != nil && j.Images[decl.Table] != image {
				return errors.New("source changed after interruption, use a fresh root")
			}
			declarations[i] = decl
			images[decl.Table] = image
		}
		if len(images) != len(tables) {
			return errors.New("duplicate promotion declaration")
		}
		j.Images = images
		if err := savePromotion(j); err != nil {
			return err
		}
		cluster.promotionMember = func() error {
			if hook != nil {
				return hook("seed")
			}
			return nil
		}
		// The job already persists the original SQL. Pass the declarations
		// directly and prepare the inventory once, including on resume.
		inventoryPath := filepath.Join(root, "tables.vibejson")
		inventory, err := readDevTableInventory(inventoryPath)
		if err != nil {
			return err
		}
		cluster.additionalCatalogs = nil
		if err := ensureDevPhysicalTables(root, shard, &cluster, declarations, inventoryPath, inventory); err != nil {
			return err
		}
		if err := verifyPromotion(&j, func(name string) sqldriver.ImageTable { return tables[name] }); err != nil {
			return err
		}
		verified = true
		j.Phase = "prepared"
		return savePromotion(j)
	})
	if err != nil {
		return err
	}
	if j.Phase != "prepared" {
		return errors.New("missing prepared promotion")
	}
	if !verified && j.Pending == "" && !j.RaftTail {
		if err := verifyPromotion(&j, nil); err != nil {
			return err
		}
	}
	if hook != nil {
		if err = hook("fenced"); err != nil {
			return err
		}
	}
	if online != nil {
		if err = online.claim(&j); err != nil {
			return err
		}
		if hook != nil {
			if err = hook("claimed"); err != nil {
				return err
			}
		}
	}
	j.Phase = "active"
	return savePromotion(j)
}

func verifyPromotion(j *dbimage.Job, source func(string) sqldriver.ImageTable) error {
	raw, err := readDevFile(filepath.Join(j.Root, "tables.vibejson"), 4<<20)
	if err != nil {
		return err
	}
	var inv devTableInventory
	if err = vibejson.Unmarshal(raw, &inv); err != nil {
		return err
	}
	if len(inv.Tables) != len(j.Schemas) {
		return errors.New("duplicate promotion table")
	}
	for _, table := range inv.Tables {
		src, ok := j.Images[table.Table]
		if !ok {
			return fmt.Errorf("missing local table %q", table.Table)
		}
		var local sqldriver.ImageTable
		if source != nil {
			local = source(table.Table)
		}
		for _, member := range table.GroupRoots {
			if e := verifyMember(local, table.Table, member, src, source != nil); e != nil {
				return fmt.Errorf("seed %s: %w", member, e)
			}
			if source == nil {
				continue
			}
			j.Completed++
			if e := savePromotion(*j); e != nil {
				return e
			}

		}
	}
	return nil
}

func verifyMember(src sqldriver.ImageTable, name, member string, image dbimage.File, checkSchema bool) error {
	raw, err := readDevFile(filepath.Join(member, "sql-identity.vibejson"), 1<<20)
	if err != nil {
		return err
	}
	var id clusterdriver.ReplicatedShardStoreIdentity
	if err = id.UnmarshalJSON(raw); err != nil {
		return err
	}
	if id.UserTable != name || checkSchema && !clusterdriver.ImageTableMatches(src, id) {
		return fmt.Errorf("incompatible schema or indexes for %q", name)
	}
	if image.Path != "" {
		marker, e := readDevFile(filepath.Join(member, "image.sha256"), 32)
		if e != nil || string(marker) != string(image.Digest[:]) {
			return errors.Join(e, errors.New("unverified member image"))
		}
	}
	// Provisioning has already opened and checked the complete SQL/apply
	// identity. Check the exact cut without allocating another set of caches.
	dir := filepath.Join(member, "member.vdb.tables")
	vector, err := durable.ReadExactRootVector(filepath.Join(dir, durable.ExactRootVectorFilename))
	if err != nil {
		return err
	}
	for _, m := range vector.Members {
		if m.NameDigest != sha256.Sum256([]byte(name)) {
			continue
		}
		if m.Root.State.DocumentCount != image.Rows || vector.Cut.Applied != 1 {
			return errors.New("unexpected bootstrap cut or row count")
		}
		f, e := os.Open(filepath.Join(dir, id.UserStorage+".vjc"))
		if e != nil {
			return e
		}
		return errors.Join(verifyPromotionRoot(f, m.Root), f.Close())
	}
	return errors.New("missing promoted table root")
}

// Validation is synchronous. Borrow the same scratch used by image transfers
// and never retain an oversized page in the shared pool.
func verifyPromotionRoot(f *os.File, root storeio.InlineSuperblock) error {
	size := root.State.MaxPageSize
	if size > storeio.MaxPhysicalPageSize {
		return storeio.ErrSuperblockCorrupt
	}
	if size > imageblock.Size {
		return storeio.ValidateInlineSuperblockForRecovery(f, root, make([]byte, size))
	}
	block := imageblock.Borrow()
	err := storeio.ValidateInlineSuperblockForRecovery(f, root, block[:size])
	block.Release()
	return err
}
