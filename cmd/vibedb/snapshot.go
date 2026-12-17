package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbimage"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

func runSnapshot(args []string) int {
	fs := flag.NewFlagSet("snapshot", flag.ContinueOnError)
	src := fs.String("db", "", "offline local catalog")
	root := fs.String("root", "", "snapshot repository")
	restore := fs.String("restore", "", "new output directory")
	version := fs.String("version", "", "snapshot ID (defaults to latest)")
	if fs.Parse(args) != nil || fs.NArg() != 0 || *root == "" || (*src == "") == (*restore == "") || *src != "" && *version != "" {
		return 2
	}
	var err error
	if *src != "" {
		var id string
		id, err = saveSnapshot(*src, *root)
		if err == nil {
			fmt.Println(id)
		}
	} else {
		err = restoreSnapshot(*root, *version, *restore)
		if err == nil {
			fmt.Println(filepath.Join(*restore, "data.vdb"))
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "snapshot", err)
		return 1
	}
	return 0
}

type snapshotManifest struct {
	Version int
	Files   map[string][32]byte
}

func saveSnapshot(src, root string) (string, error) {
	root, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	src, err = filepath.EvalSymlinks(src)
	if err != nil {
		return "", err
	}
	unlock, err := lockClusterRoot(root)
	if err != nil {
		return "", err
	}
	defer unlock()
	marker := filepath.Join(root, ".vibedb-snapshots")
	const format = "vibedb-snapshots-1"
	if raw, e := readDevFile(marker, 64); errors.Is(e, os.ErrNotExist) {
		entries, e := os.ReadDir(root)
		if e != nil || len(entries) != 1 || entries[0].Name() != devClusterLockName {
			return "", errors.Join(e, errors.New("use a dedicated empty snapshot directory"))
		}
		if e = replaceDevFile(marker, []byte(format)); e != nil {
			return "", e
		}
	} else if e != nil || string(raw) != format {
		return "", errors.Join(e, errors.New("invalid snapshot repository"))
	}
	var id string
	err = sqldriver.WithLocalImage(src, "", func(tables map[string]sqldriver.ImageTable) error {
		buf := make([]byte, 256<<10)
		m := snapshotManifest{Version: 1, Files: make(map[string][32]byte)}
		add := func(name, path string) error {
			hash, e := dbimage.Digest(path, buf)
			if e != nil {
				return e
			}
			m.Files[name] = hash
			return (dbimage.File{Path: path, Digest: hash}).Install(filepath.Join(root, fmt.Sprintf("%x.blob", hash)), buf)
		}
		if e := add("data.vdb", src); e != nil {
			return e
		}
		if _, e := os.Stat(src + ".jobs"); e == nil {
			if e = add("data.vdb.jobs", src+".jobs"); e != nil {
				return e
			}
		} else if !errors.Is(e, os.ErrNotExist) {
			return e
		}
		for _, t := range tables {
			if t.Path == "" {
				continue
			}
			m.Files[filepath.Base(t.Path)] = t.Digest
			if e := t.Install(filepath.Join(root, fmt.Sprintf("%x.blob", t.Digest)), buf); e != nil {
				return e
			}
		}
		data, e := json.Marshal(m)
		if e != nil {
			return e
		}
		if len(data) > 4<<20 {
			return errors.New("snapshot manifest too large")
		}
		id = fmt.Sprintf("%x", sha256.Sum256(data))
		if e = syncDevDir(root); e != nil {
			return e
		}
		if e = replaceDevFile(filepath.Join(root, id+".manifest"), data); e != nil {
			return e
		}
		if e = replaceDevFile(filepath.Join(root, "CURRENT"), []byte(id)); e != nil {
			return e
		}
		return syncDevDir(filepath.Dir(root))
	})
	return id, err
}

func restoreSnapshot(root, id, dst string) error {
	if _, e := os.Lstat(dst); !errors.Is(e, os.ErrNotExist) {
		return errors.Join(os.ErrExist, e)
	}
	if id == "" {
		b, e := readDevFile(filepath.Join(root, "CURRENT"), 64)
		if e != nil {
			return e
		}
		id = string(b)
	}
	if len(id) != 64 || strings.Trim(id, "0123456789abcdef") != "" {
		return errors.New("invalid snapshot ID")
	}
	data, err := readDevFile(filepath.Join(root, id+".manifest"), 4<<20)
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(data)) != id {
		return errors.Join(err, errors.New("snapshot manifest checksum mismatch"))
	}
	var m snapshotManifest
	if json.Unmarshal(data, &m) != nil || m.Version != 1 || m.Files["data.vdb"] == ([32]byte{}) {
		return errors.New("invalid snapshot manifest")
	}
	parent := filepath.Dir(dst)
	stage, err := os.MkdirTemp(parent, ".restore-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	db := filepath.Join(stage, "data.vdb")
	dir := db + ".tables"
	if err = os.Mkdir(dir, 0700); err != nil {
		return err
	}
	buf := make([]byte, 256<<10)
	for name, hash := range m.Files {
		table := name != "data.vdb" && name != "data.vdb.jobs"
		path := filepath.Join(stage, name)
		if table {
			if filepath.Base(name) != name || !strings.HasSuffix(name, ".vjc") {
				return errors.New("invalid snapshot table")
			}
			path = filepath.Join(dir, name)
		}
		f := dbimage.File{Path: filepath.Join(root, fmt.Sprintf("%x.blob", hash)), Digest: hash}
		if table {
			err = durable.InstallImage(path, f, buf, durable.Options{Durability: durable.DurabilitySync})
		} else {
			err = f.Install(path, buf)
		}
		if err != nil {
			return err
		}
	}
	check, err := sqldriver.Open(db)
	if err != nil {
		return err
	}
	if err = errors.Join(check.Close(), syncDevDir(dir), syncDevDir(stage)); err != nil {
		return err
	}
	if err = os.Rename(stage, dst); err != nil {
		return err
	}
	return syncDevDir(parent)
}
