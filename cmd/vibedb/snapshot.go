package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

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
	from := fs.String("from", "", "trusted HTTPS snapshot publisher")
	every := fs.Duration("every", 0, "repeat capture or pull and take over after coordinator exit")
	listen := fs.String("listen", "", "serve published snapshots over HTTPS")
	cert := fs.String("cert", "", "TLS certificate")
	key := fs.String("key", "", "TLS private key")
	if fs.Parse(args) != nil || fs.NArg() != 0 || *root == "" || *every < 0 {
		return 2
	}
	modes := 0
	for _, v := range []string{*src, *restore, *from, *listen} {
		if v != "" {
			modes++
		}
	}
	if modes != 1 || *version != "" && *restore == "" || *every > 0 && (*restore != "" || *listen != "") || *listen == "" && (*cert != "" || *key != "") {
		return 2
	}
	token := os.Getenv("VIBEDB_SNAPSHOT_TOKEN")
	abs, err := filepath.Abs(*root)
	if err != nil {
		return 2
	}
	switch {
	case *restore != "":
		err = restoreSnapshot(abs, *version, *restore)
		if err == nil {
			fmt.Println(filepath.Join(*restore, "data.vdb"))
		}
	case *listen != "":
		if token == "" || *cert == "" || *key == "" {
			fmt.Fprintln(os.Stderr, "require --cert, --key and VIBEDB_SNAPSHOT_TOKEN")
			return 2
		}
		server := http.Server{Addr: *listen, Handler: snapshotHandler(abs, token), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: time.Minute}
		err = server.ListenAndServeTLS(*cert, *key)
	default:
		if *from != "" {
			u, e := url.Parse(*from)
			if e != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || token == "" {
				fmt.Fprintln(os.Stderr, "require HTTPS origin and VIBEDB_SNAPSHOT_TOKEN")
				return 2
			}
			*from = strings.TrimRight(*from, "/")
		} else {
			*src, err = filepath.Abs(*src)
			if err != nil {
				return 2
			}
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		defer stop()
		peer := snapshotPeer{url: *from, token: token, client: &http.Client{Timeout: time.Hour, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
		err = watchSnapshots(ctx, abs, *src, peer, *every, func(id string) { fmt.Println(id) })
		if errors.Is(err, context.Canceled) {
			return 0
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

func watchSnapshots(ctx context.Context, root, src string, peer snapshotPeer, every time.Duration, published func(string)) error {
	return superviseRoot(ctx, root, every > 0, func() error {
		if err := initSnapshotRoot(root); err != nil {
			return err
		}
		if err := bindSnapshotSource(root, src, peer.url, every); err != nil {
			return err
		}
		var last string
		for {
			var id string
			var err error
			if src != "" {
				id, err = captureSnapshot(src, root)
			} else {
				id, err = peer.pull(ctx, root)
			}
			if err == nil && id != last {
				published(id)
				last = id
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if every == 0 {
				return err
			}
			if err != nil {
				fmt.Fprintln(os.Stderr, "snapshot retry", err)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(every):
			}
		}
	})
}

// Pin a continuous repository to one source across supervisor changes.
// Secrets are provided separately by each supervisor.
func bindSnapshotSource(root, src, origin string, every time.Duration) error {
	path := filepath.Join(root, ".source")
	digest := sha256.Sum256([]byte(src + "\x00" + origin))
	raw, err := readDevFile(path, 32)
	if errors.Is(err, os.ErrNotExist) {
		if every == 0 {
			return nil
		}
		return replaceDevFile(path, digest[:])
	}
	if err != nil || string(raw) != string(digest[:]) {
		return errors.Join(err, errors.New("snapshot source mismatch"))
	}
	return nil
}

func initSnapshotRoot(root string) error {
	marker := filepath.Join(root, ".vibedb-snapshots")
	const format = "vibedb-snapshots-1"
	if raw, e := readDevFile(marker, 64); errors.Is(e, os.ErrNotExist) {
		entries, e := os.ReadDir(root)
		if e != nil || len(entries) != 1 || entries[0].Name() != devClusterLockName {
			return errors.Join(e, errors.New("use a dedicated empty snapshot directory"))
		}
		if e = replaceDevFile(marker, []byte(format)); e != nil {
			return e
		}
	} else if e != nil || string(raw) != format {
		return errors.Join(e, errors.New("invalid snapshot repository"))
	}
	return nil
}
func captureSnapshot(src, root string) (string, error) {
	src, err := filepath.EvalSymlinks(src)
	if err != nil {
		return "", err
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
		return publishSnapshot(root, id, data)
	})
	return id, err
}

func publishSnapshot(root, id string, data []byte) error {
	if e := syncDevDir(root); e != nil {
		return e
	}
	if e := replaceDevFile(filepath.Join(root, id+".manifest"), data); e != nil {
		return e
	}
	if e := replaceDevFile(filepath.Join(root, "CURRENT"), []byte(id)); e != nil {
		return e
	}
	return syncDevDir(filepath.Dir(root))
}

func validSnapshotID(id string) bool {
	return len(id) == 64 && strings.Trim(id, "0123456789abcdef") == ""
}

func parseSnapshot(id string, data []byte) (snapshotManifest, error) {
	var m snapshotManifest
	if fmt.Sprintf("%x", sha256.Sum256(data)) != id {
		return m, errors.New("snapshot manifest checksum mismatch")
	}
	if json.Unmarshal(data, &m) != nil || m.Version != 1 || m.Files["data.vdb"] == ([32]byte{}) {
		return m, errors.New("invalid snapshot manifest")
	}
	for name := range m.Files {
		if name != "data.vdb" && name != "data.vdb.jobs" && (filepath.Base(name) != name || !strings.HasSuffix(name, ".vjc")) {
			return m, errors.New("invalid snapshot table")
		}
	}
	return m, nil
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
	if !validSnapshotID(id) {
		return errors.New("invalid snapshot ID")
	}
	data, err := readDevFile(filepath.Join(root, id+".manifest"), 4<<20)
	if err != nil {
		return err
	}
	m, err := parseSnapshot(id, data)
	if err != nil {
		return err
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
