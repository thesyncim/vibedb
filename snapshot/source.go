package snapshot

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

// Source selects exactly one live session, offline catalog or HTTPS repository.
// Give each live source a stable Name when running continuously. A supplied
// client can provide a private CA. Redirects are always disabled.
type Source struct {
	DB vibedb.DB
	// Ledger is an optional, independent control session shared by HTTPS
	// mirrors with the same Name. Each worker uses its own DB connection.
	Ledger     vibedb.DB
	Name       string
	Path       string
	URL, Token string
	Client     *http.Client
	OnError    func(error)
}

// Save publishes one complete version or leaves the previous version selected.
func (s Source) Save(ctx context.Context, root string) (string, error) {
	var id string
	err := s.Run(ctx, root, 0, func(version string) { id = version })
	return id, err
}

// Run captures once when every is zero. Otherwise it owns the destination
// until cancellation, retrying failed attempts after every interval. A second
// process waits for ownership. Callbacks run synchronously on the caller.
func (s Source) Run(ctx context.Context, root string, every time.Duration, published func(string)) error {
	if ctx == nil || root == "" || every < 0 {
		return errors.New("invalid snapshot request")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	if s.Ledger != nil && (s.Name == "" || s.URL == "") {
		return errors.New("mirror ledger needs a name and HTTPS source")
	}
	var capture func() (string, error)
	switch {
	case s.DB != nil && s.URL == "" && s.Path == "":
		if every > 0 && s.Name == "" {
			return errors.New("continuous live capture requires a stable source name")
		}
		s.Path = "session:" + s.Name
		capture = liveCapture(ctx, s.DB, abs, every > 0)
	case s.DB == nil && s.URL != "" && s.Path == "":
		peer, e := s.peer()
		if e != nil {
			return e
		}
		s.URL = peer.url
		capture = func() (string, error) {
			if s.Ledger == nil {
				return peer.pull(ctx, abs)
			}
			h, e := readHead(ctx, s.Ledger, s.Name, s.URL)
			if e != nil {
				return "", e
			}
			return peer.pullFenced(ctx, abs, func(id string) error { return h.publish(ctx, s.Ledger, id) })
		}
	case s.DB == nil && s.URL == "" && s.Path != "":
		s.Path, err = filepath.Abs(s.Path)
		if err != nil {
			return err
		}
		capture = func() (string, error) { return captureSnapshot(s.Path, abs) }
	default:
		return errors.New("choose one snapshot source")
	}
	return dbimage.Supervise(ctx, abs, every > 0, func() error {
		if err := initSnapshotRoot(abs); err != nil {
			return err
		}
		binding := s.Path
		if s.Ledger != nil {
			binding = "ledger:" + s.Name
		}
		if err := bindSnapshotSource(abs, binding, s.URL, every); err != nil {
			return err
		}
		var last string
		var timer *time.Timer
		if every > 0 {
			timer = time.NewTimer(every)
			defer timer.Stop()
		}
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			id, err := capture()
			if err == nil && id != last && published != nil {
				published(id)
				last = id
			}
			if every == 0 {
				return err
			}
			if err != nil && ctx.Err() == nil && s.OnError != nil {
				s.OnError(err)
			}
			timer.Reset(every)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
		}
	})
}

func liveCapture(ctx context.Context, db vibedb.DB, root string, watch bool) func() (string, error) {
	var cursor driver.ImageCursor
	var last string
	local, ok := db.(*driver.Session)
	return func() (string, error) {
		if watch && ok {
			changed, err := cursor.Changed(ctx, local)
			if err != nil {
				return "", err
			}
			if !changed && last != "" {
				return last, nil
			}
		}
		id, err := liveSnapshot(ctx, db, root)
		if err != nil {
			cursor = driver.ImageCursor{}
			return "", err
		}
		last = id
		return id, nil
	}
}

func liveSnapshot(ctx context.Context, db vibedb.DB, root string) (string, error) {
	return stageSnapshot(ctx, db, root, nil)
}
func stageSnapshot(ctx context.Context, db vibedb.DB, root string, tail *driver.JournalCursor) (string, error) {
	stage, err := os.MkdirTemp(root, ".capture-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(stage)
	path := filepath.Join(stage, "data.vdb")
	if local, ok := db.(*driver.Session); ok {
		if tail != nil {
			err = tail.Stage(ctx, local, path)
		} else {
			err = local.StageImage(ctx, path)
		}
	} else {
		err = stagePortable(ctx, db, path)
	}
	if err != nil {
		return "", err
	}
	m := snapshotManifest{Version: 2, Files: make(map[string][32]byte)}
	block := imageblock.Borrow()
	defer block.Release()
	buf := block[:]
	add := func(file string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		sum, e := dbimage.Digest(file, buf)
		if e != nil {
			return e
		}
		m.Files[filepath.Base(file)] = sum
		return (dbimage.File{Path: file, Digest: sum}).Install(filepath.Join(root, blobName(sum)), buf)
	}
	if err = add(path); err != nil {
		return "", err
	}
	if _, e := os.Lstat(path + ".jobs"); e == nil {
		if err = add(path + ".jobs"); err != nil {
			return "", err
		}
	} else if !errors.Is(e, os.ErrNotExist) {
		return "", e
	}
	files, err := os.ReadDir(path + ".tables")
	if err != nil {
		return "", err
	}
	for _, f := range files {
		if !imageMember(f.Name(), 2) {
			return "", fmt.Errorf("unknown snapshot file %q", f.Name())
		}
		if err = add(filepath.Join(path+".tables", f.Name())); err != nil {
			return "", err
		}
	}
	// Exercise recovery on the private staging copy. The immutable objects
	// still hold the original checkpoint plus redo and decision records.
	check, err := driver.Open(path)
	if err != nil {
		return "", err
	}
	if err = check.Close(); err != nil {
		return "", err
	}
	for _, f := range files {
		if !strings.HasSuffix(f.Name(), ".vjc") {
			continue
		}
		if err = ctx.Err(); err != nil {
			return "", err
		}
		file, e := os.Open(filepath.Join(path+".tables", f.Name()))
		if e != nil {
			return "", e
		}
		report, e := durable.Verify(file)
		if e = errors.Join(e, file.Close()); e != nil {
			return "", e
		}
		if !report.OK() {
			return "", fmt.Errorf("invalid table %q: %v", f.Name(), report.Findings[0])
		}
	}
	data, err := json.Marshal(m)
	if err != nil || len(data) > 4<<20 {
		return "", errors.Join(err, errors.New("invalid snapshot manifest size"))
	}
	if err = ctx.Err(); err != nil {
		return "", err
	}
	id := fmt.Sprintf("%x", sha256.Sum256(data))
	return id, publishSnapshot(root, id, data)
}

func imageMember(name string, version int) bool {
	if filepath.Base(name) != name || strings.ContainsAny(name, "/\\:\x00") {
		return false
	}
	return strings.HasSuffix(name, ".vjc") || name == "procedures.json" || name == "trigger_functions.json" || version == 2 && (name == "txn.vtm" || strings.HasSuffix(name, durable.RecoveryJournalPath(".vjc")))
}

func (s Source) peer() (snapshotPeer, error) {
	u, e := url.Parse(s.URL)
	if e != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || s.Token == "" {
		return snapshotPeer{}, errors.New("require trusted HTTPS origin and snapshot token")
	}
	s.URL = strings.TrimRight(s.URL, "/")
	client := http.Client{Timeout: time.Hour}
	if s.Client != nil {
		client = *s.Client
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return snapshotPeer{s.URL, s.Token, &client}, nil
}
