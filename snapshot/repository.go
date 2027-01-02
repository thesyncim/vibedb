// Package snapshot saves, mirrors and restores VibeDB databases.
//
// Use [Source.Save] to capture a version and [Restore] to open a copy at
// a fresh destination. To follow changes, call [Source.OpenCursor] and
// keep the mirror directory across restarts. A local source needs an idle
// session. See docs/design/local-promotion.md for handoff and promotion.
package snapshot

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/pkg/dbimage"
	"github.com/thesyncim/vibedb/pkg/imageblock"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

type manifestFile struct {
	Name string
	Hash [32]byte
}

// manifestFiles stores snapshot manifest entries sorted by Name so JSON
// serialization matches encoding/json's sorted map output byte-for-byte
// without heap-allocated string maps.
type manifestFiles []manifestFile

func newManifestFiles() manifestFiles {
	return make(manifestFiles, 0)
}

func (f manifestFiles) search(name string) (int, bool) {
	return slices.BinarySearchFunc(f, name, func(e manifestFile, target string) int {
		return strings.Compare(e.Name, target)
	})
}

func (f manifestFiles) Get(name string) ([32]byte, bool) {
	if i, ok := f.search(name); ok {
		return f[i].Hash, true
	}
	return [32]byte{}, false
}

func (f manifestFiles) Hash(name string) [32]byte {
	sum, _ := f.Get(name)
	return sum
}

func (f *manifestFiles) Set(name string, sum [32]byte) {
	if *f == nil {
		*f = make(manifestFiles, 0, 4)
	}
	i, ok := f.search(name)
	if ok {
		(*f)[i].Hash = sum
		return
	}
	*f = slices.Insert(*f, i, manifestFile{Name: name, Hash: sum})
}

func (f manifestFiles) MarshalJSON() ([]byte, error) {
	if f == nil {
		return []byte("null"), nil
	}
	buf := make([]byte, 0, 2+len(f)*140)
	buf = append(buf, '{')
	for i, entry := range f {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = vibejson.AppendStringHTML(buf, entry.Name)
		buf = append(buf, ':', '[')
		for j, b := range entry.Hash {
			if j > 0 {
				buf = append(buf, ',')
			}
			buf = strconv.AppendUint(buf, uint64(b), 10)
		}
		buf = append(buf, ']')
	}
	buf = append(buf, '}')
	return buf, nil
}

func (f *manifestFiles) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		*f = nil
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return errors.New("invalid manifest files object")
	}
	out := make(manifestFiles, 0, 4)
	var raw []uint16
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return err
		}
		name, ok := keyTok.(string)
		if !ok {
			return errors.New("invalid manifest file name")
		}
		raw = raw[:0]
		if err := dec.Decode(&raw); err != nil {
			return err
		}
		if len(raw) != 32 {
			return errors.New("invalid manifest file hash length")
		}
		var sum [32]byte
		for i, v := range raw {
			if v > 255 {
				return errors.New("invalid manifest file hash byte")
			}
			sum[i] = byte(v)
		}
		out = append(out, manifestFile{Name: name, Hash: sum})
	}
	tok, err = dec.Token()
	if err != nil {
		return err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '}' {
		return errors.New("invalid manifest files object terminator")
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("unexpected trailing manifest files token")
	}
	slices.SortStableFunc(out, func(a, b manifestFile) int {
		return strings.Compare(a.Name, b.Name)
	})
	n := 0
	for i := range out {
		if i+1 < len(out) && out[i].Name == out[i+1].Name {
			continue
		}
		out[n] = out[i]
		n++
	}
	*f = out[:n]
	return nil
}

func hexSum(data []byte) string {
	sum := sha256.Sum256(data)
	var buf [64]byte
	hex.Encode(buf[:], sum[:])
	return string(buf[:])
}

type snapshotManifest struct {
	Version int
	Files   manifestFiles
}

// Pin a continuous repository to one source across supervisor changes.
// Secrets are provided separately by each supervisor.
func bindSnapshotSource(root, src, origin string, every time.Duration) error {
	path := filepath.Join(root, ".source")
	digest := sha256.Sum256([]byte(src + "\x00" + origin))
	var scratch [32]byte
	raw, err := dbimage.ReadInto(path, len(scratch), scratch[:])
	if errors.Is(err, os.ErrNotExist) {
		if every == 0 {
			return nil
		}
		return dbimage.Replace(path, digest[:])
	}
	if err != nil || string(raw) != string(digest[:]) {
		return errors.Join(err, errors.New("snapshot source mismatch"))
	}
	return nil
}

func initSnapshotRoot(root string) error {
	marker := filepath.Join(root, ".vibedb-snapshots")
	const format = "vibedb-snapshots-1"
	var scratch [64]byte
	if raw, e := dbimage.ReadInto(marker, len(scratch), scratch[:]); errors.Is(e, os.ErrNotExist) {
		entries, e := os.ReadDir(root)
		if e != nil || len(entries) != 1 || entries[0].Name() != dbimage.LockName {
			return errors.Join(e, errors.New("use a dedicated empty snapshot directory"))
		}
		if e = dbimage.Replace(marker, []byte(format)); e != nil {
			return e
		}
	} else if e != nil || string(raw) != format {
		return errors.Join(e, errors.New("invalid snapshot repository"))
	}
	return nil
}

func addManifestFile(m *snapshotManifest, root, name, path string, buf []byte) error {
	hash, err := dbimage.Digest(path, buf)
	if err != nil {
		return err
	}
	m.Files.Set(name, hash)
	return (dbimage.File{Path: path, Digest: hash}).Install(filepath.Join(root, blobName(hash)), buf)
}

func marshalAndPublish(root string, m snapshotManifest) (string, error) {
	data, err := json.Marshal(m)
	if err != nil || len(data) > manifestLimit {
		return "", errors.Join(err, errors.New("invalid snapshot manifest size"))
	}
	id := hexSum(data)
	return id, publishSnapshot(root, id, data)
}

func captureSnapshot(src, root string) (string, error) {
	src, err := filepath.EvalSymlinks(src)
	if err != nil {
		return "", err
	}
	var id string
	err = sqldriver.WithLocalImage(src, "", func(tables map[string]sqldriver.ImageTable, procedures sqldriver.ImageProcedures, triggers map[string]string) error {
		block := imageblock.Borrow()
		defer block.Release()
		buf := block[:]
		m := snapshotManifest{Version: 1, Files: newManifestFiles()}
		add := func(name, path string) error {
			return addManifestFile(&m, root, name, path, buf)
		}
		if e := add("data.vdb", src); e != nil {
			return e
		}
		if len(triggers) != 0 {
			if err := add("trigger_functions.json", filepath.Join(src+".tables", "trigger_functions.json")); err != nil {
				return err
			}
		}
		if len(procedures) != 0 {
			if err := add("procedures.json", filepath.Join(src+".tables", "procedures.json")); err != nil {
				return err
			}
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
			m.Files.Set(filepath.Base(t.Path), t.Digest)
			if e := t.Install(filepath.Join(root, blobName(t.Digest)), buf); e != nil {
				return e
			}
		}
		var e error
		id, e = marshalAndPublish(root, m)
		return e
	})
	return id, err
}

func publishSnapshot(root, id string, data []byte) error {
	return publishFenced(root, id, data, nil)
}

func publishFenced(root, id string, data []byte, fence func(string) error) error {
	if e := dbimage.SyncDir(root); e != nil {
		return e
	}
	if e := dbimage.Replace(filepath.Join(root, id+".manifest"), data); e != nil {
		return e
	}
	if fence != nil {
		if err := fence(id); err != nil {
			return err
		}
	}
	if e := dbimage.Replace(filepath.Join(root, "CURRENT"), []byte(id)); e != nil {
		return e
	}
	return dbimage.SyncDir(filepath.Dir(root))
}

func validSnapshotID(id string) bool {
	return len(id) == 64 && strings.Trim(id, "0123456789abcdef") == ""
}

func parseSnapshot(id string, data []byte) (snapshotManifest, error) {
	var m snapshotManifest
	if hexSum(data) != id {
		return m, errors.New("snapshot manifest checksum mismatch")
	}
	if json.Unmarshal(data, &m) != nil || (m.Version != 1 && m.Version != 2) || m.Files.Hash("data.vdb") == ([32]byte{}) {
		return m, errors.New("invalid snapshot manifest")
	}
	for _, entry := range m.Files {
		name := entry.Name
		if name != "data.vdb" && name != "data.vdb.jobs" && !imageMember(name, m.Version) {
			return m, errors.New("invalid snapshot table")
		}
	}
	return m, nil
}

// Restore verifies an immutable version and publishes a new database directory.
// An empty id selects the latest completed version.
func Restore(root, id, dst string) error {
	return restore(root, id, dst, false)
}

// StagePromotion installs the private seed for a supervised RF3 job. Its
// mandatory WithLocalImage open performs recovery and validation once, before
// any member can be provisioned. Public restores always validate before rename.
func StagePromotion(root string, job dbimage.Job) error {
	dst := filepath.Join(job.Root, dbimage.Directory, "image")
	if job.Phase != "preparing" || job.Online == "" || job.Source != filepath.Join(dst, "data.vdb") {
		return errors.New("invalid promotion seed")
	}
	return restore(root, job.Online, dst, true)
}

func restore(root, id, dst string, private bool) error {
	if _, e := os.Lstat(dst); !errors.Is(e, os.ErrNotExist) {
		return errors.Join(os.ErrExist, e)
	}
	latest := id == ""
	if latest {
		b, e := dbimage.ReadFile(filepath.Join(root, "CURRENT"), 64)
		if e != nil {
			return e
		}
		id = string(b)
	}
	pos, e := ParsePosition(id)
	if e != nil {
		return e
	}
	id = pos.Base
	data, err := dbimage.ReadFile(filepath.Join(root, id+".manifest"), manifestLimit)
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
	block := imageblock.Borrow()
	defer block.Release()
	buf := block[:]
	for _, entry := range m.Files {
		name, hash := entry.Name, entry.Hash
		table := name != "data.vdb" && name != "data.vdb.jobs"
		path := filepath.Join(stage, name)
		if table {
			path = filepath.Join(dir, name)
		}
		f := dbimage.File{Path: filepath.Join(root, blobName(hash)), Digest: hash}
		if table && m.Version == 1 && name != "procedures.json" && name != "trigger_functions.json" {
			err = durable.InstallImage(path, f, buf, durable.Options{Durability: durable.DurabilitySync})
		} else {
			err = f.Install(path, buf)
		}
		if err != nil {
			return err
		}
	}
	if latest || pos.End > 0 {
		if err = replayWAL(root, dir, m, pos, latest); err != nil {
			return err
		}
	}
	if !private {
		check, err := sqldriver.Open(db)
		if err != nil {
			return err
		}
		if err = check.Close(); err != nil {
			return err
		}
	}
	if err = errors.Join(dbimage.SyncDir(dir), dbimage.SyncDir(stage)); err != nil {
		return err
	}
	if err = os.Rename(stage, dst); err != nil {
		return err
	}
	return dbimage.SyncDir(parent)
}
