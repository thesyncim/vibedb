package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/snapshot"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// One private RF3 root per seed, retained through catch-up. The ordinary startup gates stay
// closed until both verification and an exclusive ledger claim succeed.
type onlineCut struct {
	position snapshot.Position
	mirror   string
	claim    func(*dbimage.Job) error
}

func (c *onlineCut) restore(job dbimage.Job) error {
	return snapshot.StagePromotion(c.mirror, job)
}

type onlinePromotion struct {
	nodes                           *promotionNodes
	afterFirst                      func() error
	root, listen, shard, ledgerAddr string
	schemas                         []string
	source                          snapshot.Source
	handoff                         snapshot.Handoff
	hook                            func(string) error
}

func runOnlinePromotion(root, url, addr, name, listen, binary string, schemas []string, standby, serve bool) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	p := onlinePromotion{
		listen: listen, schemas: schemas, ledgerAddr: addr,
		source:  snapshot.Source{URL: url, Token: os.Getenv("VIBEDB_SNAPSHOT_TOKEN"), Client: &http.Client{Timeout: 30 * time.Second}},
		handoff: snapshot.Handoff{Name: name},
	}
	if serve {
		p.nodes = &promotionNodes{}
	}
	var err error
	if p.root, err = filepath.Abs(root); err == nil {
		p.shard, err = resolveDevBinary(binary, "vibedb-shard")
	}
	if err == nil && p.source.Token == "" {
		err = errors.New("set VIBEDB_SNAPSHOT_TOKEN")
	}
	var active string
	if err == nil {
		err = superviseRoot(ctx, p.root, standby, func() error {
			if serve {
				defer p.nodes.close()
			}
			cfg := &tls.Config{MinVersion: tls.VersionTLS13}
			cert, key := os.Getenv("VIBEDB_LEDGER_CERT"), os.Getenv("VIBEDB_LEDGER_KEY")
			if cert == "" || key == "" {
				return errors.New("set VIBEDB_LEDGER_CERT and VIBEDB_LEDGER_KEY for mutual TLS")
			}
			pair, e := tls.LoadX509KeyPair(cert, key)
			if e != nil {
				return e
			}
			cfg.Certificates = []tls.Certificate{pair}
			dial := tls.Dialer{Config: cfg, NetDialer: &net.Dialer{Timeout: 10 * time.Second}}
			conn, e := dial.DialContext(ctx, "tcp", addr)
			if e != nil {
				return e
			}
			defer conn.Close()
			ctl, e := vibedb.OpenRemote(ctx, conn)
			if e != nil {
				return e
			}
			p.handoff.Ledger = ctl
			active, e = p.run(ctx)
			ctl.Close()
			if e == nil && serve {
				if e = p.nodes.start(ctx, active, p.shard); e != nil {
					return e
				}
				if e = p.nodes.activate(); e != nil {
					return e
				}
				fmt.Println("active", active)
				select {
				case <-ctx.Done():
					return nil
				case exit := <-p.nodes.exits:
					return errors.Join(fmt.Errorf("%s stopped", exit.name), exit.err)
				}
			}
			return e
		})
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "online promotion", err)
		return 1
	}
	if !serve {
		fmt.Println("active", active)
	}
	return 0
}

var errNewCut = errors.New("publisher advanced while seeding")

// run owns the workspace lock. A replacement reads the retained position
// before contacting the publisher, which may have already retired.
func (p *onlinePromotion) run(ctx context.Context) (string, error) {
	binding := sha256.New()
	for _, s := range []string{p.source.URL, p.handoff.Name, p.ledgerAddr, p.listen} {
		fmt.Fprintf(binding, "%d:%s", len(s), s)
	}
	for _, file := range p.schemas {
		b, err := readDevFile(file, sqldriver.ReplicatedChildSchemaMaxBytes)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(binding, "%d:", len(b))
		binding.Write(b)
	}
	identity := fmt.Sprintf("%x", binding.Sum(nil))
	bind := filepath.Join(p.root, "online.id")
	if old, e := dbimage.ReadFile(bind, 64); errors.Is(e, os.ErrNotExist) {
		files, err := os.ReadDir(p.root)
		if err != nil {
			return "", err
		}
		if len(files) != 1 || files[0].Name() != devClusterLockName {
			return "", errors.New("use a dedicated empty promotion workspace")
		}
		if err = dbimage.Replace(bind, []byte(identity)); err != nil {
			return "", err
		}
		if err = dbimage.SyncDir(filepath.Dir(p.root)); err != nil {
			return "", err
		}
	} else if e != nil || string(old) != identity {
		return "", errors.Join(e, errors.New("online promotion configuration changed"))
	}

	mirror := filepath.Join(p.root, "mirror")
	checkpoint := filepath.Join(p.root, "position")
	var cursor *snapshot.Cursor
	defer func() {
		if cursor != nil {
			cursor.Close()
		}
	}()
	var pos snapshot.Position
	if b, e := dbimage.ReadFile(checkpoint, 256); e == nil {
		pos, e = snapshot.ParsePosition(string(b))
		if e != nil {
			return "", e
		}
	} else if !errors.Is(e, os.ErrNotExist) {
		return "", e
	}

	// Drain only locally available frames. At the end of each pass RF3 uses
	// one fixed cut. Never mix replicas prepared from different generations.
	pull := func() error {
		var e error
		if cursor == nil {
			cursor, e = p.source.OpenCursor(ctx, mirror)
			if e != nil {
				return e
			}
		}
		for {
			ok, err := cursor.Next(ctx)
			if err != nil {
				return err
			}
			if !ok {
				break
			}
		}
		next := cursor.Position()
		if next == pos {
			return nil
		}
		if pos.Base == "" {
			if e = dbimage.Replace(checkpoint, []byte(next.String())); e != nil {
				return e
			}
		}
		pos = next
		return errNewCut
	}
	if pos.Base == "" {
		if e := pull(); e != errNewCut {
			return "", errors.Join(e, errors.New("missing initial position"))
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	root := filepath.Join(p.root, fmt.Sprintf("rf3-%.8x", sha256.Sum256([]byte(pos.String()))))
	cut := onlineCut{position: pos, mirror: mirror}
	cut.claim = func(job *dbimage.Job) (result error) {
		if job.RaftTail && p.nodes == nil {
			return errors.New("resume live Raft promotion with --serve")
		}
		if p.nodes != nil {
			if !job.RaftTail {
				if job.Pending != "" {
					return errors.New("finish static pending promotion without --serve")
				}
				job.RaftTail = true
				if err := savePromotion(*job); err != nil {
					return err
				}
			}
			if err := p.nodes.start(ctx, root, p.shard); err != nil {
				return err
			}
			if p.hook != nil {
				if e := p.hook("preflight"); e != nil {
					return e
				}
			}
		}
		owner := job.ID
		tail := promotionTail{afterFirst: p.afterFirst, job: job, mirror: mirror, hook: p.hook}
		if p.nodes != nil {
			tail.replicate = func() error { return p.nodes.advance(ctx) }
		}
		defer func() { result = errors.Join(result, tail.close()) }()
		if job.CaughtUp != "" {
			var err error
			pos, err = snapshot.ParsePosition(job.CaughtUp)
			if err != nil {
				return err
			}
		}
		if job.Pending != "" {
			next, err := snapshot.ParsePosition(job.Pending)
			if err != nil {
				return err
			}
			if err = tail.advance(pos, next); err != nil {
				return err
			}
			pos = next
		}

		claim := func() error {
			if p.nodes != nil {
				if e := p.nodes.check(); e != nil {
					return e
				}
			}
			return p.handoff.TryClaim(ctx, pos, owner)
		}
		for {
			e := claim()
			if e != snapshot.ErrNotReady {
				return e
			}
			if p.hook != nil {
				if e = p.hook("ready"); e != nil {
					return e
				}
			}
			// The source may have fenced itself between the ledger read and
			// the poll. Reconcile against the ledger before returning a failure.
			previous := pos
			if e = pull(); e != nil {
				if e == errNewCut {
					if err := tail.advance(previous, pos); err != nil {
						return err
					}
					continue
				}
				if result := claim(); result != snapshot.ErrNotReady {
					return result
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
				var network net.Error
				if !errors.As(e, &network) && !errors.Is(e, snapshot.ErrPublisherUnavailable) {
					return e
				}
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	err := superviseRoot(ctx, root, false, func() error { return seedPromotion(root, "", p.listen, p.shard, p.schemas, p.hook, &cut) })
	if err != nil {
		return "", err
	}
	return root, nil
}
