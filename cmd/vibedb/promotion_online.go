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

// One private RF3 root per immutable cut. The ordinary startup gates stay
// closed until both verification and an exclusive ledger claim succeed.
type onlineCut struct {
	position snapshot.Position
	mirror   string
	claim    func(string) error
}

func (c *onlineCut) restore(dst string) error {
	return snapshot.Restore(c.mirror, c.position.String(), dst)
}

type onlinePromotion struct {
	root, listen, shard, ledgerAddr string
	schemas                         []string
	source                          snapshot.Source
	handoff                         snapshot.Handoff
	hook                            func(string) error
}

func runOnlinePromotion(root, url, addr, name, listen, binary string, schemas []string, standby bool) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	p := onlinePromotion{
		listen: listen, schemas: schemas, ledgerAddr: addr,
		source:  snapshot.Source{URL: url, Token: os.Getenv("VIBEDB_SNAPSHOT_TOKEN"), Client: &http.Client{Timeout: 30 * time.Second}},
		handoff: snapshot.Handoff{Name: name},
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
			defer ctl.Close()
			p.handoff.Ledger = ctl
			active, e = p.run(ctx)
			return e
		})
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "online promotion", err)
		return 1
	}
	fmt.Println("active", active)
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
		if e = dbimage.Replace(checkpoint, []byte(next.String())); e != nil {
			return e
		}
		pos = next
		return errNewCut
	}
	if pos.Base == "" {
		if e := pull(); e != errNewCut {
			return "", errors.Join(e, errors.New("missing initial position"))
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		root := filepath.Join(p.root, fmt.Sprintf("rf3-%.8x", sha256.Sum256([]byte(pos.String()))))
		cut := onlineCut{position: pos, mirror: mirror}
		cut.claim = func(owner string) error {
			for {
				e := p.handoff.TryClaim(ctx, cut.position, owner)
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
				if e = pull(); e != nil {
					if e == errNewCut {
						return e
					}
					if claim := p.handoff.TryClaim(ctx, cut.position, owner); claim != snapshot.ErrNotReady {
						return claim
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
				case <-time.After(100 * time.Millisecond):
				}
			}
		}
		err := superviseRoot(ctx, root, false, func() error {
			err := seedPromotion(root, "", p.listen, p.shard, p.schemas, p.hook, &cut)
			if err == errNewCut {
				// The new position is durable and this root never claimed the
				// ledger. Retire only this supervisor's verified private seed.
				j, e := dbimage.ReadJob(root)
				if e != nil || j.Phase != "prepared" || j.Online != cut.position.String() {
					return errors.Join(e, errors.New("unexpected stale promotion state"))
				}
				if e = os.RemoveAll(root); e != nil {
					return e
				}
				if e = dbimage.SyncDir(p.root); e != nil {
					return e
				}
			}
			return err
		})
		if err == errNewCut {
			continue
		}
		if err != nil {
			return "", err
		}
		return root, nil
	}
}
