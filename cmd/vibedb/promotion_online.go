//go:build !norepl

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
	"syscall"
	"time"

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
	ledger                          *promotionLedger
	afterFirst                      func() error
	root, listen, shard, ledgerAddr string
	schemas                         []string
	source                          snapshot.Source
	handoff                         snapshot.Handoff
	hook                            func(string) error
}

func runOnlinePromotion(root, url, addr, name, listen, binary string, schemas []string, standby, serve bool) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// A full seed may take hours. Bound stalled reads, not the total
	// duration of an actively streaming HTTPS response.
	client := promotionHTTPClient(30 * time.Second)
	defer client.CloseIdleConnections()
	p := onlinePromotion{
		listen: listen, schemas: schemas, ledgerAddr: addr,
		source:  snapshot.Source{URL: url, Token: os.Getenv("VIBEDB_SNAPSHOT_TOKEN"), Client: client},
		handoff: snapshot.Handoff{Name: name},
	}
	if serve {
		p.nodes = &promotionNodes{}
	}
	var err error
	if p.root, err = filepath.Abs(root); err == nil {
		p.shard, err = resolveDevBinary(binary, "vibedb-shard")
	}
	var active string
	if err == nil {
		err = superviseRoot(ctx, p.root, standby, func() error {
			if serve {
				defer p.nodes.close()
			}
			// Active jobs already hold a durable claim. A replacement must
			// be able to serve them after the control services retire.
			p.ledger = &promotionLedger{dial: promotionLedgerDialer(addr)}
			var e error
			active, e = p.run(ctx)
			if p.handoff.Ledger != nil {
				p.handoff.Ledger.Close()
			}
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

func promotionLedgerDialer(addr string) func(context.Context) (net.Conn, error) {
	var dial *tls.Dialer
	return func(ctx context.Context) (net.Conn, error) {
		if dial == nil {
			cert, key := os.Getenv("VIBEDB_LEDGER_CERT"), os.Getenv("VIBEDB_LEDGER_KEY")
			if cert == "" || key == "" {
				return nil, errors.New("set VIBEDB_LEDGER_CERT and VIBEDB_LEDGER_KEY for mutual TLS")
			}
			pair, err := tls.LoadX509KeyPair(cert, key)
			if err != nil {
				return nil, err
			}
			dial = &tls.Dialer{Config: &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair}}, NetDialer: &net.Dialer{Timeout: 10 * time.Second}}
		}
		return dial.DialContext(ctx, "tcp", addr)
	}
}

var errNewSeed = errors.New("publisher replaced private seed")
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
	pull := func(job *dbimage.Job) error {
		var e error
		if cursor == nil {
			if p.ledger != nil && p.source.Token == "" {
				return errors.New("set VIBEDB_SNAPSHOT_TOKEN")
			}
			if job == nil {
				cursor, e = p.source.OpenCursor(ctx, mirror)
			} else {
				cursor, e = p.source.OpenPromotionCursor(ctx, mirror, job)
			}
			if e != nil {
				return e
			}
		}
		if _, err := cursor.CatchUp(ctx); err != nil {
			return err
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
		// Validate control-plane access before investing in a fresh seed.
		if p.ledger != nil {
			if p.source.Token == "" {
				return "", errors.New("set VIBEDB_SNAPSHOT_TOKEN")
			}
			if err := p.ledger.connect(ctx, &p.handoff); err != nil {
				return "", err
			}
		}
		if e := pull(nil); e != errNewCut {
			return "", errors.Join(e, errors.New("missing initial position"))
		}
	}
	for {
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
				tail.replicate = func(target snapshot.Position) error {
					if err := p.nodes.advance(ctx, &job.JournalCheckpoint); err != nil {
						return err
					}
					return p.nodes.checkpoint(target)
				}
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

			poll := snapshot.ClaimPoll{RecordPosition: p.nodes != nil && p.nodes.remote[0] != nil}
			poll.RetireReady = poll.RecordPosition
			defer poll.Close()
			claim := func() error {
				if p.nodes != nil {
					if e := p.nodes.check(); e != nil {
						return e
					}
				}
				return p.ledger.claim(ctx, &poll, &p.handoff, pos, owner)
			}
			var timer *time.Timer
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
				if e = pull(job); e != nil {
					if e == errNewCut {
						if previous.Base != pos.Base {
							// No ticket was claimed. A physical columnar rewrite
							// needs a fresh private seed, never a cross-base suffix.
							return errNewSeed
						}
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
				if timer == nil {
					timer = time.NewTimer(5 * time.Millisecond)
					defer timer.Stop()
				} else {
					timer.Reset(5 * time.Millisecond)
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-timer.C:
				}
			}
		}
		err := superviseRoot(ctx, root, false, func() error { return seedPromotion(root, "", p.listen, p.shard, p.schemas, p.hook, &cut) })
		if !errors.Is(err, errNewSeed) {
			if err != nil {
				return "", err
			}
			// The active job and voter files are durable. A restart needs
			// only the checkpoint and that job, even if cleanup was interrupted.
			if cursor != nil {
				cursor.Close()
				cursor = nil
			}
			if cleanupErr := removePromotionScratch(p.root, root); cleanupErr != nil {
				fmt.Fprintln(os.Stderr, "active promotion, scratch cleanup deferred:", cleanupErr)
			}
			return root, nil
		}
		// The outer workspace lock protects the checkpoint. Until replacement
		// is durable, a crash must still be able to resume the previous seed.
		if p.nodes != nil {
			p.nodes.close()
			*p.nodes = promotionNodes{}
		}
		if err = dbimage.Replace(checkpoint, []byte(pos.String())); err != nil {
			return "", err
		}
		if err = os.RemoveAll(root); err != nil {
			return "", err
		}
	}
}

// Paths come from the supervisor's private workspace, never from a job
// field, schema declaration or remote manifest. Keep every voter file.
func removePromotionScratch(workspace, active string) error {
	return errors.Join(os.RemoveAll(filepath.Join(workspace, "mirror")), os.RemoveAll(filepath.Join(active, dbimage.Directory, "image")))
}

type promotionHTTPConn struct {
	net.Conn
	idle time.Duration
}

func (c promotionHTTPConn) Read(p []byte) (int, error) {
	if err := c.SetReadDeadline(time.Now().Add(c.idle)); err != nil {
		return 0, err
	}
	return c.Conn.Read(p)
}

func promotionHTTPClient(idle time.Duration) *http.Client {
	dialer := net.Dialer{Timeout: idle}
	return &http.Client{Transport: &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return promotionHTTPConn{Conn: conn, idle: idle}, nil
		},
		TLSHandshakeTimeout: idle, ResponseHeaderTimeout: idle, IdleConnTimeout: idle,
	}}
}
