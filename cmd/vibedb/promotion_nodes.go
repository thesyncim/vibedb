//go:build !norepl

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibejson"
)

// A supervisor pipe has two jobs. A byte permits the child to check the
// durable activation gate, and EOF shuts it down if the parent exits.
type promotionNodes struct {
	remote   [2]*remoteVoter
	ack      *os.File
	children []*devChild
	gates    []*os.File
	exits    chan devChildExit
}

func (n *promotionNodes) start(ctx context.Context, root, shard string) error {
	if n.exits != nil {
		return n.check()
	}
	raw, e := readDevFile(filepath.Join(root, "cluster.vibejson"), 4<<20)
	if e != nil {
		return e
	}
	var cluster devClusterManifest
	if e = vibejson.Unmarshal(raw, &cluster); e != nil {
		return e
	}
	if len(cluster.NodeManifests) != 3 {
		return errors.New("expected three physical nodes")
	}
	n.exits = make(chan devChildExit, 3)
	hosts, err := promotionHosts()
	if err != nil {
		return err
	}
	for i, node := range cluster.NodeManifests {
		if hosts[0] == "" && !validDevLoopbackAddress(node.FrontendListen) || hosts[0] != "" && node.FrontendListen != voterAddress(hosts[i], 5) {
			return errors.New("promotion voter placement changed")
		}
	}
	if hosts[0] != "" {
		for i := 1; i < 3; i++ {
			node := cluster.NodeManifests[i]
			remote, err := launchVoter(ctx, root, cluster, i)
			if err != nil {
				return err
			}
			n.remote[i-1] = remote
			n.children = append(n.children, remote.child)
			watchDevChildExit(n.exits, node.ServeManifest, remote.child)
		}
		// Transfer is limited by the caller context, not the election timer.
		// A slow copy must not consume the readiness budget of another voter.
		for _, v := range n.remote {
			select {
			case err := <-v.installed:
				if err != nil {
					return err
				}
			case <-ctx.Done():
				return ctx.Err()
			case exit := <-n.exits:
				return errors.Join(errors.New("remote voter stopped during installation"), exit.err)
			}
		}
		for _, v := range n.remote {
			close(v.admit)
		}
	}
	for i, node := range cluster.NodeManifests {
		if i > 0 && hosts[0] != "" {
			break
		}
		r, w, err := os.Pipe()
		if err != nil {
			return err
		}
		var files []*os.File
		if n.ack == nil {
			recv, send, pipeErr := os.Pipe()
			if pipeErr != nil {
				r.Close()
				w.Close()
				return pipeErr
			}
			n.ack = recv
			files = append(files, send)
		}
		child, err := startDevChildInput(shard, []string{"serve-node", "-manifest", node.ServeManifest, "-await-promotion"}, "vibedb-shard promotion preflight complete", r, files...)
		for _, f := range files {
			f.Close()
		}
		r.Close()
		if err != nil {
			w.Close()
			return err
		}
		n.gates = append(n.gates, w)
		n.children = append(n.children, child)
		watchDevChildExit(n.exits, node.ServeManifest, child)
	}
	if n.remote[0] != nil {
		n.children[0], n.children[1], n.children[2] = n.children[2], n.children[0], n.children[1]
	}
	for _, child := range n.children {
		if err := waitDevReadyOrExit(ctx, child, n.exits); err != nil {
			return err
		}
	}
	return n.check()
}
func (n *promotionNodes) check() error {
	select {
	case exit := <-n.exits:
		return errors.Join(errors.New("promotion child exited"), exit.err)
	default:
		return nil
	}
}
func (n *promotionNodes) activate() error {
	if n.remote[0] != nil {
		if err := activateRemoteVoters(n.remote); err != nil {
			return err
		}
	} else if len(n.gates) != 3 {
		return errors.New("promotion children unavailable")
	}
	for _, gate := range n.gates {
		if _, e := gate.Write([]byte{1}); e != nil {
			return e
		}
	}
	return nil
}
func (n *promotionNodes) advance(ctx context.Context, checkpoint *dbimage.JournalCheckpoint) error {
	if _, err := n.gates[0].Write([]byte{2}); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { n.ack.Close() })
	defer stop()
	var ack dbimage.JournalCheckpoint
	if _, err := io.ReadFull(n.ack, ack[:1]); err != nil || (ack[0] != 2 && ack[0] != dbimage.JournalCheckpointVersion) {
		return errors.Join(err, ctx.Err(), fmt.Errorf("private raft tail failed: %s", n.children[0].diagnostics.String()))
	}
	if ack[0] == dbimage.JournalCheckpointVersion {
		if _, err := io.ReadFull(n.ack, ack[1:]); err != nil {
			return errors.Join(err, ctx.Err())
		}
	} else {
		ack = dbimage.JournalCheckpoint{}
	}
	*checkpoint = ack
	return n.check()
}
func (n *promotionNodes) close() {
	if n.ack != nil {
		n.ack.Close()
	}
	for _, gate := range n.gates {
		gate.Close()
	}
	for _, v := range n.remote {
		if v != nil {
			v.close()
		}
	}
	stopDevChildren(n.children)
}
