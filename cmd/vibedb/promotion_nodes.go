package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibejson"
)

// A supervisor pipe has two jobs. A byte permits the child to check the
// durable activation gate, and EOF shuts it down if the parent exits.
type promotionNodes struct {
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
	for _, node := range cluster.NodeManifests {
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
	if len(n.gates) != 3 {
		return errors.New("promotion children unavailable")
	}
	for _, gate := range n.gates {
		if _, e := gate.Write([]byte{1}); e != nil {
			return e
		}
	}
	return nil
}
func (n *promotionNodes) advance(ctx context.Context) error {
	if _, err := n.gates[0].Write([]byte{2}); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { n.ack.Close() })
	defer stop()
	var ack [1]byte
	if _, err := io.ReadFull(n.ack, ack[:]); err != nil || ack[0] != 2 {
		return errors.Join(err, ctx.Err(), fmt.Errorf("private raft tail failed: %s", n.children[0].diagnostics.String()))
	}
	return n.check()
}
func (n *promotionNodes) close() {
	if n.ack != nil {
		n.ack.Close()
	}
	for _, gate := range n.gates {
		gate.Close()
	}
	stopDevChildren(n.children)
}
