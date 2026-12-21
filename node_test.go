package plecto_test

import (
	"bytes"
	"context"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/plectohq/plecto"
)

func nodeConfig() plecto.Config {
	return plecto.Config{Channel: "control",
		Channels: []plecto.ChannelConfig{{Name: "preview", WindowBytes: 1 << 20, WindowMessages: 1}}}
}

// attachWorker connects a new worker Conn to the node over real TCP and returns both ends.
func attachWorker(t *testing.T, n *plecto.Node, ln net.Listener) (*plecto.Peer, *plecto.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(testCtx(t), 10*time.Second)
	defer cancel()
	type result struct {
		p   *plecto.Peer
		err error
	}
	res := make(chan result, 1)
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			res <- result{err: err}
			return
		}
		p, err := n.Attach(ctx, nc)
		res <- result{p, err}
	}()
	nc, err := net.Dial("tcp", ln.Addr().String())
	noErr(t, err)
	w, err := plecto.NewConn(ctx, nc, nodeConfig())
	noErr(t, err)
	t.Cleanup(func() { _ = w.Close() })
	r := <-res
	noErr(t, r.err)
	return r.p, w
}

func newNodeAndListener(t *testing.T) (*plecto.Node, net.Listener) {
	t.Helper()
	n, err := plecto.NewNode(nodeConfig())
	noErr(t, err)
	t.Cleanup(func() { _ = n.Close() })
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	noErr(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	return n, ln
}

func TestNodeReceivesFromThreePeersWithSource(t *testing.T) {
	n, ln := newNodeAndListener(t)
	peers := make([]*plecto.Peer, 3)
	workers := make([]*plecto.Conn, 3)
	for i := range peers {
		peers[i], workers[i] = attachWorker(t, n, ln)
	}
	snap := n.Peers()
	if len(snap) != 3 {
		t.Fatalf("%d peers, want 3", len(snap))
	}
	seen := map[uint64]bool{}
	for _, p := range snap {
		seen[p.Generation()] = true
	}
	if len(seen) != 3 {
		t.Fatalf("generations not distinct: %v", seen)
	}

	for i, w := range workers {
		noErr(t, w.Channel("control").Send(testCtx(t), []byte{byte(i)}))
	}
	got := map[*plecto.Peer]byte{}
	for range workers {
		d, err := n.Channel("control").Receive(testCtx(t))
		noErr(t, err)
		got[d.Peer()] = d.Parts()[0][0]
		d.Release()
	}
	for i, p := range peers {
		if v, ok := got[p]; !ok || v != byte(i) {
			t.Fatalf("peer %d: got %v, %v", i, v, ok)
		}
	}
	// The node replies to one peer only.
	noErr(t, peers[1].Channel("control").Send(testCtx(t), []byte("reply")))
	d := receive2(t, workers[1].Channel("control"))
	if !bytes.Equal(d.Parts()[0], []byte("reply")) {
		t.Fatalf("got %q", d.Parts()[0])
	}
	d.Release()
}

func TestNodeHeldPreviewDoesNotStopOthers(t *testing.T) {
	n, ln := newNodeAndListener(t)
	p0, w0 := attachWorker(t, n, ln)
	p1, w1 := attachWorker(t, n, ln)

	// Worker 0 has a preview in flight that the node never releases.
	noErr(t, w0.Channel("preview").Send(testCtx(t), []byte("held")))
	held, err := n.Channel("preview").Receive(testCtx(t))
	noErr(t, err)
	if held.Peer() != p0 {
		t.Fatal("held preview has the wrong source")
	}
	// Peer 1 still delivers previews, and control flows with both peers.
	noErr(t, w1.Channel("preview").Send(testCtx(t), []byte("other")))
	d, err := n.Channel("preview").Receive(testCtx(t))
	noErr(t, err)
	if d.Peer() != p1 || !bytes.Equal(d.Parts()[0], []byte("other")) {
		t.Fatalf("got %q from the wrong peer", d.Parts()[0])
	}
	d.Release()
	for i, w := range []*plecto.Conn{w0, w1} {
		noErr(t, w.Channel("control").Send(testCtx(t), []byte{byte(i)}))
		c, err := n.Channel("control").Receive(testCtx(t))
		noErr(t, err)
		c.Release()
	}
	for _, p := range []*plecto.Peer{p0, p1} {
		noErr(t, p.Channel("control").Send(testCtx(t), []byte("down")))
	}
	for _, w := range []*plecto.Conn{w0, w1} {
		receive2(t, w.Channel("control")).Release()
	}
	held.Release()
}

func TestNodePeerLossAndStaleGeneration(t *testing.T) {
	n, ln := newNodeAndListener(t)
	p0, w0 := attachWorker(t, n, ln)
	p1, w1 := attachWorker(t, n, ln)

	// A message from peer 0 stays valid after the peer is lost.
	noErr(t, w0.Channel("control").Send(testCtx(t), []byte("last words")))
	d, err := n.Channel("control").Receive(testCtx(t))
	noErr(t, err)
	noErr(t, w0.Close())
	select {
	case <-p0.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("peer loss not reported")
	}
	if !bytes.Equal(d.Parts()[0], []byte("last words")) || d.Peer() != p0 {
		t.Fatal("delivery from the lost peer changed")
	}
	d.Release()
	if snap := n.Peers(); len(snap) != 1 || snap[0] != p1 {
		t.Fatalf("snapshot after loss: %v", snap)
	}
	if err := p0.Channel("control").Send(testCtx(t), []byte("x")); err == nil {
		t.Fatal("send to a lost peer succeeded")
	}

	// A reattach is a new generation, and the old handle cannot reach it.
	p2, w2 := attachWorker(t, n, ln)
	if p2 == p0 || p2.Generation() <= p1.Generation() {
		t.Fatalf("reattach reused a handle or generation: %d", p2.Generation())
	}
	if err := p0.Channel("control").Send(testCtx(t), []byte("stale")); err == nil {
		t.Fatal("stale handle sent")
	}
	noErr(t, p2.Channel("control").Send(testCtx(t), []byte("fresh")))
	f := receive2(t, w2.Channel("control"))
	if !bytes.Equal(f.Parts()[0], []byte("fresh")) {
		t.Fatalf("got %q", f.Parts()[0])
	}
	f.Release()
	noErr(t, p1.Channel("control").Send(testCtx(t), []byte("still up")))
	receive2(t, w1.Channel("control")).Release()
}

func TestNodeCloseEndsEverything(t *testing.T) {
	before := runtime.NumGoroutine()
	n, ln := newNodeAndListener(t)
	_, w0 := attachWorker(t, n, ln)
	attachWorker(t, n, ln)
	noErr(t, w0.Channel("control").Send(testCtx(t), []byte("queued")))
	time.Sleep(100 * time.Millisecond) // lands in the node queue, never received

	blocked := make(chan error, 1)
	go func() { _, err := n.Channel("preview").Receive(context.Background()); blocked <- err }()
	time.Sleep(50 * time.Millisecond)
	noErr(t, n.Close())
	noErr(t, n.Close())
	errIs(t, <-blocked, plecto.ErrClosed)
	_, err := n.Channel("control").Receive(testCtx(t))
	errIs(t, err, plecto.ErrClosed)
	if len(n.Peers()) != 0 {
		t.Fatalf("%d peers after Close", len(n.Peers()))
	}
	nc, _ := net.Pipe()
	_, err = n.Attach(testCtx(t), nc)
	errIs(t, err, plecto.ErrClosed)
	_ = nc.Close()

	noErr(t, ln.Close())
	noErr(t, w0.Close())
	time.Sleep(300 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+4 {
		t.Fatalf("goroutines grew from %d to %d", before, after)
	}
}

func TestNodeRefusesBadInput(t *testing.T) {
	if _, err := plecto.NewNode(plecto.Config{Channel: "a", Channels: []plecto.ChannelConfig{{Name: "a"}}}); err == nil {
		t.Fatal("duplicate channel names accepted")
	}
	n, err := plecto.NewNode(nodeConfig())
	noErr(t, err)
	defer n.Close()
	if _, err := n.Attach(testCtx(t), nil); err == nil {
		t.Fatal("nil conn accepted")
	}
	if n.Channel("nope") != nil {
		t.Fatal("undeclared channel returned")
	}
	if len(n.Peers()) != 0 {
		t.Fatal("peers after a failed attach")
	}
}
