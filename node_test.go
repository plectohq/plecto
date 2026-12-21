package plecto_test

import (
	"bytes"
	"context"
	"errors"
	"io"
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

// A handshake that never completes must not outlive Close, and Attach must close the stream it owns.
func TestNodeCloseSettlesStalledAttach(t *testing.T) {
	before := runtime.NumGoroutine()
	n, ln := newNodeAndListener(t)
	far := make(chan net.Conn, 1)
	go func() { nc, _ := ln.Accept(); far <- nc }() // accepts and never answers
	nc, err := net.Dial("tcp", ln.Addr().String())
	noErr(t, err)
	attached := make(chan error, 1)
	go func() { _, err := n.Attach(context.Background(), nc); attached <- err }()
	peerSide := <-far
	defer peerSide.Close()
	time.Sleep(100 * time.Millisecond) // Attach is now inside negotiation

	start := time.Now()
	noErr(t, n.Close())
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Close took %v with a stalled attach", d)
	}
	select {
	case err := <-attached:
		if err == nil {
			t.Fatal("stalled attach succeeded")
		}
	default:
		t.Fatal("Close returned while Attach was still running")
	}
	peerSide.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.Copy(io.Discard, peerSide); err != nil { // hello bytes, then EOF
		t.Fatalf("far side did not see the stream close: %v", err)
	}

	// An attach after Close closes the stream it was given.
	a, b := net.Pipe()
	_, err = n.Attach(testCtx(t), a)
	errIs(t, err, plecto.ErrClosed)
	b.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := b.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("stream not closed after refused attach: %v", err)
	}
	_ = b.Close()
	time.Sleep(300 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+4 {
		t.Fatalf("goroutines grew from %d to %d", before, after)
	}
}

func TestNodeBoundsPeersIncludingPendingAttaches(t *testing.T) {
	cfg := nodeConfig()
	cfg.MaxPeers = 2
	n, err := plecto.NewNode(cfg)
	noErr(t, err)
	t.Cleanup(func() { _ = n.Close() })
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	noErr(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	p0, w0 := attachWorker(t, n, ln)

	// A second attach stalls in negotiation and holds the last slot.
	stalledFar := make(chan net.Conn, 1)
	go func() { nc, _ := ln.Accept(); stalledFar <- nc }()
	nc, err := net.Dial("tcp", ln.Addr().String())
	noErr(t, err)
	sctx, cancel := context.WithCancel(testCtx(t))
	stalled := make(chan error, 1)
	go func() { _, err := n.Attach(sctx, nc); stalled <- err }()
	defer (<-stalledFar).Close()
	time.Sleep(100 * time.Millisecond)

	// A third is refused at once and its stream is closed.
	a, b := net.Pipe()
	start := time.Now()
	_, err = n.Attach(testCtx(t), a)
	errIs(t, err, plecto.ErrTooManyPeers)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("refusal took %v", d)
	}
	b.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := b.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("refused stream not closed: %v", err)
	}

	// Ending the stalled attach frees its slot.
	cancel()
	if err := <-stalled; err == nil {
		t.Fatal("canceled attach succeeded")
	}
	p1, w1 := attachWorker(t, n, ln)

	// With the limit full and a preview held on one peer, control still flows on both.
	noErr(t, w0.Channel("preview").Send(testCtx(t), []byte("held")))
	held, err := n.Channel("preview").Receive(testCtx(t))
	noErr(t, err)
	for i, w := range []*plecto.Conn{w0, w1} {
		noErr(t, w.Channel("control").Send(testCtx(t), []byte{byte(i)}))
		c, err := n.Channel("control").Receive(testCtx(t))
		noErr(t, err)
		c.Release()
	}
	held.Release()

	// Losing a ready peer frees a slot too.
	noErr(t, w0.Close())
	<-p0.Done()
	var p2 *plecto.Peer
	deadline := time.Now().Add(5 * time.Second)
	for p2 == nil {
		p2, _ = attachWorkerTry(n, ln)
		if p2 == nil && time.Now().After(deadline) {
			t.Fatal("slot of the lost peer was not freed")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(n.Peers()) != 2 || p1 == nil {
		t.Fatalf("%d peers, want 2", len(n.Peers()))
	}
}

// attachWorkerTry is attachWorker without test failures: it reports nil when the node refuses.
func attachWorkerTry(n *plecto.Node, ln net.Listener) (*plecto.Peer, *plecto.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res := make(chan *plecto.Peer, 1)
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			res <- nil
			return
		}
		p, _ := n.Attach(ctx, nc)
		res <- p
	}()
	nc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		return nil, nil
	}
	w, err := plecto.NewConn(ctx, nc, nodeConfig())
	p := <-res
	if err != nil || p == nil {
		if w != nil {
			_ = w.Close()
		}
		return nil, nil
	}
	return p, w
}

func TestNodeRefusesManifestOverInboundLimit(t *testing.T) {
	big := plecto.Config{Channel: "a", Channels: []plecto.ChannelConfig{
		{Name: "b", WindowBytes: 64 << 20, WindowMessages: 1}, {Name: "c", WindowBytes: 64 << 20, WindowMessages: 1},
		{Name: "d", WindowBytes: 64 << 20, WindowMessages: 1}, {Name: "e", WindowBytes: 64 << 20, WindowMessages: 1}}}
	if _, err := plecto.NewNode(big); err == nil { // 1 MiB + 4 x 64 MiB = 257 MiB, over 256 MiB
		t.Fatal("manifest over the inbound limit accepted")
	}
	if _, err := plecto.NewNode(plecto.Config{Channel: "a", MaxPeers: 2000}); err == nil {
		t.Fatal("MaxPeers over 1024 accepted")
	}
}

func oneSlotNode(t *testing.T) (*plecto.Node, net.Listener) {
	t.Helper()
	cfg := nodeConfig()
	cfg.MaxPeers = 1
	n, err := plecto.NewNode(cfg)
	noErr(t, err)
	t.Cleanup(func() { _ = n.Close() })
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	noErr(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	return n, ln
}

// wantRefused checks that the node has no free slot.
func wantRefused(t *testing.T, n *plecto.Node) {
	t.Helper()
	a, b := net.Pipe()
	defer b.Close()
	_, err := n.Attach(testCtx(t), a)
	errIs(t, err, plecto.ErrTooManyPeers)
}

// attachEventually retries until the node has a free slot.
func attachEventually(t *testing.T, n *plecto.Node, ln net.Listener) (*plecto.Peer, *plecto.Conn) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if p, w := attachWorkerTry(n, ln); p != nil {
			t.Cleanup(func() { _ = w.Close() })
			return p, w
		}
		if time.Now().After(deadline) {
			t.Fatal("no slot became free")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestNodeKeepsReservationWhileDeliveriesAreHeldOrQueued(t *testing.T) {
	n, ln := oneSlotNode(t)
	lastGen := uint64(0)
	for round := range 3 {
		p, w := attachWorker(t, n, ln)
		if p.Generation() <= lastGen {
			t.Fatalf("round %d: generation %d did not increase", round, p.Generation())
		}
		lastGen = p.Generation()
		noErr(t, w.Channel("control").Send(testCtx(t), []byte("held")))
		held, err := n.Channel("control").Receive(testCtx(t))
		noErr(t, err)
		noErr(t, w.Channel("preview").Send(testCtx(t), []byte("queued"))) // never received yet
		time.Sleep(100 * time.Millisecond)
		noErr(t, w.Close())
		<-p.Done()
		time.Sleep(100 * time.Millisecond)

		wantRefused(t, n) // the lost peer's deliveries still hold its slot
		held.Release()
		held.Release()    // a second release must not free anything twice
		wantRefused(t, n) // the queued preview still holds it
		q, err := n.Channel("preview").Receive(testCtx(t))
		noErr(t, err)
		if q.Peer() != p || !bytes.Equal(q.Parts()[0], []byte("queued")) {
			t.Fatal("queued delivery changed")
		}
		q.Release()
		time.Sleep(100 * time.Millisecond)
	}
	// After the last release exactly one slot is free: one attach works, a second is refused.
	attachEventually(t, n, ln)
	wantRefused(t, n)
}

func TestNodeCloseDoesNotWaitForHeldDeliveries(t *testing.T) {
	before := runtime.NumGoroutine()
	n, ln := oneSlotNode(t)
	p, w := attachWorker(t, n, ln)
	noErr(t, w.Channel("control").Send(testCtx(t), []byte("held")))
	held, err := n.Channel("control").Receive(testCtx(t))
	noErr(t, err)
	noErr(t, w.Channel("preview").Send(testCtx(t), []byte("queued")))
	time.Sleep(100 * time.Millisecond)
	noErr(t, w.Close())
	<-p.Done()

	done := make(chan struct{})
	go func() { _ = n.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close waited for a held delivery")
	}
	held.Release() // still safe after Close
	held.Release()
	time.Sleep(300 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+4 {
		t.Fatalf("goroutines grew from %d to %d", before, after)
	}
}

func TestNodeReleaseRacingLoss(t *testing.T) {
	n, ln := oneSlotNode(t)
	for range 15 {
		p, w := attachEventually(t, n, ln)
		noErr(t, w.Channel("control").Send(testCtx(t), []byte("x")))
		d, err := n.Channel("control").Receive(testCtx(t))
		noErr(t, err)
		go d.Release()
		go d.Release()
		noErr(t, w.Close())
		<-p.Done()
	}
	// The slot came back exactly once each time: one peer fits, and a second is refused.
	attachEventually(t, n, ln)
	wantRefused(t, n)
}
