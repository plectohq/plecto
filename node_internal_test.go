package plecto

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The Node reserves each peer's receive windows against its inbound byte limit before it accepts the peer.
func TestNodeInboundByteLimit(t *testing.T) {
	old := maxNodeInboundBytes
	maxNodeInboundBytes = 3 << 20 // one peer reserves 2 MiB (two channels of 1 MiB)
	defer func() { maxNodeInboundBytes = old }()
	cfg := Config{Channel: "control", Channels: []ChannelConfig{{Name: "preview", WindowMessages: 1}}}
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	accepted := make(chan *Peer, 1)
	go func() {
		nc, _ := ln.Accept()
		p, _ := n.Attach(ctx, nc)
		accepted <- p
	}()
	nc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewConn(ctx, nc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if p := <-accepted; p == nil {
		t.Fatal("first peer refused")
	}
	if n.reserved != 2<<20 {
		t.Fatalf("reserved %d, want %d", n.reserved, 2<<20)
	}
	a, b := net.Pipe()
	defer b.Close()
	if _, err := n.Attach(ctx, a); !errors.Is(err, ErrTooManyPeers) {
		t.Fatalf("second peer: %v, want ErrTooManyPeers", err)
	}
	if _, err := NewNode(Config{Channel: "x", WindowBytes: 4 << 20}); err == nil {
		t.Fatal("a manifest whose single peer exceeds the limit was accepted")
	}
}

// blockConn blocks Write once block is closed, until release is closed or the conn is closed.
type blockConn struct {
	net.Conn
	block   chan struct{}
	release chan struct{}
	closed  chan struct{}
	once    sync.Once
}

func (b *blockConn) Write(p []byte) (int, error) {
	select {
	case <-b.block:
		select {
		case <-b.release:
			return b.Conn.Write(p)
		case <-b.closed:
			return 0, net.ErrClosed
		}
	default:
		return b.Conn.Write(p)
	}
}

func (b *blockConn) Close() error {
	b.once.Do(func() { close(b.closed) })
	return b.Conn.Close()
}

// attachBlockable attaches a peer whose node-side stream can be made to block writes.
func attachBlockable(t *testing.T, ctx context.Context, n *Node, ln net.Listener, cfg Config) (*Peer, *Conn, *blockConn) {
	t.Helper()
	type res struct {
		p  *Peer
		bc *blockConn
	}
	out := make(chan res, 1)
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			out <- res{}
			return
		}
		bc := &blockConn{Conn: nc, block: make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{})}
		p, _ := n.Attach(ctx, bc)
		out <- res{p, bc}
	}()
	nc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewConn(ctx, nc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	r := <-out
	if r.p == nil {
		t.Fatal("attach failed")
	}
	return r.p, w, r.bc
}

func nodeBudgetsZero(t *testing.T, peers ...*Peer) {
	t.Helper()
	for _, p := range peers {
		p.conn.sendBudget.mu.Lock()
		for _, used := range p.conn.sendBudget.used {
			if used != 0 {
				t.Errorf("a send budget still holds %d bytes", used)
			}
		}
		p.conn.sendBudget.mu.Unlock()
	}
}

// Every payload built for a recipient set is freed exactly once, whichever peers accept, refuse or are
// lost, and its bytes and every peer's send budget are back to zero after Close.
func TestNodeTrySendFreesEachPayloadOnce(t *testing.T) {
	cfg := Config{Channel: "control"}
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var freed atomic.Int32
	n.onFree = func() { freed.Add(1) }
	base := pinnedBytes.Load()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	p0, w0, _ := attachBlockable(t, ctx, n, ln, cfg)
	p1, w1, _ := attachBlockable(t, ctx, n, ln, cfg)
	p2, _, bc2 := attachBlockable(t, ctx, n, ln, cfg)

	ch := n.Channel("control")
	// Peer 2's owner is blocked in a write after its first message is accepted.
	close(bc2.block)
	if got, err := ch.TrySend(ctx, []*Peer{p2}, []byte("stuck")); err != nil || got[0] != SendAccepted {
		t.Fatalf("first send: %v %v", got, err)
	}
	time.Sleep(100 * time.Millisecond)
	_ = w1.Close() // peer 1 is lost
	<-p1.Done()

	got, err := ch.TrySend(ctx, []*Peer{p0, p1, p2}, []byte("shared"))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0] != SendAccepted || got[1] != SendUnavailable || got[2] != SendWouldBlock {
		t.Fatalf("statuses %v, want accepted, unavailable, would block", got)
	}
	d, err := w0.Receive(ctx)
	if err != nil || !bytes.Equal(d.Parts()[0], []byte("shared")) {
		t.Fatalf("worker 0: %v %v", d, err)
	}
	d.Release()
	_ = n.Close()
	waitFor(t, "both payloads to be freed", func() bool { return freed.Load() >= 2 })
	time.Sleep(100 * time.Millisecond)
	if freed.Load() != 2 || pinnedBytes.Load() != base {
		t.Fatalf("freed %d payloads, %d bytes still pinned", freed.Load(), pinnedBytes.Load()-base)
	}
	nodeBudgetsZero(t, p0, p1, p2)
}

// One accepted recipient closing must not take the shared copy away from another that still needs it.
func TestNodeTrySendCopySurvivesOneRecipientClosing(t *testing.T) {
	cfg := Config{Channel: "control"}
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	var freed atomic.Int32
	n.onFree = func() { freed.Add(1) }
	base := pinnedBytes.Load()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	p0, w0, bc0 := attachBlockable(t, ctx, n, ln, cfg)
	p1, w1, _ := attachBlockable(t, ctx, n, ln, cfg)

	msg := bytes.Repeat([]byte("m"), 100<<10)
	close(bc0.block) // peer 0's writes block, so it keeps reading the copy
	got, err := n.Channel("control").TrySend(ctx, []*Peer{p0, p1}, msg)
	if err != nil || got[0] != SendAccepted || got[1] != SendAccepted {
		t.Fatalf("send: %v %v", got, err)
	}
	d, err := w1.Receive(ctx) // peer 1 has the whole message
	if err != nil || !bytes.Equal(d.Parts()[0], msg) {
		t.Fatalf("worker 1: %v", err)
	}
	d.Release()
	_ = p1.Close() // one accepted recipient goes away
	<-p1.Done()
	time.Sleep(100 * time.Millisecond)
	if freed.Load() != 0 || pinnedBytes.Load() != base+int64(len(msg)) {
		t.Fatalf("copy dropped while peer 0 still needs it: freed %d, pinned %d", freed.Load(), pinnedBytes.Load()-base)
	}

	close(bc0.release) // peer 0's write goes through, from the same copy
	d, err = w0.Receive(ctx)
	if err != nil || !bytes.Equal(d.Parts()[0], msg) {
		t.Fatalf("worker 0 did not get the intact message: %v", err)
	}
	d.Release()
	waitFor(t, "the copy to be freed", func() bool { return freed.Load() == 1 })
	time.Sleep(50 * time.Millisecond)
	if freed.Load() != 1 || pinnedBytes.Load() != base {
		t.Fatalf("freed %d times, %d bytes pinned", freed.Load(), pinnedBytes.Load()-base)
	}
	nodeBudgetsZero(t, p0, p1)
}

// The node's pin budget refuses a send whose copy would not fit, although every peer's own budget has room.
func TestNodeTrySendPhysicalCap(t *testing.T) {
	old := maxNodePinnedBytes
	maxNodePinnedBytes = 5 << 19 // 2.5 MiB: two 1 MiB copies fit, a third does not
	defer func() { maxNodePinnedBytes = old }()
	cfg := Config{Channel: "control", MaxPeers: 6}
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	var freed atomic.Int32
	n.onFree = func() { freed.Add(1) }
	base := pinnedBytes.Load()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var peers []*Peer
	var blocks []*blockConn
	for range 6 {
		p, _, bc := attachBlockable(t, ctx, n, ln, cfg)
		close(bc.block) // each peer's owner blocks in its first write
		peers, blocks = append(peers, p), append(blocks, bc)
	}
	ch := n.Channel("control")
	mib := bytes.Repeat([]byte("x"), 1<<20)
	for i := 0; i < 4; i += 2 { // two different 1 MiB messages, each shared by two peers
		got, err := ch.TrySend(ctx, peers[i:i+2], mib)
		if err != nil || got[0] != SendAccepted || got[1] != SendAccepted {
			t.Fatalf("send %d: %v %v", i/2, got, err)
		}
	}
	if got := pinnedBytes.Load() - base; got != 2<<20 {
		t.Fatalf("pinned %d bytes, want two shared copies of 1 MiB", got)
	}
	got, err := ch.TrySend(ctx, peers[4:6], mib) // would be the third copy
	if err != nil || got[0] != SendWouldBlock || got[1] != SendWouldBlock {
		t.Fatalf("over the pin budget: %v %v, want would block for both", got, err)
	}
	if pinnedBytes.Load()-base != 2<<20 {
		t.Fatal("a refused send was copied")
	}
	for _, bc := range blocks {
		close(bc.release)
	}
	waitFor(t, "the copies to be freed", func() bool { return freed.Load() == 2 && pinnedBytes.Load() == base })
	deadline := time.Now().Add(5 * time.Second)
	for { // room again: the same send is now accepted
		got, err = ch.TrySend(ctx, peers[4:6], mib)
		if err != nil {
			t.Fatal(err)
		}
		if got[0] == SendAccepted && got[1] == SendAccepted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("still refused after the copies were freed: %v", got)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
