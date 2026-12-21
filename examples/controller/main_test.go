package main

import (
	"context"
	"errors"
	"net"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/plectohq/plecto"
)

func runOnce(t *testing.T) *Report {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rep, err := run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return rep
}

// The stalled worker keeps answering control commands while it holds a preview, the second preview is refused
// for it alone, and the retry after its release reaches only it, so no worker receives a message twice.
func TestStalledWorkerKeepsControlAndRetryReachesOnlyRefused(t *testing.T) {
	rep := runOnce(t)
	if !slices.Equal(rep.Refused, []string{"stalled"}) {
		t.Fatalf("refused %v, want only the stalled worker", rep.Refused)
	}
	for _, name := range []string{"fast", "slow", "stalled"} {
		if rep.Previews[name] != 2 {
			t.Errorf("%s received %d previews, want exactly 2 (one per round, no duplicate from the retry)", name, rep.Previews[name])
		}
		if want := []int{3, 2, 1}; !slices.Equal(rep.Replies[name], want) { // each reply waits for the next id's
			t.Errorf("%s replies arrived as %v, want %v: every command answered once, overtaking each other", name, rep.Replies[name], want)
		}
	}
}

type remoteConn struct {
	net.Conn
	addr net.Addr
}

func (c remoteConn) RemoteAddr() net.Addr { return c.addr }

// Whether a connection may attach is the caller's decision; the example admits loopback peers only.
func TestAuthorizeIsTheCallersDecision(t *testing.T) {
	for addr, want := range map[string]bool{"127.0.0.1:9": true, "[::1]:9": true, "203.0.113.7:9": false, "not-an-address": false} {
		tcp, err := net.ResolveTCPAddr("tcp", addr)
		var a net.Addr = tcp
		if err != nil {
			a = &net.UnixAddr{Name: addr, Net: "unix"}
		}
		if got := authorize(remoteConn{addr: a}); got != want {
			t.Errorf("authorize(%s) = %v, want %v", addr, got, want)
		}
	}
}

func TestRunLeavesNoGoroutinesBehind(t *testing.T) {
	before := runtime.NumGoroutine()
	runOnce(t)
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before+2 {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines remain, started with %d", runtime.NumGoroutine(), before)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// stepCtx reports a canceled context from its n-th Err call on. The count matches how NodeChannel.TrySend checks
// the context: before the pass, before each peer, and once more where the peer's connection decides.
type stepCtx struct {
	context.Context
	calls, nils int
}

func (c *stepCtx) Err() error {
	if c.calls++; c.calls > c.nils {
		return context.Canceled
	}
	return nil
}

type fixture struct {
	node  *plecto.Node
	peers []*plecto.Peer
	got   chan string
	stall chan struct{}
}

// newFixture attaches workers a and b over TCP; b keeps its first preview until stall closes.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	node, err := plecto.NewNode(config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	f := &fixture{node: node, got: make(chan string, 16), stall: make(chan struct{})}
	for _, name := range []string{"a", "b"} {
		var hold <-chan struct{}
		if name == "b" {
			hold = f.stall
		}
		p, err := attach(ctx, ln, node, name, hold, f.got)
		if err != nil {
			t.Fatal(err)
		}
		f.peers = append(f.peers, p)
	}
	return f
}

func (f *fixture) received(t *testing.T) (n int) {
	t.Helper()
	for {
		select {
		case <-f.got:
			n++
		case <-time.After(200 * time.Millisecond):
			return n
		}
	}
}

// When the context ends partway through a pass, send returns the peers that were not sent to, so a retry
// of exactly those never repeats a send that was accepted.
func TestSendPreviewReturnsOnlyUnsentPeersOnContextError(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ch := f.node.Channel("preview")

	pending, err := send(&stepCtx{Context: ctx, nils: 3}, ch, f.peers, []byte("x"))
	if !errors.Is(err, context.Canceled) || len(pending) != 1 || pending[0] != f.peers[1] {
		t.Fatalf("pending %d peers, err %v; want only the second peer and the context error", len(pending), err)
	}
	if n := f.received(t); n != 1 {
		t.Fatalf("%d previews delivered, want 1 (the first peer)", n)
	}
	if pending, err = send(ctx, ch, pending, []byte("x")); err != nil || len(pending) != 0 {
		t.Fatalf("retry: %d pending, %v", len(pending), err)
	}
	if n := f.received(t); n != 1 {
		t.Fatalf("the retry delivered %d previews, want 1 (the second peer only)", n)
	}
}

// A refusal that outlasts the context leaves exactly the refused peer pending, and an already-ended context sends
// nothing and leaves every peer pending.
func TestSendPreviewKeepsOnlyRefusedPeersAtDeadline(t *testing.T) {
	f := newFixture(t)
	ch := f.node.Channel("preview")
	ctx := context.Background()
	if st, err := ch.TrySend(ctx, f.peers[1:], []byte("held")); err != nil || st[0] != plecto.SendAccepted {
		t.Fatalf("first preview for b: %v %v", st, err)
	}
	f.received(t)
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	pending, err := send(short, ch, f.peers, []byte("x"))
	if !errors.Is(err, context.DeadlineExceeded) || len(pending) != 1 || pending[0] != f.peers[1] {
		t.Fatalf("pending %d peers, err %v; want only b and the deadline", len(pending), err)
	}
	if n := f.received(t); n != 1 {
		t.Fatalf("%d previews delivered, want 1 (a, once, despite the retries for b)", n)
	}
	ended, stop := context.WithCancel(ctx)
	stop()
	if pending, err = send(ended, ch, f.peers, []byte("x")); !errors.Is(err, context.Canceled) || len(pending) != 2 {
		t.Fatalf("ended context: %d pending, %v; want both peers", len(pending), err)
	}
}
