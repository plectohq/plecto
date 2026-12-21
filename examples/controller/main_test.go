package main

import (
	"context"
	"errors"
	"net"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/plectohq/plecto"
)

// The stalled worker answers control while holding a preview, only it is refused the second preview, and the
// retry after its release reaches only it.
func TestStalledWorkerKeepsControlAndRetryReachesOnlyRefused(t *testing.T) {
	ctx := timeout(t)
	rep, err := run(ctx)
	if err != nil {
		t.Fatal(err)
	}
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

// Whether a connection may attach is the caller's decision; the example admits loopback only.
func TestAuthorizeIsTheCallersDecision(t *testing.T) {
	for addr, want := range map[string]bool{"127.0.0.1:9": true, "[::1]:9": true, "203.0.113.7:9": false} {
		tcp, _ := net.ResolveTCPAddr("tcp", addr)
		if got := authorize(remoteConn{addr: tcp}); got != want {
			t.Errorf("authorize(%s) = %v, want %v", addr, got, want)
		}
	}
}

// stepCtx is canceled from its (nils+1)-th Err call on; TrySend checks before the pass, each peer and the owner.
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

func timeout(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

type fixture struct {
	cancel context.CancelFunc
	node   *plecto.Node
	peers  []*plecto.Peer
	got    chan string
}

// newFixture attaches workers a and b over TCP; b keeps its first preview and never releases it.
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
	f := &fixture{cancel: cancel, node: node, got: make(chan string, 16)}
	for i, hold := range []<-chan struct{}{nil, make(chan struct{})} {
		p, err := attach(ctx, ln, node, string(rune('a'+i)), hold, f.got)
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

// A context error mid-pass returns the peers not sent to, so retrying them never repeats an accepted send.
func TestSendPreviewReturnsOnlyUnsentPeersOnContextError(t *testing.T) {
	f := newFixture(t)
	ctx := timeout(t)
	ch := f.node.Channel("preview")
	pending, err := send(&stepCtx{Context: ctx, nils: 3}, ch, f.peers, []byte("x"))
	if !errors.Is(err, context.Canceled) || len(pending) != 1 || pending[0] != f.peers[1] {
		t.Fatalf("pending %d peers, err %v; want only the second peer and the context error", len(pending), err)
	}
	if n := f.received(t); n != 1 {
		t.Fatalf("%d previews delivered, want 1 (the first peer)", n)
	}
	if pending, err = send(ctx, ch, pending, []byte("x")); err != nil || len(pending) != 0 || f.received(t) != 1 {
		t.Fatalf("retry: %d pending, %v; want the second peer reached, and only it", len(pending), err)
	}
}

// A refusal that outlasts the context leaves only the refused peer pending; an ended context leaves all pending.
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
	if pending, err = send(&stepCtx{Context: ctx}, ch, f.peers, []byte("x")); !errors.Is(err, context.Canceled) || len(pending) != 2 {
		t.Fatalf("ended context: %d pending, %v; want both peers", len(pending), err)
	}
}

// A lost peer is reported, not dropped, and the others still get the message once.
func TestSendReportsLostPeersAndStillDeliversToTheRest(t *testing.T) {
	f := newFixture(t)
	ctx := timeout(t)
	_ = f.peers[0].Close()
	<-f.peers[0].Done()
	pending, err := send(ctx, f.node.Channel("preview"), f.peers, []byte("x"))
	if err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("error %v, want the lost peer reported as unavailable", err)
	}
	if n := f.received(t); len(pending) != 0 || n != 1 {
		t.Fatalf("%d peers pending, %d previews delivered; want none pending and one delivery", len(pending), n)
	}
}

// Cancelling gives up a held preview and a reply waiting for a later id, leaving no goroutine behind.
func TestCancelEndsHeldPreviewAndGatedReply(t *testing.T) {
	before := runtime.NumGoroutine()
	f := newFixture(t)
	ctx := timeout(t)
	if left, err := send(ctx, f.node.Channel("preview"), f.peers[1:], []byte("held")); err != nil || len(left) > 0 {
		t.Fatalf("preview for b: %d left, %v", len(left), err)
	}
	if left, err := send(ctx, f.node.Channel("control"), f.peers[:1], []byte("2")); err != nil || len(left) > 0 {
		t.Fatalf("control 2 for a: %d left, %v", len(left), err)
	}
	if n := f.received(t); n != 1 { // b holds its preview, and a's reply to id 2 waits for id 3
		t.Fatalf("%d previews seen, want 1", n)
	}
	rctx, stop := context.WithTimeout(ctx, 200*time.Millisecond)
	if d, err := f.node.Channel("control").Receive(rctx); err == nil {
		d.Release()
		t.Fatal("the gated reply was sent before its turn")
	}
	stop()
	f.cancel()
	_ = f.node.Close()
	for end := time.Now().Add(5 * time.Second); runtime.NumGoroutine() > before; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) { // a single stuck goroutine is a leak
			t.Fatalf("%d goroutines remain, started with %d: gated work was not given up", runtime.NumGoroutine(), before)
		}
	}
}
