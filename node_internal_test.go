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
	"unsafe"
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

// The fixed charges stand for the real metadata; a field added later must not outgrow them silently.
func TestPinOverheadsCoverMetadata(t *testing.T) {
	const lengthWords, chanHeader, eventRecord, mapEntries = 64 * 4, 96, 32 + 64*4, 3 * 64
	if got := unsafe.Sizeof(payload{}) + lengthWords; got > payloadOverhead {
		t.Fatalf("payload metadata %d bytes exceeds payloadOverhead %d", got, payloadOverhead)
	}
	if got := unsafe.Sizeof(sendReq{}) + 2*chanHeader + eventRecord + mapEntries; got > sendOverhead {
		t.Fatalf("request metadata %d bytes exceeds sendOverhead %d", got, sendOverhead)
	}
}

func blockedNode(t *testing.T, peers int) (*Node, []*Peer, []*blockConn, *atomic.Int32) {
	t.Helper()
	cfg := Config{Channel: "control", MaxPeers: peers}
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	freed := new(atomic.Int32)
	n.onFree = func() { freed.Add(1) }
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	var ps []*Peer
	var bcs []*blockConn
	for range peers {
		p, _, bc := attachBlockable(t, ctx, n, ln, cfg)
		close(bc.block) // the peer's owner blocks in its first write
		ps, bcs = append(ps, p), append(bcs, bc)
	}
	return n, ps, bcs, freed
}

func accountsZero(t *testing.T, n *Node) {
	t.Helper()
	waitFor(t, "the pin budget to drain", func() bool { b, r := n.pin.used(); return b == 0 && r == 0 })
}

// The reference cap refuses recipients without a copy per refusal, and refunds exactly.
func TestNodeTrySendReferenceCap(t *testing.T) {
	old := maxNodePinnedRefs
	maxNodePinnedRefs = 5 // a call holds one reference of its own, so two copies of two recipients leave room for none
	defer func() { maxNodePinnedRefs = old }()
	n, peers, bcs, freed := blockedNode(t, 6)
	ctx := context.Background()
	ch := n.Channel("control")
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := ch.TrySend(canceled, peers[:1], []byte("x")); err == nil {
		t.Fatal("a canceled context sent")
	}
	for i := 0; i < 4; i += 2 {
		got, err := ch.TrySend(ctx, peers[i:i+2], []byte("x"))
		if err != nil || got[0] != SendAccepted || got[1] != SendAccepted {
			t.Fatalf("send %d: %v %v", i/2, got, err)
		}
	}
	if _, got := n.pin.used(); got != 4 {
		t.Fatalf("%d references outstanding, want 4", got)
	}
	got, err := ch.TrySend(ctx, peers[4:6], []byte("x"))
	if err != nil || got[0] != SendWouldBlock || got[1] != SendWouldBlock {
		t.Fatalf("over the reference cap: %v %v", got, err)
	}
	if _, got := n.pin.used(); got != 4 {
		t.Fatalf("%d references after a refusal, want 4", got)
	}
	for _, bc := range bcs {
		close(bc.release)
	}
	accountsZero(t, n)
	if freed.Load() != 3 { // two shared copies and the refused call's own copy
		t.Fatalf("freed %d copies, want 3", freed.Load())
	}
	nodeBudgetsZero(t, peers...)
}

// An empty message still costs its fixed overhead, so empty messages cannot be pinned without bound.
func TestNodeTrySendEmptyMessagesPayOverhead(t *testing.T) {
	old := maxNodePinnedBytes
	maxNodePinnedBytes = 3 * payloadOverhead
	defer func() { maxNodePinnedBytes = old }()
	n, peers, bcs, _ := blockedNode(t, 4)
	ch := n.Channel("control")
	for i := range 3 {
		got, err := ch.TrySend(context.Background(), peers[i:i+1], []byte{})
		if err != nil || got[0] != SendAccepted {
			t.Fatalf("empty send %d: %v %v", i, got, err)
		}
	}
	if got, _ := n.pin.used(); got != 3*payloadOverhead {
		t.Fatalf("%d bytes charged for three empty messages, want %d", got, 3*payloadOverhead)
	}
	got, err := ch.TrySend(context.Background(), peers[3:4], []byte{})
	if err != nil || got[0] != SendWouldBlock {
		t.Fatalf("fourth empty message: %v %v, want would block", got, err)
	}
	for _, bc := range bcs {
		close(bc.release)
	}
	accountsZero(t, n)
}

// Concurrent senders never push the pin counters past their limits, and everything is refunded.
func TestNodeTrySendSaturationStaysWithinLimits(t *testing.T) {
	oldB, oldR := maxNodePinnedBytes, maxNodePinnedRefs
	maxNodePinnedBytes, maxNodePinnedRefs = 3*(64<<10+payloadOverhead), 12
	defer func() { maxNodePinnedBytes, maxNodePinnedRefs = oldB, oldR }()
	cfg := Config{Channel: "control", MaxPeers: 4}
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
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var peers []*Peer
	for range 4 {
		p, w, _ := attachBlockable(t, ctx, n, ln, cfg)
		peers = append(peers, p)
		go func() { // the worker drains so that copies are freed as writes finish
			for {
				d, err := w.Receive(ctx)
				if err != nil {
					return
				}
				d.Release()
			}
		}()
	}
	stop, monitored := make(chan struct{}), make(chan struct{})
	var over atomic.Int32
	limitB, limitR := maxNodePinnedBytes, maxNodePinnedRefs
	go func() {
		defer close(monitored)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if b, r := n.pin.used(); b > limitB || r > limitR || b < 0 || r < 0 {
				over.Add(1)
			}
			time.Sleep(50 * time.Microsecond)
		}
	}()
	var wg sync.WaitGroup
	var accepted, refused atomic.Int32
	msg := bytes.Repeat([]byte("s"), 64<<10)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 25 {
				got, err := n.Channel("control").TrySend(ctx, peers, msg)
				if err != nil {
					t.Error(err)
					return
				}
				for _, st := range got {
					if st == SendAccepted {
						accepted.Add(1)
					} else if st == SendWouldBlock {
						refused.Add(1)
					}
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	<-monitored
	if over.Load() != 0 {
		t.Fatalf("a pin counter left its limits %d times", over.Load())
	}
	if accepted.Load() == 0 || refused.Load() == 0 {
		t.Fatalf("accepted %d, refused %d: the limits were not exercised", accepted.Load(), refused.Load())
	}
	accountsZero(t, n)
}

// The reference budget must never show room while the reference it paid for is still live: between the
// live count dropping and the slot returning, the budget may be higher than the live count, never lower.
func TestUnrefReturnsBudgetAfterLiveCountDrops(t *testing.T) {
	pin := &pinBudget{maxBytes: 1 << 20, maxRefs: 3}
	src := &payloadSrc{parts: [][]byte{[]byte("abc")}, total: 3, pin: pin}
	pl := src.get() // the caller's reference
	if pl == nil || !pl.ref() || !pl.ref() {
		t.Fatal("could not take three references")
	}
	if pin.take(0, 1) {
		t.Fatal("a fourth reference was admitted")
	}
	var checks int
	unrefGap = func(p *payload) {
		checks++
		if _, budget := pin.used(); budget < int64(p.refs.Load()) {
			t.Errorf("budget counts %d references while %d are live", budget, p.refs.Load())
		}
		if pin.take(0, 1) { // a concurrent admission in the gap must not exceed the cap
			if live := int64(p.refs.Load()); live+1 > 3 {
				t.Errorf("admission in the gap gave %d live references, cap 3", live+1)
			}
			pin.give(0, 1)
		}
	}
	defer func() { unrefGap = nil }()
	for range 3 {
		pl.unref()
	}
	if b, r := pin.used(); checks != 3 || r != 0 || b != 0 {
		t.Fatalf("%d checks, %d references and %d bytes left", checks, r, b)
	}
}

// cancelCtx reports a canceled context from its n-th Err call on.
type cancelCtx struct {
	context.Context
	calls atomic.Int32
	nils  int32
}

func (c *cancelCtx) Err() error {
	if c.calls.Add(1) > c.nils {
		return context.Canceled
	}
	return nil
}

// The context ends after the first peer's connection has received the request but before it admits it.
// Nothing is delivered, and the shared copy, the pin budget and every peer's send budget are fully refunded.
func TestNodeTrySendCancelAfterHandoffRefundsEverything(t *testing.T) {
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
	bg, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	p0, w0, _ := attachBlockable(t, bg, n, ln, cfg)
	p1, _, _ := attachBlockable(t, bg, n, ln, cfg)
	// Err calls that stay nil: the pre-loop check and the peer's own check; the owner's check is canceled.
	ctx := &cancelCtx{Context: bg, nils: 2}
	got, err := n.Channel("control").TrySend(ctx, []*Peer{p0, p1}, []byte("never"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error %v, want context.Canceled", err)
	}
	if ctx.calls.Load() < 3 {
		t.Fatalf("the owner never checked the context (%d calls): the handoff was not reached", ctx.calls.Load())
	}
	if len(got) != 2 || got[0] != SendCanceled || got[1] != SendCanceled {
		t.Fatalf("statuses %v, want canceled for both", got)
	}
	rctx, stop := context.WithTimeout(bg, 200*time.Millisecond)
	defer stop()
	if _, err := w0.Channel("control").Receive(rctx); err == nil {
		t.Fatal("a canceled recipient received the message")
	}
	accountsZero(t, n)
	waitFor(t, "the copy to be freed", func() bool { return freed.Load() >= 1 })
	time.Sleep(50 * time.Millisecond)
	if freed.Load() != 1 || pinnedBytes.Load() != base {
		t.Fatalf("freed %d copies, %d bytes still pinned; want 1 and 0", freed.Load(), pinnedBytes.Load()-base)
	}
	nodeBudgetsZero(t, p0, p1)
}

// One recipient accepts and the context ends before the next: the accepted request keeps the shared copy
// charged (one reference, bytes plus overhead) until its write finishes, and then everything is refunded.
func TestNodeTrySendCancelAfterAcceptKeepsCopyUntilRelease(t *testing.T) {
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
	bg, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	p0, w0, bc0 := attachBlockable(t, bg, n, ln, cfg)
	p1, _, _ := attachBlockable(t, bg, n, ln, cfg)
	close(bc0.block) // peer 0's write blocks, so its accepted request keeps the copy
	msg := []byte("kept until written")
	// Err calls that stay nil: the pre-loop check, peer 0's own check and the owner's check; peer 1's is canceled.
	ctx := &cancelCtx{Context: bg, nils: 3}
	got, err := n.Channel("control").TrySend(ctx, []*Peer{p0, p1}, msg)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error %v, want context.Canceled", err)
	}
	if len(got) != 2 || got[0] != SendAccepted || got[1] != SendCanceled {
		t.Fatalf("statuses %v, want accepted then canceled", got)
	}
	time.Sleep(100 * time.Millisecond)
	if b, r := n.pin.used(); b != int64(len(msg))+payloadOverhead || r != 1 {
		t.Fatalf("while peer 0 holds the copy: %d bytes and %d references charged, want %d and 1",
			b, r, int64(len(msg))+payloadOverhead)
	}
	if freed.Load() != 0 || pinnedBytes.Load() != base+int64(len(msg)) {
		t.Fatalf("copy freed early: freed %d, pinned %d", freed.Load(), pinnedBytes.Load()-base)
	}
	close(bc0.release)
	d, err := w0.Receive(bg)
	if err != nil || !bytes.Equal(d.Parts()[0], msg) {
		t.Fatalf("peer 0 did not get the intact message: %v", err)
	}
	d.Release()
	accountsZero(t, n)
	waitFor(t, "the copy to be freed", func() bool { return freed.Load() >= 1 })
	time.Sleep(50 * time.Millisecond)
	if freed.Load() != 1 || pinnedBytes.Load() != base {
		t.Fatalf("freed %d copies, %d bytes still pinned; want 1 and 0", freed.Load(), pinnedBytes.Load()-base)
	}
	nodeBudgetsZero(t, p0, p1)
}

// A peer whose owner is stuck in a write refuses with WouldBlock; the waiter wakes once the write ends, and one
// Conn keeps a single notification channel however many waiters there are.
func TestNodeWritableWakesWhenBlockedWriteEnds(t *testing.T) {
	cfg := Config{Channel: "control"}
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
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	p, w, bc := attachBlockable(t, ctx, n, ln, cfg)
	ch := n.Channel("control")
	close(bc.block) // the owner blocks in the write of the first message
	if st, err := ch.TrySend(ctx, []*Peer{p}, []byte("a")); err != nil || st[0] != SendAccepted {
		t.Fatalf("first send: %v %v", st, err)
	}
	time.Sleep(100 * time.Millisecond)
	first := p.conn.readiness()
	for range 100 {
		if p.conn.readiness() != first {
			t.Fatal("readiness made a notification channel per call")
		}
	}
	wait, err := ch.Writable([]*Peer{p})
	if err != nil {
		t.Fatal(err)
	}
	if st, err := ch.TrySend(ctx, []*Peer{p}, []byte("b")); err != nil || st[0] != SendWouldBlock {
		t.Fatalf("send while the owner is blocked: %v %v", st, err)
	}
	done := make(chan error, 1)
	go func() { done <- wait(ctx) }()
	select {
	case <-done:
		t.Fatal("the waiter returned while the owner was still blocked")
	case <-time.After(200 * time.Millisecond):
	}
	close(bc.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	d, err := w.Receive(ctx)
	if err != nil || !bytes.Equal(d.Parts()[0], []byte("a")) {
		t.Fatalf("worker: %v", err)
	}
	d.Release()
}

// A TrySend refused only because the owner was busy, with no core event after the owner is free, must still
// wake the waiter: the refusal itself signals the owner.
func TestNodeWritableWakesAfterBusyRefusalWithoutEvents(t *testing.T) {
	cfg := Config{Channel: "control"}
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
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	p, _, _ := attachBlockable(t, ctx, n, ln, cfg)
	time.Sleep(100 * time.Millisecond) // let negotiation traffic finish
	entered, release := make(chan struct{}), make(chan struct{})
	hold := func() {
		p.conn.onCmd.Store(nil)
		close(entered)
		<-release // the owner is busy, and this command produces no core event
	}
	p.conn.onCmd.Store(&hold)
	if !p.conn.post(command{kind: cmdAssemblyExpired, op: 999}) { // an operation nobody armed: no core event
		t.Fatal("the owner did not take the command")
	}
	<-entered
	ch := n.Channel("control")
	wait, err := ch.Writable([]*Peer{p})
	if err != nil {
		t.Fatal(err)
	}
	if st, err := ch.TrySend(ctx, []*Peer{p}, []byte("x")); err != nil || st[0] != SendWouldBlock {
		t.Fatalf("send to a busy owner: %v %v", st, err)
	}
	done := make(chan error, 1)
	go func() { done <- wait(ctx) }()
	select {
	case <-done:
		t.Fatal("the waiter returned while the owner was still busy")
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the waiter was never woken after the owner became free")
	}
	if st, err := ch.TrySend(ctx, []*Peer{p}, []byte("x")); err != nil || st[0] != SendAccepted {
		t.Fatalf("retry: %v %v", st, err)
	}
}

// A refusal caused by the Node's shared copy limit is waited out too: peers whose own connections see no change wake
// when other peers' sends finish and free room.
func TestNodeWritableWakesWhenSharedPinRoomFrees(t *testing.T) {
	old := maxNodePinnedBytes
	maxNodePinnedBytes = 5 << 19 // two 1 MiB copies fit, a third does not
	defer func() { maxNodePinnedBytes = old }()
	n, peers, bcs, _ := blockedNode(t, 6)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ch := n.Channel("control")
	mib := bytes.Repeat([]byte("x"), 1<<20)
	for i := 0; i < 4; i += 2 {
		if st, err := ch.TrySend(ctx, peers[i:i+2], mib); err != nil || st[0] != SendAccepted || st[1] != SendAccepted {
			t.Fatalf("send %d: %v %v", i/2, st, err)
		}
	}
	idle := peers[4:6]
	wait, err := ch.Writable(idle)
	if err != nil {
		t.Fatal(err)
	}
	if st, err := ch.TrySend(ctx, idle, mib); err != nil || st[0] != SendWouldBlock || st[1] != SendWouldBlock {
		t.Fatalf("over the shared limit: %v %v", st, err)
	}
	done := make(chan error, 1)
	go func() { done <- wait(ctx) }()
	select {
	case <-done:
		t.Fatal("the waiter returned while the shared copies were still pinned")
	case <-time.After(200 * time.Millisecond):
	}
	for _, bc := range bcs[:4] {
		close(bc.release) // the other peers finish their writes and free their copies
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second): // the idle peers' own timers fire after 10 s, so this is the shared notice
		t.Fatal("the waiter was not woken when shared room freed")
	}
	deadline := time.Now().Add(5 * time.Second)
	for { // the retry covers only the refused peers
		st, err := ch.TrySend(ctx, idle, mib)
		if err != nil {
			t.Fatal(err)
		}
		if st[0] == SendAccepted && st[1] == SendAccepted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("still refused after the room freed: %v", st)
		}
		time.Sleep(5 * time.Millisecond)
	}
	for _, bc := range bcs[4:] {
		close(bc.release)
	}
}

// pinNode returns a Node with the given pin limits and idle peers, plus a context.
func pinNode(t *testing.T, bytes, refs int64, peers int) (*Node, []*Peer, context.Context) {
	t.Helper()
	oldB, oldR := maxNodePinnedBytes, maxNodePinnedRefs
	maxNodePinnedBytes, maxNodePinnedRefs = bytes, refs
	t.Cleanup(func() { maxNodePinnedBytes, maxNodePinnedRefs = oldB, oldR })
	cfg := Config{Channel: "control", MaxPeers: peers}
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	var ps []*Peer
	for range peers {
		p, _, _ := attachBlockable(t, ctx, n, ln, cfg)
		ps = append(ps, p)
	}
	time.Sleep(100 * time.Millisecond) // negotiation traffic settles; idle peers' own timers fire after 10 s
	return n, ps, ctx
}

// wokeWithin reports whether the waiter returns without error inside d.
func wokeWithin(ctx context.Context, wait func(context.Context) error, d time.Duration) bool {
	c, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	return wait(c) == nil
}

// Room freed by a caller's own release of a copy, with no send accepted anywhere, wakes a waiter that another call's
// refusal registered.
func TestNodeWritableWakesOnCallerOnlyRelease(t *testing.T) {
	msg := bytes.Repeat([]byte("m"), 1000)
	n, peers, ctx := pinNode(t, 1000+payloadOverhead+500, 100, 2) // room for one copy only
	holder := &payloadSrc{parts: [][]byte{msg}, total: uint64(len(msg)), pin: n.pin}
	if holder.get() == nil { // a caller in the middle of handing a message out
		t.Fatal("the holder could not take its copy")
	}
	ch := n.Channel("control")
	wait, err := ch.Writable(peers[:1])
	if err != nil {
		t.Fatal(err)
	}
	if st, err := ch.TrySend(ctx, peers[:1], msg); err != nil || st[0] != SendWouldBlock {
		t.Fatalf("send over the copy limit: %v %v", st, err)
	}
	if wokeWithin(ctx, wait, 300*time.Millisecond) {
		t.Fatal("the waiter woke while the room was still held")
	}
	wait, _ = ch.Writable(peers[:1])
	if st, _ := ch.TrySend(ctx, peers[:1], msg); st[0] != SendWouldBlock {
		t.Fatalf("second refusal: %v", st)
	}
	done := make(chan bool, 1)
	go func() { done <- wokeWithin(ctx, wait, 3*time.Second) }()
	time.Sleep(100 * time.Millisecond)
	holder.release() // the only change: a caller releases its own copy, nothing was accepted
	if !<-done {
		t.Fatal("the waiter was not woken when the caller released its copy")
	}
	if b, r := n.pin.used(); b != 0 || r != 0 {
		t.Fatalf("%d bytes and %d references still held", b, r)
	}
}

// A reference refused after the copy was built is refunded exactly: the copy and the caller's reference go back, and
// a waiter registered earlier is not woken by that transient hold, only by the room really coming back.
func TestNodeWritableFailedReferenceRefundsExactly(t *testing.T) {
	msg := bytes.Repeat([]byte("m"), 100)
	n, peers, ctx := pinNode(t, 1<<20, 2, 2) // two references; one is held elsewhere
	holder := &payloadSrc{parts: [][]byte{msg}, total: uint64(len(msg)), pin: n.pin}
	if holder.get() == nil {
		t.Fatal("the holder could not take its copy")
	}
	heldB, heldR := n.pin.used()
	ch := n.Channel("control")
	wait, err := ch.Writable(peers[:1])
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 { // the copy is taken, then the recipient's reference is refused
		if st, err := ch.TrySend(ctx, peers[:1], msg); err != nil || st[0] != SendWouldBlock {
			t.Fatalf("send %d: %v %v", i, st, err)
		}
		if b, r := n.pin.used(); b != heldB || r != heldR {
			t.Fatalf("after the failed reference %d bytes and %d references are held, want %d and %d", b, r, heldB, heldR)
		}
	}
	if wokeWithin(ctx, wait, 300*time.Millisecond) {
		t.Fatal("a refunded transient hold woke the waiter")
	}
	wait, _ = ch.Writable(peers[:1])
	if st, _ := ch.TrySend(ctx, peers[:1], msg); st[0] != SendWouldBlock {
		t.Fatalf("refusal before the real release: %v", st)
	}
	holder.release()
	if !wokeWithin(ctx, wait, 3*time.Second) {
		t.Fatal("the waiter was not woken when the room came back")
	}
	if st, err := ch.TrySend(ctx, peers[:1], msg); err != nil || st[0] != SendAccepted {
		t.Fatalf("retry: %v %v", st, err)
	}
}

// A refused retry that releases its own copy must not wake its own waiter while others still hold the room.
func TestNodeWritableRefusedRetryDoesNotWakeItself(t *testing.T) {
	msg := bytes.Repeat([]byte("m"), 100)
	n, peers, ctx := pinNode(t, 1<<20, 2, 2) // two references; one is held elsewhere, so a retry needs 2 and has 1
	holder := &payloadSrc{parts: [][]byte{msg}, total: uint64(len(msg)), pin: n.pin}
	if holder.get() == nil {
		t.Fatal("the holder could not take its copy")
	}
	ch := n.Channel("control")
	for i := range 5 { // repeated retries, each building a copy and releasing it again
		wait, err := ch.Writable(peers[:1])
		if err != nil {
			t.Fatal(err)
		}
		if st, err := ch.TrySend(ctx, peers[:1], msg); err != nil || st[0] != SendWouldBlock {
			t.Fatalf("retry %d: %v %v", i, st, err)
		}
		if wokeWithin(ctx, wait, 100*time.Millisecond) {
			t.Fatalf("retry %d woke its own waiter", i)
		}
	}
	holder.release()
}
