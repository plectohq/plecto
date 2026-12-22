package plecto_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/plectohq/plecto"
)

// pair connects two Conns over a real loopback TCP connection.
func pair(t *testing.T, a, b plecto.Config) (*plecto.Conn, *plecto.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(testCtx(t), 10*time.Second)
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	noErr(t, err)
	defer ln.Close()
	type result struct {
		c   *plecto.Conn
		err error
	}
	accepted := make(chan result, 1)
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			accepted <- result{err: err}
			return
		}
		c, err := plecto.NewConn(ctx, nc, b)
		accepted <- result{c, err}
	}()
	nc, err := net.Dial("tcp", ln.Addr().String())
	noErr(t, err)
	ca, err := plecto.NewConn(ctx, nc, a)
	noErr(t, err)
	r := <-accepted
	noErr(t, r.err)
	t.Cleanup(func() { _ = ca.Close(); _ = r.c.Close() })
	return ca, r.c
}

func receive(t *testing.T, c *plecto.Conn) *plecto.Delivery {
	t.Helper()
	ctx, cancel := context.WithTimeout(testCtx(t), 5*time.Second)
	defer cancel()
	d, err := c.Receive(ctx)
	noErr(t, err)
	return d
}

func TestMultipartRoundTrip(t *testing.T) {
	a, b := pair(t, plecto.Config{Channel: "control"}, plecto.Config{Channel: "control"})
	big := bytes.Repeat([]byte("x"), 40_000) // spans several DATA frames
	cases := [][][]byte{{[]byte("hi"), {}}, {big, []byte("tail"), {}, []byte("z")}}
	for _, from := range []struct{ src, dst *plecto.Conn }{{a, b}, {b, a}} {
		for _, parts := range cases {
			noErr(t, from.src.Send(testCtx(t), parts...))
			d := receive(t, from.dst)
			if len(parts) != len(d.Parts()) {
				t.Fatalf("got %d parts, want %d", len(d.Parts()), len(parts))
			}
			for i := range parts {
				if !bytes.Equal(parts[i], d.Parts()[i]) {
					t.Fatalf("part %d differs", i)
				}
			}
			d.Release()
			d.Release() // idempotent
		}
	}
}

func TestCreditReleaseAndCancel(t *testing.T) {
	// b grants one 10-byte message at a time.
	a, b := pair(t, plecto.Config{Channel: "c"}, plecto.Config{Channel: "c", WindowBytes: 10, WindowMessages: 1})
	noErr(t, a.Send(testCtx(t), []byte("0123456789")))
	held := receive(t, b)
	wantBytes(t, []byte("0123456789"), held.Parts()[0])

	// No credit is left, so this send waits and its context ends it unsent.
	ctx, cancel := context.WithTimeout(testCtx(t), 200*time.Millisecond)
	defer cancel()
	errIs(t, a.Send(ctx, []byte("cancelled")), context.DeadlineExceeded)

	// Releasing returns the credit; only the next send arrives.
	held.Release()
	noErr(t, a.Send(testCtx(t), []byte("again")))
	next := receive(t, b)
	wantBytes(t, []byte("again"), next.Parts()[0])
	next.Release()

	// A message over the peer's limit is refused instead of waiting.
	errIs(t, a.Send(testCtx(t), bytes.Repeat([]byte("y"), 11)), plecto.ErrMessageTooLarge)
}

func TestBlockedSendResumesOnRelease(t *testing.T) {
	a, b := pair(t, plecto.Config{Channel: "c"}, plecto.Config{Channel: "c", WindowBytes: 10, WindowMessages: 1})
	noErr(t, a.Send(testCtx(t), []byte("first")))
	held := receive(t, b)
	sent := make(chan error, 1)
	go func() { sent <- a.Send(testCtx(t), []byte("second")) }()
	select {
	case err := <-sent:
		t.Fatalf("send finished without credit: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	held.Release()
	noErr(t, <-sent)
	d := receive(t, b)
	wantBytes(t, []byte("second"), d.Parts()[0])
	d.Release()
}

func TestPeerCloseGivesEOF(t *testing.T) {
	a, b := pair(t, plecto.Config{Channel: "c"}, plecto.Config{Channel: "c"})
	noErr(t, a.Send(testCtx(t), []byte("last")))
	noErr(t, a.Close())

	// The queued message is still delivered, then EOF.
	d := receive(t, b)
	wantBytes(t, []byte("last"), d.Parts()[0])
	ctx, cancel := context.WithTimeout(testCtx(t), 5*time.Second)
	defer cancel()
	_, err := b.Receive(ctx)
	errIs(t, err, io.EOF)
	d.Release()
	errIs(t, b.Send(testCtx(t), []byte("x")), plecto.ErrClosed)

	_, err = a.Receive(ctx)
	errIs(t, err, plecto.ErrClosed)
	noErr(t, a.Close())
}

// net.Pipe has no buffer: a Write returns only once the far side reads it. Both ends write at the
// same time, during negotiation and again while each sends to the other, so each must keep reading
// while its own write is waiting.
func TestConnsOverUnbufferedPipe(t *testing.T) {
	before := runtime.NumGoroutine()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	nc1, nc2 := net.Pipe()
	ends := make([]*plecto.Conn, 2)
	errs := make(chan error, 2)
	for i, nc := range []net.Conn{nc1, nc2} {
		go func() {
			var err error
			ends[i], err = plecto.NewConn(ctx, nc, plecto.Config{Channel: "c"})
			errs <- err
		}()
	}
	for range ends {
		noErr(t, <-errs)
	}

	msg := bytes.Repeat([]byte{7}, 100<<10) // several frames
	for _, c := range ends {
		go func() { errs <- c.Send(ctx, msg) }()
		go func() {
			d, err := c.Receive(ctx)
			if err == nil {
				if !bytes.Equal(d.Parts()[0], msg) {
					err = errors.New("payload differs")
				}
				d.Release()
			}
			errs <- err
		}()
	}
	for range 4 {
		noErr(t, <-errs)
	}

	for _, c := range ends {
		noErr(t, c.Close())
	}
	for deadline := time.Now().Add(2 * time.Second); runtime.NumGoroutine() > before; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("goroutines grew from %d to %d", before, runtime.NumGoroutine())
		}
	}
}

// creditGate holds back the return of the first CREDIT Write after the peer has read all of it.
type creditGate struct {
	net.Conn
	once    sync.Once
	peerHas chan struct{} // closed when the peer has read the CREDIT
	proceed chan struct{} // the Write returns once this is closed
}

func (g *creditGate) Write(p []byte) (int, error) {
	n, err := g.Conn.Write(p)
	if err == nil && len(p) > 2 && p[2] == 5 {
		g.once.Do(func() {
			close(g.peerHas)
			<-g.proceed
		})
	}
	return n, err
}

// A peer may spend a CREDIT as soon as it has read it, which can be before the local Write returns.
// A message that needs that credit waits for the Write. One that fits without it does not wait.
func TestDataBeforeCreditWriteReturns(t *testing.T) {
	for _, tc := range []struct {
		name            string
		bytes, messages uint32
		waits           bool
	}{
		{"needs the returned slot", 100, 1, true},
		{"needs the returned bytes", 10, 4, true},
		{"fits without the credit", 100, 4, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(testCtx(t), 5*time.Second)
			defer cancel()
			rawA, rawB := net.Pipe()
			gate := &creditGate{Conn: rawB, peerHas: make(chan struct{}), proceed: make(chan struct{})}
			proceed := sync.OnceFunc(func() { close(gate.proceed) })
			cfg := plecto.Config{Channel: "c", WindowBytes: tc.bytes, WindowMessages: tc.messages}
			var a *plecto.Conn
			errs := make(chan error, 1)
			go func() {
				var err error
				a, err = plecto.NewConn(ctx, rawA, cfg)
				errs <- err
			}()
			b, err := plecto.NewConn(ctx, gate, cfg)
			noErr(t, <-errs)
			noErr(t, err)
			defer func() { _ = a.Close() }()
			defer func() { _ = b.Close() }()
			defer proceed() // before the Closes, which wait for the Write

			noErr(t, a.Send(ctx, []byte("first!")))
			d, err := b.Receive(ctx)
			noErr(t, err)
			d.Release()
			select {
			case <-gate.peerHas:
			case <-ctx.Done():
				t.Fatal("the peer never read the CREDIT")
			}
			go func() { errs <- a.Send(ctx, []byte("second")) }()
			if tc.waits {
				short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
				_, err = b.Receive(short)
				stop()
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("receive while the CREDIT write is outstanding: %v", err)
				}
				proceed()
			}
			d, err = b.Receive(ctx)
			noErr(t, err)
			if got := string(d.Parts()[0]); got != "second" {
				t.Fatalf("got %q", got)
			}
			noErr(t, <-errs)
		})
	}
}

func TestInvalidConfigClosesConn(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()
	_, err := plecto.NewConn(testCtx(t), c1, plecto.Config{Channel: "bad name"})
	if err == nil {
		t.Fatal("want an error for an invalid channel name")
	}
	_, err = c2.Write([]byte{0})
	if err == nil {
		t.Fatal("NewConn must have closed the net.Conn")
	}
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return ctx
}

func noErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func errIs(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got error %v, want %v", err, want)
	}
}

func wantBytes(t *testing.T, want, got []byte) {
	t.Helper()
	if !bytes.Equal(want, got) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// The core holds one delivery per channel until it is released, so the eight in-window
// messages arrive one after another, in order, with no overflow or credit stall.
func TestAllInWindowMessagesDeliver(t *testing.T) {
	const n = 8 // the default window grants eight messages
	a, b := pair(t, plecto.Config{Channel: "c"}, plecto.Config{Channel: "c"})
	for i := range n {
		noErr(t, a.Send(testCtx(t), []byte{byte(i)}))
	}
	for i := range n {
		d := receive(t, b)
		wantBytes(t, []byte{byte(i)}, d.Parts()[0])
		d.Release()
	}
}

// stallConn blocks Write once stalled, until it is closed.
type stallConn struct {
	net.Conn
	stalled chan struct{}
	closed  chan struct{}
	once    sync.Once
}

func (s *stallConn) Write(p []byte) (int, error) {
	select {
	case <-s.stalled:
		<-s.closed
		return 0, net.ErrClosed
	default:
		return s.Conn.Write(p)
	}
}

func (s *stallConn) Close() error {
	s.once.Do(func() { close(s.closed) })
	return s.Conn.Close()
}

func TestSendCancelWhileOwnerBlockedInWrite(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	noErr(t, err)
	defer ln.Close()
	peer := make(chan *plecto.Conn, 1)
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		c, _ := plecto.NewConn(testCtx(t), nc, plecto.Config{Channel: "c"})
		peer <- c
	}()
	raw, err := net.Dial("tcp", ln.Addr().String())
	noErr(t, err)
	sc := &stallConn{Conn: raw, stalled: make(chan struct{}), closed: make(chan struct{})}
	a, err := plecto.NewConn(testCtx(t), sc, plecto.Config{Channel: "c"})
	noErr(t, err)
	defer a.Close()
	if p := <-peer; p != nil {
		defer p.Close()
	}

	// The first send's frame write blocks the owner goroutine.
	close(sc.stalled)
	first := make(chan error, 1)
	go func() { first <- a.Send(testCtx(t), []byte("stuck")) }()
	time.Sleep(100 * time.Millisecond)

	ctx, cancel := context.WithTimeout(testCtx(t), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	errIs(t, a.Send(ctx, []byte("second")), context.DeadlineExceeded)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("canceled send took %v", d)
	}

	before := runtime.NumGoroutine()
	for range 100 {
		ctx, cancel := context.WithTimeout(testCtx(t), time.Millisecond)
		errIs(t, a.Send(ctx, []byte("more")), context.DeadlineExceeded)
		cancel()
	}
	if after := runtime.NumGoroutine(); after > before+5 {
		t.Fatalf("goroutines grew from %d to %d while the owner was blocked", before, after)
	}

	// Close unblocks the write and fails the stuck send.
	noErr(t, a.Close())
	errIs(t, <-first, plecto.ErrClosed)
}

func TestConfigBounds(t *testing.T) {
	for name, cfg := range map[string]plecto.Config{
		"assembly over an hour":     {Channel: "c", AssemblyTimeout: 2 * time.Hour},
		"assembly overflowing":      {Channel: "c", AssemblyTimeout: time.Duration(1<<63 - 1)},
		"assembly negative":         {Channel: "c", AssemblyTimeout: -time.Second},
		"negotiation over an hour":  {Channel: "c", NegotiationTimeout: 2 * time.Hour},
		"max message above window":  {Channel: "c", WindowBytes: 10, MaxMessageBytes: 11},
		"window messages too large": {Channel: "c", WindowMessages: 33},
	} {
		c1, c2 := net.Pipe()
		_, err := plecto.NewConn(testCtx(t), c1, cfg)
		if err == nil {
			t.Fatalf("%s: want an error", name)
		}
		c2.Close()
	}
	// The one-hour bound itself is accepted and negotiates.
	a, b := pair(t, plecto.Config{Channel: "c", AssemblyTimeout: time.Hour, NegotiationTimeout: time.Hour},
		plecto.Config{Channel: "c"})
	noErr(t, a.Send(testCtx(t), []byte("ok")))
	receive(t, b).Release()
}

func TestNewConnNil(t *testing.T) {
	if c, err := plecto.NewConn(testCtx(t), nil, plecto.Config{Channel: "c"}); err == nil || c != nil {
		t.Fatalf("got (%v, %v), want a nil Conn and an error", c, err)
	}
}

// The window must fit the 32 inbound slots, so the largest window works while outbound
// buffers are in flight in both directions. Each side must keep receiving: a held message
// stops reads on the stream, including the CREDIT frames queued behind it.
func TestLargestWindowWithTrafficBothWays(t *testing.T) {
	cfg := plecto.Config{Channel: "c", WindowMessages: 32}
	a, b := pair(t, cfg, cfg)
	const n = 64
	errs := make(chan error, 4)
	for _, c := range []*plecto.Conn{a, b} {
		go func() {
			for i := range n {
				if err := c.Send(testCtx(t), bytes.Repeat([]byte{byte(i)}, 1000)); err != nil {
					errs <- err
					return
				}
			}
			errs <- nil
		}()
		go func() {
			for range n {
				ctx, cancel := context.WithTimeout(testCtx(t), 5*time.Second)
				d, err := c.Receive(ctx)
				cancel()
				if err != nil {
					errs <- err
					return
				}
				d.Release()
			}
			errs <- nil
		}()
	}
	for range 4 {
		noErr(t, <-errs)
	}
}

// Canceled sends and releases must not leave goroutines behind, even when the owner is
// blocked in a Write or a send waits for credit.
func TestCancelDoesNotGrowGoroutines(t *testing.T) {
	a, b := pair(t, plecto.Config{Channel: "c"}, plecto.Config{Channel: "c", WindowBytes: 10, WindowMessages: 1})
	noErr(t, a.Send(testCtx(t), []byte("0123456789")))
	held := receive(t, b)
	before := runtime.NumGoroutine()
	for range 200 { // each send is posted, waits for credit, and is canceled
		ctx, cancel := context.WithTimeout(testCtx(t), time.Millisecond)
		errIs(t, a.Send(ctx, []byte("late")), context.DeadlineExceeded)
		cancel()
	}
	if after := runtime.NumGoroutine(); after > before+5 {
		t.Fatalf("goroutines grew from %d to %d", before, after)
	}
	held.Release()
	noErr(t, a.Send(testCtx(t), []byte("ok")))
	d := receive(t, b)
	wantBytes(t, []byte("ok"), d.Parts()[0])
	d.Release()
}

// A send canceled while parked for credit must not keep its payload copy when the owner is
// idle and no other event follows.
func TestCanceledParkedSendIsDropped(t *testing.T) {
	const size = 8 << 20
	a, b := pair(t, plecto.Config{Channel: "c", MaxSendMessageBytes: size, SendBufferBytes: 2 * size},
		plecto.Config{Channel: "c", WindowBytes: 16 << 20, MaxMessageBytes: size, WindowMessages: 1})
	noErr(t, a.Send(testCtx(t), []byte("x")))
	held := receive(t, b) // the only message slot is in use, so the next send waits for credit
	heap := func() uint64 {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	payload := make([]byte, size)
	before := heap()
	ctx, cancel := context.WithTimeout(testCtx(t), 50*time.Millisecond)
	defer cancel()
	errIs(t, a.Send(ctx, payload), context.DeadlineExceeded)
	time.Sleep(100 * time.Millisecond) // no release, receive or read follows
	after := heap()
	runtime.KeepAlive(payload) // keep the caller's copy in both measurements
	if after > before+size/2 {
		t.Fatalf("heap grew from %d to %d: the canceled send's copy is still held", before, after)
	}
	held.Release()
	noErr(t, a.Send(testCtx(t), []byte("next")))
	d := receive(t, b)
	wantBytes(t, []byte("next"), d.Parts()[0])
	d.Release()
}

// controllerPair connects a controller and a worker. They declare the same two channels in a
// different order, so the channels get different receive IDs on each side. The preview
// channel grants one message at a time, so a held preview never queues a second one behind it.
func controllerPair(t *testing.T) (ctrl, worker *plecto.Conn) {
	t.Helper()
	preview := plecto.ChannelConfig{Name: "preview", WindowBytes: 64 << 10, WindowMessages: 1}
	return pair(t,
		plecto.Config{Channel: "control", Channels: []plecto.ChannelConfig{preview}},
		plecto.Config{Channel: "preview", WindowBytes: 64 << 10, WindowMessages: 1,
			Channels: []plecto.ChannelConfig{{Name: "control"}}})
}

func TestChannelsRouteIndependently(t *testing.T) {
	ctrl, worker := controllerPair(t)
	for _, name := range []string{"preview", "control"} {
		noErr(t, ctrl.Channel(name).Send(testCtx(t), []byte(name), []byte{}))
	}
	for _, name := range []string{"control", "preview"} { // receive in the opposite order
		d := receive2(t, worker.Channel(name))
		wantBytes(t, []byte(name), d.Parts()[0])
		if len(d.Parts()) != 2 || len(d.Parts()[1]) != 0 {
			t.Fatalf("%s: parts %q", name, d.Parts())
		}
		d.Release()
	}
	// And back, to cover the other receive IDs.
	noErr(t, worker.Channel("control").Send(testCtx(t), []byte("reply")))
	d := receive2(t, ctrl.Channel("control"))
	wantBytes(t, []byte("reply"), d.Parts()[0])
	d.Release()
}

func TestControlProgressesWhilePreviewHeld(t *testing.T) {
	ctrl, worker := controllerPair(t)
	preview, control := ctrl.Channel("preview"), ctrl.Channel("control")
	big := bytes.Repeat([]byte("p"), 20_000) // several DATA frames

	noErr(t, preview.Send(testCtx(t), big))
	held := receive2(t, worker.Channel("preview")) // the worker stops consuming previews here
	wantBytes(t, big, held.Parts()[0])

	// The next preview has no credit: it waits, and its cancellation leaves nothing behind.
	ctx, cancel := context.WithTimeout(testCtx(t), 100*time.Millisecond)
	defer cancel()
	errIs(t, preview.Send(ctx, []byte("stale")), context.DeadlineExceeded)
	// A preview over the receiver's limit is refused at once rather than waiting.
	errIs(t, preview.Send(testCtx(t), bytes.Repeat([]byte("y"), 64<<10+1)), plecto.ErrMessageTooLarge)
	// A waiting preview must not hold up control sends either.
	waiting := make(chan error, 1)
	go func() { waiting <- preview.Send(testCtx(t), []byte("next")) }()
	time.Sleep(100 * time.Millisecond)

	for i := range 20 { // control runs both ways while the preview is held
		msg := []byte{byte(i)}
		noErr(t, control.Send(testCtx(t), msg))
		d := receive2(t, worker.Channel("control"))
		wantBytes(t, msg, d.Parts()[0])
		d.Release()
		noErr(t, worker.Channel("control").Send(testCtx(t), msg))
		r := receive2(t, control)
		wantBytes(t, msg, r.Parts()[0])
		r.Release()
	}
	select {
	case err := <-waiting:
		t.Fatalf("preview send finished while the preview was held: %v", err)
	default:
	}

	// Releasing returns the credit: only the waiting preview arrives, not the canceled one.
	held.Release()
	noErr(t, <-waiting)
	d := receive2(t, worker.Channel("preview"))
	wantBytes(t, []byte("next"), d.Parts()[0])
	d.Release()
}

func TestChannelConfigAndLookup(t *testing.T) {
	ctrl, _ := controllerPair(t)
	if ctrl.Channel("nope") != nil {
		t.Fatal("Channel must return nil for an undeclared name")
	}
	for name, cfg := range map[string]plecto.Config{
		"duplicate name":   {Channel: "a", Channels: []plecto.ChannelConfig{{Name: "a"}}},
		"invalid name":     {Channel: "a", Channels: []plecto.ChannelConfig{{Name: "b c"}}},
		"windows too many": {Channel: "a", WindowMessages: 20, Channels: []plecto.ChannelConfig{{Name: "b", WindowMessages: 13}}},
	} {
		c1, c2 := net.Pipe()
		if _, err := plecto.NewConn(testCtx(t), c1, cfg); err == nil {
			t.Fatalf("%s: want an error", name)
		}
		c2.Close()
	}
	// The largest legal split of the 32 inbound slots works.
	cfg := plecto.Config{Channel: "a", WindowMessages: 20, Channels: []plecto.ChannelConfig{{Name: "b", WindowMessages: 12}}}
	x, y := pair(t, cfg, cfg)
	noErr(t, x.Channel("b").Send(testCtx(t), []byte("ok")))
	receive2(t, y.Channel("b")).Release()
}

func TestUnmatchedChannelFailsOnlyItsSends(t *testing.T) {
	a, b := pair(t,
		plecto.Config{Channel: "control", Channels: []plecto.ChannelConfig{{Name: "extra"}}},
		plecto.Config{Channel: "control"})
	if err := a.Channel("extra").Send(testCtx(t), []byte("x")); err == nil {
		t.Fatal("send on a channel the peer did not declare must fail")
	}
	noErr(t, a.Send(testCtx(t), []byte("still works")))
	d := receive2(t, b.Channel("control"))
	wantBytes(t, []byte("still works"), d.Parts()[0])
	d.Release()
}

func receive2(t *testing.T, ch *plecto.Channel) *plecto.Delivery {
	t.Helper()
	ctx, cancel := context.WithTimeout(testCtx(t), 5*time.Second)
	defer cancel()
	d, err := ch.Receive(ctx)
	noErr(t, err)
	return d
}

// budgetPair connects a controller and a worker with a 4 MiB send budget, 1 MiB messages and
// 1 MiB reserves, so the preview channel can hold at most its reserve plus the 2 MiB pool.
func budgetPair(t *testing.T) (ctrl, worker *plecto.Conn) {
	t.Helper()
	const mib = 1 << 20
	return pair(t,
		plecto.Config{Channel: "control", SendBufferBytes: 4 * mib,
			Channels: []plecto.ChannelConfig{{Name: "preview", WindowBytes: mib, WindowMessages: 1}}},
		plecto.Config{Channel: "control", Channels: []plecto.ChannelConfig{{Name: "preview", WindowBytes: mib, WindowMessages: 1}}})
}

func heapInUse() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

func TestSendBudgetBoundsBlockedSenders(t *testing.T) {
	const mib, senders = 1 << 20, 64
	ctrl, worker := budgetPair(t)
	preview, control := ctrl.Channel("preview"), ctrl.Channel("control")
	tail := bytes.Repeat([]byte("p"), mib-4) // shared by all callers, so only budget copies add heap

	noErr(t, preview.Send(testCtx(t), []byte{255, 0, 0, 0}, tail))
	held := receive2(t, worker.Channel("preview")) // the preview now has no credit

	before := heapInUse()
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()
	results := make(chan error, senders)
	for i := range senders {
		go func() { results <- preview.Send(ctx, []byte{byte(i), 0, 0, 0}, tail) }()
	}
	time.Sleep(300 * time.Millisecond)

	// Only the preview's 1 MiB reserve plus the 2 MiB pool can be copied, not 64 MiB.
	if grown := heapInUse() - before; grown > 5*mib {
		t.Fatalf("blocked senders hold %d MiB of copies", grown/mib)
	}
	// A message over the limit is refused at once, whatever the budget state.
	errIs(t, preview.Send(ctx, bytes.Repeat([]byte("y"), mib+1)), plecto.ErrMessageTooLarge)
	// Control still sends a full-size message: its reserve is untouched.
	start := time.Now()
	got := make(chan *plecto.Delivery, 1)
	go func() { got <- receive2(t, worker.Channel("control")) }()
	noErr(t, control.Send(ctx, []byte{1, 0, 0, 0}, tail))
	d := <-got
	if len(d.Parts()) != 2 || len(d.Parts()[1]) != mib-4 {
		t.Fatalf("control message arrived damaged: %d parts", len(d.Parts()))
	}
	d.Release()
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("control send took %v while the preview was saturated", elapsed)
	}

	// Releasing the held message lets the waiting senders go, each message arriving once.
	held.Release()
	seen := make(map[byte]bool)
	for range senders {
		d := receive2(t, worker.Channel("preview"))
		if len(d.Parts()[1]) != mib-4 {
			t.Fatalf("preview payload has %d bytes", len(d.Parts()[1]))
		}
		if id := d.Parts()[0][0]; seen[id] {
			t.Fatalf("sender %d delivered twice", id)
		} else {
			seen[id] = true
		}
		d.Release()
	}
	for range senders {
		noErr(t, <-results)
	}
}

func TestSendBudgetCancelFreesShare(t *testing.T) {
	const mib = 1 << 20
	ctrl, worker := budgetPair(t)
	preview := ctrl.Channel("preview")
	tail := bytes.Repeat([]byte("p"), mib-4)
	noErr(t, preview.Send(testCtx(t), []byte{0, 0, 0, 0}, tail))
	held := receive2(t, worker.Channel("preview"))

	before := runtime.NumGoroutine()
	ctx, cancel := context.WithCancel(testCtx(t))
	results := make(chan error, 32)
	for range 32 {
		go func() { results <- preview.Send(ctx, []byte{9, 0, 0, 0}, tail) }()
	}
	time.Sleep(200 * time.Millisecond)
	cancel()
	for range 32 {
		errIs(t, <-results, context.Canceled)
	}
	time.Sleep(100 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+5 {
		t.Fatalf("goroutines grew from %d to %d", before, after)
	}

	// The canceled senders gave back every byte: a full 3 MiB of preview copies fit again,
	// and after the release only these new messages arrive.
	held.Release()
	for i := range 3 {
		noErr(t, preview.Send(testCtx(t), []byte{byte(i + 1), 0, 0, 0}, tail))
		d := receive2(t, worker.Channel("preview"))
		if d.Parts()[0][0] != byte(i+1) {
			t.Fatalf("got a canceled sender's message: %v", d.Parts()[0])
		}
		d.Release()
	}
}

func TestSendBudgetConfigLimits(t *testing.T) {
	const mib = 1 << 20
	chans := func(n int) []plecto.ChannelConfig {
		out := make([]plecto.ChannelConfig, n)
		for i := range out {
			out[i] = plecto.ChannelConfig{Name: string(rune('b' + i)), WindowMessages: 1}
		}
		return out
	}
	for name, cfg := range map[string]plecto.Config{
		"eight channels need over 8 MiB":      {Channel: "a", WindowMessages: 1, Channels: chans(7)},
		"33 channels, so over 32 waiter sets": {Channel: "a", WindowMessages: 1, SendBufferBytes: 64 * mib, Channels: chans(32)},
		"reserves above the budget":           {Channel: "a", SendBufferBytes: mib, Channels: chans(1)},
		"reserve below one message":           {Channel: "a", SendReserveBytes: mib},
		"message limit above 16 MiB":          {Channel: "a", MaxSendMessageBytes: 16*mib + 1},
		"budget above 64 MiB":                 {Channel: "a", SendBufferBytes: 64*mib + 1},
	} {
		c1, c2 := net.Pipe()
		if _, err := plecto.NewConn(testCtx(t), c1, cfg); err == nil {
			t.Fatalf("%s: want an error", name)
		}
		c2.Close()
	}
	// Seven channels with the default reserve of 1 MiB plus 1 KiB fit the default 8 MiB budget.
	cfg := plecto.Config{Channel: "a", WindowMessages: 1, Channels: chans(6)}
	x, y := pair(t, cfg, cfg)
	noErr(t, x.Channel("g").Send(testCtx(t), []byte("ok")))
	receive2(t, y.Channel("g")).Release()
}

// smallBudgetPair uses a 1 KiB message limit and a 6 KiB budget: each channel reserves 2 KiB and
// 2 KiB are shared, so the preview channel holds four empty or three one-byte sends and 64 more wait.
func smallBudgetPair(t *testing.T) (ctrl, worker *plecto.Conn) {
	t.Helper()
	chans := []plecto.ChannelConfig{{Name: "preview", WindowBytes: 1 << 20, WindowMessages: 1}}
	return pair(t,
		plecto.Config{Channel: "control", MaxSendMessageBytes: 1024, SendBufferBytes: 6 * 1024, Channels: chans},
		plecto.Config{Channel: "control", Channels: chans})
}

func TestSaturatedBudgetOverloadsCancelsAndKeepsControl(t *testing.T) {
	const callers, admitted, waiting = 100, 3, 64 // 1-byte messages are charged 1,025 bytes, so three fit 4 KiB
	ctrl, worker := smallBudgetPair(t)
	preview, control := ctrl.Channel("preview"), ctrl.Channel("control")
	noErr(t, preview.Send(testCtx(t), []byte("held")))
	held := receive2(t, worker.Channel("preview")) // the preview now has no credit
	time.Sleep(200 * time.Millisecond)             // let the held message's budget come back

	before := runtime.NumGoroutine()
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()
	results := make(chan error, callers)
	for i := range callers {
		go func() { results <- preview.Send(ctx, []byte{byte(i)}) }()
	}
	// The callers beyond the three admitted and 64 waiting are refused at once.
	for range callers - admitted - waiting {
		select {
		case err := <-results:
			errIs(t, err, plecto.ErrOverloaded)
		case <-time.After(5 * time.Second):
			t.Fatal("excess callers were not refused")
		}
	}

	// Control still sends a full-size message and gets a reply while the preview is saturated.
	got := make(chan *plecto.Delivery, 1)
	go func() { got <- receive2(t, worker.Channel("control")) }()
	noErr(t, control.Send(ctx, bytes.Repeat([]byte("c"), 1024)))
	(<-got).Release()
	noErr(t, worker.Channel("control").Send(ctx, []byte("reply")))
	receive2(t, control).Release()

	// Canceling returns every remaining caller and leaves no goroutines behind.
	cancel()
	for range admitted + waiting {
		errIs(t, <-results, context.Canceled)
	}
	time.Sleep(200 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > before+5 {
		t.Fatalf("goroutines grew from %d to %d", before, after)
	}

	// Everything was given back: after the release, new previews arrive and only those.
	held.Release()
	for i := range 10 {
		noErr(t, preview.Send(testCtx(t), []byte{byte(i)}))
		d := receive2(t, worker.Channel("preview"))
		if d.Parts()[0][0] != byte(i) {
			t.Fatalf("got a canceled sender's message: %v", d.Parts()[0])
		}
		d.Release()
	}
}

func TestWaitingSendsFinishAfterRelease(t *testing.T) {
	const admitted, waiting = 3, 64
	ctrl, worker := smallBudgetPair(t)
	preview := ctrl.Channel("preview")
	noErr(t, preview.Send(testCtx(t), []byte("held")))
	held := receive2(t, worker.Channel("preview"))
	time.Sleep(200 * time.Millisecond) // let the held message's budget come back
	results := make(chan error, admitted+waiting)
	for i := range admitted + waiting {
		go func() { results <- preview.Send(testCtx(t), []byte{byte(i)}) }()
	}
	time.Sleep(300 * time.Millisecond)
	held.Release()
	seen := make(map[byte]bool)
	for range admitted + waiting {
		d := receive2(t, worker.Channel("preview"))
		if id := d.Parts()[0][0]; seen[id] {
			t.Fatalf("sender %d delivered twice", id)
		} else {
			seen[id] = true
		}
		d.Release()
	}
	for range admitted + waiting {
		noErr(t, <-results)
	}
}

func tryPair(t *testing.T) (ctrl, worker *plecto.Conn) {
	t.Helper()
	chans := []plecto.ChannelConfig{{Name: "preview", WindowBytes: 1 << 20, WindowMessages: 1}}
	small := []plecto.ChannelConfig{{Name: "preview", WindowBytes: 1 << 20, WindowMessages: 1, MaxMessageBytes: 4096}}
	return pair(t,
		plecto.Config{Channel: "control", MaxSendMessageBytes: 1 << 20, Channels: chans},
		plecto.Config{Channel: "control", Channels: small})
}

// wantTry retries while the connection is merely busy (WouldBlock) and expects want.
func wantTry(t *testing.T, ch *plecto.Channel, want plecto.SendStatus, ctx context.Context, parts ...[]byte) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, err := ch.TrySend(ctx, parts...)
		noErr(t, err)
		if st != plecto.SendWouldBlock || want == plecto.SendWouldBlock || time.Now().After(deadline) {
			if st != want {
				t.Fatalf("status %v, want %v", st, want)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func wantStatus(t *testing.T, got plecto.SendStatus, err error, want plecto.SendStatus) {
	t.Helper()
	noErr(t, err)
	if got != want {
		t.Fatalf("status %v, want %v", got, want)
	}
}

func TestTrySendWouldBlockWhilePreviewHeld(t *testing.T) {
	ctrl, worker := tryPair(t)
	preview, control := ctrl.Channel("preview"), ctrl.Channel("control")
	wantTry(t, preview, plecto.SendAccepted, testCtx(t), []byte("first"))
	held := receive2(t, worker.Channel("preview")) // held: the peer grants no further credit

	// The first message's credit may still be in flight, so poll until the refusal is stable.
	deadline := time.Now().Add(5 * time.Second)
	for {
		start := time.Now()
		st, err := preview.TrySend(testCtx(t), []byte("second"))
		noErr(t, err)
		if st == plecto.SendWouldBlock {
			if d := time.Since(start); d > time.Second {
				t.Fatalf("WouldBlock took %v", d)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("status %v, want WouldBlock", st)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Control is independent and still delivers.
	got := make(chan *plecto.Delivery, 1)
	go func() { got <- receive2(t, worker.Channel("control")) }()
	wantTry(t, control, plecto.SendAccepted, testCtx(t), []byte("ctl"))
	d := <-got
	if !bytes.Equal(d.Parts()[0], []byte("ctl")) {
		t.Fatalf("control got %q", d.Parts()[0])
	}
	d.Release()

	// The refused message was not queued: after the release only a new message arrives.
	held.Release()
	for {
		st, err := preview.TrySend(testCtx(t), []byte("third"))
		noErr(t, err)
		if st == plecto.SendAccepted {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	d = receive2(t, worker.Channel("preview"))
	if !bytes.Equal(d.Parts()[0], []byte("third")) {
		t.Fatalf("got %q, want third", d.Parts()[0])
	}
	d.Release()
}

func TestTrySendBoundaries(t *testing.T) {
	ctrl, _ := tryPair(t)
	preview := ctrl.Channel("preview")
	ctx := testCtx(t)

	wantTry(t, preview, plecto.SendTooLarge, ctx, bytes.Repeat([]byte("x"), 5000))    // peer limit is 4096
	wantTry(t, preview, plecto.SendTooLarge, ctx, bytes.Repeat([]byte("x"), 1<<20+1)) // local limit
	if _, err := preview.TrySend(ctx); err == nil {
		t.Fatal("no parts accepted")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := preview.TrySend(canceled, []byte("x")); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}

	// A peer without the channel.
	solo, _ := pair(t, plecto.Config{Channel: "control", Channels: []plecto.ChannelConfig{{Name: "extra", WindowMessages: 1}}},
		plecto.Config{Channel: "control"})
	wantTry(t, solo.Channel("extra"), plecto.SendNoChannel, ctx, []byte("x"))

	// A closed connection.
	noErr(t, ctrl.Close())
	st, err := preview.TrySend(ctx, []byte("x"))
	wantStatus(t, st, err, plecto.SendUnavailable)
}

func TestTrySendDoesNotJumpWaitingSend(t *testing.T) {
	ctrl, worker := smallBudgetPair(t)
	preview := ctrl.Channel("preview")
	noErr(t, preview.Send(testCtx(t), []byte("held")))
	held := receive2(t, worker.Channel("preview"))
	time.Sleep(200 * time.Millisecond)

	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- preview.Send(ctx, []byte("queued")) }() // parked: no credit
	time.Sleep(200 * time.Millisecond)
	st, err := preview.TrySend(testCtx(t), []byte("late"))
	wantStatus(t, st, err, plecto.SendWouldBlock)

	// With the budget used up by blocked sends, TrySend refuses too.
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() { defer wg.Done(); _ = preview.Send(ctx, []byte("w")) }()
	}
	time.Sleep(200 * time.Millisecond)
	st, err = preview.TrySend(testCtx(t), []byte("late"))
	wantStatus(t, st, err, plecto.SendWouldBlock)

	cancel()
	wg.Wait()
	errIs(t, <-done, context.Canceled)
	held.Release()
	time.Sleep(200 * time.Millisecond)
	wantTry(t, preview, plecto.SendAccepted, testCtx(t), []byte("after"))
	d := receive2(t, worker.Channel("preview"))
	if !bytes.Equal(d.Parts()[0], []byte("after")) {
		t.Fatalf("got %q, want after", d.Parts()[0])
	}
	d.Release()
}

func TestConcurrentTrySendsLeaveNothingParked(t *testing.T) {
	ctrl, worker := tryPair(t)
	preview := ctrl.Channel("preview")
	noErr(t, preview.Send(testCtx(t), []byte("held")))
	held := receive2(t, worker.Channel("preview"))
	time.Sleep(200 * time.Millisecond)
	var wg sync.WaitGroup
	var mu sync.Mutex
	counts := map[plecto.SendStatus]int{}
	for range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, err := preview.TrySend(testCtx(t), []byte("x"))
			mu.Lock()
			counts[st]++
			mu.Unlock()
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if counts[plecto.SendWouldBlock] != 200 {
		t.Fatalf("statuses %v, want all WouldBlock", counts)
	}
	held.Release()
	time.Sleep(200 * time.Millisecond)
	wantTry(t, preview, plecto.SendAccepted, testCtx(t), []byte("next")) // nothing parked ahead of it
	d := receive2(t, worker.Channel("preview"))
	if !bytes.Equal(d.Parts()[0], []byte("next")) {
		t.Fatalf("got %q, want next", d.Parts()[0])
	}
	d.Release()
}

// While the owner is blocked in net.Conn.Write, TrySend must return at once without queuing anything.
func TestTrySendReturnsWhileOwnerBlockedInWrite(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	noErr(t, err)
	defer ln.Close()
	peer := make(chan *plecto.Conn, 1)
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			peer <- nil
			return
		}
		c, _ := plecto.NewConn(testCtx(t), nc, plecto.Config{Channel: "c"})
		peer <- c
	}()
	raw, err := net.Dial("tcp", ln.Addr().String())
	noErr(t, err)
	sc := &stallConn{Conn: raw, stalled: make(chan struct{}), closed: make(chan struct{})}
	a, err := plecto.NewConn(testCtx(t), sc, plecto.Config{Channel: "c"})
	noErr(t, err)
	defer a.Close()
	b := <-peer
	if b == nil {
		t.Fatal("peer did not connect")
	}
	defer b.Close()

	close(sc.stalled) // the next frame write blocks the owner
	stuck := make(chan error, 1)
	go func() { stuck <- a.Send(testCtx(t), []byte("stuck")) }()
	time.Sleep(200 * time.Millisecond)

	before := runtime.NumGoroutine()
	start := time.Now()
	for range 200 {
		st, err := a.TrySend(testCtx(t), []byte("never"))
		wantStatus(t, st, err, plecto.SendWouldBlock)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("200 TrySend calls took %v while the owner was blocked", d)
	}
	if after := runtime.NumGoroutine(); after > before+2 {
		t.Fatalf("goroutines grew from %d to %d", before, after)
	}

	// Nothing refused was queued: after the stall ends only the blocked send arrives.
	noErr(t, a.Close())
	<-stuck
	if d, err := b.Receive(testCtx(t)); err == nil {
		d.Release()
		if string(d.Parts()[0]) == "never" {
			t.Fatal("a refused TrySend was delivered")
		}
	}
}

// An accepted TrySend stays accepted when its context ends afterwards, and its copy is the connection's.
func TestTrySendAcceptedSurvivesCancelAndMutation(t *testing.T) {
	ctrl, worker := tryPair(t)
	ctx, cancel := context.WithCancel(testCtx(t))
	payload := []byte("owned")
	wantTry(t, ctrl.Channel("control"), plecto.SendAccepted, ctx, payload)
	cancel()
	copy(payload, "XXXXX") // the caller's slice is free once TrySend returns
	d := receive2(t, worker.Channel("control"))
	if !bytes.Equal(d.Parts()[0], []byte("owned")) {
		t.Fatalf("got %q, want owned", d.Parts()[0])
	}
	d.Release()
}

// Callers racing a Close see only Accepted, WouldBlock or Unavailable; once Close has returned the
// owner has exited, so every later call must say Unavailable and never WouldBlock.
func TestTrySendStatusAcrossClose(t *testing.T) {
	for range 10 {
		ctrl, _ := tryPair(t)
		ch := ctrl.Channel("control")
		var wg sync.WaitGroup
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 300 {
					st, err := ch.TrySend(testCtx(t), []byte("x"))
					if err != nil || (st != plecto.SendAccepted && st != plecto.SendWouldBlock && st != plecto.SendUnavailable) {
						t.Errorf("status %v, error %v", st, err)
						return
					}
					time.Sleep(20 * time.Microsecond)
				}
			}()
		}
		time.Sleep(2 * time.Millisecond)
		noErr(t, ctrl.Close())
		for range 100 {
			if st, err := ch.TrySend(testCtx(t), []byte("x")); err != nil || st != plecto.SendUnavailable {
				t.Fatalf("after Close: status %v, error %v", st, err)
			}
		}
		wg.Wait()
	}
}

// closeGate holds back the return of the DATA Write until its Conn closes the stream.
type closeGate struct {
	net.Conn
	once   sync.Once
	closed chan struct{}
}

func (g *closeGate) Write(p []byte) (int, error) {
	n, err := g.Conn.Write(p)
	if err == nil && len(p) > 2 && p[2] == 4 {
		<-g.closed
	}
	return n, err
}

func (g *closeGate) Close() error {
	g.once.Do(func() { close(g.closed) })
	return g.Conn.Close()
}

// A peer may read a whole message and close before the local Write returns. The Send succeeded.
func TestCompletedSendSurvivesPeerClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(testCtx(t), 5*time.Second)
	defer cancel()
	rawA, rawB := net.Pipe()
	gate := &closeGate{Conn: rawA, closed: make(chan struct{})}
	cfg := plecto.Config{Channel: "c"}
	var a *plecto.Conn
	errs := make(chan error, 1)
	go func() {
		var err error
		a, err = plecto.NewConn(ctx, gate, cfg)
		errs <- err
	}()
	b, err := plecto.NewConn(ctx, rawB, cfg)
	noErr(t, <-errs)
	noErr(t, err)
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()

	go func() { errs <- a.Send(ctx, []byte("complete")) }()
	d, err := b.Receive(ctx)
	noErr(t, err)
	wantBytes(t, []byte("complete"), d.Parts()[0])
	noErr(t, b.Close()) // the sender reads EOF and closes, which lets the Write return
	noErr(t, <-errs)
}
