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
	a, b := pair(t, plecto.Config{Channel: "c"},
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
