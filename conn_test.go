package plecto_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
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
