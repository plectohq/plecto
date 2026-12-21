package plecto

import (
	"bytes"
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// tcpConns connects two Conns over real loopback TCP.
func tcpConns(t *testing.T, cfg Config) (*Conn, *Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	type result struct {
		c   *Conn
		err error
	}
	acc := make(chan result, 1)
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			acc <- result{err: err}
			return
		}
		c, err := NewConn(ctx, nc, cfg)
		acc <- result{c, err}
	}()
	nc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	a, err := NewConn(ctx, nc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	r := <-acc
	if r.err != nil {
		t.Fatal(r.err)
	}
	t.Cleanup(func() { _ = a.Close(); _ = r.c.Close() })
	return a, r.c
}

// waitFor polls cond for up to five seconds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// trySendUntil retries while the owner is merely busy.
func trySendUntil(t *testing.T, ch *Channel, src *payloadSrc, want SendStatus) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, err := ch.trySend(context.Background(), src)
		if err != nil {
			t.Fatal(err)
		}
		if st == want || (st != SendWouldBlock && want != SendWouldBlock) || time.Now().After(deadline) {
			if st != want {
				t.Fatalf("status %v, want %v", st, want)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// One payload copy backs the requests of two peers, and is freed exactly once after both release it.
func TestSharedPayloadAcrossPeersFreesOnce(t *testing.T) {
	cfg := Config{Channel: "c"}
	a1, b1 := tcpConns(t, cfg)
	a2, b2 := tcpConns(t, cfg)
	var freed atomic.Int32
	src := &payloadSrc{parts: [][]byte{[]byte("hello"), []byte("world")}, total: 10, onFree: func() { freed.Add(1) }}
	base := pinnedBytes.Load()

	trySendUntil(t, a1.Channel("c"), src, SendAccepted)
	trySendUntil(t, a2.Channel("c"), src, SendAccepted)
	if got := pinnedBytes.Load() - base; got != 10 { // src still holds its reference, so exactly one copy lives
		t.Fatalf("pinned %d bytes for a 10 byte message shared by two peers", got)
	}
	for _, b := range []*Conn{b1, b2} {
		d, err := b.Receive(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if p := d.Parts(); len(p) != 2 || !bytes.Equal(p[0], []byte("hello")) || !bytes.Equal(p[1], []byte("world")) {
			t.Fatalf("got %q", p)
		}
		d.Release()
	}
	src.release()
	waitFor(t, "the payload to be freed", func() bool { return freed.Load() == 1 })
	time.Sleep(50 * time.Millisecond)
	if freed.Load() != 1 || pinnedBytes.Load() != base {
		t.Fatalf("freed %d times, pinned %d bytes over the start", freed.Load(), pinnedBytes.Load()-base)
	}
	for _, c := range []*Conn{a1, a2} {
		for i := range c.sendBudget.used {
			c.sendBudget.mu.Lock()
			used := c.sendBudget.used[i]
			c.sendBudget.mu.Unlock()
			if used != 0 {
				t.Fatalf("send budget still holds %d bytes", used)
			}
		}
	}
}

// A refused or lost recipient never leaves a reference behind.
func TestSharedPayloadFreedAfterRefusalAndLoss(t *testing.T) {
	cfg := Config{Channel: "c"}
	a1, _ := tcpConns(t, cfg)
	a2, b2 := tcpConns(t, cfg)
	_ = a2.Close() // lost before the send
	var freed atomic.Int32
	base := pinnedBytes.Load()
	src := &payloadSrc{parts: [][]byte{[]byte("x")}, total: 1, onFree: func() { freed.Add(1) }}
	trySendUntil(t, a2.Channel("c"), src, SendUnavailable)
	trySendUntil(t, a1.Channel("c"), src, SendAccepted)
	_ = b2
	src.release()
	waitFor(t, "the payload to be freed", func() bool { return freed.Load() == 1 })
	time.Sleep(50 * time.Millisecond)
	if freed.Load() != 1 || pinnedBytes.Load() != base {
		t.Fatalf("freed %d times, pinned %d bytes over the start", freed.Load(), pinnedBytes.Load()-base)
	}

	// Nothing is built when the first recipient refuses before it needs the bytes.
	src2 := &payloadSrc{parts: [][]byte{[]byte("y")}, total: 1}
	trySendUntil(t, a2.Channel("c"), src2, SendUnavailable)
	if src2.pl != nil {
		t.Fatal("a refusal copied the payload")
	}
	src2.release()
}
