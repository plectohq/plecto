package plecto

import (
	"context"
	"net"
	"testing"
	"time"
)

// The budget is an unexported type, so its bound is checked here rather than through the API.
func TestBudgetBoundsSmallCharges(t *testing.T) {
	const reserve = 1<<20 + sendOverhead
	b := newBudget(4<<20, []uint64{reserve, reserve})
	pool := uint64(4<<20) - 2*reserve

	// Charges of one empty message each stop at the channel's reserve plus the pool.
	granted := 0
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		err := b.acquire(ctx, nil, 0, sendOverhead)
		cancel()
		if err != nil {
			break
		}
		granted++
	}
	if want := int((reserve + pool) / sendOverhead); granted != want {
		t.Fatalf("channel 0 was granted %d empty sends, want %d", granted, want)
	}

	// The other channel still gets its whole reserve at once.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := b.acquire(ctx, nil, 1, reserve); err != nil {
		t.Fatalf("channel 1 reserve was taken by channel 0: %v", err)
	}

	// Returning everything restores the pool exactly.
	for range granted {
		b.release(0, sendOverhead)
	}
	b.release(1, reserve)
	if b.pool != pool || b.used[0] != 0 || b.used[1] != 0 || len(b.waiters) != 0 {
		t.Fatalf("budget not restored: pool=%d used=%v waiters=%d", b.pool, b.used, len(b.waiters))
	}
}

// A saturated channel keeps at most maxSendWaiters waiters and refuses the rest at once.
func TestBudgetWaiterLimit(t *testing.T) {
	const reserve = 2 * sendOverhead
	b := newBudget(2*reserve, []uint64{reserve, reserve}) // no shared pool
	if err := b.acquire(context.Background(), nil, 0, reserve); err != nil {
		t.Fatal(err) // channel 0 is now full
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const callers = 100
	results := make(chan error, callers)
	for range callers {
		go func() { results <- b.acquire(ctx, nil, 0, sendOverhead) }()
	}
	for range callers - maxSendWaiters { // the excess is refused at once
		select {
		case err := <-results:
			if err != ErrOverloaded {
				t.Fatalf("got %v, want ErrOverloaded", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("excess callers were not refused")
		}
	}
	b.mu.Lock()
	waiting, counted := len(b.waiters), b.nwait[0]
	b.mu.Unlock()
	if waiting != maxSendWaiters || counted != maxSendWaiters {
		t.Fatalf("%d waiters (%d counted), want %d", waiting, counted, maxSendWaiters)
	}
	// The other channel is unaffected.
	if err := b.acquire(ctx, nil, 1, reserve); err != nil {
		t.Fatalf("channel 1 blocked by channel 0 waiters: %v", err)
	}
	cancel()
	for range maxSendWaiters {
		if err := <-results; err != context.Canceled {
			t.Fatalf("got %v, want context.Canceled", err)
		}
	}
	b.release(0, reserve)
	b.release(1, reserve)
	if b.pool != 0 || b.used[0] != 0 || b.used[1] != 0 || len(b.waiters) != 0 || b.nwait[0] != 0 {
		t.Fatalf("budget not restored: used=%v waiters=%d nwait=%v", b.used, len(b.waiters), b.nwait)
	}
}

// Send must charge empty messages: with a 1 KiB message limit the preview channel holds four
// parked empty sends (2 KiB reserve plus 2 KiB pool) and 64 wait.
func TestSendChargesEmptyMessages(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	chans := []ChannelConfig{{Name: "preview", WindowBytes: 1 << 20, WindowMessages: 1}}
	peer := make(chan *Conn, 1)
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			peer <- nil
			return
		}
		c, _ := NewConn(context.Background(), nc, Config{Channel: "control", Channels: chans})
		peer <- c
	}()
	nc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	a, err := NewConn(context.Background(), nc, Config{Channel: "control", MaxSendMessageBytes: 1024,
		SendBufferBytes: 6 * 1024, Channels: chans})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b := <-peer
	if b == nil {
		t.Fatal("peer did not connect")
	}
	defer b.Close()

	preview := a.Channel("preview")
	if err := preview.Send(context.Background(), []byte("held")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Channel("preview").Receive(context.Background()); err != nil { // never released
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for range 100 {
		go func() { _ = preview.Send(ctx, []byte{}) }()
	}
	time.Sleep(300 * time.Millisecond)

	bud := a.sendBudget
	bud.mu.Lock()
	defer bud.mu.Unlock()
	if bud.used[1] != 4*sendOverhead || bud.nwait[1] != maxSendWaiters {
		t.Fatalf("preview holds %d bytes with %d waiting, want %d and %d",
			bud.used[1], bud.nwait[1], 4*sendOverhead, maxSendWaiters)
	}
}

// markSettled closes c.closed before the owner exits and closes c.done; a refused TrySend must report
// Unavailable in that interval too, not only after done.
func TestRefusalStatusFollowsClosedAndDone(t *testing.T) {
	c := &Conn{closed: make(chan struct{}), done: make(chan struct{})}
	if got := c.refusal(); got != SendWouldBlock {
		t.Fatalf("open connection: %v, want would block", got)
	}
	close(c.closed) // settled, owner still running
	if got := c.refusal(); got != SendUnavailable {
		t.Fatalf("settled connection: %v, want unavailable", got)
	}
	d := &Conn{closed: make(chan struct{}), done: make(chan struct{})}
	close(d.done)
	if got := d.refusal(); got != SendUnavailable {
		t.Fatalf("exited owner: %v, want unavailable", got)
	}
}
