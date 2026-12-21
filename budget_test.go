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

// Send must charge empty messages too: while the peer grants no credit, the sends that fit
// the budget are parked and the rest wait without allocating a request.
func TestSendChargesEmptyMessages(t *testing.T) {
	const mib = 1 << 20
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	chans := []ChannelConfig{{Name: "preview", WindowBytes: mib, WindowMessages: 1}}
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
	a, err := NewConn(context.Background(), nc, Config{Channel: "control", SendBufferBytes: 4 * mib, Channels: chans})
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
	for range 5000 {
		go func() { _ = preview.Send(ctx, []byte{}) }()
	}
	time.Sleep(500 * time.Millisecond)

	bud := a.sendBudget
	bud.mu.Lock()
	defer bud.mu.Unlock()
	limit := bud.reserve[1] + (4*mib - bud.reserve[0] - bud.reserve[1])
	if bud.used[1] == 0 || bud.used[1] > limit {
		t.Fatalf("preview holds %d bytes, want between 1 and %d", bud.used[1], limit)
	}
	if held := bud.used[1] / sendOverhead; held > 3100 || len(bud.waiters) < 5000-3100-200 {
		t.Fatalf("%d empty sends hold budget and %d wait, want about 3,000 and the rest", held, len(bud.waiters))
	}
}
