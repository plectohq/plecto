package plecto

import (
	"context"
	"errors"
	"net"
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
