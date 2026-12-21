package main

import (
	"context"
	"fmt"
	"net"
	"strconv"

	"github.com/plectohq/plecto"
)

func config() plecto.Config {
	// Control uses the default channel; previews get a window of one message so one held preview is felt.
	return plecto.Config{Channel: "control",
		Channels: []plecto.ChannelConfig{{Name: "preview", WindowBytes: 1 << 20, WindowMessages: 1}}}
}

// authorize is the caller's decision about who may attach. Plecto never infers identity from a
// channel name or address; this example accepts loopback peers only.
func authorize(nc net.Conn) bool {
	host, _, err := net.SplitHostPort(nc.RemoteAddr().String())
	ip := net.ParseIP(host)
	return err == nil && ip != nil && ip.IsLoopback()
}

// attach starts a worker and brings it into the node: the caller accepts the connection, decides with
// authorize whether it may attach, and only then hands it to Node.Attach.
func attach(ctx context.Context, ln net.Listener, node *plecto.Node, name string, hold <-chan struct{}, got chan<- string) (*plecto.Peer, error) {
	joined := make(chan error, 1) // the worker's negotiation finishes only once the node attaches it
	go func() { joined <- worker(ctx, ln.Addr().String(), name, hold, got) }()
	nc, err := ln.Accept()
	if err != nil {
		return nil, err
	}
	if !authorize(nc) {
		_ = nc.Close()
		return nil, fmt.Errorf("%s refused by authorize", nc.RemoteAddr())
	}
	p, err := node.Attach(ctx, nc)
	if err != nil {
		return nil, err
	}
	return p, <-joined
}

// worker consumes previews (holding its first one until stall closes, if stall is set) and answers
// control commands 1 to 3 in reverse: the reply to id n waits until the reply to id n+1 has been sent.
func worker(ctx context.Context, addr, name string, stall <-chan struct{}, got chan<- string) error {
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		return err
	}
	w, err := plecto.NewConn(ctx, nc, config())
	if err != nil {
		return err
	}
	go func() { <-ctx.Done(); _ = w.Close() }()
	go func() {
		for first := true; ; first = false {
			d, err := w.Channel("preview").Receive(ctx)
			if err != nil {
				return
			}
			select {
			case got <- name:
			case <-ctx.Done():
			}
			if first && stall != nil {
				select {
				case <-stall:
				case <-ctx.Done():
				}
			}
			d.Release() // always reached, so cancelling never leaves a delivery held
		}
	}()
	var replied [5]chan struct{} // replied[n] closes once the reply to id n is sent
	for i := range replied {
		replied[i] = make(chan struct{})
	}
	close(replied[4])
	go func() {
		for {
			d, err := w.Channel("control").Receive(ctx)
			if err != nil {
				return
			}
			id, _ := strconv.Atoi(string(d.Parts()[0]))
			d.Release()
			go func() {
				select {
				case <-replied[id+1]:
				case <-ctx.Done():
					return
				}
				_ = w.Channel("control").Send(ctx, []byte(strconv.Itoa(id)))
				close(replied[id])
			}()
		}
	}()
	return nil
}
