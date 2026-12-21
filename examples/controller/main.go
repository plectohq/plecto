// Command controller runs the design's first demonstration over loopback TCP, using only Plecto's public API.
//
// A controller sends a large preview to three workers. One worker keeps its preview and stops consuming. The
// controller still gets that worker's answers to small control commands, retries the preview only for the
// peer that was refused, and matches replies that arrive out of order by an id the application chose.
//
// Plecto does not open or authenticate connections. This program does both: it listens, calls authorize on
// each accepted connection, and only then hands the connection to Node.Attach.
package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"time"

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

// Report is what a run observed.
type Report struct {
	Previews map[string]int   // previews each worker received
	Refused  []string         // workers still refused when the controller stopped retrying the second preview
	Replies  map[string][]int // control ids in arrival order; all arrive while the stalled worker still holds its preview
}

// worker consumes previews (holding its first one until stall closes, if stall is set) and answers
// each control command after a delay that shrinks with the id, so replies overtake each other.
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
			got <- name
			if first && stall != nil {
				<-stall
			}
			d.Release()
		}
	}()
	go func() {
		for {
			d, err := w.Channel("control").Receive(ctx)
			if err != nil {
				return
			}
			id, _ := strconv.Atoi(string(d.Parts()[0]))
			d.Release()
			go func() {
				time.Sleep(time.Duration(4-id) * 60 * time.Millisecond)
				_ = w.Channel("control").Send(ctx, []byte(strconv.Itoa(id)))
			}()
		}
	}()
	return nil
}

// sendPreview sends msg to peers. Peers refused with SendWouldBlock are retried, and only they, whenever
// Writable says room may have appeared. It stops when ctx ends and returns the peers still refused.
func sendPreview(ctx context.Context, ch *plecto.NodeChannel, peers []*plecto.Peer, msg []byte) ([]*plecto.Peer, error) {
	for len(peers) > 0 {
		wait, err := ch.Writable(peers) // taken before TrySend, so a change in between is not missed
		if err != nil {
			return peers, err
		}
		st, err := ch.TrySend(ctx, peers, msg)
		if err != nil {
			return peers, nil
		}
		var refused []*plecto.Peer
		for i, s := range st {
			if s == plecto.SendWouldBlock {
				refused = append(refused, peers[i])
			}
		}
		if peers = refused; len(peers) > 0 && wait(ctx) != nil {
			return peers, nil // woke because the context ended; a wake is advice, not admission
		}
	}
	return nil, nil
}

func run(ctx context.Context) (*Report, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	defer ln.Close()
	node, err := plecto.NewNode(config())
	if err != nil {
		return nil, err
	}
	defer node.Close()
	wctx, stop := context.WithCancel(ctx)
	defer stop()

	stall, got := make(chan struct{}), make(chan string, 16)
	names := map[uint64]string{}
	var peers []*plecto.Peer
	for _, name := range []string{"fast", "slow", "stalled"} {
		var hold <-chan struct{}
		if name == "stalled" {
			hold = stall
		}
		joined := make(chan error, 1) // the worker's negotiation finishes only once we Attach it
		go func() { joined <- worker(wctx, ln.Addr().String(), name, hold, got) }()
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
		if err := <-joined; err != nil {
			return nil, err
		}
		peers, names[p.Generation()] = append(peers, p), name
	}
	rep := &Report{Previews: map[string]int{}, Replies: map[string][]int{}}
	count := func(n int) {
		for range n {
			rep.Previews[<-got]++
		}
	}

	preview, msg := node.Channel("preview"), make([]byte, 256<<10)
	if _, err := sendPreview(ctx, preview, peers, msg); err != nil { // everyone has room for one
		return nil, err
	}
	count(3)
	rctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	refused, err := sendPreview(rctx, preview, peers, msg) // the stalled worker cannot take a second one
	cancel()
	if err != nil {
		return nil, err
	}
	for _, p := range refused {
		rep.Refused = append(rep.Refused, names[p.Generation()])
	}
	count(2)

	// Control still flows to every worker, including the stalled one, and replies come back out of order.
	for id := 1; id <= 3; id++ {
		st, err := node.Channel("control").TrySend(ctx, peers, []byte(strconv.Itoa(id)))
		if err != nil {
			return nil, err
		}
		for _, s := range st {
			if s != plecto.SendAccepted {
				return nil, fmt.Errorf("control %d: %v", id, s)
			}
		}
	}
	for range 9 {
		d, err := node.Channel("control").Receive(ctx)
		if err != nil {
			return nil, err
		}
		id, _ := strconv.Atoi(string(d.Parts()[0]))
		name := names[d.Peer().Generation()]
		rep.Replies[name] = append(rep.Replies[name], id)
		d.Release()
	}

	close(stall) // the stalled worker releases its preview; the retry reaches it, and only it
	if refused, err = sendPreview(ctx, preview, refused, msg); err != nil || len(refused) > 0 {
		return nil, fmt.Errorf("retry: %v, still refused %d", err, len(refused))
	}
	count(1)
	return rep, nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rep, err := run(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "controller:", err)
		os.Exit(1)
	}
	fmt.Printf("previews received: %v\nrefused on the second preview: %v\nreply order: %v\n", rep.Previews, rep.Refused, rep.Replies)
}
