// Command controller runs the design's first demonstration over loopback TCP, using only Plecto's public API.
//
// A controller sends a large preview to three workers. One worker keeps its preview and stops consuming. The
// controller still gets that worker's answers to small control commands, retries the preview only for the
// peer that was refused, and matches replies that arrive out of order by an id the application chose.
//
// Plecto does not open connections or decide who may attach. This program opens them: it listens, applies its
// own authorization policy (authorize, a loopback-address check that does not authenticate identity) to each
// accepted connection, and only then hands the connection to Node.Attach.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/plectohq/plecto"
)

// Report is what a run observed.
type Report struct {
	Previews map[string]int   // previews each worker received
	Refused  []string         // workers still refused when the controller stopped retrying the second preview
	Replies  map[string][]int // control ids in arrival order, all received while the stalled worker still holds its preview
}

// send sends msg to peers on one channel. Peers refused with SendWouldBlock are retried, and only they, whenever
// Writable says room may have appeared. It stops when ctx ends. It returns the peers that did not get
// the message and may be retried (refused, or not reached before an error), so a retry never repeats an accepted
// send. A peer that cannot be sent to at all (lost, no channel, too large) is reported in the error, never dropped.
func send(ctx context.Context, ch *plecto.NodeChannel, peers []*plecto.Peer, msg []byte) ([]*plecto.Peer, error) {
	for len(peers) > 0 {
		wait, err := ch.Writable(peers) // taken before TrySend, so a change in between is not missed
		if err != nil {
			return peers, err
		}
		st, sendErr := ch.TrySend(ctx, peers, msg) // a context error mid-pass still returns who was reached
		if st == nil && sendErr != nil {
			return peers, sendErr // refused before anything was sent
		}
		var pending []*plecto.Peer
		var failed error
		for i, s := range st {
			switch s {
			case plecto.SendAccepted:
			case plecto.SendWouldBlock, plecto.SendCanceled:
				pending = append(pending, peers[i])
			default:
				failed = errors.Join(failed, fmt.Errorf("peer generation %d: %v", peers[i].Generation(), s))
			}
		}
		if peers = pending; failed != nil || sendErr != nil || len(peers) == 0 {
			return peers, errors.Join(failed, sendErr)
		}
		if err := wait(ctx); err != nil { // a wake is advice, not admission: loop and try again
			return peers, err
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
		p, err := attach(wctx, ln, node, name, hold, got)
		if err != nil {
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
	if left, err := send(ctx, preview, peers, msg); err != nil || len(left) > 0 { // everyone has room for one
		return nil, fmt.Errorf("first preview: %d peers unreached, %v", len(left), err)
	}
	count(3)
	rctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	refused, err := send(rctx, preview, peers, msg) // the stalled worker cannot take a second one
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		return nil, fmt.Errorf("second preview: %v", err) // giving up at the deadline is the expected end
	}
	for _, p := range refused {
		rep.Refused = append(rep.Refused, names[p.Generation()])
	}
	count(2)

	// Control still flows to every worker, including the stalled one, and replies come back out of order.
	for id := 1; id <= 3; id++ {
		if left, err := send(ctx, node.Channel("control"), peers, []byte(strconv.Itoa(id))); err != nil || len(left) > 0 {
			return nil, fmt.Errorf("control %d: %d peers unreached, %v", id, len(left), err)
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
	if refused, err = send(ctx, preview, refused, msg); err != nil || len(refused) > 0 {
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
