// Command subscribe shows selective fan-out over loopback TCP using only Plecto's public API.
//
// Workers tell a hub which topics they want with small envelopes on the control channel (docs/envelopes.md).
// The hub keeps topic membership itself. Plecto knows nothing of topics: the hub snapshots a topic's live
// subscribers and sends one message to exactly those peers, retrying only the ones that were refused.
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
	"sync"
	"time"

	"github.com/plectohq/plecto"
)

// config is shared by both sides. Events get a window of one message so a slow subscriber is felt.
func config() plecto.Config {
	return plecto.Config{Channel: "control",
		Channels: []plecto.ChannelConfig{{Name: "events", WindowBytes: 1 << 20, WindowMessages: 1}}}
}

// Hub owns topic membership. Membership is by peer generation, so a lost peer's entry can never match a new one.
type Hub struct {
	node    *plecto.Node
	mu      sync.Mutex
	subs    map[string]map[uint64]bool
	watched map[uint64]bool // peers whose loss is being waited for
	ackWait time.Duration
	stopped chan struct{} // closed when serve ends; err says why
	err     error
}

// newHub starts a hub. A peer that cannot take an acknowledgment within ackWait is closed.
func newHub(ctx context.Context, ackWait time.Duration) (*Hub, error) {
	node, err := plecto.NewNode(config())
	if err != nil {
		return nil, err
	}
	h := &Hub{node: node, subs: map[string]map[uint64]bool{}, watched: map[uint64]bool{}, ackWait: ackWait, stopped: make(chan struct{})}
	go h.serve(ctx)
	return h, nil
}

// serve applies subscribe and unsubscribe envelopes and answers each with ["ok", topic] or ["err", reason].
func (h *Hub) serve(ctx context.Context) {
	ctl := h.node.Channel("control")
	defer close(h.stopped)
	for {
		d, err := ctl.Receive(ctx)
		if err != nil {
			h.err = err // read after stopped closes
			return
		}
		p, parts := d.Peer(), d.Parts()
		reply := []string{"err", "want [sub|unsub, topic]"}
		if len(parts) == 2 && (string(parts[0]) == "sub" || string(parts[0]) == "unsub") {
			topic := string(parts[1])
			h.mu.Lock()
			if string(parts[0]) == "sub" {
				if h.subs[topic] == nil {
					h.subs[topic] = map[uint64]bool{}
				}
				h.subs[topic][p.Generation()] = true
				if !h.watched[p.Generation()] {
					h.watched[p.Generation()] = true
					go h.forget(ctx, p)
				}
			} else {
				delete(h.subs[topic], p.Generation())
				if len(h.subs[topic]) == 0 {
					delete(h.subs, topic)
				}
			}
			h.mu.Unlock()
			reply = []string{"ok", topic}
		}
		d.Release()
		// A peer that cannot take its ack must not stall the hub, and must not be left half subscribed with no
		// way to know it: the hub closes it, which also ends its membership.
		ack, cancel := context.WithTimeout(ctx, h.ackWait)
		if left, err := send(ack, ctl, []*plecto.Peer{p}, []byte(reply[0]), []byte(reply[1])); err != nil || len(left) > 0 {
			_ = p.Close()
		}
		cancel()
	}
}

// forget removes a peer from every topic as soon as its connection ends, with no publish needed.
func (h *Hub) forget(ctx context.Context, p *plecto.Peer) {
	select {
	case <-p.Done():
	case <-ctx.Done():
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.watched, p.Generation())
	for topic, set := range h.subs {
		delete(set, p.Generation())
		if len(set) == 0 {
			delete(h.subs, topic)
		}
	}
}

// Publish sends body to the live subscribers of topic. It returns the subscribers that did not get it.
// The subscribers are fixed when Publish starts, so an event already being sent may still reach a worker whose
// unsubscribe was acknowledged a moment before. Events published after the acknowledgment never do.
func (h *Hub) Publish(ctx context.Context, topic string, body []byte) ([]*plecto.Peer, error) {
	select {
	case <-h.stopped:
		return nil, fmt.Errorf("hub stopped: %w", h.err)
	default:
	}
	return send(ctx, h.node.Channel("events"), h.subscribers(topic), []byte(topic), body)
}

// subscribers snapshots the live subscribers of topic. A lost peer is skipped here and removed by forget.
func (h *Hub) subscribers(topic string) []*plecto.Peer {
	live := map[uint64]*plecto.Peer{}
	for _, p := range h.node.Peers() {
		live[p.Generation()] = p
	}
	var to []*plecto.Peer
	h.mu.Lock()
	for gen := range h.subs[topic] {
		if p, ok := live[gen]; ok {
			to = append(to, p)
		}
	}
	h.mu.Unlock()
	return to
}

// send sends one message to peers on a channel. Peers refused with SendWouldBlock are retried, and only they,
// whenever Writable says room may have appeared. It stops when ctx ends and returns the peers that did not get the
// message, so a retry never repeats an accepted send. A peer that cannot be sent to at all is reported in the error.
func send(ctx context.Context, ch *plecto.NodeChannel, peers []*plecto.Peer, parts ...[]byte) ([]*plecto.Peer, error) {
	for len(peers) > 0 {
		wait, err := ch.Writable(peers) // taken before TrySend, so a change in between is not missed
		if err != nil {
			return peers, err
		}
		st, sendErr := ch.TrySend(ctx, peers, parts...)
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

// drain returns the events that reach w until none arrives for 200 ms. Only that idle deadline ends it quietly:
// an ended ctx, or any other receive error, is returned.
func drain(ctx context.Context, w *client) ([]string, error) {
	var events []string
	for {
		idle, stop := context.WithTimeout(ctx, 200*time.Millisecond)
		topic, body, d, err := w.next(idle)
		stop()
		if err == nil {
			d.Release() // the strings are copies; release before any return below
		}
		if err := ctx.Err(); err != nil {
			return nil, err // the parent's deadline looks like an idle timeout from here
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return events, nil
		} else if err != nil {
			return nil, err
		}
		events = append(events, topic+": "+body)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	got, err := run(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	for _, name := range []string{"a", "b", "c"} {
		fmt.Printf("%s received: %q\n", name, got[name])
	}
}

// run attaches workers a (news), b (news and sports) and c (nothing), publishes both topics, and reports what
// each worker received.
func run(ctx context.Context) (map[string][]string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	defer ln.Close()
	hub, err := newHub(ctx, 2*time.Second)
	if err != nil {
		return nil, err
	}
	defer hub.node.Close()
	topics := map[string][]string{"a": {"news"}, "b": {"news", "sports"}, "c": nil}
	workers := map[string]*client{}
	for _, name := range []string{"a", "b", "c"} {
		_, w, err := attach(ctx, ln, hub.node)
		if err != nil {
			return nil, err
		}
		workers[name] = w
		for _, topic := range topics[name] {
			if err := w.request(ctx, "sub", topic); err != nil {
				return nil, err
			}
		}
	}
	got := map[string][]string{}
	for _, topic := range []string{"news", "sports"} { // each worker takes one event at a time: drain before the next
		if left, err := hub.Publish(ctx, topic, []byte("hello "+topic)); err != nil || len(left) > 0 {
			return nil, fmt.Errorf("publish %s: %d peers unreached, %v", topic, len(left), err)
		}
		for name, w := range workers {
			events, err := drain(ctx, w)
			if err != nil {
				return nil, fmt.Errorf("worker %s: %w", name, err)
			}
			if len(events) > 0 {
				got[name] = append(got[name], events...)
			}
		}
	}
	return got, nil
}
