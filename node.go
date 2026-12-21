package plecto

import (
	"context"
	"net"
	"sync"
)

// nodeQueue is how many received messages a Node holds per channel before its forwarders wait.
const nodeQueue = 4

// Node owns the connections to many peers that share one channel manifest. The caller establishes
// and authorizes each stream and passes it to Attach.
type Node struct {
	cfg    Config
	names  []string
	queues map[string]chan *Delivery

	mu      sync.Mutex
	peers   []*Peer // ready peers in attach order
	nextGen uint64
	closed  chan struct{}
	wg      sync.WaitGroup
}

// Peer is one live connection of a Node. A new Attach always makes a new Peer with a new
// generation, even for the same remote endpoint, and a Peer is never reused after it is lost.
type Peer struct {
	gen  uint64
	conn *Conn
}

// NewNode checks cfg once; every attached connection then uses it. Do not call Receive on the
// channels of a Peer: the Node receives on them and hands messages out through Node.Channel.
func NewNode(cfg Config) (*Node, error) {
	_, chans, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	n := &Node{cfg: cfg, queues: make(map[string]chan *Delivery), closed: make(chan struct{})}
	for _, c := range chans {
		n.names = append(n.names, c.Name)
		n.queues[c.Name] = make(chan *Delivery, nodeQueue)
	}
	return n, nil
}

// Attach negotiates over nc, which the caller has already connected and authorized, and returns
// the new Peer once it is ready. It takes ownership of nc.
func (n *Node) Attach(ctx context.Context, nc net.Conn) (*Peer, error) {
	select {
	case <-n.closed:
		return nil, ErrClosed
	default:
	}
	conn, err := NewConn(ctx, nc, n.cfg)
	if err != nil {
		return nil, err
	}
	n.mu.Lock()
	select {
	case <-n.closed:
		n.mu.Unlock()
		_ = conn.Close()
		return nil, ErrClosed
	default:
	}
	n.nextGen++
	p := &Peer{gen: n.nextGen, conn: conn}
	n.peers = append(n.peers, p)
	n.wg.Add(len(n.names) + 1)
	n.mu.Unlock()
	go n.forgetWhenLost(p)
	for _, name := range n.names {
		go n.forward(p, name)
	}
	return p, nil
}

// forward moves each message the peer receives on one channel to the Node's queue.
func (n *Node) forward(p *Peer, name string) {
	defer n.wg.Done()
	ch, q := p.conn.Channel(name), n.queues[name]
	for {
		d, err := ch.Receive(context.Background()) // ends when the peer's connection ends
		if err != nil {
			return
		}
		d.peer = p
		select {
		case q <- d: // a lost peer's messages stay deliverable until released
		case <-n.closed:
			d.Release()
			return
		}
	}
}

func (n *Node) forgetWhenLost(p *Peer) {
	defer n.wg.Done()
	<-p.conn.closed
	n.mu.Lock()
	for i, x := range n.peers {
		if x == p {
			n.peers = append(n.peers[:i:i], n.peers[i+1:]...)
			break
		}
	}
	n.mu.Unlock()
}

// Peers returns a snapshot of the peers that are ready now. Later changes do not alter it.
func (n *Node) Peers() []*Peer {
	n.mu.Lock()
	defer n.mu.Unlock()
	var ready []*Peer
	for _, p := range n.peers { // a lost peer may not be forgotten yet
		select {
		case <-p.conn.closed:
		default:
			ready = append(ready, p)
		}
	}
	return ready
}

// NodeChannel receives the messages of one channel from all peers.
type NodeChannel struct {
	q      chan *Delivery
	closed <-chan struct{}
}

// Channel returns the named channel, or nil if the manifest did not declare it.
func (n *Node) Channel(name string) *NodeChannel {
	if q, ok := n.queues[name]; ok {
		return &NodeChannel{q: q, closed: n.closed}
	}
	return nil
}

// Receive returns the next message from any peer. Delivery.Peer names the sender, and the message
// stays valid until Release even if that peer is lost. Concurrent receivers divide the messages.
// Unreleased messages hold their sender's channel, as with Channel.Receive. After Close it returns
// ErrClosed.
func (c *NodeChannel) Receive(ctx context.Context) (*Delivery, error) {
	select {
	case d := <-c.q:
		return d, nil
	case <-c.closed:
		return nil, ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Close closes every peer, ends all Receive calls with ErrClosed and releases queued messages.
// It is safe to call more than once.
func (n *Node) Close() error {
	n.mu.Lock()
	select {
	case <-n.closed:
	default:
		close(n.closed)
	}
	peers := append([]*Peer(nil), n.peers...)
	n.mu.Unlock()
	for _, p := range peers {
		_ = p.conn.Close()
	}
	n.wg.Wait()
	for _, q := range n.queues {
		for {
			select {
			case d := <-q:
				d.Release()
				continue
			default:
			}
			break
		}
	}
	return nil
}

// Channel returns the peer's channel for sending, or nil if the manifest did not declare it.
func (p *Peer) Channel(name string) *Channel { return p.conn.Channel(name) }

// Generation numbers the peer within its Node, increasing with each Attach.
func (p *Peer) Generation() uint64 { return p.gen }

// Done is closed when the peer is lost or closed.
func (p *Peer) Done() <-chan struct{} { return p.conn.closed }

// Close closes the connection to the peer. It is safe to call more than once.
func (p *Peer) Close() error { return p.conn.Close() }
