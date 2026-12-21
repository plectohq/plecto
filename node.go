package plecto

import (
	"context"
	"errors"
	"net"
	"sync"
)

// nodeQueue is how many received messages a Node holds per channel before its forwarders wait.
const nodeQueue = 4

// maxNodeInboundBytes caps the receive payload a Node reserves across all its peers, counting
// peers that are still negotiating. A peer reserves the sum of its channels' WindowBytes, which
// bounds everything it can hold: messages being assembled, queued in the Node and handed out but
// not released. This limit covers inbound payload only and is not a total-memory bound. Not
// counted: per-message metadata (at most 32 messages per peer), goroutine stacks, and outbound
// copies, which follow each peer's configured SendBufferBytes (default 8 MiB, at most 64 MiB, so up
// to MaxPeers times that). MaxPeers bounds the number of peers.
var maxNodeInboundBytes uint64 = 256 << 20

// ErrTooManyPeers reports that Attach would exceed MaxPeers or the Node's inbound byte limit.
var ErrTooManyPeers = errors.New("plecto: too many peers")

// Node owns the connections to many peers that share one channel manifest. The caller establishes
// and authorizes each stream and passes it to Attach.
type Node struct {
	cfg      Config
	names    []string
	queues   map[string]chan *Delivery
	maxPeers int
	perPeer  uint64 // inbound payload bytes one peer reserves
	ctx      context.Context
	cancel   context.CancelFunc

	mu       sync.Mutex
	peers    []*Peer // ready peers in attach order
	slots    int     // peers plus attaches in progress
	reserved uint64  // perPeer times slots
	nextGen  uint64
	closed   chan struct{}
	wg       sync.WaitGroup // forwarders and attaches in progress
}

// Peer is one live connection of a Node. A new Attach always makes a new Peer with a new
// generation, even for the same remote endpoint, and a Peer is never reused after it is lost.
type Peer struct {
	gen  uint64
	conn *Conn
	n    *Node
	// guarded by n.mu: the peer's slot and reservation return once it is lost and hold is zero
	hold  int // forwarders still running plus deliveries not yet released
	lost  bool
	freed bool
}

// unhold drops one hold on p and returns its slot and reservation if that was the last one after loss.
func (n *Node) unhold(p *Peer, delta int) {
	n.mu.Lock()
	p.hold += delta
	n.maybeFree(p)
	n.mu.Unlock()
}

// maybeFree returns the slot and reserved bytes of a lost peer, exactly once, when nothing from it
// is queued, held or being forwarded any more. Callers hold n.mu.
func (n *Node) maybeFree(p *Peer) {
	if p.lost && p.hold == 0 && !p.freed {
		p.freed = true
		n.slots--
		n.reserved -= n.perPeer
	}
}

// NewNode checks cfg once; every attached connection then uses it. Do not call Receive on the
// channels of a Peer: the Node receives on them and hands messages out through Node.Channel.
func NewNode(cfg Config) (*Node, error) {
	_, chans, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	n := &Node{cfg: cfg, maxPeers: cfg.MaxPeers, queues: make(map[string]chan *Delivery), closed: make(chan struct{})}
	if n.maxPeers == 0 {
		n.maxPeers = 32
	}
	if n.maxPeers < 0 || n.maxPeers > 1024 {
		return nil, errors.New("plecto: MaxPeers must be 1 to 1024")
	}
	for _, c := range chans {
		n.names = append(n.names, c.Name)
		n.queues[c.Name] = make(chan *Delivery, nodeQueue)
		n.perPeer += uint64(c.WindowBytes)
	}
	if n.perPeer > maxNodeInboundBytes {
		return nil, errors.New("plecto: one peer's receive windows exceed the Node's inbound limit")
	}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	return n, nil
}

// A lost peer keeps its slot and reservation until every delivery received from it has been
// released, so a caller that holds deliveries can delay the admission of new peers.
//
// Attach negotiates over nc, which the caller has already connected and authorized, and returns
// the new Peer once it is ready. It takes ownership of nc and closes it on every error. It fails
// with ErrTooManyPeers, before touching nc's stream, when MaxPeers or the inbound byte limit would
// be exceeded. Close cancels an Attach that is still negotiating and waits for it to return.
func (n *Node) Attach(ctx context.Context, nc net.Conn) (*Peer, error) {
	if nc == nil {
		return nil, errors.New("plecto: nil net.Conn")
	}
	n.mu.Lock()
	var err error
	select {
	case <-n.closed:
		err = ErrClosed
	default:
		if n.slots >= n.maxPeers || n.reserved+n.perPeer > maxNodeInboundBytes {
			err = ErrTooManyPeers
		}
	}
	if err != nil {
		n.mu.Unlock()
		_ = nc.Close()
		return nil, err
	}
	n.slots++
	n.reserved += n.perPeer
	n.wg.Add(1)
	n.mu.Unlock()
	defer n.wg.Done()

	actx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(n.ctx, cancel)()
	conn, err := NewConn(actx, nc, n.cfg) // closes nc on error
	n.mu.Lock()
	if err == nil {
		select {
		case <-n.closed:
			err = ErrClosed
		default:
		}
	}
	if err != nil {
		n.slots--
		n.reserved -= n.perPeer
		n.mu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
		return nil, err
	}
	n.nextGen++
	p := &Peer{gen: n.nextGen, conn: conn, n: n, hold: len(n.names)}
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
	defer n.unhold(p, -1) // the forwarder's own hold
	ch, q := p.conn.Channel(name), n.queues[name]
	for {
		d, err := ch.Receive(context.Background()) // ends when the peer's connection ends
		if err != nil {
			return
		}
		d.peer = p
		n.unhold(p, 1) // released by Delivery.Release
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
	p.lost = true
	n.maybeFree(p)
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
	n.cancel()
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
