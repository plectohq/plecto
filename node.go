package plecto

import (
	"context"
	"errors"
	"net"
	"reflect"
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

// maxNodePinnedBytes caps what NodeChannel.TrySend keeps alive in message copies: each shared copy
// counts once, as its bytes plus payloadOverhead for the copy's own object and part lengths.
// A send that would exceed it gets SendWouldBlock without being copied. maxNodePinnedRefs
// separately caps the references to copies that are outstanding (one per accepted recipient, plus
// the caller's while it is handing the message out), and stands for the per-recipient request
// metadata at up to 1 KiB each (the same figure each peer's own send budget charges per send), so
// at most 64 MiB. Per-peer send budgets still charge every recipient the full size. These two
// limits are not a total-process-memory limit: they leave out the Go runtime, goroutine stacks,
// the 8 MiB-or-more send buffers of peers that use Send, inbound data and the application itself.
var (
	maxNodePinnedBytes int64 = 256 << 20
	maxNodePinnedRefs  int64 = 1 << 16
)

// ErrForeignPeer reports a nil Peer, or one that belongs to another Node, in a recipient set.
var ErrForeignPeer = errors.New("plecto: peer does not belong to this Node")

// ErrTooManyPeers reports that Attach would exceed MaxPeers or the Node's inbound byte limit.
var ErrTooManyPeers = errors.New("plecto: too many peers")

// Node owns the connections to many peers that share one channel manifest. The caller establishes
// and authorizes each stream and passes it to Attach.
type Node struct {
	cfg      Config
	names    []string
	queues   map[string]chan *Delivery
	maxPeers int
	maxSend  uint32 // largest message TrySend accepts
	pin      *pinBudget
	onFree   func() // test hook: called when a payload built by NodeChannel.TrySend is freed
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
	acct *peerAcct // shared by copies of the Peer value
}

// peerAcct is guarded by Node.mu: the peer's slot and reservation return once it is lost and hold is zero.
type peerAcct struct {
	hold  int // forwarders still running plus deliveries not yet released
	lost  bool
	freed bool
}

// unhold drops one hold on p and returns its slot and reservation if that was the last one after loss.
func (n *Node) unhold(p *Peer, delta int) {
	n.mu.Lock()
	p.acct.hold += delta
	n.maybeFree(p)
	n.mu.Unlock()
}

// maybeFree returns the slot and reserved bytes of a lost peer, exactly once, when nothing from it
// is queued, held or being forwarded any more. Callers hold n.mu.
func (n *Node) maybeFree(p *Peer) {
	if p.acct.lost && p.acct.hold == 0 && !p.acct.freed {
		p.acct.freed = true
		n.slots--
		n.reserved -= n.perPeer
	}
}

// NewNode checks cfg once; every attached connection then uses it. Do not call Receive on the
// channels of a Peer: the Node receives on them and hands messages out through Node.Channel.
func NewNode(cfg Config) (*Node, error) {
	full, chans, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	n := &Node{cfg: cfg, maxSend: full.MaxSendMessageBytes, maxPeers: cfg.MaxPeers, queues: make(map[string]chan *Delivery), closed: make(chan struct{})}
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
	n.pin = &pinBudget{bytes: gauge{limit: maxNodePinnedBytes}, refs: gauge{limit: maxNodePinnedRefs}}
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
	p := &Peer{gen: n.nextGen, conn: conn, n: n, acct: &peerAcct{hold: len(n.names)}}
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
	p.acct.lost = true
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
	n      *Node
	name   string
	q      chan *Delivery
	closed <-chan struct{}
}

// Channel returns the named channel, or nil if the manifest did not declare it.
func (n *Node) Channel(name string) *NodeChannel {
	if q, ok := n.queues[name]; ok {
		return &NodeChannel{n: n, name: name, q: q, closed: n.closed}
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

// TrySend makes one nonblocking attempt to send one message to each peer in to. It returns one
// SendStatus per distinct peer, in the order of first appearance, with the meaning given for
// Channel.TrySend; a refusal for one peer never undoes an acceptance for another, and a peer that
// was lost since the caller took its snapshot gets SendUnavailable. Before anything is sent it
// returns ErrForeignPeer for a nil peer or one from another Node (copies of one Peer value are
// the same peer), ErrTooManyPeers when to is
// longer than the Node's MaxPeers, and an error for a message that is not 1 to 64 parts or a
// context that has ended; an empty to succeeds and sends nothing. If the context ends part way,
// TrySend returns the error with a full vector: earlier peers keep their outcomes and the rest
// are SendCanceled, as is the peer being handled if its connection had not yet admitted the message. A message over the send limit
// gets SendTooLarge for every peer. The message is copied once, on the first peer that has room,
// and every accepting peer holds a reference to that one immutable copy until its own send
// completes, so memory is one copy, while each peer's send budget is charged the full size.
// The work is at most len(to) nonblocking attempts and no goroutines.
func (c *NodeChannel) TrySend(ctx context.Context, to []*Peer, parts ...[]byte) ([]SendStatus, error) {
	n := c.n
	if len(to) > n.maxPeers {
		return nil, ErrTooManyPeers
	}
	seen := make(map[*Conn]bool, len(to)) // a peer generation is its connection, so copies of a Peer value match
	uniq := make([]*Peer, 0, len(to))
	for _, p := range to {
		if p == nil || p.n != n || p.conn == nil {
			return nil, ErrForeignPeer
		}
		if !seen[p.conn] {
			seen[p.conn] = true
			uniq = append(uniq, p)
		}
	}
	total, err := sendSize(parts, n.maxSend)
	tooLarge := errors.Is(err, ErrMessageTooLarge)
	if err != nil && !tooLarge {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]SendStatus, 0, len(uniq))
	src := &payloadSrc{parts: parts, total: total, pin: n.pin, onFree: n.onFree}
	defer src.release()
	for i, p := range uniq {
		st := SendTooLarge
		if !tooLarge {
			if st, err = p.conn.Channel(c.name).trySend(ctx, src); err != nil {
				// The context ended part way: earlier peers keep their outcomes; this peer and the rest queued nothing.
				for range uniq[i:] {
					out = append(out, SendCanceled)
				}
				return out, err
			}
		}
		out = append(out, st)
	}
	return out, nil
}

// Writable returns a function that waits until a send to some peer in to may have become possible,
// without polling. Readiness is advisory: when the function returns nil, call TrySend again, which
// may still refuse. Retry with only the peers whose status was SendWouldBlock, so peers that
// accepted the message are not sent it twice. The function wakes for a change on any listed peer's
// connection (a finished write, a dropped queued send, a refused TrySend once its owner is free),
// for the Node's shared copy and reference limits freeing room after a refusal, and when a peer
// is lost, so the retry reports SendUnavailable. It returns ctx.Err() if the context ends first and
// nil at once for an empty to. Call Writable before the TrySend whose WouldBlock you want to wait
// out; a change after that call is never missed. After it returns, a later call waits for a change
// after that return, so call it again after each retry. The wait is one select over at most
// 2*MaxPeers+2 channels and no goroutines, and a Conn keeps one notification channel however many
// callers wait. Peers are validated as in TrySend (ErrForeignPeer, ErrTooManyPeers).
func (c *NodeChannel) Writable(to []*Peer) (func(ctx context.Context) error, error) {
	if len(to) > c.n.maxPeers {
		return nil, ErrTooManyPeers
	}
	for _, p := range to {
		if p == nil || p.n != c.n || p.conn == nil {
			return nil, ErrForeignPeer
		}
	}
	var mu sync.Mutex // guards cases: the Node's pin notice, then each peer's notice and closed channel
	cases := make([]reflect.SelectCase, 2+2*len(to))
	arm := func() { // call with mu held; a source that has not changed keeps its channel
		cases[1] = recvCase(c.n.pin.rdy.ready())
		for i, p := range to {
			cases[2+2*i], cases[3+2*i] = recvCase(p.conn.readiness()), recvCase(p.conn.closed)
		}
	}
	arm()
	return func(ctx context.Context) error {
		if err := ctx.Err(); err != nil || len(to) == 0 {
			return err
		}
		mu.Lock()
		cs := append([]reflect.SelectCase{recvCase(ctx.Done())}, cases[1:]...)
		mu.Unlock()
		i, _, _ := reflect.Select(cs)
		println("WOKE", i)
		if i == 0 {
			return ctx.Err()
		}
		mu.Lock() // re-arm now, so a change between this wake and the next call is kept
		arm()
		mu.Unlock()
		return nil
	}, nil
}

func recvCase[T any](ch <-chan T) reflect.SelectCase {
	return reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ch)}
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
