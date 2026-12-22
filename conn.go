// Package plecto sends and receives multipart messages with one peer over a
// byte stream that the caller has already established and authorized.
//
// A Conn drives one channel on one net.Conn. Both peers must configure the
// same channel name. Plecto's wire format has no authentication, so the caller
// owns dialing, TLS and peer authorization. The package is experimental.
package plecto

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrClosed reports use of a Conn after Close or after the peer closed it cleanly.
	ErrClosed = errors.New("plecto: connection closed")
	// ErrTruncated reports that the stream ended inside a frame, message or negotiation.
	ErrTruncated = errors.New("plecto: stream truncated")
	// ErrProtocol reports that the peer violated the wire protocol.
	ErrProtocol = errors.New("plecto: protocol violation")
	// ErrTimeout reports that the peer missed a negotiation or message assembly deadline.
	ErrTimeout = errors.New("plecto: peer timed out")
	// ErrOverloaded reports that too many sends are already waiting for send budget on the channel
	// (64 per channel). The caller should back off or retry later; nothing was queued.
	ErrOverloaded = errors.New("plecto: too many sends waiting on this channel")
	// ErrMessageTooLarge reports a message the peer's declared limits can never accept.
	ErrMessageTooLarge = errors.New("plecto: message exceeds a peer limit")
)

// Config declares the channels a Conn carries and the receive windows this side grants
// the peer. Channel and the window fields below describe the primary channel, which
// Conn.Send and Conn.Receive use. Channels adds more, reached with Conn.Channel. Zero
// fields take the documented defaults.
type Config struct {
	// Channel is the case-sensitive channel name, 1 to 128 bytes of ASCII letters,
	// digits, period, underscore, slash or hyphen. The peer must use the same name.
	Channel string
	// WindowBytes is the payload bytes the peer may have outstanding. Default 1 MiB, at most 64 MiB.
	WindowBytes uint32
	// WindowMessages is the messages the peer may have outstanding. Default 8, at most 32:
	// the host pins every in-flight buffer in one of 32 receive slots.
	WindowMessages uint32
	// MaxMessageBytes is the largest message this side accepts. Default WindowBytes, at most 16 MiB.
	MaxMessageBytes uint32
	// SendBufferBytes bounds the bytes of outbound message copies the Conn holds at once, from the
	// moment Send copies a message until the connection has finished with the copy. Senders wait,
	// holding no copy, until their message fits. Default 8 MiB, at most 64 MiB.
	SendBufferBytes uint32
	// MaxSendMessageBytes is the largest message Send accepts; a larger one fails with
	// ErrMessageTooLarge before any wait. Default 1 MiB, at most 16 MiB. The peer's own limit
	// can be lower.
	MaxSendMessageBytes uint32
	// SendReserveBytes is the part of SendBufferBytes kept for the primary channel alone, so that
	// other channels' blocked senders cannot stop it from sending one message. Every message is
	// charged its size plus 1 KiB for its bookkeeping, so empty messages count too and the number
	// of waiting sends stays bounded. The default is MaxSendMessageBytes plus 1 KiB, which is also
	// the minimum. The reserves of all channels must add up to at most
	// SendBufferBytes, which limits how many channels a Conn can declare; raise SendBufferBytes
	// or lower the reserves to add more.
	SendReserveBytes uint32
	// Channels declares further channels on the same connection. Names must differ from each
	// other and from Channel. All channels share one budget: their WindowMessages must sum to
	// at most 32. A channel that may be held for a long time should use a window of one message,
	// because a second queued message would block frames behind it in the byte stream.
	Channels []ChannelConfig
	// MaxPeers is the most peers a Node holds at once, counting attaches in progress. Only NewNode
	// uses it. Default 32, at most 1024.
	MaxPeers int
	// NegotiationTimeout bounds the handshake. Default 10 seconds, at most one hour.
	NegotiationTimeout time.Duration
	// AssemblyTimeout bounds receipt of one message, first frame to last. Default 10 seconds, at most one hour.
	AssemblyTimeout time.Duration
}

// ChannelConfig declares one additional channel. Its fields mean what the same-named
// Config fields mean for the primary channel.
type ChannelConfig struct {
	Name            string
	WindowBytes     uint32
	WindowMessages  uint32
	MaxMessageBytes uint32
	// SendReserveBytes is this channel's share of Config.SendBufferBytes. See Config.SendReserveBytes.
	SendReserveBytes uint32
}

// Conn is a Plecto connection that carries one or more channels. Its methods are safe for concurrent use.
// Close must be called to stop its goroutines, including after the peer closes.
type Conn struct {
	cfg        Config
	nc         net.Conn
	cmds       chan command
	done       chan struct{} // owner goroutine exited
	closed     chan struct{} // transport settled; err is valid after this closes
	ready      chan struct{} // negotiation finished
	sendBudget *budget
	chans      []*Channel  // chans[0] is the primary channel; chans[i].id is i+1
	local      atomic.Bool // Close was called
	closeOnce  sync.Once
	wake       chan struct{} // tells the owner that releases are waiting
	relMu      sync.Mutex
	relOps     []uint32 // delivery operations waiting for the owner to release them
	rdy        notifier // fires when the owner next sees a change that can affect admission
	err        error    // why the transport closed

	owner // state touched only by the owner goroutine
}

// NewConn negotiates with the peer over nc and returns once both sides are ready or ctx ends.
// The Conn takes ownership of nc. If NewConn fails it has closed nc, except when nc is nil.
func NewConn(ctx context.Context, nc net.Conn, cfg Config) (*Conn, error) {
	if nc == nil {
		return nil, errors.New("plecto: nil net.Conn")
	}
	cfg, specs, err := cfg.withDefaults()
	if err != nil {
		_ = nc.Close()
		return nil, err
	}
	c := &Conn{
		cfg: cfg, nc: nc,
		cmds: make(chan command), done: make(chan struct{}), closed: make(chan struct{}),
		ready: make(chan struct{}), wake: make(chan struct{}, 1),
	}
	reserves := make([]uint64, len(specs))
	for i, spec := range specs {
		reserves[i] = uint64(spec.SendReserveBytes)
		c.chans = append(c.chans, &Channel{c: c, cfg: spec, id: uint32(i + 1),
			deliveries: make(chan *Delivery, spec.WindowMessages)})
	}
	c.sendBudget = newBudget(uint64(cfg.SendBufferBytes), reserves)
	if err := c.initOwner(); err != nil {
		_ = nc.Close()
		return nil, err
	}
	go c.run()
	go c.readLoop()
	go c.writeLoop()
	select {
	case <-c.ready:
		return c, nil
	case <-c.closed:
		err = c.err
	case <-ctx.Done():
		err = ctx.Err()
	}
	_ = c.Close()
	return nil, fmt.Errorf("plecto: negotiation failed: %w", err)
}

// Channel is one named message flow on a Conn. Channels share the connection but have
// separate queues, so a message held on one does not stop sends on another.
type Channel struct {
	c          *Conn
	cfg        ChannelConfig
	id         uint32
	deliveries chan *Delivery
	parked     []*sendReq // owner goroutine only: sends waiting for credit or queue room
	tried      bool       // owner goroutine only: the head was refused during this pump
	spent      credit     // owner goroutine only: receive window in use, as the core counts it
}

// Channel returns the channel with the given name, or nil if the Conn did not declare it.
func (c *Conn) Channel(name string) *Channel {
	for _, ch := range c.chans {
		if ch.cfg.Name == name {
			return ch
		}
	}
	return nil
}

// Send sends on the primary channel. See Channel.Send.
func (c *Conn) Send(ctx context.Context, parts ...[]byte) error {
	return c.chans[0].Send(ctx, parts...)
}

// TrySend sends on the primary channel without waiting. See Channel.TrySend.
func (c *Conn) TrySend(ctx context.Context, parts ...[]byte) (SendStatus, error) {
	return c.chans[0].TrySend(ctx, parts...)
}

// Receive receives on the primary channel. See Channel.Receive.
func (c *Conn) Receive(ctx context.Context) (*Delivery, error) { return c.chans[0].Receive(ctx) }

// Send queues one message on the channel made of parts and returns when its bytes have been written to
// the connection. That is local completion; it does not mean the peer received the message.
// Send copies parts, so the caller may reuse them at once. A message needs 1 to 64 parts.
// Empty parts are kept.
//
// When the peer has not returned enough credit, Send waits for it. If ctx ends before the
// message is accepted, Send returns ctx's error and nothing is sent. Accepted bytes cannot
// be retracted, so if ctx ends afterwards Send still returns ctx's error and the message is
// still written.
//
// Send waits for send budget when the connection already holds as many outbound copies as its
// budget allows. At most 64 callers wait per channel; beyond that Send returns ErrOverloaded at
// once. The budget bounds what the library stores for waiting callers, not the goroutines the
// callers themselves create.
func (ch *Channel) Send(ctx context.Context, parts ...[]byte) error {
	c := ch.c
	total, err := sendSize(parts, c.cfg.MaxSendMessageBytes)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-c.closed:
		return c.sendErr()
	default:
	}
	// Wait for budget before allocating anything, so a blocked caller holds no request or copy.
	if err := c.sendBudget.acquire(ctx, c.closed, int(ch.id-1), total+sendOverhead); err != nil {
		if errors.Is(err, ErrClosed) {
			return c.sendErr()
		}
		return err
	}
	src := &payloadSrc{parts: parts, total: total}
	defer src.release()
	req := newSendReq(ctx, src.get(), int(ch.id-1))
	// The owner may not answer at once, so neither the post nor the wait may ignore ctx.
	select {
	case c.cmds <- command{kind: cmdSend, send: req, ch: ch}:
	case <-c.done:
		c.uncharge(req) // the owner never saw the request
		return c.sendErr()
	case <-ctx.Done():
		c.uncharge(req)
		return ctx.Err()
	}
	select {
	case err := <-req.reply:
		return err
	case <-ctx.Done():
		c.signal() // wake an idle owner so it drops the canceled request
		return ctx.Err()
	}
}

// SendStatus is the outcome of a TrySend.
type SendStatus int

const (
	// SendAccepted: the connection took a copy and will write it. Ownership of the message passes to
	// the connection at that point; the caller's slices are free in every case, because TrySend copies.
	// Accepted says nothing about remote delivery, and the message cannot be retracted.
	SendAccepted SendStatus = iota + 1
	// SendWouldBlock: nothing was queued because the channel has no room right now. The peer has
	// granted no credit, the outbound queue is full, the send budget is used up, or earlier sends
	// are already waiting on the channel (a TrySend never jumps the queue). Retrying later can succeed.
	SendWouldBlock
	// SendTooLarge: the message exceeds MaxSendMessageBytes or a limit the peer declared. Retrying
	// the same message will not succeed.
	SendTooLarge
	// SendNoChannel: the peer did not declare this channel.
	SendNoChannel
	// SendUnavailable: the connection is closed or closing.
	SendUnavailable
	// SendCanceled: the context ended before this peer admitted the message, either before
	// NodeChannel.TrySend reached the peer or while the peer's connection was deciding. Nothing was
	// queued for it, and an Accepted outcome for another peer is unaffected.
	SendCanceled
)

func (s SendStatus) String() string {
	switch s {
	case SendAccepted:
		return "accepted"
	case SendWouldBlock:
		return "would block"
	case SendTooLarge:
		return "too large"
	case SendNoChannel:
		return "no channel"
	case SendUnavailable:
		return "unavailable"
	case SendCanceled:
		return "canceled"
	}
	return "unknown"
}

// TrySend makes one nonblocking admission attempt and never waits for peer credit, queue room,
// send budget or the network. It hands the message to the connection's owner goroutine only if
// that goroutine is ready to take it at this instant; if it is busy, TrySend returns
// SendWouldBlock at once, so a busy but healthy connection can also answer SendWouldBlock and
// the caller should retry. Once the owner has the message it decides
// before doing any I/O, and the status is that decision: SendAccepted is returned only after the
// connection took ownership of its copy, and any other status means nothing was queued and
// nothing will be sent later. ctx is checked before the handoff only; canceling it afterwards
// does not undo an accepted message. The error is non-nil only when parts is not 1 to 64 parts,
// or ctx had already ended. Like Send, TrySend copies parts and the copy counts against the send
// budget; a refused call releases its copy before returning, so a refusal holds at most
// MaxSendMessageBytes plus the per-send overhead for the duration of the call, and none when the
// budget itself is full.
func (ch *Channel) TrySend(ctx context.Context, parts ...[]byte) (SendStatus, error) {
	total, err := sendSize(parts, ch.c.cfg.MaxSendMessageBytes)
	if errors.Is(err, ErrMessageTooLarge) {
		return SendTooLarge, nil
	}
	if err != nil {
		return 0, err
	}
	src := &payloadSrc{parts: parts, total: total}
	defer src.release()
	return ch.trySend(ctx, src)
}

// trySend is TrySend for a message whose payload src may share with other recipients' requests.
func (ch *Channel) trySend(ctx context.Context, src *payloadSrc) (SendStatus, error) {
	c := ch.c
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	select {
	case <-c.closed:
		return SendUnavailable, nil
	default:
	}
	if !c.sendBudget.tryAcquire(int(ch.id-1), src.total+sendOverhead) {
		return SendWouldBlock, nil
	}
	var req *sendReq
	if pl := src.get(); pl != nil {
		req = newSendReq(ctx, pl, int(ch.id-1))
	}
	if req == nil { // the recipients' shared copies or references already fill the pin budget
		c.sendBudget.release(int(ch.id-1), src.total+sendOverhead)
		return SendWouldBlock, nil
	}
	req.admitted = make(chan struct{})
	if st := c.refusal(); st == SendUnavailable {
		c.uncharge(req)
		return st, nil
	}
	select {
	case c.cmds <- command{kind: cmdSend, send: req, ch: ch}:
	default: // the owner is busy, or it has just exited: refuse, give the copy back
		c.uncharge(req)
		c.signal()              // when the owner is next free it tells waiters on readiness, so a retry is not missed
		return c.refusal(), nil // the connection may have ended since the check above
	}
	// The owner decides before it does any I/O, so this wait is short and always ends.
	select {
	case <-req.admitted:
		return SendAccepted, nil
	case err := <-req.reply:
		select {
		case <-req.admitted: // accepted, and then the connection failed
			return SendAccepted, nil
		default:
		}
		return tryStatus(err)
	}
}

// refusal is the status for a TrySend that could not be handed to the owner. markSettled closes
// c.closed before the owner exits and closes c.done, so either one means the connection is over.
func (c *Conn) refusal() SendStatus {
	select {
	case <-c.closed:
		return SendUnavailable
	case <-c.done:
		return SendUnavailable
	default:
		return SendWouldBlock
	}
}

func tryStatus(err error) (SendStatus, error) {
	switch {
	case errors.Is(err, errWouldBlock):
		return SendWouldBlock, nil
	case errors.Is(err, ErrMessageTooLarge):
		return SendTooLarge, nil
	case errors.Is(err, errNoChannel):
		return SendNoChannel, nil
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return 0, err
	}
	return SendUnavailable, nil
}

// Receive returns the next delivered message. The message holds peer credit until the
// caller calls Release. The connection reads no further frames, CREDIT included, while a
// delivery is unreleased, so callers must keep releasing. After the peer closes cleanly and queued messages are drained,
// Receive returns io.EOF. After Close it returns ErrClosed.
func (ch *Channel) Receive(ctx context.Context) (*Delivery, error) {
	select {
	case d := <-ch.deliveries:
		return d, nil
	default:
	}
	select {
	case d := <-ch.deliveries:
		return d, nil
	case <-ch.c.closed:
		select {
		case d := <-ch.deliveries:
			return d, nil
		default:
			return nil, ch.c.err
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Close closes the net.Conn, fails pending sends and stops the Conn's goroutines.
// Unreleased deliveries stay readable. Close is safe to call more than once.
func (c *Conn) Close() error {
	c.closeOnce.Do(func() {
		c.local.Store(true)
		_ = c.nc.Close() // also unblocks a pending read or write
		c.post(command{kind: cmdClose})
	})
	<-c.done
	return nil
}

// post hands a command to the owner goroutine. It reports false once the owner has exited.
func (c *Conn) post(cmd command) bool {
	select {
	case c.cmds <- cmd:
		return true
	case <-c.done:
		return false
	}
}

// readiness returns a channel that closes the next time the owner sees something that can change
// what it admits: an event, a canceled send it drops, or a wake-up after a refused TrySend. Take it
// before the TrySend whose refusal you may wait out, so a change in between is not missed.
func (c *Conn) readiness() <-chan struct{} { return c.rdy.ready() }

// notifier is one lazily created channel that fire closes and clears, however many callers hold it.
type notifier struct {
	mu sync.Mutex
	ch chan struct{}
}

func (n *notifier) ready() <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ch == nil {
		n.ch = make(chan struct{})
	}
	return n.ch
}

func (n *notifier) fire() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ch != nil {
		close(n.ch)
		n.ch = nil
	}
}

// signal wakes the owner without blocking. The channel holds one wake-up, so signals coalesce.
func (c *Conn) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Conn) sendErr() error {
	if c.err == nil || errors.Is(c.err, io.EOF) {
		return ErrClosed
	}
	return c.err
}

// Delivery is one received multipart message.
type Delivery struct {
	c     *Conn
	op    uint32
	parts [][]byte
	peer  *Peer // set for deliveries that came through a Node
	once  sync.Once
}

// Peer returns the peer that sent the message, or nil for a delivery received directly from a Conn.
func (d *Delivery) Peer() *Peer { return d.peer }

// Parts returns the message parts in order, with their original boundaries. The slices are
// valid until Release and must not be modified.
func (d *Delivery) Parts() [][]byte { return d.parts }

// Release returns the message's bytes and one message slot to the peer as credit. It is safe
// to call more than once. The caller must not use Parts afterwards.
func (d *Delivery) Release() {
	d.once.Do(func() {
		if d.peer != nil {
			defer d.peer.n.unhold(d.peer, -1)
		}
		d.c.relMu.Lock()
		d.c.relOps = append(d.c.relOps, d.op)
		d.c.relMu.Unlock()
		d.c.signal()
	})
}

// withDefaults fills defaults and returns the full channel list, primary first.
func (cfg Config) withDefaults() (Config, []ChannelConfig, error) {
	if cfg.NegotiationTimeout == 0 {
		cfg.NegotiationTimeout = 10 * time.Second
	}
	if cfg.AssemblyTimeout == 0 {
		cfg.AssemblyTimeout = 10 * time.Second
	}
	if cfg.NegotiationTimeout < 0 || cfg.NegotiationTimeout > time.Hour || cfg.AssemblyTimeout < 0 ||
		cfg.AssemblyTimeout > time.Hour {
		return cfg, nil, errors.New("plecto: invalid timeout")
	}
	if cfg.SendBufferBytes == 0 {
		cfg.SendBufferBytes = 8 << 20
	}
	if cfg.MaxSendMessageBytes == 0 {
		cfg.MaxSendMessageBytes = 1 << 20
	}
	if cfg.SendBufferBytes > 64<<20 || cfg.MaxSendMessageBytes > maxMessageBytes {
		return cfg, nil, errors.New("plecto: send limits too large")
	}
	primary := ChannelConfig{cfg.Channel, cfg.WindowBytes, cfg.WindowMessages, cfg.MaxMessageBytes, cfg.SendReserveBytes}
	all := append([]ChannelConfig{primary}, cfg.Channels...)
	reserved := uint64(0)
	slots := uint32(0)
	for i, spec := range all {
		if spec.SendReserveBytes == 0 {
			spec.SendReserveBytes = cfg.MaxSendMessageBytes + sendOverhead
		}
		spec, err := spec.withDefaults()
		if err != nil {
			return cfg, nil, err
		}
		for _, prev := range all[:i] {
			if prev.Name == spec.Name {
				return cfg, nil, errors.New("plecto: duplicate channel name")
			}
		}
		if spec.SendReserveBytes < cfg.MaxSendMessageBytes+sendOverhead {
			return cfg, nil, errors.New("plecto: SendReserveBytes is below MaxSendMessageBytes plus 1 KiB")
		}
		reserved += uint64(spec.SendReserveBytes)
		all[i] = spec
		slots += spec.WindowMessages
	}
	if reserved > uint64(cfg.SendBufferBytes) {
		return cfg, nil, errors.New("plecto: channel send reserves exceed SendBufferBytes")
	}
	if len(all) > receiveSlots || slots > receiveSlots { // each channel has a window of at least one message
		return cfg, nil, errors.New("plecto: channel windows exceed the 32 inbound message slots")
	}
	return cfg, all, nil
}

func (cc ChannelConfig) withDefaults() (ChannelConfig, error) {
	if cc.WindowBytes == 0 {
		cc.WindowBytes = 1 << 20
	}
	if cc.WindowMessages == 0 {
		cc.WindowMessages = 8
	}
	if cc.MaxMessageBytes == 0 {
		cc.MaxMessageBytes = min(cc.WindowBytes, maxMessageBytes)
	}
	switch {
	case !validChannelName(cc.Name):
		return cc, errors.New("plecto: invalid channel name")
	case cc.WindowBytes > 64<<20 || cc.WindowMessages > receiveSlots:
		return cc, errors.New("plecto: receive window too large")
	case cc.MaxMessageBytes > min(cc.WindowBytes, maxMessageBytes):
		return cc, errors.New("plecto: MaxMessageBytes exceeds the window or 16 MiB")
	}
	return cc, nil
}

func validChannelName(name string) bool {
	if len(name) == 0 || len(name) > 128 {
		return false
	}
	for _, r := range name {
		ok := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' ||
			r == '.' || r == '_' || r == '/' || r == '-'
		if !ok {
			return false
		}
	}
	return true
}
