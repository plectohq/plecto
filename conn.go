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
	// Channels declares further channels on the same connection. Names must differ from each
	// other and from Channel. All channels share one budget: their WindowMessages must sum to
	// at most 32. A channel that may be held for a long time should use a window of one message,
	// because a second queued message would block frames behind it in the byte stream.
	Channels []ChannelConfig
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
}

// Conn is a Plecto connection that carries one or more channels. Its methods are safe for concurrent use.
// Close must be called to stop its goroutines, including after the peer closes.
type Conn struct {
	cfg       Config
	nc        net.Conn
	cmds      chan command
	done      chan struct{} // owner goroutine exited
	closed    chan struct{} // transport settled; err is valid after this closes
	ready     chan struct{} // negotiation finished
	chans     []*Channel    // chans[0] is the primary channel; chans[i].id is i+1
	local     atomic.Bool   // Close was called
	closeOnce sync.Once
	wake      chan struct{} // tells the owner that releases are waiting
	relMu     sync.Mutex
	relOps    []uint32 // delivery operations waiting for the owner to release them
	err       error    // why the transport closed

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
	for i, spec := range specs {
		c.chans = append(c.chans, &Channel{c: c, cfg: spec, id: uint32(i + 1),
			deliveries: make(chan *Delivery, spec.WindowMessages)})
	}
	if err := c.initOwner(); err != nil {
		_ = nc.Close()
		return nil, err
	}
	go c.run()
	go c.readLoop()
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
func (ch *Channel) Send(ctx context.Context, parts ...[]byte) error {
	req, err := newSendReq(ctx, parts)
	if err != nil {
		return err
	}
	select {
	case <-ch.c.closed:
		return ch.c.sendErr()
	default:
	}
	// The owner can be blocked in a Write, so neither the post nor the wait may ignore ctx.
	select {
	case ch.c.cmds <- command{kind: cmdSend, send: req, ch: ch}:
	case <-ch.c.done:
		return ch.c.sendErr()
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-req.reply:
		return err
	case <-ctx.Done():
		ch.c.signal() // wake an idle owner so it drops the canceled request
		return ctx.Err()
	}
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
		_ = c.nc.Close() // also unblocks an owner stuck in Write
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
	once  sync.Once
}

// Parts returns the message parts in order, with their original boundaries. The slices are
// valid until Release and must not be modified.
func (d *Delivery) Parts() [][]byte { return d.parts }

// Release returns the message's bytes and one message slot to the peer as credit. It is safe
// to call more than once. The caller must not use Parts afterwards.
func (d *Delivery) Release() {
	d.once.Do(func() {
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
	all := append([]ChannelConfig{{cfg.Channel, cfg.WindowBytes, cfg.WindowMessages, cfg.MaxMessageBytes}},
		cfg.Channels...)
	slots := uint32(0)
	for i, spec := range all {
		spec, err := spec.withDefaults()
		if err != nil {
			return cfg, nil, err
		}
		for _, prev := range all[:i] {
			if prev.Name == spec.Name {
				return cfg, nil, errors.New("plecto: duplicate channel name")
			}
		}
		all[i] = spec
		slots += spec.WindowMessages
	}
	if slots > receiveSlots {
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
