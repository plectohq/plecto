package plecto

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/plectohq/plecto/internal/abi"
	coregen "github.com/plectohq/plecto/internal/coregen"
)

// This file is the host for the generated reference core. One owner goroutine (run) holds
// the core, because the core is not safe for concurrent use. A reader goroutine (readLoop) and a
// writer goroutine (writeLoop) perform the blocking reads and writes the core asks for, one of
// each at a time. The owner never blocks on the stream, so it keeps reading while a write waits
// for the peer to read, which the peer may only do once its own write has been read.

const (
	receiveSlots    = 32 // slots 0-31 hold inbound buffers, 32-63 hold outbound buffers
	maxMessageBytes = 16 << 20
	sendOverhead    = 1 << 10 // bytes charged per send for its request and part table, on top of its payload
	maxReadBytes    = 256     // largest metadata read the ABI event can carry
	negotiationKey  = uint64(1) << 32
	noBuffer        = ^uint32(0)

	reasonNotReady  = 1
	reasonBusy      = 2
	reasonUnmatched = 3
	reasonMsgLimit  = 4
	reasonFrame     = 5
	reasonCredit    = 6

	wireData   = 4 // frame types, in the third header byte
	wireCredit = 5
)

type cmdKind int

const (
	cmdSend cmdKind = iota
	cmdClose
	cmdNegotiationExpired
	cmdAssemblyExpired
)

type command struct {
	kind    cmdKind
	send    *sendReq
	ch      *Channel
	op      uint32
	channel uint32
}

type sendReq struct {
	ctx      context.Context
	pl       *payload // shared with the requests for the other recipients of the same message
	reply    chan error
	op       uint32
	slot     uint32
	gen      uint32
	assigned bool
	charged  bool          // budget bytes are held for this request
	admitted chan struct{} // TrySend only: closed when the core accepts the request
	n        uint64
	chIdx    int
}

var (
	errWouldBlock = errors.New("plecto: no room right now")
	errNoChannel  = errors.New("plecto: peer did not declare this channel")
)

// sendSize checks a message's shape and size against the connection's single-message limit.
func sendSize(parts [][]byte, limit uint32) (uint64, error) {
	if len(parts) < 1 || len(parts) > 64 {
		return 0, errors.New("plecto: a message needs 1 to 64 parts")
	}
	total := uint64(0)
	for _, p := range parts {
		total += uint64(len(p))
		if total > uint64(limit) {
			return 0, ErrMessageTooLarge
		}
	}
	return total, nil
}

// pinnedBytes counts the bytes of payload copies that are still referenced, once per copy however
// many recipients share it. Per-peer send budgets count the same bytes once per recipient.
var pinnedBytes atomic.Int64

// payload is one immutable copy of a message. Nothing writes buf or lengths after newPayload, so
// the requests for several recipients (each with its own Conn and owner goroutine) share it.
// refs counts the holders: one per send request until that request's budget returns, plus the
// caller's own while it is still handing the message out. The last unref frees the copy, once.
type payload struct {
	buf     []byte
	lengths []uint32
	refs    atomic.Int32
	pin     *pinBudget
	charged int64  // bytes taken from pin for this copy
	onFree  func() // test hook
}

// pinBudget caps the physical bytes of payload copies, and the references to them, that a group of
// recipients (a Node) keeps alive, however many recipients share each copy. Both counts sit under one
// mutex, so take is all-or-nothing and never leaves a partial hold behind. It limits admission: take
// fails rather than waits.
//
// A refused caller registers what a retry would need with want, and give announces through rdy once
// that much room is free. The announcement tests the room, not just a release, so the room a retry's
// own copy frees cannot wake it again (a spin). want rechecks under the lock, so room freed between
// the refusal and the registration is not missed.
type pinBudget struct {
	mu                sync.Mutex
	bytes, refs       int64 // in use: payload bytes (with fixed overhead), and references to copies
	maxBytes, maxRefs int64
	starved           bool // a refusal is registered; wantBytes and wantRefs are the smallest retry
	wantBytes         int64
	wantRefs          int64
	rdy               notifier // fires when the registered room frees
}

func (b *pinBudget) fits(bytes, refs int64) bool {
	return b.bytes+bytes <= b.maxBytes && b.refs+refs <= b.maxRefs
}

func (b *pinBudget) take(bytes, refs int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.fits(bytes, refs) {
		return false
	}
	b.bytes, b.refs = b.bytes+bytes, b.refs+refs
	return true
}

// give returns room, and announces it if it now holds a registered retry.
func (b *pinBudget) give(bytes, refs int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.bytes, b.refs = b.bytes-bytes, b.refs-refs
	if b.starved && b.fits(b.wantBytes, b.wantRefs) {
		b.starved = false
		b.rdy.fire()
	}
}

// want registers a refused request: a retry needs a copy of the given size plus the caller's reference
// and one for the recipient. If that fits already, it announces at once.
func (b *pinBudget) want(bytes int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.fits(bytes, 2) {
		b.rdy.fire()
		return
	}
	if !b.starved || bytes < b.wantBytes {
		b.wantBytes = bytes
	}
	b.wantRefs, b.starved = 2, true
}

func (b *pinBudget) used() (bytes, refs int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.bytes, b.refs
}

// payloadOverhead is charged to the pin budget for each copy, on top of its bytes, for the payload
// object and its part lengths (72 bytes plus at most 64 words); see TestPinOverheadsCoverMetadata.
const payloadOverhead = 1 << 10

// payloadSrc builds a message's payload the first time a recipient needs it, so a refusal before
// that copies nothing. It holds a reference until release. One goroutine uses a payloadSrc: the
// caller's; recipients' owner goroutines only ever see the *payload, through its atomic count.
type payloadSrc struct {
	parts  [][]byte
	total  uint64
	pl     *payload
	pin    *pinBudget // optional cap on physical bytes and references
	onFree func()
}

// get returns the shared copy, building it first if needed. It returns nil, without copying, when
// the pin budget has no room for it.
func (s *payloadSrc) get() *payload {
	if s.pl == nil {
		var charged int64
		if s.pin != nil {
			charged = int64(s.total) + payloadOverhead
			if !s.pin.take(charged, 1) { // the 1 is the caller's own reference
				s.pin.want(charged)
				return nil
			}
		}
		p := &payload{buf: make([]byte, 0, s.total), lengths: make([]uint32, len(s.parts)), pin: s.pin,
			charged: charged, onFree: s.onFree}
		for i, part := range s.parts {
			p.buf = append(p.buf, part...)
			p.lengths[i] = uint32(len(part))
		}
		pinnedBytes.Add(int64(len(p.buf)))
		p.refs.Store(1)
		s.pl = p
	}
	return s.pl
}

func (s *payloadSrc) release() {
	if s.pl != nil {
		s.pl.unref()
	}
}

// ref takes one more reference, or reports false when the pin budget has no room for it.
func (p *payload) ref() bool {
	if p.pin != nil && !p.pin.take(0, 1) {
		return false
	}
	p.refs.Add(1)
	return true
}

// unrefGap is a test hook, run after the live count drops and before the budget slot is returned.
var unrefGap func(p *payload)

// unref drops a reference. The budget slot returns only after the live count has dropped, so the
// budget never shows room while the reference it paid for still exists.
func (p *payload) unref() {
	var bytes int64
	if p.refs.Add(-1) == 0 {
		pinnedBytes.Add(-int64(len(p.buf)))
		bytes = p.charged
		p.buf, p.lengths = nil, nil
		if p.onFree != nil {
			p.onFree()
		}
	}
	if p.pin != nil {
		if unrefGap != nil {
			unrefGap(p)
		}
		p.pin.give(bytes, 1)
	}
}

// newSendReq takes a reference on pl, or returns nil if the pin budget has none to give. The caller
// has already taken len(pl.buf) plus sendOverhead bytes from the budget; the reference returns with
// them (see uncharge).
func newSendReq(ctx context.Context, pl *payload, chIdx int) *sendReq {
	if !pl.ref() {
		pl.pin.want(pl.charged)
		return nil
	}
	return &sendReq{
		ctx: ctx, pl: pl, reply: make(chan error, 1), charged: true,
		n: uint64(len(pl.buf)) + sendOverhead, chIdx: chIdx,
	}
}

type event struct {
	kind, op, channel uint32
	meta              []byte
}

type action struct {
	kind, op, channel uint32
	meta              []byte
}

type sendResult struct{ accepted, reason uint32 }

type readState struct {
	act                 action
	buf                 []byte
	slot, gen, capacity uint32
	offset              uint32
}

type ioResult struct {
	n   int
	err error
}

// credit is an amount of a channel's receive window.
type credit struct{ bytes, messages uint64 }

// owner holds the state that only the owner goroutine may touch.
type owner struct {
	core      *coregen.Module
	started   time.Time
	now       uint64
	events    []event
	writes    []action
	reads     []action
	cur       *readState
	readBusy  bool
	reqs      chan []byte
	readDone  chan ioResult
	writeBusy bool
	writeOp   uint32 // operation of the frame the writer holds
	frames    chan []byte
	writeDone chan ioResult
	returnTo  *Channel // channel of the CREDIT frame the writer holds, nil for any other frame
	returning credit   // what that frame returns
	first     *Channel // channel of the FIRST frame whose metadata is being read, else nil
	prefixed  bool     // that frame's prefix has been read, so its part lengths come next
	held      *event   // part lengths that need the credit in returning; see onMetadata
	buffers   map[uint64][]byte
	owners    map[uint64]*sendReq // outbound copies, by buffer handle, whose bytes are charged to the budget
	slotUsed  [abi.MaxConnections]bool
	slotGen   [abi.MaxConnections]uint32
	inflight  map[uint32]*sendReq
	results   map[uint32]sendResult
	timers    map[uint64]*time.Timer
	nextOp    uint32
	peerReady bool
	closing   bool
	closeSent bool
	settled   bool
	dead      bool
	stop      bool
	rr        int                    // channel the next admission pass starts with
	onCmd     atomic.Pointer[func()] // test hook, run at the start of each command
	moved     bool                   // something that can change admission happened since the last readiness notice
	closeCode uint32
	cause     error
}

func (c *Conn) initOwner() error {
	core := coregen.New()
	if core.Xabi_version() != abi.Revision {
		return errors.New("plecto: generated core ABI revision mismatch")
	}
	size := abi.ConfigSize
	var totalBytes, totalSlots uint64
	for _, ch := range c.chans {
		size += abi.ConfigDeclarationSize + len(ch.cfg.Name)
		totalBytes += uint64(ch.cfg.WindowBytes)
		totalSlots += uint64(ch.cfg.WindowMessages)
	}
	config := make([]byte, size)
	le := binary.LittleEndian
	le.PutUint32(config[abi.ConfigConnectionSlots:], 1)
	le.PutUint32(config[abi.ConfigDeclarationCount:], uint32(len(c.chans)))
	le.PutUint32(config[abi.ConfigNegotiationTimeoutMicros:], uint32(c.cfg.NegotiationTimeout.Microseconds()))
	le.PutUint64(config[abi.ConfigReceivePayloadLow:], totalBytes)
	le.PutUint64(config[abi.ConfigReceiveSlotsLow:], totalSlots)
	le.PutUint64(config[abi.ConfigReceiveMetadataLow:], totalSlots*512)
	le.PutUint64(config[abi.ConfigAssemblyTimeoutMicrosLow:], uint64(c.cfg.AssemblyTimeout.Microseconds()))
	next := abi.ConfigSize
	for _, ch := range c.chans {
		decl := config[next:]
		le.PutUint32(decl[abi.ConfigDeclarationChannel:], ch.id)
		le.PutUint32(decl[abi.ConfigDeclarationWindowBytes:], ch.cfg.WindowBytes)
		le.PutUint32(decl[abi.ConfigDeclarationWindowMessages:], ch.cfg.WindowMessages)
		le.PutUint32(decl[abi.ConfigDeclarationMessageBytes:], ch.cfg.MaxMessageBytes)
		le.PutUint32(decl[abi.ConfigDeclarationNameBytes:], uint32(len(ch.cfg.Name)))
		copy(decl[abi.ConfigDeclarationSize:], ch.cfg.Name)
		next += abi.ConfigDeclarationSize + len(ch.cfg.Name)
	}
	mem := *core.Xmemory().Slice()
	copy(mem[core.Xregion(abi.RegionConfig):], config)
	if status := core.Xinit(int32(len(config))); status != 0 {
		return fmt.Errorf("plecto: core rejected the configuration (%d)", status)
	}
	c.owner = owner{
		core: core, started: time.Now(), reqs: make(chan []byte, 1), readDone: make(chan ioResult, 1),
		frames: make(chan []byte, 1), writeDone: make(chan ioResult, 1),
		buffers: make(map[uint64][]byte), owners: make(map[uint64]*sendReq), inflight: make(map[uint32]*sendReq),
		results: make(map[uint32]sendResult), timers: make(map[uint64]*time.Timer),
	}
	return nil
}

// run is the owner goroutine.
func (c *Conn) run() {
	defer close(c.done)
	c.events = append(c.events, event{kind: abi.EventAttach})
	c.pump()
	for !(c.stop && c.settled) {
		select {
		case cmd := <-c.cmds:
			c.onCommand(cmd)
		case r := <-c.readDone:
			c.onRead(r)
		case r := <-c.writeDone:
			c.onWrite(r)
		case <-c.wake:
			c.moved = true
		}
		c.takeReleases()
		c.pump()
	}
}

// readLoop performs the one outstanding read the owner requests.
func (c *Conn) readLoop() {
	for {
		select {
		case buf := <-c.reqs:
			n, err := io.ReadFull(c.nc, buf)
			select {
			case c.readDone <- ioResult{n: n, err: err}:
			case <-c.done:
				return
			}
		case <-c.done:
			return
		}
	}
}

// writeLoop performs the one outstanding write the owner requests. Closing the stream unblocks it.
func (c *Conn) writeLoop() {
	for {
		select {
		case frame := <-c.frames:
			n, err := c.nc.Write(frame)
			select {
			case c.writeDone <- ioResult{n: n, err: err}:
			case <-c.done:
				return
			}
		case <-c.done:
			return
		}
	}
}

func (c *Conn) onCommand(cmd command) {
	if f := c.onCmd.Load(); f != nil {
		(*f)() // test hook
	}
	switch cmd.kind {
	case cmdSend:
		if c.settled { // the connection ended while the send was in transit
			c.finishReq(cmd.send, c.sendErrFor(c.err))
			return
		}
		if r := cmd.send; r.admitted != nil {
			c.tryAdmit(cmd.ch, r)
			return
		}
		cmd.ch.parked = append(cmd.ch.parked, cmd.send)
	case cmdClose:
		c.stop = true
		c.beginClose(abi.CloseCanceled)
	case cmdNegotiationExpired:
		if c.disarm(negotiationKey) {
			c.events = append(c.events, event{kind: abi.EventNegotiationExpired})
		}
	case cmdAssemblyExpired:
		if c.disarm(uint64(cmd.op)) {
			c.events = append(c.events, event{kind: abi.EventAssemblyExpired, op: cmd.op, channel: cmd.channel})
		}
	}
}

func (c *Conn) onRead(r ioResult) {
	cr := c.cur
	c.cur, c.readBusy = nil, false
	payload := cr.act.kind == abi.ActionReadPayload
	if c.closing || r.err != nil {
		if payload {
			c.freeBuffer(cr.slot, cr.gen)
		}
		if c.closing {
			return
		}
		reason := readCloseReason(r, cr)
		if reason == abi.CloseReadError {
			c.beginClose(reason, fmt.Errorf("plecto: read: %w", r.err))
			return
		}
		c.beginClose(reason)
		return
	}
	if !payload {
		c.onMetadata(cr)
		return
	}
	meta := make([]byte, abi.EventPayloadCompleteSize)
	le := binary.LittleEndian
	le.PutUint32(meta[abi.EventPayloadCompleteBufferCapacityBytes:], cr.capacity)
	le.PutUint32(meta[abi.EventPayloadCompleteBufferSlot:], cr.slot)
	le.PutUint32(meta[abi.EventPayloadCompleteBufferGeneration:], cr.gen)
	le.PutUint32(meta[abi.EventPayloadCompleteBufferOffset:], cr.offset)
	le.PutUint32(meta[abi.EventPayloadCompleteWrittenBytes:], uint32(len(cr.buf)))
	c.events = append(c.events, event{kind: abi.EventPayloadComplete, op: cr.act.op, meta: meta})
}

// onMetadata passes a metadata read to the core. The core takes returned credit off the window only
// when the CREDIT write completes, but the peer can spend it once it has read the frame, which may be
// earlier. A message that fits only with that credit is therefore held until the write completes. Its
// sender must have read the whole CREDIT, so the write does not depend on more reads here. Nothing else
// is held: with both ends writing, holding any other frame could leave each waiting for the other to read.
func (c *Conn) onMetadata(cr *readState) {
	ev := event{kind: abi.EventMetadataRead, op: cr.act.op, meta: cr.buf}
	ch := c.first
	switch {
	case cr.act.kind == abi.ActionReadHeader:
		c.first, c.prefixed = nil, false
		id := binary.BigEndian.Uint32(cr.buf[4:])
		if cr.buf[2] == wireData && cr.buf[3]&1 != 0 && id >= 1 && uint64(id) <= uint64(len(c.chans)) {
			c.first = c.chans[id-1]
		}
	case ch != nil && !c.prefixed:
		c.prefixed = true
	case ch != nil:
		c.first = nil
		ch.spent.messages++
		for i := 0; i < len(cr.buf); i += 4 {
			ch.spent.bytes += uint64(binary.BigEndian.Uint32(cr.buf[i:]))
		}
		over := ch.spent.bytes > uint64(ch.cfg.WindowBytes) || ch.spent.messages > uint64(ch.cfg.WindowMessages)
		if over && c.returnTo == ch {
			c.held = &ev
			return
		}
	}
	c.events = append(c.events, ev)
}

// creditWritten follows the core in taking returned credit off the window, and frees a held message.
func (c *Conn) creditWritten() {
	if c.returnTo == nil || c.closing {
		return
	}
	c.returnTo.spent.bytes -= c.returning.bytes
	c.returnTo.spent.messages -= c.returning.messages
	c.returnTo = nil
	if c.held != nil {
		c.events = append(c.events, *c.held)
		c.held = nil
	}
}

// readCloseReason maps a failed read to a transport_closed reason. EOF with no bytes at a
// frame boundary is a clean close; the core reports truncation if negotiation was unfinished.
func readCloseReason(r ioResult, cr *readState) uint32 {
	switch {
	case errors.Is(r.err, io.EOF) && cr.act.kind == abi.ActionReadHeader:
		return abi.CloseEof
	case errors.Is(r.err, io.EOF), errors.Is(r.err, io.ErrUnexpectedEOF):
		return abi.CloseTruncated
	}
	return abi.CloseReadError
}

// beginClose stops new I/O and closes the stream. The core hears of the closure once the
// reader and writer have settled. cause, if given, is the error to report instead of the reason's.
func (c *Conn) beginClose(reason uint32, cause ...error) {
	if c.closing {
		return
	}
	c.closing, c.closeCode = true, reason
	if len(cause) > 0 {
		c.cause = cause[0]
	}
	c.events, c.writes, c.reads = nil, nil, nil
	_ = c.nc.Close()
}

// fatal ends the core instance after an ABI failure that no further step can recover from.
func (c *Conn) fatal(err error) {
	c.dead = true
	c.beginClose(abi.CloseCanceled, err)
}

// takeReleases turns the releases that callers queued into core events.
func (c *Conn) takeReleases() {
	c.relMu.Lock()
	ops := c.relOps
	c.relOps = nil
	c.relMu.Unlock()
	for _, op := range ops {
		c.events = append(c.events, event{kind: abi.EventDeliveryReleased, op: op})
	}
}

// dropCanceled fails waiting sends whose context ended before the core accepted them.
func (c *Conn) dropCanceled() {
	for _, ch := range c.chans {
		kept := ch.parked[:0]
		for _, r := range ch.parked {
			if err := r.ctx.Err(); err != nil {
				c.moved = true // its place in the queue and its budget are free again
				c.finishReq(r, err)
				continue
			}
			kept = append(kept, r)
		}
		clear(ch.parked[len(kept):])
		ch.parked = kept
	}
}

func (c *Conn) pump() {
	for _, ch := range c.chans {
		ch.tried = false
	}
	c.dropCanceled()
	for {
		switch {
		case c.closing && !c.readBusy && !c.writeBusy && !c.closeSent:
			c.closeSent = true
			if c.dead {
				c.markSettled(c.cause)
				continue
			}
			c.step(event{kind: abi.EventTransportClosed, meta: u32(c.closeCode)})
		case len(c.events) > 0:
			ev := c.events[0]
			c.events = c.events[1:]
			c.moved = true
			c.step(ev)
		case len(c.writes) > 0 && !c.writeBusy:
			// Between two frames, take a waiting command and offer waiting sends, so that a small message
			// does not wait for the rest of a large one.
			select {
			case cmd := <-c.cmds:
				c.onCommand(cmd)
			default:
			}
			if c.admit() || len(c.writes) == 0 {
				continue
			}
			a := c.writes[0]
			c.writes = c.writes[1:]
			c.startWrite(a)
		case c.admit():
		default:
			if c.moved {
				c.moved = false
				c.rdy.fire()
			}
			c.kickRead()
			if c.closing && !c.readBusy && !c.writeBusy && !c.closeSent {
				continue // kickRead hit a fatal error
			}
			return
		}
	}
}

// step gives the core one event and dispatches the actions it returns.
func (c *Conn) step(ev event) {
	if c.dead {
		return
	}
	le := binary.LittleEndian
	rec := make([]byte, abi.RecordSize)
	le.PutUint32(rec[abi.RecordKind:], ev.kind)
	le.PutUint32(rec[abi.RecordOperationID:], ev.op)
	le.PutUint32(rec[abi.RecordGeneration:], 1)
	le.PutUint32(rec[abi.RecordLocalChannelID:], ev.channel)
	le.PutUint32(rec[abi.RecordMetadataBytes:], uint32(len(ev.meta)))
	mem := *c.core.Xmemory().Slice()
	copy(mem[c.core.Xregion(abi.RegionEvents):], rec)
	copy(mem[c.core.Xregion(abi.RegionInputMetadata):], ev.meta)
	elapsed := uint64(time.Since(c.started).Microseconds())
	if elapsed <= c.now {
		elapsed = c.now + 1
	}
	c.now = elapsed
	count := int(c.core.Xstep(1, int32(len(ev.meta)), int32(uint32(c.now)), int32(uint32(c.now>>32))))
	if count < 0 || count > abi.ActionsPerEvent {
		c.fatal(fmt.Errorf("plecto: core step returned %d", count))
		return
	}
	actions := make([]action, count)
	for i := range actions {
		start := c.core.Xregion(abi.RegionActions) + int32(i*abi.RecordSize)
		r := mem[start : start+abi.RecordSize]
		actions[i] = action{
			kind: le.Uint32(r[abi.RecordKind:]), op: le.Uint32(r[abi.RecordOperationID:]),
			channel: le.Uint32(r[abi.RecordLocalChannelID:]),
		}
		off, n := le.Uint32(r[abi.RecordMetadataOffset:]), le.Uint32(r[abi.RecordMetadataBytes:])
		if n == 0 {
			continue
		}
		if off > abi.CapacityOutputMetadata || n > abi.CapacityOutputMetadata-off {
			c.fatal(errors.New("plecto: core action metadata exceeds its region"))
			return
		}
		region := c.core.Xregion(abi.RegionOutputMetadata)
		actions[i].meta = append([]byte(nil), mem[region+int32(off):region+int32(off+n)]...)
	}
	for _, a := range actions {
		c.dispatch(a)
	}
}

func (c *Conn) dispatch(a action) {
	le := binary.LittleEndian
	switch a.kind {
	case abi.ActionReadHeader, abi.ActionReadHello, abi.ActionReadDeclaration, abi.ActionReadDataMetadata,
		abi.ActionReadPayload:
		if !c.closing {
			c.reads = append(c.reads, a)
		}
	case abi.ActionWriteFrame, abi.ActionWriteDataFrame:
		if !c.closing {
			c.writes = append(c.writes, a)
		}
	case abi.ActionPeerReady:
		if !c.peerReady {
			c.peerReady = true
			close(c.ready)
		}
	case abi.ActionDeliver:
		c.deliver(a)
	case abi.ActionReleaseBuffer:
		c.freeBuffer(le.Uint32(a.meta[abi.ActionReleaseBufferBufferSlot:]),
			le.Uint32(a.meta[abi.ActionReleaseBufferBufferGeneration:]))
	case abi.ActionPeerClosed:
		c.markSettled(c.closeErr(le.Uint32(a.meta[abi.ActionPeerClosedReason:])))
	case abi.ActionNegotiationDeadline:
		micros := uint64(le.Uint32(a.meta[abi.ActionNegotiationDeadlineMicrosLow:])) |
			uint64(le.Uint32(a.meta[abi.ActionNegotiationDeadlineMicrosHigh:]))<<32
		c.arm(negotiationKey, micros, command{kind: cmdNegotiationExpired})
	case abi.ActionAssemblyDeadline:
		micros := uint64(le.Uint32(a.meta[abi.ActionAssemblyDeadlineMicrosLow:])) |
			uint64(le.Uint32(a.meta[abi.ActionAssemblyDeadlineMicrosHigh:]))<<32
		if micros == 0 {
			c.disarm(uint64(a.op))
			return
		}
		c.arm(uint64(a.op), micros, command{kind: cmdAssemblyExpired, op: a.op, channel: a.channel})
	case abi.ActionSendResult:
		c.results[a.op] = sendResult{
			accepted: le.Uint32(a.meta[abi.ActionSendResultResult:]),
			reason:   le.Uint32(a.meta[abi.ActionSendResultReason:]),
		}
	case abi.ActionSendLocalDone:
		c.moved = true // its channel can take the next message
		r := c.inflight[a.op]
		delete(c.inflight, a.op)
		if r == nil {
			return
		}
		if le.Uint32(a.meta[abi.ActionSendLocalDoneResult:]) == 1 {
			r.respond(nil)
			return
		}
		r.respond(c.sendErrFor(c.closeErr(abi.CloseCanceled)))
	case abi.ActionAbortStream:
		c.beginClose(abi.CloseCanceled)
	case abi.ActionAttachRefused:
		c.beginClose(abi.CloseCanceled, errors.New("plecto: receive budget refused the connection"))
	case abi.ActionRemoteReady:
	default:
		c.fatal(fmt.Errorf("plecto: unsupported core action %d", a.kind))
	}
}

func (c *Conn) deliver(a action) {
	le := binary.LittleEndian
	slot := le.Uint32(a.meta[abi.ActionDeliverBufferSlot:])
	gen := le.Uint32(a.meta[abi.ActionDeliverBufferGeneration:])
	total := le.Uint32(a.meta[abi.ActionDeliverPayloadBytes:])
	count := le.Uint32(a.meta[abi.ActionDeliverPartCount:])
	buf, ok := c.buffers[bufferKey(slot, gen)]
	if a.channel < 1 || int(a.channel) > len(c.chans) {
		c.fatal(errors.New("plecto: delivery on an unknown channel"))
		return
	}
	if !ok || uint32(len(buf)) != total || count == 0 || count > 64 || len(a.meta) < abi.ActionDeliverSize+int(count)*4 {
		c.fatal(errors.New("plecto: invalid delivery from core"))
		return
	}
	parts := make([][]byte, count)
	cursor := uint32(0)
	for i := range parts {
		n := le.Uint32(a.meta[abi.ActionDeliverSize+i*4:])
		if n > total-cursor {
			c.fatal(errors.New("plecto: delivery part exceeds its buffer"))
			return
		}
		parts[i] = buf[cursor : cursor+n : cursor+n]
		cursor += n
	}
	select {
	case c.chans[a.channel-1].deliveries <- &Delivery{c: c, op: a.op, parts: parts}:
	default:
		c.fatal(errors.New("plecto: delivery queue overflow"))
	}
}

func (c *Conn) startWrite(a action) {
	frame := a.meta
	if a.kind == abi.ActionWriteDataFrame {
		le := binary.LittleEndian
		slot := le.Uint32(a.meta[abi.ActionWriteDataFrameBufferSlot:])
		gen := le.Uint32(a.meta[abi.ActionWriteDataFrameBufferGeneration:])
		offset := int(le.Uint32(a.meta[abi.ActionWriteDataFrameBufferOffset:]))
		payload := int(le.Uint32(a.meta[abi.ActionWriteDataFramePayloadBytes:]))
		buf, ok := c.buffers[bufferKey(slot, gen)]
		prefix := abi.WireHeaderBytes + int(binary.BigEndian.Uint32(a.meta[8:12])) - payload
		if !ok || prefix < abi.WireHeaderBytes || prefix > 272 || offset+payload > len(buf) {
			c.fatal(errors.New("plecto: DATA action does not match its pinned buffer"))
			return
		}
		c.step(event{kind: abi.EventSendWriteStarted, op: le.Uint32(a.meta[abi.ActionWriteDataFrameSendOperationID:])})
		frame = append(append([]byte(nil), a.meta[:prefix]...), buf[offset:offset+payload]...)
	}
	if c.closing || len(frame) == 0 {
		return
	}
	if frame[2] == wireCredit {
		be := binary.BigEndian
		c.returnTo = c.chans[be.Uint32(frame[4:])-1]
		c.returning = credit{bytes: uint64(be.Uint32(frame[12:])), messages: uint64(be.Uint32(frame[16:]))}
	}
	c.writeOp, c.writeBusy = a.op, true
	c.frames <- frame
}

func (c *Conn) onWrite(r ioResult) {
	c.writeBusy = false
	c.moved = true // the core may admit now what it refused during this write
	if c.closing {
		// A successful write still counts: the peer may have closed only after reading all of it.
		// dispatch drops any new I/O the core asks for.
		if r.err == nil {
			c.step(event{kind: abi.EventWriteComplete, op: c.writeOp, meta: u32(uint32(r.n))})
		}
		return
	}
	if r.err != nil {
		c.beginClose(abi.CloseWriteError, fmt.Errorf("plecto: write: %w", r.err))
		return
	}
	c.step(event{kind: abi.EventWriteComplete, op: c.writeOp, meta: u32(uint32(r.n))})
	c.creditWritten()
}

// kickRead starts the next read the core asked for, if the reader is idle.
func (c *Conn) kickRead() {
	if c.readBusy || c.closing || len(c.reads) == 0 {
		return
	}
	a := c.reads[0]
	c.reads = c.reads[1:]
	cr := &readState{act: a}
	le := binary.LittleEndian
	if a.kind != abi.ActionReadPayload {
		want := le.Uint32(a.meta[abi.ActionReadHeaderWantedBytes:])
		if want < 1 || want > maxReadBytes {
			c.fatal(fmt.Errorf("plecto: invalid read size %d", want))
			return
		}
		cr.buf = make([]byte, want)
	} else {
		cr.capacity = le.Uint32(a.meta[abi.ActionReadPayloadBufferCapacityBytes:])
		cr.slot = le.Uint32(a.meta[abi.ActionReadPayloadBufferSlot:])
		cr.gen = le.Uint32(a.meta[abi.ActionReadPayloadBufferGeneration:])
		cr.offset = le.Uint32(a.meta[abi.ActionReadPayloadBufferOffset:])
		want := le.Uint32(a.meta[abi.ActionReadPayloadWantedBytes:])
		if cr.capacity > maxMessageBytes {
			c.fatal(errors.New("plecto: payload request exceeds the message limit"))
			return
		}
		if cr.slot == noBuffer && cr.gen == 0 {
			var ok bool
			if cr.slot, cr.gen, ok = c.alloc(0, receiveSlots, make([]byte, cr.capacity), nil); !ok {
				c.fatal(errors.New("plecto: receive buffer slots exhausted"))
				return
			}
		}
		buf, ok := c.buffers[bufferKey(cr.slot, cr.gen)]
		if !ok || uint32(len(buf)) != cr.capacity || uint64(cr.offset)+uint64(want) > uint64(cr.capacity) {
			c.fatal(errors.New("plecto: payload request names an invalid buffer"))
			return
		}
		cr.buf = buf[cr.offset : cr.offset+want]
	}
	c.cur, c.readBusy = cr, true
	c.reqs <- cr.buf
}

// admit offers the oldest waiting send of one channel to the core, starting with the channel
// after the last one served. It reports whether it made progress. A channel whose head waits
// for credit does not hold up the others.
func (c *Conn) admit() bool {
	if !c.peerReady || c.closing {
		return false
	}
	for i := range c.chans {
		idx := (c.rr + i) % len(c.chans)
		ch := c.chans[idx]
		if ch.tried || len(ch.parked) == 0 {
			continue
		}
		if c.admitHead(ch) {
			c.rr = (idx + 1) % len(c.chans)
			return true
		}
	}
	return false
}

func (c *Conn) admitHead(ch *Channel) bool {
	r := ch.parked[0]
	if err := r.ctx.Err(); err != nil {
		ch.parked = ch.parked[1:]
		c.finishReq(r, err)
		return true
	}
	// The core holds two messages and alternates them, which only helps if they are on different channels.
	if c.sending(ch) {
		if r.admitted != nil { // no readiness notice: the send in the way fires one when it finishes
			return c.refuseTry(ch, r, errWouldBlock)
		}
		ch.tried = true
		return false
	}
	if !r.assigned {
		var ok bool
		if r.slot, r.gen, ok = c.alloc(receiveSlots, abi.MaxConnections, r.pl.buf, r); !ok {
			if r.admitted != nil {
				return c.refuseTry(ch, r, errWouldBlock)
			}
			ch.tried = true
			return false
		}
		r.assigned = true
	}
	c.nextOp++
	r.op = c.nextOp
	meta := make([]byte, abi.EventSubmitSendPartLength0+len(r.pl.lengths)*4)
	le := binary.LittleEndian
	le.PutUint32(meta[abi.EventSubmitSendBufferSlot:], r.slot)
	le.PutUint32(meta[abi.EventSubmitSendBufferGeneration:], r.gen)
	le.PutUint32(meta[abi.EventSubmitSendPayloadBytes:], uint32(len(r.pl.buf)))
	le.PutUint32(meta[abi.EventSubmitSendPartCount:], uint32(len(r.pl.lengths)))
	for i, n := range r.pl.lengths {
		le.PutUint32(meta[abi.EventSubmitSendPartLength0+i*4:], n)
	}
	c.step(event{kind: abi.EventSubmitSend, op: r.op, channel: ch.id, meta: meta})
	res, ok := c.results[r.op]
	delete(c.results, r.op)
	if !ok || c.closing {
		return false // the core ended or the stream closed; markSettled fails the send
	}
	if res.accepted == 1 {
		ch.parked = ch.parked[1:]
		c.inflight[r.op] = r
		if r.admitted != nil {
			close(r.admitted)
		}
		return true
	}
	switch res.reason {
	case reasonNotReady, reasonBusy, reasonCredit:
		if r.admitted != nil {
			return c.refuseTry(ch, r, errWouldBlock)
		}
		ch.tried = true // wait for credit or queue room, then retry
		return false
	case reasonMsgLimit, reasonFrame:
		ch.parked = ch.parked[1:]
		c.finishReq(r, ErrMessageTooLarge)
	case reasonUnmatched:
		ch.parked = ch.parked[1:]
		c.finishReq(r, errNoChannel)
	default:
		ch.parked = ch.parked[1:]
		c.finishReq(r, fmt.Errorf("plecto: send rejected (reason %d)", res.reason))
	}
	return true
}

// sending reports whether a message of ch is accepted and not yet fully written.
func (c *Conn) sending(ch *Channel) bool {
	for _, r := range c.inflight {
		if r.chIdx == int(ch.id-1) {
			return true
		}
	}
	return false
}

// uncharge returns a request's bytes to the send budget, once.
func (c *Conn) uncharge(r *sendReq) {
	if r.charged {
		r.charged = false
		c.sendBudget.release(r.chIdx, r.n)
		r.pl.unref()
	}
}

// tryAdmit decides a TrySend on the spot. The core step does no I/O (frames only join c.writes),
// so this never waits on the network. Every path answers r before it returns.
func (c *Conn) tryAdmit(ch *Channel, r *sendReq) {
	switch {
	case c.closing:
		c.finishReq(r, ErrClosed)
	case len(ch.parked) > 0: // a TrySend must not jump the queue
		c.finishReq(r, errWouldBlock)
	default:
		ch.parked = append(ch.parked, r)
		if !c.admitHead(ch) { // the core ended or the stream is closing
			ch.parked = nil
			c.finishReq(r, ErrClosed)
		}
	}
}

// refuseTry ends a TrySend whose admission failed for now; it never waits.
func (c *Conn) refuseTry(ch *Channel, r *sendReq, err error) bool {
	ch.parked = ch.parked[1:]
	c.finishReq(r, err)
	return true
}

func (c *Conn) finishReq(r *sendReq, err error) {
	if r.assigned {
		c.freeBuffer(r.slot, r.gen)
	}
	c.uncharge(r)
	r.respond(err)
}

// respond reports the request's outcome to its caller without ever blocking the owner.
func (r *sendReq) respond(err error) {
	select {
	case r.reply <- err:
	default:
	}
}

// markSettled records the final close error and fails every send that never completed.
func (c *Conn) markSettled(err error) {
	if c.settled {
		return
	}
	c.settled, c.err = true, err
	for key := range c.timers {
		c.disarm(key)
	}
	for _, ch := range c.chans {
		for _, r := range ch.parked {
			c.finishReq(r, c.sendErrFor(err))
		}
		ch.parked = nil
	}
	for op, r := range c.inflight {
		delete(c.inflight, op)
		c.finishReq(r, c.sendErrFor(err))
	}
	close(c.closed)
}

func (c *Conn) sendErrFor(err error) error {
	if err == nil || errors.Is(err, io.EOF) {
		return ErrClosed
	}
	return err
}

func (c *Conn) closeErr(reason uint32) error {
	switch {
	case c.local.Load():
		return ErrClosed
	case c.cause != nil:
		return c.cause
	}
	switch reason {
	case abi.CloseEof:
		return io.EOF
	case abi.CloseTruncated:
		return ErrTruncated
	case abi.CloseProtocol:
		return ErrProtocol
	case abi.CloseTimeout:
		return ErrTimeout
	}
	return fmt.Errorf("plecto: transport closed (reason %d)", reason)
}

func (c *Conn) arm(key, micros uint64, cmd command) {
	c.disarm(key)
	d := time.Millisecond // margin so the timer never fires before the core's deadline
	if micros > c.now {
		d += time.Duration(micros-c.now) * time.Microsecond
	}
	c.timers[key] = time.AfterFunc(d, func() { c.post(cmd) })
}

// disarm stops a timer and reports whether it was armed.
func (c *Conn) disarm(key uint64) bool {
	t, ok := c.timers[key]
	if ok {
		t.Stop()
		delete(c.timers, key)
	}
	return ok
}

func bufferKey(slot, gen uint32) uint64 { return uint64(slot)<<32 | uint64(gen) }

// alloc pins buf under a free slot in [lo, hi) and a fresh generation. Inbound and outbound
// buffers use separate ranges, so neither direction can starve the other of slots.
func (c *Conn) alloc(lo, hi int, buf []byte, owner *sendReq) (uint32, uint32, bool) {
	for slot := lo; slot < hi; slot++ {
		if c.slotUsed[slot] || c.slotGen[slot] == ^uint32(0) {
			continue
		}
		c.slotUsed[slot] = true
		c.slotGen[slot]++
		c.buffers[bufferKey(uint32(slot), c.slotGen[slot])] = buf
		if owner != nil {
			c.owners[bufferKey(uint32(slot), c.slotGen[slot])] = owner
		}
		return uint32(slot), c.slotGen[slot], true
	}
	return 0, 0, false
}

// freeBuffer drops a pinned buffer. Unknown handles are ignored, so it is safe to repeat.
func (c *Conn) freeBuffer(slot, gen uint32) {
	if _, ok := c.buffers[bufferKey(slot, gen)]; ok && slot < uint32(len(c.slotUsed)) {
		delete(c.buffers, bufferKey(slot, gen))
		c.slotUsed[slot] = false
		if r, ok := c.owners[bufferKey(slot, gen)]; ok { // the copy is gone, so its bytes are free
			delete(c.owners, bufferKey(slot, gen))
			c.uncharge(r)
		}
	}
}

func u32(v uint32) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, v)
	return b
}
