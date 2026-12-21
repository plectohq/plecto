package transport

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/plectohq/plecto/internal/abi"
	coregen "github.com/plectohq/plecto/internal/coregen"
)

const (
	slowPeerSlots = 3
	slowPreviewID = uint32(7)
	slowControlID = uint32(8)
	slowPreview   = uint32(1)
	slowControl   = uint32(2)
)

type slowInput struct {
	event abiEvent
	ack   chan error
}

type slowDelivery struct {
	slot, generation, operation, channel uint32
	buffer                               uint64
	parts                                []string
}

type slowReadComplete struct {
	slot, operation uint32
	kind            uint32
}

type slowCredit struct {
	slot, channel, bytes, slots uint32
}

type slowBuffer struct {
	bytes []byte
	gen   uint32
}

type slowReceiver struct {
	core      *coregen.Module
	started   time.Time
	now       uint64
	inputs    chan slowInput
	delivered chan slowDelivery
	refused   chan uint32
	closed    chan uint32
	readStart chan slowReadComplete
	readDone  chan slowReadComplete
	bufferOut chan uint64
	credits   chan slowCredit
	ready     chan uint32
	errors    chan error
	stopCh    chan struct{}
	stopOnce  sync.Once

	connMu        sync.RWMutex
	conns         [slowPeerSlots]net.Conn
	poolMu        sync.Mutex
	completed     sync.Map
	pendingStarts map[uint32][]slowReadComplete
	pendingDone   map[uint32][]slowReadComplete

	payloadReads atomic.Uint64
	headerReads  atomic.Uint64
	deliveryOps  atomic.Uint64

	pool           map[uint64]slowBuffer
	poolGeneration [abi.MaxConnections]uint32
	poolUsed       [abi.MaxConnections]bool
}

func newSlowReceiver(t *testing.T) *slowReceiver {
	t.Helper()
	core := coregen.New()
	config := make([]byte, abi.ConfigSize+2*abi.ConfigDeclarationSize+len("previewcontrol"))
	binary.LittleEndian.PutUint32(config[abi.ConfigConnectionSlots:], slowPeerSlots)
	binary.LittleEndian.PutUint32(config[abi.ConfigDeclarationCount:], 2)
	binary.LittleEndian.PutUint32(config[abi.ConfigNegotiationTimeoutMicros:], 5_000_000)
	binary.LittleEndian.PutUint64(config[abi.ConfigReceivePayloadLow:], 48)
	binary.LittleEndian.PutUint64(config[abi.ConfigReceiveSlotsLow:], 6)
	binary.LittleEndian.PutUint64(config[abi.ConfigReceiveMetadataLow:], 6*abi.ActionDeliverMaxPayloadBytes)
	binary.LittleEndian.PutUint64(config[abi.ConfigAssemblyTimeoutMicrosLow:], 5_000_000)
	cursor := abi.ConfigSize
	for _, declaration := range []struct {
		id   uint32
		name string
	}{
		{id: slowPreview, name: "preview"},
		{id: slowControl, name: "control"},
	} {
		entry := config[cursor:]
		binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationChannel:], declaration.id)
		windowBytes, windowMessages := uint32(8), uint32(1)
		if declaration.id == slowPreview {
			windowBytes, windowMessages = 16, 2
		}
		binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationWindowBytes:], windowBytes)
		binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationWindowMessages:], windowMessages)
		binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationMessageBytes:], 8)
		binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationNameBytes:], uint32(len(declaration.name)))
		copy(entry[abi.ConfigDeclarationSize:], declaration.name)
		cursor += abi.ConfigDeclarationSize + len(declaration.name)
	}
	mem := *core.Xmemory().Slice()
	copy(mem[core.Xregion(abi.RegionConfig):], config)
	if status := core.Xinit(int32(len(config))); status != 0 {
		t.Fatalf("slow-receiver core init returned %d", status)
	}
	host := &slowReceiver{
		core: core, started: time.Now(), inputs: make(chan slowInput, 128), delivered: make(chan slowDelivery, 16),
		refused: make(chan uint32, 8), closed: make(chan uint32, 8), readDone: make(chan slowReadComplete, 128),
		readStart: make(chan slowReadComplete, 128),
		bufferOut: make(chan uint64, 16), credits: make(chan slowCredit, 16),
		ready: make(chan uint32, 8), errors: make(chan error, 16),
		stopCh: make(chan struct{}), pool: make(map[uint64]slowBuffer),
		pendingStarts: make(map[uint32][]slowReadComplete), pendingDone: make(map[uint32][]slowReadComplete),
	}
	go host.run()
	t.Cleanup(host.stop)
	return host
}

func (h *slowReceiver) stop() {
	h.stopOnce.Do(func() { close(h.stopCh) })
	h.connMu.Lock()
	for _, conn := range h.conns {
		if conn != nil {
			_ = conn.Close()
		}
	}
	h.connMu.Unlock()
}

func (h *slowReceiver) setConn(slot uint32, conn net.Conn) {
	h.connMu.Lock()
	h.conns[slot] = conn
	h.connMu.Unlock()
}

func (h *slowReceiver) conn(slot uint32) net.Conn {
	h.connMu.RLock()
	defer h.connMu.RUnlock()
	return h.conns[slot]
}

func (h *slowReceiver) submit(event abiEvent) error {
	ack := make(chan error, 1)
	select {
	case h.inputs <- slowInput{event: event, ack: ack}:
	case <-h.stopCh:
		return errors.New("slow-receiver harness stopped")
	}
	select {
	case err := <-ack:
		return err
	case <-h.stopCh:
		return errors.New("slow-receiver harness stopped")
	}
}

func (h *slowReceiver) attach(slot, generation uint32) error {
	return h.submit(abiEvent{kind: abi.EventAttach, slot: slot, gen: generation})
}

func (h *slowReceiver) release(delivery slowDelivery) error {
	return h.submit(abiEvent{kind: abi.EventDeliveryReleased, slot: delivery.slot,
		gen: delivery.generation,
		op:  delivery.operation})
}

func (h *slowReceiver) run() {
	for {
		select {
		case input := <-h.inputs:
			if input.event.kind == abi.EventMetadataRead {
				h.completed.Store(input.event.op, struct{}{})
			}
			err := h.step(input.event)
			if err != nil {
				select {
				case h.errors <- err:
				default:
				}
			}
			input.ack <- err
		case <-h.stopCh:
			return
		}
	}
}

func (h *slowReceiver) step(event abiEvent) error {
	if event.slot >= slowPeerSlots {
		return fmt.Errorf("invalid slow-receiver connection slot %d", event.slot)
	}
	metadata := event.meta
	if len(metadata) > abi.CapacityInputMetadata {
		return errors.New("slow-receiver event metadata exceeds ABI input region")
	}
	record := make([]byte, abi.RecordSize)
	binary.LittleEndian.PutUint32(record[abi.RecordKind:], event.kind)
	binary.LittleEndian.PutUint32(record[abi.RecordOperationID:], event.op)
	binary.LittleEndian.PutUint32(record[abi.RecordConnectionSlot:], event.slot)
	generation := event.gen
	if generation == 0 {
		generation = 1
	}
	binary.LittleEndian.PutUint32(record[abi.RecordGeneration:], generation)
	binary.LittleEndian.PutUint32(record[abi.RecordLocalChannelID:], event.channel)
	if len(metadata) != 0 {
		binary.LittleEndian.PutUint32(record[abi.RecordMetadataBytes:], uint32(len(metadata)))
	}
	mem := *h.core.Xmemory().Slice()
	copy(mem[h.core.Xregion(abi.RegionEvents):], record)
	copy(mem[h.core.Xregion(abi.RegionInputMetadata):], metadata)
	now := uint64(time.Since(h.started).Microseconds())
	if now <= h.now {
		now = h.now + 1
	}
	h.now = now
	count := int(h.core.Xstep(1, int32(len(metadata)), int32(uint32(now)), int32(uint32(now>>32))))
	if count < 0 || count > abi.ActionsPerEvent {
		return fmt.Errorf("slow-receiver core step returned %d", count)
	}
	actions := make([]abiAction, count)
	for i := range actions {
		start := h.core.Xregion(abi.RegionActions) + int32(i*abi.RecordSize)
		record := mem[start : start+abi.RecordSize]
		actions[i] = abiAction{
			kind: binary.LittleEndian.Uint32(record[abi.RecordKind:]), op: binary.LittleEndian.Uint32(record[abi.RecordOperationID:]),
			slot: binary.LittleEndian.Uint32(record[abi.RecordConnectionSlot:]), gen: binary.LittleEndian.Uint32(record[abi.RecordGeneration:]),
			channel: binary.LittleEndian.Uint32(record[abi.RecordLocalChannelID:]), record: append([]byte(nil), record...),
		}
		offset := binary.LittleEndian.Uint32(record[abi.RecordMetadataOffset:])
		size := binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:])
		if offset > abi.CapacityOutputMetadata || size > abi.CapacityOutputMetadata-offset {
			return errors.New("slow-receiver action metadata is out of bounds")
		}
		region := h.core.Xregion(abi.RegionOutputMetadata)
		actions[i].meta = append([]byte(nil), mem[region+int32(offset):region+int32(offset+size)]...)
	}
	for _, action := range actions {
		if err := h.action(action); err != nil {
			return err
		}
	}
	return nil
}

func (h *slowReceiver) action(action abiAction) error {
	if action.slot >= slowPeerSlots {
		return fmt.Errorf("core action names invalid connection slot %d", action.slot)
	}
	switch action.kind {
	case abi.ActionWriteFrame:
		conn := h.conn(action.slot)
		if conn == nil {
			return errors.New("core write has no TCP peer")
		}
		if err := writeSlowAll(conn, action.meta); err != nil {
			return err
		}
		if len(action.meta) >= abi.WireHeaderBytes+8 && binary.BigEndian.Uint32(action.meta) == 0x504d0500 {
			h.credits <- slowCredit{slot: action.slot, channel: binary.BigEndian.Uint32(action.meta[4:]),
				bytes: binary.BigEndian.Uint32(action.meta[abi.WireHeaderBytes:]),
				slots: binary.BigEndian.Uint32(action.meta[abi.WireHeaderBytes+4:])}
		}
		return h.step(abiEvent{kind: abi.EventWriteComplete, slot: action.slot, gen: action.gen,
			op: action.op, meta: u32(uint32(len(action.meta)))})
	case abi.ActionReadHeader, abi.ActionReadHello, abi.ActionReadDeclaration, abi.ActionReadDataMetadata:
		if len(action.meta) < abi.ActionReadHeaderSize {
			return errors.New("short slow-receiver read action")
		}
		wanted := binary.LittleEndian.Uint32(action.meta[abi.ActionReadHeaderWantedBytes:])
		if wanted == 0 || wanted > 16_384 {
			return fmt.Errorf("invalid slow-receiver read size %d", wanted)
		}
		conn := h.conn(action.slot)
		if conn == nil {
			return errors.New("core read has no TCP peer")
		}
		if action.kind == abi.ActionReadHeader {
			h.headerReads.Add(1)
			h.readStart <- slowReadComplete{slot: action.slot, operation: action.op, kind: action.kind}
		}
		go h.readMetadata(conn, action, wanted)
		return nil
	case abi.ActionReadPayload:
		if len(action.meta) < abi.ActionReadPayloadSize {
			return errors.New("short slow-receiver payload action")
		}
		capacity := binary.LittleEndian.Uint32(action.meta[abi.ActionReadPayloadBufferCapacityBytes:])
		slot := binary.LittleEndian.Uint32(action.meta[abi.ActionReadPayloadBufferSlot:])
		gen := binary.LittleEndian.Uint32(action.meta[abi.ActionReadPayloadBufferGeneration:])
		offset := binary.LittleEndian.Uint32(action.meta[abi.ActionReadPayloadBufferOffset:])
		wanted := binary.LittleEndian.Uint32(action.meta[abi.ActionReadPayloadWantedBytes:])
		if capacity > 16<<20 || uint64(offset)+uint64(wanted) > uint64(capacity) {
			return errors.New("slow-receiver payload request exceeds its buffer")
		}
		if slot == ^uint32(0) && gen == 0 {
			slot, gen = h.allocateBuffer(capacity)
		} else if !h.bufferExists(slot, gen, capacity) {
			return errors.New("slow-receiver continuation changed its buffer handle")
		}
		h.payloadReads.Add(1)
		conn := h.conn(action.slot)
		go h.readPayload(conn, action, capacity, slot, gen, offset, wanted)
		return nil
	case abi.ActionDeliver:
		h.deliveryOps.Add(1)
		if len(action.meta) < abi.ActionDeliverSize {
			return errors.New("short slow-receiver delivery")
		}
		slot := binary.LittleEndian.Uint32(action.meta[abi.ActionDeliverBufferSlot:])
		gen := binary.LittleEndian.Uint32(action.meta[abi.ActionDeliverBufferGeneration:])
		bytes := binary.LittleEndian.Uint32(action.meta[abi.ActionDeliverPayloadBytes:])
		count := binary.LittleEndian.Uint32(action.meta[abi.ActionDeliverPartCount:])
		buffer, ok := h.buffer(slot, gen)
		if !ok || uint32(len(buffer)) != bytes || count == 0 || count > 64 ||
			len(action.meta) < abi.ActionDeliverSize+int(count)*4 {
			return errors.New("slow-receiver delivery does not match its pinned buffer")
		}
		parts := make([]string, count)
		cursor := uint32(0)
		for i := range parts {
			n := binary.LittleEndian.Uint32(action.meta[abi.ActionDeliverSize+i*4:])
			if uint64(cursor)+uint64(n) > uint64(bytes) {
				return errors.New("slow-receiver part exceeds its buffer")
			}
			parts[i] = string(buffer[cursor : cursor+n])
			cursor += n
		}
		if cursor != bytes {
			return errors.New("slow-receiver part lengths do not cover the payload")
		}
		h.delivered <- slowDelivery{slot: action.slot, generation: action.gen, operation: action.op, channel: action.channel,
			buffer: bufferKey(slot, gen), parts: parts}
		return nil
	case abi.ActionReleaseBuffer:
		if len(action.meta) < abi.ActionReleaseBufferSize {
			return errors.New("short slow-receiver release")
		}
		slot := binary.LittleEndian.Uint32(action.meta[abi.ActionReleaseBufferBufferSlot:])
		gen := binary.LittleEndian.Uint32(action.meta[abi.ActionReleaseBufferBufferGeneration:])
		key := bufferKey(slot, gen)
		if !h.freeBuffer(key) {
			return fmt.Errorf("core released unknown slow-receiver handle %d/%d", slot, gen)
		}
		h.bufferOut <- key
		return nil
	case abi.ActionAttachRefused:
		h.refused <- action.slot
		return nil
	case abi.ActionPeerClosed:
		h.closed <- action.slot
		return nil
	case abi.ActionPeerReady, abi.ActionRemoteReady, abi.ActionNegotiationDeadline, abi.ActionAssemblyDeadline:
		if action.kind == abi.ActionPeerReady {
			h.ready <- action.slot
		}
		return nil
	case abi.ActionAbortStream:
		return fmt.Errorf("core aborted slow-receiver slot %d", action.slot)
	default:
		return fmt.Errorf("unsupported slow-receiver action %d", action.kind)
	}
}

func (h *slowReceiver) readMetadata(conn net.Conn, action abiAction, wanted uint32) {
	data := make([]byte, wanted)
	n, err := io.ReadFull(conn, data)
	if err != nil {
		reason := abi.CloseEof
		if n != 0 {
			reason = abi.CloseTruncated
		}
		_ = h.submit(abiEvent{kind: abi.EventTransportClosed, slot: action.slot, gen: action.gen, meta: u32(uint32(reason))})
		return
	}
	ack := make(chan error, 1)
	h.inputs <- slowInput{event: abiEvent{kind: abi.EventMetadataRead, slot: action.slot, gen: action.gen,
		op: action.op, meta: data}, ack: ack}
	if err := <-ack; err == nil && action.kind == abi.ActionReadHeader {
		h.readDone <- slowReadComplete{slot: action.slot, operation: action.op, kind: action.kind}
	}
}

func (h *slowReceiver) readPayload(conn net.Conn, action abiAction, capacity, slot, gen, offset, wanted uint32) {
	buffer, ok := h.buffer(slot, gen)
	if !ok {
		return
	}
	n, err := io.ReadFull(conn, buffer[offset:offset+wanted])
	if err != nil {
		reason := abi.CloseEof
		if n != 0 {
			reason = abi.CloseTruncated
		}
		_ = h.submit(abiEvent{kind: abi.EventTransportClosed, slot: action.slot, gen: action.gen, meta: u32(uint32(reason))})
		return
	}
	meta := make([]byte, abi.EventPayloadCompleteSize)
	binary.LittleEndian.PutUint32(meta[abi.EventPayloadCompleteBufferCapacityBytes:], capacity)
	binary.LittleEndian.PutUint32(meta[abi.EventPayloadCompleteBufferSlot:], slot)
	binary.LittleEndian.PutUint32(meta[abi.EventPayloadCompleteBufferGeneration:], gen)
	binary.LittleEndian.PutUint32(meta[abi.EventPayloadCompleteBufferOffset:], offset)
	binary.LittleEndian.PutUint32(meta[abi.EventPayloadCompleteWrittenBytes:], wanted)
	_ = h.submit(abiEvent{kind: abi.EventPayloadComplete, slot: action.slot, gen: action.gen,
		op: action.op, meta: meta})
}

func (h *slowReceiver) allocateBuffer(capacity uint32) (uint32, uint32) {
	h.poolMu.Lock()
	defer h.poolMu.Unlock()
	for slot := range h.poolUsed {
		if h.poolUsed[slot] || h.poolGeneration[slot] == ^uint32(0) {
			continue
		}
		h.poolUsed[slot] = true
		h.poolGeneration[slot]++
		key := bufferKey(uint32(slot), h.poolGeneration[slot])
		h.pool[key] = slowBuffer{bytes: make([]byte, capacity), gen: h.poolGeneration[slot]}
		return uint32(slot), h.poolGeneration[slot]
	}
	panic("slow-receiver test buffer pool exhausted")
}

func (h *slowReceiver) bufferExists(slot, gen, capacity uint32) bool {
	buffer, ok := h.buffer(slot, gen)
	return ok && uint32(len(buffer)) == capacity
}

func (h *slowReceiver) buffer(slot, gen uint32) ([]byte, bool) {
	h.poolMu.Lock()
	defer h.poolMu.Unlock()
	buffer, ok := h.pool[bufferKey(slot, gen)]
	return buffer.bytes, ok
}

func (h *slowReceiver) freeBuffer(key uint64) bool {
	h.poolMu.Lock()
	defer h.poolMu.Unlock()
	_, ok := h.pool[key]
	if !ok {
		return false
	}
	delete(h.pool, key)
	h.poolUsed[uint32(key)] = false
	return true
}

func (h *slowReceiver) waitDelivery(t *testing.T, slot, channel uint32, parts ...string) slowDelivery {
	t.Helper()
	select {
	case delivery := <-h.delivered:
		if delivery.slot != slot || delivery.channel != channel || !equalStrings(delivery.parts, parts) {
			t.Fatalf("delivery mismatch: got slot=%d channel=%d parts=%q, want slot=%d channel=%d parts=%q",
				delivery.slot, delivery.channel, delivery.parts, slot, channel, parts)
		}
		return delivery
	case err := <-h.errors:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for slow-receiver delivery")
	}
	return slowDelivery{}
}

func writeSlowAll(conn net.Conn, data []byte) error {
	for len(data) > 0 {
		n, err := conn.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func slowFrame(header, channel uint32, body []byte) []byte {
	frame := make([]byte, abi.WireHeaderBytes+len(body))
	binary.BigEndian.PutUint32(frame, header)
	binary.BigEndian.PutUint32(frame[4:], channel)
	binary.BigEndian.PutUint32(frame[8:], uint32(len(body)))
	copy(frame[abi.WireHeaderBytes:], body)
	return frame
}

func slowDataHeader(channel uint32, payloadBytes uint32) []byte {
	header := make([]byte, abi.WireHeaderBytes)
	binary.BigEndian.PutUint32(header, 0x504d0403)
	binary.BigEndian.PutUint32(header[4:], channel)
	binary.BigEndian.PutUint32(header[8:], 8+payloadBytes)
	return header
}

func slowDataBody(payload string) []byte {
	body := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint32(body, 1<<16)
	binary.BigEndian.PutUint32(body[4:], uint32(len(payload)))
	copy(body[8:], payload)
	return body
}

func slowData(channel uint32, payload string) []byte {
	return append(slowDataHeader(channel, uint32(len(payload))), slowDataBody(payload)...)
}

func slowPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close slow-receiver listener: %v", err)
		}
	}()
	client, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	server, err := listener.Accept()
	if err != nil {
		_ = client.Close()
		t.Fatal(err)
	}
	for _, conn := range []net.Conn{client, server} {
		if tcp, ok := conn.RemoteAddr().(*net.TCPAddr); !ok || !tcp.IP.IsLoopback() {
			t.Fatalf("slow-receiver test connection is not loopback: %v", conn.RemoteAddr())
		}
		_ = conn.SetDeadline(time.Now().Add(8 * time.Second))
	}
	return server, client
}

func slowHandshake(t *testing.T, client net.Conn) {
	t.Helper()
	frames := [][]byte{
		slowFrame(0x504d0100, 0, []byte{0, 0, 0, 1, 0, 0, 0, 0}),
		slowDeclaration(slowPreviewID, "preview"),
		slowDeclaration(slowControlID, "control"),
		slowFrame(0x504d0300, 0, nil),
	}
	for _, frame := range frames {
		if err := writeSlowAll(client, frame); err != nil {
			t.Fatalf("write slow-receiver handshake: %v", err)
		}
	}
	for {
		header := make([]byte, abi.WireHeaderBytes)
		if _, err := io.ReadFull(client, header); err != nil {
			t.Fatalf("read slow-receiver handshake: %v", err)
		}
		size := binary.BigEndian.Uint32(header[8:])
		if size > 256 {
			t.Fatalf("slow-receiver handshake frame is too large: %d", size)
		}
		body := make([]byte, size)
		if _, err := io.ReadFull(client, body); err != nil {
			t.Fatalf("read slow-receiver handshake body: %v", err)
		}
		if binary.BigEndian.Uint32(header) == 0x504d0300 {
			return
		}
	}
}

func slowDeclaration(channel uint32, name string) []byte {
	body := make([]byte, 12+len(name))
	windowBytes, windowMessages := uint32(8), uint32(1)
	if channel == slowPreviewID {
		windowBytes, windowMessages = 16, 2
	}
	binary.BigEndian.PutUint32(body, windowBytes)
	binary.BigEndian.PutUint32(body[4:], windowMessages)
	binary.BigEndian.PutUint32(body[8:], 8)
	copy(body[12:], name)
	return slowFrame(0x504d0200, channel, body)
}

type slowPeer struct {
	server net.Conn
	client net.Conn
	slot   uint32
}

func startSlowPeer(t *testing.T, h *slowReceiver, slot, generation uint32) slowPeer {
	t.Helper()
	server, client := slowPair(t)
	for _, conn := range []net.Conn{server, client} {
		_ = conn.SetDeadline(time.Now().Add(8 * time.Second))
	}
	h.setConn(slot, server)
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	if err := h.attach(slot, generation); err != nil {
		t.Fatalf("attach slow-receiver peer %d: %v", slot, err)
	}
	slowHandshake(t, client)
	select {
	case ready := <-h.ready:
		if ready != slot {
			t.Fatalf("peer-ready slot %d, want %d", ready, slot)
		}
	case err := <-h.errors:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatalf("peer %d did not become ready", slot)
	}
	return slowPeer{server: server, client: client, slot: slot}
}

func waitSlowRead(t *testing.T, h *slowReceiver, slot uint32) uint32 {
	t.Helper()
	for len(h.pendingStarts[slot]) > 0 {
		pending := h.pendingStarts[slot]
		h.pendingStarts[slot] = pending[1:]
		if _, completed := h.completed.Load(pending[0].operation); !completed {
			return pending[0].operation
		}
	}
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for {
		select {
		case started := <-h.readStart:
			if _, completed := h.completed.Load(started.operation); completed {
				continue
			}
			if started.slot != slot || started.kind != abi.ActionReadHeader {
				h.pendingStarts[started.slot] = append(h.pendingStarts[started.slot], started)
				continue
			}
			return started.operation
		case err := <-h.errors:
			t.Fatal(err)
			return 0
		case <-timer.C:
			t.Fatalf("timed out waiting for header read on slot %d", slot)
			return 0
		}
	}
}

func waitSlowReadComplete(t *testing.T, h *slowReceiver, slot, operation uint32) {
	t.Helper()
	if pending := h.pendingDone[slot]; len(pending) > 0 {
		for i, done := range pending {
			if done.operation == operation {
				h.pendingDone[slot] = append(pending[:i], pending[i+1:]...)
				return
			}
		}
	}
	select {
	case done := <-h.readDone:
		if done.slot != slot || done.operation != operation || done.kind != abi.ActionReadHeader {
			h.pendingDone[done.slot] = append(h.pendingDone[done.slot], done)
			waitSlowReadComplete(t, h, slot, operation)
		}
	case err := <-h.errors:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for header operation %d", operation)
	}
}

func waitSlowRelease(t *testing.T, h *slowReceiver, want uint64) {
	t.Helper()
	select {
	case got := <-h.bufferOut:
		if got != want {
			t.Fatalf("released handle %d, want %d", got, want)
		}
	case err := <-h.errors:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for handle %d release", want)
	}
}

func waitSlowCredit(t *testing.T, h *slowReceiver, slot, channel, bytes, slots uint32) {
	t.Helper()
	select {
	case credit := <-h.credits:
		if credit.slot != slot || credit.channel != channel || credit.bytes != bytes || credit.slots != slots {
			t.Fatalf("credit mismatch: got %+v, want slot=%d channel=%d bytes=%d slots=%d",
				credit, slot, channel, bytes, slots)
		}
	case err := <-h.errors:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for slot %d channel %d credit", slot, channel)
	}
}

func writeSlowMessage(t *testing.T, h *slowReceiver, peer slowPeer, channel uint32, payload string) {
	t.Helper()
	op := waitSlowRead(t, h, peer.slot)
	if err := writeSlowAll(peer.client, slowData(channel, payload)); err != nil {
		t.Fatalf("write slot %d channel %d message: %v", peer.slot, channel, err)
	}
	waitSlowReadComplete(t, h, peer.slot, op)
}

func TestSlowPreviewDoesNotBlockControlOrOtherPeer(t *testing.T) {
	h := newSlowReceiver(t)
	previewPeer := startSlowPeer(t, h, 0, 1)
	otherPeer := startSlowPeer(t, h, 1, 1)

	if err := h.attach(2, 1); err != nil {
		t.Fatalf("submit over-budget attachment: %v", err)
	}
	select {
	case slot := <-h.refused:
		if slot != 2 {
			t.Fatalf("refused slot %d, want 2", slot)
		}
	case err := <-h.errors:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatal("shared receive budget did not refuse the third peer")
	}

	writeSlowMessage(t, h, previewPeer, slowPreview, "p1")
	preview := h.waitDelivery(t, 0, slowPreview, "p1")
	writeSlowMessage(t, h, previewPeer, slowControl, "c1")
	control := h.waitDelivery(t, 0, slowControl, "c1")
	if preview.operation == control.operation || preview.buffer == control.buffer {
		t.Fatalf("held channel deliveries share operation or buffer: preview=%+v control=%+v", preview, control)
	}
	if err := h.release(control); err != nil {
		t.Fatalf("release control while preview remains held: %v", err)
	}
	waitSlowRelease(t, h, control.buffer)
	waitSlowCredit(t, h, 0, slowControl, 2, 1)

	writeSlowMessage(t, h, otherPeer, slowControl, "cb")
	otherControl := h.waitDelivery(t, 1, slowControl, "cb")
	if err := h.release(otherControl); err != nil {
		t.Fatalf("release second-peer control during first-peer preview hold: %v", err)
	}
	waitSlowRelease(t, h, otherControl.buffer)
	waitSlowCredit(t, h, 1, slowControl, 2, 1)
	if !h.bufferExists(uint32(preview.buffer>>32), uint32(preview.buffer), 2) {
		t.Fatal("second peer's control release freed the first peer's held preview buffer")
	}

	parkedHeaderOp := waitSlowRead(t, h, 0)
	parkedPayloadReads := h.payloadReads.Load()
	parkedHeaderReads := h.headerReads.Load()
	parkedDeliveries := h.deliveryOps.Load()
	if err := writeSlowAll(previewPeer.client, slowDataHeader(slowPreview, 2)); err != nil {
		t.Fatal(err)
	}
	waitSlowReadComplete(t, h, 0, parkedHeaderOp)
	if h.payloadReads.Load() != parkedPayloadReads || h.headerReads.Load() != parkedHeaderReads ||
		h.deliveryOps.Load() != parkedDeliveries || len(h.delivered) != 0 {
		t.Fatalf("parked preview FIRST emitted more work: payloadReads=%d/%d headerReads=%d/%d deliveries=%d/%d pending=%d",
			h.payloadReads.Load(), parkedPayloadReads, h.headerReads.Load(), parkedHeaderReads,
			h.deliveryOps.Load(), parkedDeliveries, len(h.delivered))
	}
	if err := writeSlowAll(previewPeer.client, slowDataBody("p2")); err != nil {
		t.Fatal(err)
	}
	if err := h.release(preview); err != nil {
		t.Fatalf("release first preview: %v", err)
	}
	waitSlowRelease(t, h, preview.buffer)
	waitSlowCredit(t, h, 0, slowPreview, 2, 1)
	secondPreview := h.waitDelivery(t, 0, slowPreview, "p2")
	if secondPreview.operation == preview.operation || secondPreview.buffer == preview.buffer {
		t.Fatalf("resumed preview reused a live operation or handle: first=%+v second=%+v", preview, secondPreview)
	}
	if err := h.release(secondPreview); err != nil {
		t.Fatalf("release resumed preview: %v", err)
	}
	waitSlowRelease(t, h, secondPreview.buffer)
	waitSlowCredit(t, h, 0, slowPreview, 2, 1)

	writeSlowMessage(t, h, otherPeer, slowPreview, "p3")
	closingPreview := h.waitDelivery(t, 1, slowPreview, "p3")
	writeSlowMessage(t, h, otherPeer, slowControl, "c3")
	closingControl := h.waitDelivery(t, 1, slowControl, "c3")
	if closingPreview.operation == closingControl.operation || closingPreview.buffer == closingControl.buffer {
		t.Fatalf("closure deliveries share an operation or buffer: preview=%+v control=%+v",
			closingPreview, closingControl)
	}
	_ = otherPeer.client.Close()
	select {
	case slot := <-h.closed:
		if slot != 1 {
			t.Fatalf("closed slot %d, want 1", slot)
		}
	case err := <-h.errors:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatal("second peer closure was not reported")
	}
	_ = otherPeer.server.Close()
	if err := h.release(closingControl); err != nil {
		t.Fatalf("release closed control delivery: %v", err)
	}
	waitSlowRelease(t, h, closingControl.buffer)
	if err := h.release(closingPreview); err != nil {
		t.Fatalf("release closed preview delivery: %v", err)
	}
	waitSlowRelease(t, h, closingPreview.buffer)
	if len(h.credits) != 0 {
		t.Fatalf("closed peer received %d unexpected credit frames", len(h.credits))
	}

	server, client := slowPair(t)
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	h.setConn(1, server)
	if err := h.attach(1, 2); err != nil {
		t.Fatalf("re-attach released second-peer slot: %v", err)
	}
	slowHandshake(t, client)
	select {
	case slot := <-h.ready:
		if slot != 1 {
			t.Fatalf("reconnected slot %d, want 1", slot)
		}
	case err := <-h.errors:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatal("released aggregate reservation was not available to a replacement peer")
	}
	_ = client.Close()
}
