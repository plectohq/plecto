package transport

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/plectohq/plecto/internal/abi"
	coregen "github.com/plectohq/plecto/internal/coregen"
)

const (
	connSlot   = uint32(0)
	connGen    = uint32(1)
	bufferSlot = uint32(1)
)

type coreHost struct {
	core           *coregen.Module
	conn           net.Conn
	now            uint64
	started        time.Time
	buffers        map[uint64][]byte
	rxFrame        []byte
	ready          bool
	deliveries     int
	credits        int
	localDone      int
	releases       int
	frames         [][]byte
	results        map[uint32]uint32
	closeRequested bool
	pendingReads   []abiAction
	pendingWrites  []abiAction
	pendingEvents  []abiEvent
	pendingSends   []sendIntent
	trace          []string
	writeCalls     uint32
	writtenBytes   uint64
	stepDepth      int
}

type sendIntent struct {
	accepted   bool
	generation uint32
	parts      []string
}

type abiEvent struct {
	kind, op, slot, gen, channel uint32
	meta                         []byte
}

type abiAction struct {
	kind, op, slot, gen, channel uint32
	record                       []byte
	meta                         []byte
}

func newCoreHost(conn net.Conn, localBytes uint32, localSlots uint32) (*coreHost, error) {
	core := coregen.New()
	if core.Xabi_version() != 1 {
		return nil, errors.New("generated core ABI revision mismatch")
	}
	mem := *core.Xmemory().Slice()
	config := make([]byte, abi.ConfigSize+abi.ConfigDeclarationSize+len("control"))
	binary.LittleEndian.PutUint32(config[abi.ConfigConnectionSlots:], 1)
	binary.LittleEndian.PutUint32(config[abi.ConfigDeclarationCount:], 1)
	binary.LittleEndian.PutUint32(config[abi.ConfigNegotiationTimeoutMicros:], 5_000_000)
	binary.LittleEndian.PutUint64(config[abi.ConfigReceivePayloadLow:], 1<<20)
	binary.LittleEndian.PutUint64(config[abi.ConfigReceiveSlotsLow:], 8)
	binary.LittleEndian.PutUint64(config[abi.ConfigReceiveMetadataLow:], 4096)
	binary.LittleEndian.PutUint64(config[abi.ConfigAssemblyTimeoutMicrosLow:], 5_000_000)
	decl := config[abi.ConfigSize:]
	binary.LittleEndian.PutUint32(decl[abi.ConfigDeclarationChannel:], 7)
	binary.LittleEndian.PutUint32(decl[abi.ConfigDeclarationWindowBytes:], localBytes)
	binary.LittleEndian.PutUint32(decl[abi.ConfigDeclarationWindowMessages:], localSlots)
	binary.LittleEndian.PutUint32(decl[abi.ConfigDeclarationMessageBytes:], localBytes)
	binary.LittleEndian.PutUint32(decl[abi.ConfigDeclarationNameBytes:], uint32(len("control")))
	copy(decl[abi.ConfigDeclarationSize:], "control")
	copy(mem[core.Xregion(abi.RegionConfig):], config)
	if status := core.Xinit(int32(len(config))); status != 0 {
		return nil, fmt.Errorf("core init returned %d", status)
	}
	h := &coreHost{core: core, conn: conn, started: time.Now(), buffers: make(map[uint64][]byte), results: make(map[uint32]uint32)}
	return h, nil
}

func (h *coreHost) start() error {
	return h.step(abiEvent{kind: abi.EventAttach, slot: connSlot, gen: connGen})
}

func (h *coreHost) step(events ...abiEvent) error {
	h.stepDepth++
	defer func() { h.stepDepth-- }()
	if len(events) == 0 || len(events) > abi.BatchSlots {
		return errors.New("invalid event batch size")
	}
	eventBytes := make([]byte, len(events)*abi.RecordSize)
	metadata := make([]byte, 0, abi.CapacityInputMetadata)
	for i, event := range events {
		rec := eventBytes[i*abi.RecordSize:]
		binary.LittleEndian.PutUint32(rec[abi.RecordKind:], event.kind)
		binary.LittleEndian.PutUint32(rec[abi.RecordOperationID:], event.op)
		binary.LittleEndian.PutUint32(rec[abi.RecordConnectionSlot:], connSlot)
		binary.LittleEndian.PutUint32(rec[abi.RecordGeneration:], connGen)
		binary.LittleEndian.PutUint32(rec[abi.RecordLocalChannelID:], event.channel)
		if len(event.meta) > 0 {
			if len(metadata) > abi.CapacityInputMetadata-len(event.meta) {
				return errors.New("event metadata exceeds ABI input region")
			}
			binary.LittleEndian.PutUint32(rec[abi.RecordMetadataOffset:], uint32(len(metadata)))
			binary.LittleEndian.PutUint32(rec[abi.RecordMetadataBytes:], uint32(len(event.meta)))
			metadata = append(metadata, event.meta...)
		}
	}
	mem := *h.core.Xmemory().Slice()
	copy(mem[h.core.Xregion(abi.RegionEvents):], eventBytes)
	copy(mem[h.core.Xregion(abi.RegionInputMetadata):], metadata)
	elapsed := uint64(time.Since(h.started).Microseconds())
	if elapsed <= h.now {
		elapsed = h.now + 1
	}
	h.now = elapsed
	count := int(h.core.Xstep(int32(len(events)), int32(len(metadata)), int32(uint32(h.now)), int32(uint32(h.now>>32))))
	if count < 0 || count > len(events)*abi.ActionsPerEvent {
		return fmt.Errorf("core step returned %d", count)
	}
	actions := make([]abiAction, count)
	for i := range actions {
		start := h.core.Xregion(abi.RegionActions) + int32(i*abi.RecordSize)
		rec := mem[start : start+abi.RecordSize]
		actions[i] = abiAction{
			kind:    binary.LittleEndian.Uint32(rec[abi.RecordKind:]),
			op:      binary.LittleEndian.Uint32(rec[abi.RecordOperationID:]),
			slot:    binary.LittleEndian.Uint32(rec[abi.RecordConnectionSlot:]),
			gen:     binary.LittleEndian.Uint32(rec[abi.RecordGeneration:]),
			channel: binary.LittleEndian.Uint32(rec[abi.RecordLocalChannelID:]),
			record:  append([]byte(nil), rec...),
		}
		off := binary.LittleEndian.Uint32(rec[abi.RecordMetadataOffset:])
		n := binary.LittleEndian.Uint32(rec[abi.RecordMetadataBytes:])
		if n != 0 {
			if off > abi.CapacityOutputMetadata || n > abi.CapacityOutputMetadata-off {
				return errors.New("core action metadata exceeds output region")
			}
			region := h.core.Xregion(abi.RegionOutputMetadata)
			actions[i].meta = append([]byte(nil), mem[region+int32(off):region+int32(off+n)]...)
		}
		h.addTrace(fmt.Sprintf("step action kind=%d op=%d metadata=%d", actions[i].kind, actions[i].op, n))
	}
	for _, action := range actions {
		if action.kind == abi.ActionWriteFrame || action.kind == abi.ActionWriteDataFrame {
			h.pendingWrites = append(h.pendingWrites, action)
		} else if isReadAction(action.kind) {
			h.pendingReads = append(h.pendingReads, action)
		} else if err := h.readAction(action); err != nil {
			return err
		}
	}
	for len(h.pendingEvents) > 0 {
		event := h.pendingEvents[0]
		h.pendingEvents = h.pendingEvents[1:]
		if err := h.step(event); err != nil {
			return err
		}
	}
	for len(h.pendingWrites) > 0 {
		action := h.pendingWrites[0]
		h.pendingWrites = h.pendingWrites[1:]
		if err := h.writeAction(action); err != nil {
			return err
		}
	}
	return h.drainQueuedReads()
}

func (h *coreHost) drainQueuedReads() error {
	if h.stepDepth > 1 {
		return nil
	}
	return drainOwnerQueue(
		&h.pendingSends,
		&h.pendingReads,
		h.settleQueuedClose,
		func(intent sendIntent) error {
			return h.send(intent.accepted, intent.generation, intent.parts...)
		},
		h.readAction,
	)
}

func drainOwnerQueue(
	sends *[]sendIntent,
	reads *[]abiAction,
	settleClose func() (bool, error),
	send func(sendIntent) error,
	read func(abiAction) error,
) error {
	for {
		closed, err := settleClose()
		if err != nil {
			return err
		}
		if closed {
			return nil
		}
		if len(*sends) > 0 {
			intent := (*sends)[0]
			*sends = (*sends)[1:]
			if err := send(intent); err != nil {
				return err
			}
			continue
		}
		if len(*reads) == 0 {
			return nil
		}
		action := (*reads)[0]
		*reads = (*reads)[1:]
		if err := read(action); err != nil {
			return err
		}
	}
}

func (h *coreHost) settleQueuedClose() (bool, error) {
	if !h.closeRequested {
		return false, nil
	}
	h.closeRequested = false
	_ = h.conn.Close()
	return true, h.step(abiEvent{kind: abi.EventTransportClosed, meta: u32(abi.CloseEof)})
}

func isReadAction(kind uint32) bool {
	return kind == abi.ActionReadHeader || kind == abi.ActionReadHello || kind == abi.ActionReadDeclaration ||
		kind == abi.ActionReadDataMetadata || kind == abi.ActionReadPayload
}

func (h *coreHost) writeAction(action abiAction) error {
	frame := action.meta
	if action.kind == abi.ActionWriteDataFrame {
		if len(action.meta) < abi.ActionWriteDataFrameSize {
			return errors.New("short DATA frame action metadata")
		}
		bufferSlot := binary.LittleEndian.Uint32(action.meta[abi.ActionWriteDataFrameBufferSlot:])
		bufferGen := binary.LittleEndian.Uint32(action.meta[abi.ActionWriteDataFrameBufferGeneration:])
		buffer, ok := h.buffers[bufferKey(bufferSlot, bufferGen)]
		if !ok {
			return errors.New("DATA action names an unpinned buffer")
		}
		sendOp := binary.LittleEndian.Uint32(action.meta[abi.ActionWriteDataFrameSendOperationID:])
		if err := h.step(abiEvent{kind: abi.EventSendWriteStarted, op: sendOp}); err != nil {
			return err
		}
		h.addTrace(fmt.Sprintf("DATA write start send-op=%d write-op=%d prefix=%d payload=%d", sendOp,
			action.op, 12+int(binary.BigEndian.Uint32(action.meta[8:12]))-int(action.payloadBytes()), action.payloadBytes()))
		prefixBytes := 12 + int(binary.BigEndian.Uint32(action.meta[8:12])) - int(action.payloadBytes())
		offset := action.bufferOffset()
		payloadEnd := offset + int(action.payloadBytes())
		if prefixBytes < 12 || prefixBytes > 272 || offset < 0 {
			return errors.New("DATA action exceeds pinned prefix or buffer")
		}
		if payloadEnd > len(buffer) {
			return errors.New("DATA action exceeds pinned buffer")
		}
		frame = append(append([]byte(nil), action.meta[:prefixBytes]...), buffer[offset:payloadEnd]...)
	}
	if len(frame) == 0 {
		return errors.New("write action has no bytes")
	}
	written := 0
	chunkIndex := 0
	frameCalls := 0
	for written < len(frame) {
		limit := []int{1, 3, 5}[chunkIndex%3]
		chunkIndex++
		end := written + limit
		if end > len(frame) {
			end = len(frame)
		}
		n, err := h.conn.Write(frame[written:end])
		if err != nil {
			return err
		}
		if n <= 0 || n > end-written {
			return io.ErrShortWrite
		}
		written += n
		h.writeCalls++
		frameCalls++
		h.writtenBytes += uint64(n)
	}
	if action.kind == abi.ActionWriteDataFrame {
		h.frames = append(h.frames, append([]byte(nil), frame...))
		h.addTrace(fmt.Sprintf("DATA write complete op=%d bytes=%d calls=%d", action.op, written, frameCalls))
	}
	if action.kind == abi.ActionWriteFrame {
		return h.step(abiEvent{kind: abi.EventWriteComplete, op: action.op, meta: u32(uint32(written))})
	}
	return h.step(abiEvent{kind: abi.EventWriteComplete, op: action.op, meta: u32(uint32(written))})
}

func (a abiAction) bufferOffset() int {
	return int(binary.LittleEndian.Uint32(a.meta[abi.ActionWriteDataFrameBufferOffset:]))
}
func (a abiAction) payloadBytes() uint32 {
	return binary.LittleEndian.Uint32(a.meta[abi.ActionWriteDataFramePayloadBytes:])
}

func (h *coreHost) readAction(action abiAction) error {
	switch action.kind {
	case abi.ActionReadHeader, abi.ActionReadHello, abi.ActionReadDeclaration, abi.ActionReadDataMetadata:
		if len(action.meta) < abi.ActionReadHeaderSize {
			return errors.New("short read action metadata")
		}
		want := int(binary.LittleEndian.Uint32(action.meta[abi.ActionReadHeaderWantedBytes:]))
		if want < 1 || want > 16_384 {
			return fmt.Errorf("invalid read size %d", want)
		}
		data := make([]byte, want)
		h.addTrace(fmt.Sprintf("read start kind=%d op=%d requested=%d", action.kind, action.op, want))
		if err := h.readExact(data); err != nil {
			return fmt.Errorf("read kind=%d op=%d requested=%d: %w", action.kind, action.op, want, err)
		}
		h.addTrace(fmt.Sprintf("read complete kind=%d op=%d bytes=%d", action.kind, action.op, len(data)))
		if action.kind == abi.ActionReadHeader {
			h.rxFrame = append([]byte(nil), data...)
		} else {
			h.rxFrame = append(h.rxFrame, data...)
		}
		if err := h.markFrame(); err != nil {
			return err
		}
		return h.step(abiEvent{kind: abi.EventMetadataRead, op: action.op, meta: data})
	case abi.ActionReadPayload:
		if len(action.meta) < abi.ActionReadPayloadSize {
			return errors.New("short payload read action metadata")
		}
		capacity := binary.LittleEndian.Uint32(action.meta[abi.ActionReadPayloadBufferCapacityBytes:])
		slot := binary.LittleEndian.Uint32(action.meta[abi.ActionReadPayloadBufferSlot:])
		gen := binary.LittleEndian.Uint32(action.meta[abi.ActionReadPayloadBufferGeneration:])
		offset := binary.LittleEndian.Uint32(action.meta[abi.ActionReadPayloadBufferOffset:])
		want := binary.LittleEndian.Uint32(action.meta[abi.ActionReadPayloadWantedBytes:])
		buf := make([]byte, int(capacity))
		if uint64(offset)+uint64(want) > uint64(capacity) {
			return errors.New("payload request exceeds buffer")
		}
		if err := h.readExact(buf[offset : offset+want]); err != nil {
			return fmt.Errorf("payload read op=%d requested=%d: %w", action.op, want, err)
		}
		h.rxFrame = append(h.rxFrame, buf[offset:offset+want]...)
		meta := make([]byte, abi.EventPayloadCompleteSize)
		binary.LittleEndian.PutUint32(meta[abi.EventPayloadCompleteBufferCapacityBytes:], capacity)
		binary.LittleEndian.PutUint32(meta[abi.EventPayloadCompleteBufferSlot:], slot)
		binary.LittleEndian.PutUint32(meta[abi.EventPayloadCompleteBufferGeneration:], gen)
		binary.LittleEndian.PutUint32(meta[abi.EventPayloadCompleteBufferOffset:], offset)
		binary.LittleEndian.PutUint32(meta[abi.EventPayloadCompleteWrittenBytes:], want)
		if err := h.markFrame(); err != nil {
			return err
		}
		return h.step(abiEvent{kind: abi.EventPayloadComplete, op: action.op, meta: meta})
	case abi.ActionPeerReady:
		h.ready = true
		h.pendingSends = append(h.pendingSends,
			sendIntent{accepted: true, generation: 1, parts: []string{"hi", ""}},
			sendIntent{accepted: false, generation: 2, parts: []string{"hey"}})
		return nil
	case abi.ActionPeerClosed:
		return nil
	case abi.ActionDeliver:
		h.deliveries++
		if len(action.meta) < abi.ActionDeliverSize {
			return errors.New("short delivery metadata")
		}
		if binary.LittleEndian.Uint32(action.meta[abi.ActionDeliverPayloadBytes:]) != 2 {
			return errors.New("unexpected DATA delivery size")
		}
		h.pendingEvents = append(h.pendingEvents, abiEvent{kind: abi.EventDeliveryReleased, op: action.op})
		return nil
	case abi.ActionReleaseBuffer:
		if len(action.meta) < abi.ActionReleaseBufferSize {
			return errors.New("short release metadata")
		}
		h.releases++
		delete(h.buffers, bufferKey(binary.LittleEndian.Uint32(action.meta[abi.ActionReleaseBufferBufferSlot:]),
			binary.LittleEndian.Uint32(action.meta[abi.ActionReleaseBufferBufferGeneration:])))
		return nil
	case abi.ActionSendLocalDone:
		h.localDone++
		return nil
	case abi.ActionSendResult:
		if len(action.meta) < abi.ActionSendResultSize {
			return errors.New("short send_result metadata")
		}
		h.results[action.op] = binary.LittleEndian.Uint32(action.meta[abi.ActionSendResultResult:])
		return nil
	case abi.ActionRemoteReady, abi.ActionNegotiationDeadline, abi.ActionAssemblyDeadline:
		return nil
	case abi.ActionAbortStream, abi.ActionAttachRefused:
		return errors.New("core aborted the loopback connection")
	default:
		return fmt.Errorf("unsupported core action %d", action.kind)
	}
}

func (h *coreHost) readExact(dst []byte) error {
	chunkIndex := 0
	for offset := 0; offset < len(dst); {
		limit := []int{1, 3, 5}[chunkIndex%3]
		chunkIndex++
		end := offset + limit
		if end > len(dst) {
			end = len(dst)
		}
		n, err := io.ReadFull(h.conn, dst[offset:end])
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrNoProgress
		}
		offset += n
	}
	return nil
}

func (h *coreHost) send(expectAccepted bool, generation uint32, parts ...string) error {
	payloadBytes := 0
	for _, part := range parts {
		payloadBytes += len(part)
	}
	buffer := make([]byte, payloadBytes)
	lengths := make([]uint32, len(parts))
	position := 0
	for i, part := range parts {
		copy(buffer[position:], part)
		position += len(part)
		lengths[i] = uint32(len(part))
	}
	key := bufferKey(bufferSlot, generation)
	if _, exists := h.buffers[key]; !exists {
		h.buffers[key] = buffer
	}
	operation := 700 + generation
	meta := make([]byte, abi.EventSubmitSendPartLength0+len(parts)*4)
	binary.LittleEndian.PutUint32(meta[abi.EventSubmitSendBufferSlot:], bufferSlot)
	binary.LittleEndian.PutUint32(meta[abi.EventSubmitSendBufferGeneration:], generation)
	binary.LittleEndian.PutUint32(meta[abi.EventSubmitSendPayloadBytes:], uint32(payloadBytes))
	binary.LittleEndian.PutUint32(meta[abi.EventSubmitSendPartCount:], uint32(len(parts)))
	for i, length := range lengths {
		binary.LittleEndian.PutUint32(meta[abi.EventSubmitSendPartLength0+i*4:], length)
	}
	if err := h.step(abiEvent{kind: abi.EventSubmitSend, op: operation, channel: 7, meta: meta}); err != nil {
		return err
	}
	result, exists := h.takeSendResult(operation)
	if !exists {
		return fmt.Errorf("send operation %d has no admission result", operation)
	}
	accepted := result == 1
	if accepted != expectAccepted {
		return fmt.Errorf("send generation %d accepted=%v, want %v", generation, accepted, expectAccepted)
	}
	return nil
}

func (h *coreHost) takeSendResult(operation uint32) (uint32, bool) {
	result, exists := h.results[operation]
	if exists {
		delete(h.results, operation)
	}
	return result, exists
}

func (h *coreHost) markFrame() error {
	if len(h.rxFrame) < 12 {
		return nil
	}
	bodyBytes := int(binary.BigEndian.Uint32(h.rxFrame[8:12]))
	if bodyBytes > 16_384 {
		return errors.New("received frame exceeds wire body limit")
	}
	if len(h.rxFrame) != 12+bodyBytes {
		return nil
	}
	frame := append([]byte(nil), h.rxFrame...)
	h.rxFrame = nil
	if frame[2] != 5 {
		return nil
	}
	wantBytes := uint32(2)
	if h.credits == 1 {
		wantBytes = 3
	}
	if binary.BigEndian.Uint16(frame[:2]) != 0x504d || frame[3] != 0 || binary.BigEndian.Uint32(frame[8:12]) != 8 ||
		binary.BigEndian.Uint32(frame[4:8]) != 3 || binary.BigEndian.Uint32(frame[12:16]) != wantBytes ||
		binary.BigEndian.Uint32(frame[16:20]) != 1 {
		return errors.New("unexpected returned CREDIT fields")
	}
	h.credits++
	if h.credits == 1 {
		h.pendingSends = append(h.pendingSends, sendIntent{accepted: true, generation: 2, parts: []string{"hey"}})
		return nil
	}
	if h.credits == 2 {
		h.closeRequested = true
		return nil
	}
	return errors.New("received an unexpected extra CREDIT")
}

func bufferKey(slot, generation uint32) uint64 {
	return uint64(slot)<<32 | uint64(generation)
}

func (h *coreHost) addTrace(entry string) {
	if len(h.trace) < 64 {
		h.trace = append(h.trace, entry)
	}
}

func u32(value uint32) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, value)
	return b
}
