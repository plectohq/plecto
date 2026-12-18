package wire

import (
	"encoding/binary"
	"fmt"
	"io"
)

const (
	MaxWindowBytes    = 64 << 20
	MaxWindowMessages = 4096
	MaxMessageBytes   = 16 << 20
)

type Declaration struct {
	ID             uint32
	Name           string
	WindowBytes    uint32
	WindowMessages uint32
	MessageBytes   uint32
}

type window struct {
	Declaration
	bytes, slots uint32
}

func (w *window) reserve(size uint64) bool {
	if size > uint64(w.MessageBytes) || size > uint64(w.WindowBytes-w.bytes) || w.slots == w.WindowMessages {
		return false
	}
	w.bytes += uint32(size)
	w.slots++
	return true
}

func (w *window) release(bytes, slots uint32) bool {
	if slots == 0 || slots > w.slots || bytes > w.bytes {
		return false
	}
	w.bytes -= bytes
	w.slots -= slots
	return true
}

type assembly struct {
	lengths []uint32
	payload []byte
	used    int
}

// Decoder checks one inbound stream against the local manifest and the
// fixture writer's outbound reservations. Calls must be serialized.
type Decoder struct {
	reader               io.Reader
	local, remote        [MaxChannels + 1]window
	activeIn, activeOut  [MaxChannels + 1]bool
	pending              [MaxChannels + 1]*assembly
	hello, ready, issued bool
	err                  error
}

func NewDecoder(reader io.Reader, local []Declaration) (*Decoder, error) {
	d := &Decoder{reader: reader}
	for _, channel := range local {
		if err := register(&d.local, channel); err != nil {
			return nil, err
		}
	}
	return d, nil
}

func register(manifest *[MaxChannels + 1]window, channel Declaration) error {
	if channel.ID == 0 || channel.ID > MaxChannels || manifest[channel.ID].ID != 0 {
		return fmt.Errorf("invalid or duplicate declaration ID %d", channel.ID)
	}
	if len(channel.Name) < 1 || len(channel.Name) > 128 {
		return fmt.Errorf("invalid channel name length %d", len(channel.Name))
	}
	for i := 0; i < len(channel.Name); i++ {
		c := channel.Name[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case c == '.', c == '_', c == '/', c == '-':
		default:
			return fmt.Errorf("invalid channel name byte %#x", c)
		}
	}
	if channel.WindowBytes == 0 || channel.WindowBytes > MaxWindowBytes ||
		channel.WindowMessages == 0 || channel.WindowMessages > MaxWindowMessages ||
		channel.MessageBytes == 0 || channel.MessageBytes > MaxMessageBytes ||
		channel.MessageBytes > channel.WindowBytes {
		return fmt.Errorf("invalid limits for channel %d", channel.ID)
	}
	for _, entry := range manifest {
		if entry.Name == channel.Name {
			return fmt.Errorf("duplicate channel name %q", channel.Name)
		}
	}
	manifest[channel.ID].Declaration = channel
	return nil
}

// ReadyIssued records that the ordered writer accepted local READY.
func (d *Decoder) ReadyIssued() {
	d.issued = true
}

// ReserveSend charges the remote channel's window before the writer emits
// FIRST. Record each outbound message once so inbound CREDIT can be checked.
func (d *Decoder) ReserveSend(channel uint32, size uint32) error {
	if d.err != nil || !d.ready || !d.issued || channel > MaxChannels || !d.activeOut[channel] {
		return fmt.Errorf("inactive outbound channel %d", channel)
	}
	if !d.remote[channel].reserve(uint64(size)) {
		return fmt.Errorf("insufficient outbound credit for channel %d", channel)
	}
	return nil
}

// Next reads one frame and returns a delivery only on a complete DATA message.
// A stream error is terminal. An EOF during negotiation or assembly is truncation.
func (d *Decoder) Next() (Frame, *Delivery, error) {
	if d.err != nil {
		return Frame{}, nil, d.err
	}
	frame, err := ReadFrame(d.reader)
	if err == io.EOF && (!d.ready || !d.issued || d.hasPending()) {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return d.end(err)
	}
	delivery, err := d.accept(frame)
	if err != nil {
		return d.end(err)
	}
	return frame, delivery, nil
}

func (d *Decoder) hasPending() bool {
	for _, message := range d.pending {
		if message != nil {
			return true
		}
	}
	return false
}

func (d *Decoder) end(err error) (Frame, *Delivery, error) {
	for id, message := range d.pending {
		if message != nil {
			d.local[id].release(uint32(len(message.payload)), 1)
			d.pending[id] = nil
		}
	}
	d.err = err
	return Frame{}, nil, err
}

func (d *Decoder) accept(frame Frame) (*Delivery, error) {
	body := frame.Body
	if !d.hello && frame.Type != Hello {
		return nil, fmt.Errorf("expected initial HELLO")
	}
	switch frame.Type {
	case Hello:
		if d.hello ||
			binary.BigEndian.Uint16(body) != MajorVersion ||
			binary.BigEndian.Uint16(body[2:]) != MinorVersion ||
			binary.BigEndian.Uint32(body[4:]) != 0 {
			return nil, fmt.Errorf("invalid or repeated HELLO")
		}
		d.hello = true
	case Declare:
		if d.ready {
			return nil, fmt.Errorf("DECLARE after READY")
		}
		return nil, register(&d.remote, Declaration{
			ID:             frame.Channel,
			Name:           string(body[12:]),
			WindowBytes:    binary.BigEndian.Uint32(body),
			WindowMessages: binary.BigEndian.Uint32(body[4:]),
			MessageBytes:   binary.BigEndian.Uint32(body[8:]),
		})
	case Ready:
		if d.ready {
			return nil, fmt.Errorf("repeated READY")
		}
		d.ready = true
		for _, local := range d.local {
			if local.ID == 0 {
				continue
			}
			for _, remote := range d.remote {
				if local.Name == remote.Name {
					d.activeIn[local.ID] = true
					d.activeOut[remote.ID] = true
					break
				}
			}
		}
	case Data:
		if !d.issued || !d.activeIn[frame.Channel] {
			return nil, fmt.Errorf("DATA on inactive inbound channel %d", frame.Channel)
		}
		return d.data(frame)
	case Credit:
		if !d.issued || !d.activeOut[frame.Channel] {
			return nil, fmt.Errorf("CREDIT on inactive outbound channel %d", frame.Channel)
		}
		bytes := binary.BigEndian.Uint32(body)
		slots := binary.BigEndian.Uint32(body[4:])
		if !d.remote[frame.Channel].release(bytes, slots) {
			return nil, fmt.Errorf("invalid credit return on channel %d", frame.Channel)
		}
	}
	return nil, nil
}

func (d *Decoder) data(frame Frame) (*Delivery, error) {
	id := frame.Channel
	payload := frame.Body
	last := frame.Flags&Last != 0
	message := d.pending[id]
	if frame.Flags&First != 0 {
		if message != nil {
			return nil, fmt.Errorf("FIRST during assembly on channel %d", id)
		}
		count := int(binary.BigEndian.Uint16(payload))
		tableEnd := 4 + 4*count
		if count < 1 || count > MaxParts || tableEnd > len(payload) ||
			binary.BigEndian.Uint16(payload[2:]) != 0 {
			return nil, fmt.Errorf("invalid FIRST length table")
		}
		var lengths [MaxParts]uint32
		var total uint64
		for i := range lengths[:count] {
			lengths[i] = binary.BigEndian.Uint32(payload[4+4*i:])
			total += uint64(lengths[i])
		}
		payload = payload[tableEnd:]
		if !validFragment(uint64(len(payload)), total, last) {
			return nil, fmt.Errorf("invalid FIRST payload length on channel %d", id)
		}
		if !d.local[id].reserve(total) {
			return nil, fmt.Errorf("FIRST exceeds message size or inbound credit on channel %d", id)
		}
		message = &assembly{
			lengths: append([]uint32(nil), lengths[:count]...),
			payload: make([]byte, int(total)),
		}
		d.pending[id] = message
	} else if message == nil || !validFragment(uint64(len(payload)), uint64(len(message.payload)-message.used), last) {
		return nil, fmt.Errorf("invalid continuation on channel %d", id)
	}

	message.used += copy(message.payload[message.used:], payload)
	if !last {
		return nil, nil
	}

	d.pending[id] = nil
	parts := make([][]byte, len(message.lengths))
	offset := 0
	for i, size := range message.lengths {
		end := offset + int(size)
		parts[i] = message.payload[offset:end:end]
		offset = end
	}
	return &Delivery{
		Parts:       parts,
		reservation: &deliveryReservation{owner: d, channel: id, size: uint32(message.used)},
	}, nil
}

func validFragment(size, remaining uint64, last bool) bool {
	return size <= remaining && last == (size == remaining) && (size > 0 || remaining == 0)
}

type Delivery struct {
	Parts [][]byte

	reservation *deliveryReservation
}

type deliveryReservation struct {
	owner         *Decoder
	channel, size uint32
}

// Release returns the frame that grants capacity back to the sender. A
// delivery released again or after the stream ends produces no frame.
func (d *Delivery) Release() (Frame, bool) {
	reservation := d.reservation
	if reservation == nil || reservation.owner == nil {
		return Frame{}, false
	}
	owner := reservation.owner
	reservation.owner = nil
	owner.local[reservation.channel].release(reservation.size, 1)
	if owner.err != nil {
		return Frame{}, false
	}
	body := binary.BigEndian.AppendUint32(nil, reservation.size)
	body = binary.BigEndian.AppendUint32(body, 1)
	return Frame{Type: Credit, Channel: reservation.channel, Body: body}, true
}
