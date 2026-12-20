// Package wire implements the independent Plecto 0.1 wire fixture codec.
package wire

import (
	"encoding/binary"
	"fmt"
	"io"
)

const (
	MajorVersion = 0
	MinorVersion = 1

	headerSize  = 12
	MaxBodySize = 16_384
	MaxChannels = 64
	MaxParts    = 64

	magic = 0x504d
)

type Type uint8

const (
	Hello Type = 1 + iota
	Declare
	Ready
	Data
	Credit
)

const (
	First uint8 = 1 << iota
	Last
)

type Frame struct {
	Type    Type
	Flags   uint8
	Channel uint32
	Body    []byte
}

// HelloFrame builds the version advertisement for wire 0.1.
func HelloFrame() Frame {
	body := make([]byte, 8)
	binary.BigEndian.PutUint16(body, MajorVersion)
	binary.BigEndian.PutUint16(body[2:], MinorVersion)
	return Frame{Type: Hello, Body: body}
}

// AppendTo appends a frame after checking the header and body size.
func (f Frame) AppendTo(dst []byte) ([]byte, error) {
	if len(f.Body) > MaxBodySize {
		return dst, fmt.Errorf("body length %d exceeds %d", len(f.Body), MaxBodySize)
	}
	bodySize := uint32(len(f.Body))
	if err := validateHeader(f.Type, f.Flags, f.Channel, bodySize); err != nil {
		return dst, err
	}
	dst = binary.BigEndian.AppendUint16(dst, magic)
	dst = append(dst, byte(f.Type), f.Flags)
	dst = binary.BigEndian.AppendUint32(dst, f.Channel)
	dst = binary.BigEndian.AppendUint32(dst, bodySize)
	return append(dst, f.Body...), nil
}

// ReadFrame reads one frame and leaves the next frame unread. A malformed
// header or short body ends decoding of the stream.
func ReadFrame(r io.Reader) (Frame, error) {
	var header [headerSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return Frame{}, err
	}
	if binary.BigEndian.Uint16(header[:]) != magic {
		return Frame{}, fmt.Errorf("invalid frame magic")
	}

	frame := Frame{
		Type:    Type(header[2]),
		Flags:   header[3],
		Channel: binary.BigEndian.Uint32(header[4:]),
	}
	bodySize := binary.BigEndian.Uint32(header[8:])
	if err := validateHeader(frame.Type, frame.Flags, frame.Channel, bodySize); err != nil {
		return Frame{}, err
	}
	if bodySize != 0 {
		frame.Body = make([]byte, bodySize)
		if _, err := io.ReadFull(r, frame.Body); err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return Frame{}, err
		}
	}
	return frame, nil
}

func validateHeader(kind Type, flags uint8, channel, size uint32) error {
	if size > MaxBodySize {
		return fmt.Errorf("body length %d exceeds %d", size, MaxBodySize)
	}
	if (kind != Data && flags != 0) || flags & ^(First|Last) != 0 {
		return fmt.Errorf("invalid flags %#x for frame type %#x", flags, kind)
	}
	if kind == Hello || kind == Ready {
		if channel != 0 {
			return fmt.Errorf("connection frame uses channel %d", channel)
		}
	} else if channel == 0 || channel > MaxChannels {
		return fmt.Errorf("invalid channel %d", channel)
	}

	switch kind {
	case Hello, Credit:
		if size == 8 {
			return nil
		}
	case Declare:
		if size >= 13 && size <= 140 {
			return nil
		}
	case Ready:
		if size == 0 {
			return nil
		}
	case Data:
		if (flags&First != 0 && size >= 8) || (flags&First == 0 && size > 0) {
			return nil
		}
	default:
		return fmt.Errorf("unknown frame type %#x", kind)
	}
	return fmt.Errorf("invalid body length %d for frame type %#x", size, kind)
}
