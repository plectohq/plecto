package wire_test

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/plectohq/plecto/internal/wire"
)

var bob = wire.Declaration{ID: 3, Name: "control", WindowBytes: 1024, WindowMessages: 4, MessageBytes: 512}
var alice = wire.Declaration{ID: 7, Name: "control", WindowBytes: 1024, WindowMessages: 4, MessageBytes: 512}

func golden(t testing.TB) [][]byte {
	t.Helper()
	raw, err := os.ReadFile("testdata/golden.hex")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 7 {
		t.Fatalf("got %d golden frames, want 7", len(lines))
	}
	frames := make([][]byte, len(lines))
	for i, line := range lines {
		frames[i], err = hex.DecodeString(strings.ReplaceAll(line, " ", ""))
		if err != nil {
			t.Fatalf("golden frame %d: %v", i+1, err)
		}
	}
	return frames
}

func appendFrames(t testing.TB, dst []byte, frames ...wire.Frame) []byte {
	t.Helper()
	for _, frame := range frames {
		var err error
		dst, err = frame.AppendTo(dst)
		if err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

func declaration(channel wire.Declaration) wire.Frame {
	body := binary.BigEndian.AppendUint32(nil, channel.WindowBytes)
	body = binary.BigEndian.AppendUint32(body, channel.WindowMessages)
	body = binary.BigEndian.AppendUint32(body, channel.MessageBytes)
	return wire.Frame{Type: wire.Declare, Channel: channel.ID, Body: append(body, channel.Name...)}
}

func firstFrame(channel uint32, flags uint8, lengths []uint32, payload string) wire.Frame {
	body := binary.BigEndian.AppendUint16(nil, uint16(len(lengths)))
	body = binary.BigEndian.AppendUint16(body, 0)
	for _, length := range lengths {
		body = binary.BigEndian.AppendUint32(body, length)
	}
	return wire.Frame{Type: wire.Data, Channel: channel, Flags: wire.First | flags, Body: append(body, payload...)}
}

func creditFrame(channel, bytes, slots uint32) wire.Frame {
	body := binary.BigEndian.AppendUint32(nil, bytes)
	body = binary.BigEndian.AppendUint32(body, slots)
	return wire.Frame{Type: wire.Credit, Channel: channel, Body: body}
}

func TestGoldenFrames(t *testing.T) {
	gold := golden(t)
	produced := []wire.Frame{
		wire.HelloFrame(),
		declaration(bob),
		{Type: wire.Ready},
		firstFrame(bob.ID, wire.Last, []uint32{2, 0}, "hi"),
		creditFrame(bob.ID, 2, 1),
		firstFrame(bob.ID, 0, []uint32{2, 0}, "h"),
		{Type: wire.Data, Channel: bob.ID, Flags: wire.Last, Body: []byte("i")},
	}
	for i, want := range gold {
		raw := appendFrames(t, nil, produced[i])
		if !bytes.Equal(raw, want) {
			t.Fatalf("frame %d: encoded %x, want %x", i+1, raw, want)
		}
		for split := 0; split <= len(want); split++ {
			r := io.MultiReader(bytes.NewReader(want[:split]), bytes.NewReader(want[split:]))
			frame, err := wire.ReadFrame(r)
			if err != nil {
				t.Fatalf("frame %d split %d: %v", i+1, split, err)
			}
			if !sameFrame(frame, produced[i]) {
				t.Fatalf("frame %d split %d: decoded %+v, want %+v", i+1, split, frame, produced[i])
			}
		}
	}
	joined := bytes.Join(gold, nil)
	for split := 0; split <= len(joined); split++ {
		r := io.MultiReader(bytes.NewReader(joined[:split]), bytes.NewReader(joined[split:]))
		for i, want := range produced {
			frame, err := wire.ReadFrame(r)
			if err != nil || !sameFrame(frame, want) {
				t.Fatalf("joined split %d frame %d: got %+v, err %v, want %+v", split, i+1, frame, err, want)
			}
		}
		if _, err := wire.ReadFrame(r); err != io.EOF {
			t.Fatalf("joined split %d: expected EOF, got %v", split, err)
		}
	}
}

func sameFrame(a, b wire.Frame) bool {
	return a.Type == b.Type && a.Flags == b.Flags && a.Channel == b.Channel && bytes.Equal(a.Body, b.Body)
}

func handshake(t testing.TB, channel wire.Declaration) []byte {
	t.Helper()
	return appendFrames(t, nil, wire.HelloFrame(), declaration(channel), wire.Frame{Type: wire.Ready})
}

func begin(t *testing.T, r io.Reader, local wire.Declaration) *wire.Decoder {
	t.Helper()
	d, err := wire.NewDecoder(r, []wire.Declaration{local})
	if err != nil {
		t.Fatal(err)
	}
	d.ReadyIssued()
	for _, want := range []wire.Type{wire.Hello, wire.Declare, wire.Ready} {
		frame, delivery, err := d.Next()
		if err != nil || delivery != nil || frame.Type != want {
			t.Fatalf("negotiation frame: got type %d, delivery %t, error %v; want type %d",
				frame.Type, delivery != nil, err, want)
		}
	}
	return d
}

func TestGoldenDeliveryAndCredit(t *testing.T) {
	gold := golden(t)
	for _, test := range []struct {
		name      string
		fragments [][]byte
	}{
		{"whole", gold[3:4]},
		{"fragmented", gold[5:7]},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := append(handshake(t, alice), bytes.Join(test.fragments, nil)...)
			receiver := begin(t, bytes.NewReader(input), bob)
			var delivery *wire.Delivery
			for i := range test.fragments {
				_, got, err := receiver.Next()
				if err != nil || (got != nil) != (i == len(test.fragments)-1) {
					t.Fatalf("fragment %d: delivery %t, error %v", i+1, got != nil, err)
				}
				delivery = got
			}
			if len(delivery.Parts) != 2 || string(delivery.Parts[0]) != "hi" || len(delivery.Parts[1]) != 0 {
				t.Fatalf("unexpected multipart delivery with %d parts", len(delivery.Parts))
			}
			copyOfDelivery := *delivery
			credit, ok := delivery.Release()
			if !ok {
				t.Fatal("missing credit on release")
			}
			raw := appendFrames(t, nil, credit)
			if !bytes.Equal(raw, gold[4]) {
				t.Fatalf("encoded credit %x, want %x", raw, gold[4])
			}
			if _, ok := copyOfDelivery.Release(); ok {
				t.Fatal("second release returned credit")
			}

			sender := begin(t, bytes.NewReader(append(bytes.Join(gold[:3], nil), raw...)), alice)
			for range bob.WindowMessages {
				if err := sender.ReserveSend(bob.ID, 2); err != nil {
					t.Fatal(err)
				}
			}
			if sender.ReserveSend(bob.ID, 2) == nil {
				t.Fatal("accepted outbound message after exhausting slots")
			}
			if _, _, err := sender.Next(); err != nil {
				t.Fatal(err)
			}
			if err := sender.ReserveSend(bob.ID, 2); err != nil {
				t.Fatalf("restored slot was unavailable: %v", err)
			}
			if sender.ReserveSend(bob.ID, 2) == nil {
				t.Fatal("returned credit restored more than one slot")
			}
		})
	}
}

func TestMalformedStreams(t *testing.T) {
	gold := golden(t)
	changed := func(frame int, offset int, replacement []byte) []byte {
		raw := slices.Clone(gold[frame])
		copy(raw[offset:], replacement)
		return raw
	}
	negotiated := handshake(t, alice)
	unmatched := alice
	unmatched.Name = "unmatched"
	duplicateName := alice
	duplicateName.ID++
	for _, test := range []struct {
		name    string
		input   []byte
		readOK  int
		wantErr string
	}{
		{"zero count", append(slices.Clone(negotiated), changed(3, 12, []byte{0, 0})...), 3, "length table"},
		{"length overflow", append(slices.Clone(negotiated), changed(5, 20, []byte{255, 255, 255, 255})...), 3, "inbound credit"},
		{"duplicate id", appendFrames(t, nil, wire.HelloFrame(), declaration(alice), declaration(alice)), 2, "duplicate declaration"},
		{"duplicate name", appendFrames(t, nil, wire.HelloFrame(), declaration(alice), declaration(duplicateName)), 2, "duplicate channel name"},
		{"unmatched channel", append(handshake(t, unmatched), gold[3]...), 3, "inactive inbound channel"},
		{"continuation after LAST", bytes.Join([][]byte{negotiated, gold[3], gold[6]}, nil), 4, "invalid continuation"},
		{"EOF between fragments", append(slices.Clone(negotiated), gold[5]...), 4, "unexpected EOF"},
		{"missing LAST", append(slices.Clone(negotiated), changed(3, 3, []byte{wire.First})...), 3, "invalid FIRST payload"},
		{"early LAST", append(slices.Clone(negotiated), changed(5, 3, []byte{wire.First | wire.Last})...), 3, "invalid FIRST payload"},
		{"new FIRST", bytes.Join([][]byte{negotiated, gold[5], gold[3]}, nil), 4, "FIRST during assembly"},
		{"oversized frame", changed(0, 8, []byte{0, 0, 64, 1}), 0, "body length"},
		{"bad version", changed(0, 15, []byte{2}), 0, "HELLO"},
		{"reserved flag", append(slices.Clone(negotiated), changed(3, 3, []byte{0x83})...), 3, "invalid flags"},
		{"truncated body", gold[0][:len(gold[0])-1], 0, "unexpected EOF"},
		{"truncated header", gold[0][:11], 0, "unexpected EOF"},
		{"EOF before READY", bytes.Join(gold[:2], nil), 2, "unexpected EOF"},
	} {
		t.Run(test.name, func(t *testing.T) {
			d, err := wire.NewDecoder(bytes.NewReader(test.input), []wire.Declaration{bob})
			if err != nil {
				t.Fatal(err)
			}
			d.ReadyIssued()
			for i := 0; i < test.readOK; i++ {
				if _, _, err := d.Next(); err != nil {
					t.Fatalf("valid frame %d: %v", i+1, err)
				}
			}
			_, delivery, err := d.Next()
			if err == nil || !strings.Contains(err.Error(), test.wantErr) || delivery != nil {
				t.Fatalf("got error %v and delivery %t, want %q", err, delivery != nil, test.wantErr)
			}
			if _, _, again := d.Next(); !errors.Is(again, err) {
				t.Fatalf("terminal error changed from %v to %v", err, again)
			}
		})
	}
}

func TestCreditOverReturn(t *testing.T) {
	for _, credit := range []wire.Frame{creditFrame(bob.ID, 3, 1), creditFrame(bob.ID, 2, 2), creditFrame(bob.ID, 2, 0)} {
		d := begin(t, bytes.NewReader(appendFrames(t, handshake(t, bob), credit)), alice)
		if err := d.ReserveSend(bob.ID, 2); err != nil {
			t.Fatal(err)
		}
		if _, _, err := d.Next(); err == nil || !strings.Contains(err.Error(), "invalid credit return") {
			t.Fatalf("credit %x: expected invalid return, got %v", credit.Body, err)
		}
	}
}

func TestEmptyPartsChargeSlots(t *testing.T) {
	local := bob
	local.WindowMessages = 1
	frame := firstFrame(bob.ID, wire.Last, []uint32{0, 0}, "")
	for _, release := range []bool{false, true} {
		d := begin(t, bytes.NewReader(appendFrames(t, handshake(t, alice), frame, frame)), local)
		_, delivery, err := d.Next()
		if err != nil || delivery == nil || len(delivery.Parts) != 2 ||
			len(delivery.Parts[0]) != 0 || len(delivery.Parts[1]) != 0 {
			t.Fatalf("expected two empty parts, got delivery %t, error %v", delivery != nil, err)
		}
		if release {
			credit, ok := delivery.Release()
			if !ok || !sameFrame(credit, creditFrame(bob.ID, 0, 1)) {
				t.Fatalf("unexpected credit for all-empty message: %+v", credit)
			}
		}
		_, delivery, err = d.Next()
		if release {
			if err != nil || delivery == nil {
				t.Fatalf("released slot unavailable: %v", err)
			}
			if _, _, err := d.Next(); err != io.EOF {
				t.Fatalf("expected clean EOF, got %v", err)
			}
		} else if err == nil || !strings.Contains(err.Error(), "inbound credit") {
			t.Fatalf("expected exhausted inbound slots, got %v", err)
		}
	}
}

func TestInterleavedParts(t *testing.T) {
	preview := wire.Declaration{ID: 4, Name: "preview", WindowBytes: 32, WindowMessages: 1, MessageBytes: 32}
	remotePreview := preview
	remotePreview.ID = 5
	raw := appendFrames(t, nil,
		wire.HelloFrame(), declaration(alice), declaration(remotePreview), wire.Frame{Type: wire.Ready},
		firstFrame(preview.ID, 0, []uint32{2, 0, 2}, "a"),
		firstFrame(bob.ID, wire.Last, []uint32{2}, "hi"),
		wire.Frame{Type: wire.Data, Flags: wire.Last, Channel: preview.ID, Body: []byte("bcd")},
	)
	d, err := wire.NewDecoder(bytes.NewReader(raw), []wire.Declaration{bob, preview})
	if err != nil {
		t.Fatal(err)
	}
	d.ReadyIssued()
	for i := range 5 {
		_, delivery, err := d.Next()
		if err != nil || delivery != nil {
			t.Fatalf("frame %d: delivery %t, error %v", i+1, delivery != nil, err)
		}
	}
	for _, want := range [][]string{{"hi"}, {"ab", "", "cd"}} {
		_, delivery, err := d.Next()
		if err != nil || delivery == nil || len(delivery.Parts) != len(want) {
			t.Fatalf("expected %d parts, got delivery %t, error %v", len(want), delivery != nil, err)
		}
		for i, part := range delivery.Parts {
			if string(part) != want[i] {
				t.Fatalf("part %d: got %d bytes, want %q", i+1, len(part), want[i])
			}
		}
	}
}

func FuzzDecoder(f *testing.F) {
	gold := golden(f)
	f.Add(bytes.Join(gold[:4], nil))
	f.Add(bytes.Join(append(slices.Clone(gold[:3]), gold[5:]...), nil))
	f.Add(bytes.Join(gold[:2], nil))

	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > 4*wire.MaxBodySize {
			return
		}
		d, err := wire.NewDecoder(bytes.NewReader(raw), []wire.Declaration{bob})
		if err != nil {
			t.Fatal(err)
		}
		d.ReadyIssued()
		for {
			_, delivery, err := d.Next()
			if err != nil {
				return
			}
			if delivery == nil {
				continue
			}
			var size int
			for _, part := range delivery.Parts {
				size += len(part)
			}
			if len(delivery.Parts) == 0 || len(delivery.Parts) > wire.MaxParts || size > int(bob.MessageBytes) {
				t.Fatalf("invalid delivery: %d parts and %d bytes", len(delivery.Parts), size)
			}
			if _, ok := delivery.Release(); !ok {
				t.Fatal("missing credit after release")
			}
		}
	})
}

func TestGoldenInboundConsumption(t *testing.T) {
	gold := golden(t)
	oneByte := appendFrames(t, nil, firstFrame(bob.ID, wire.Last, []uint32{1}, "x"))

	for _, encoding := range []struct {
		name string
		data []byte
	}{
		{"whole", gold[3]},
		{"fragmented", bytes.Join(gold[5:7], nil)},
	} {
		for _, limit := range []struct {
			name  string
			bytes uint32
			slots uint32
		}{
			{"bytes", 2, 2},
			{"slots", 4, 1},
		} {
			for _, release := range []bool{false, true} {
				name := encoding.name + "/" + limit.name + "/held"
				if release {
					name = encoding.name + "/" + limit.name + "/released"
				}
				t.Run(name, func(t *testing.T) {
					local := bob
					local.WindowBytes, local.MessageBytes = limit.bytes, limit.bytes
					local.WindowMessages = limit.slots
					input := append(handshake(t, alice), encoding.data...)
					if release {
						input = append(input, gold[3]...)
					}
					input = append(input, oneByte...)

					d := begin(t, bytes.NewReader(input), local)
					delivery := nextDelivery(t, d)
					if release {
						credit, ok := delivery.Release()
						if !ok || !sameFrame(credit, creditFrame(bob.ID, 2, 1)) {
							t.Fatalf("release must return exactly two bytes and one slot: %+v", credit)
						}
						nextDelivery(t, d)
					}
					_, got, err := d.Next()
					if err == nil || !strings.Contains(err.Error(), "inbound credit") || got != nil {
						t.Fatalf("extra one-byte FIRST: delivery %t, error %v; want exhausted credit", got != nil, err)
					}
				})
			}
		}
	}
}

func nextDelivery(t *testing.T, d *wire.Decoder) *wire.Delivery {
	t.Helper()
	_, delivery, err := d.Next()
	if err != nil {
		t.Fatal(err)
	}
	if delivery != nil {
		return delivery
	}
	_, delivery, err = d.Next()
	if err != nil || delivery == nil {
		t.Fatalf("expected delivery on the second fragment, got delivery %t, error %v", delivery != nil, err)
	}
	return delivery
}
