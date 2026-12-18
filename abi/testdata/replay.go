package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"os/exec"

	"github.com/plectohq/plecto/internal/abi"
	"github.com/plectohq/plecto/internal/wire"
)

const (
	slot       = 1
	generation = 9
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: replay NATIVE_RUNNER")
		os.Exit(2)
	}
	control := declaration(3, "control", 1024, 4, 512)
	ready := wire.Frame{Type: wire.Ready}
	scenarios := []scenario{
		{name: "valid HELLO, DECLARE and READY", manifest: []wire.Frame{control, ready}},
		{name: "empty manifest", manifest: []wire.Frame{ready}},
		{name: "duplicate channel ID", manifest: []wire.Frame{control, declaration(3, "preview", 1024, 4, 512)}, abortAt: "header"},
		{name: "duplicate channel name", manifest: []wire.Frame{control, declaration(4, "control", 1024, 4, 512)}, abortAt: "body"},
		{name: "invalid channel name", manifest: []wire.Frame{declaration(3, "control!", 1024, 4, 512)}, abortAt: "body"},
		{name: "oversized receive window", manifest: []wire.Frame{declaration(3, "control", (64<<20)+1, 4, 512)}, abortAt: "body"},
		{name: "oversized message window", manifest: []wire.Frame{declaration(3, "control", 1024, 4097, 512)}, abortAt: "body"},
		{name: "message larger than window", manifest: []wire.Frame{declaration(3, "control", 1024, 4, 1025)}, abortAt: "body"},
		{name: "wrong HELLO length", wireOffset: 11, wireByte: 9},
		{name: "wrong HELLO version", invalidBody: true, wireOffset: 15, wireByte: 2},
		{name: "nonzero HELLO reserved field", invalidBody: true, wireOffset: 19, wireByte: 1},
		{name: "wrong operation", abiOffset: abi.RecordOperationID, abiValue: 99},
		{name: "wrong slot", abiOffset: abi.RecordConnectionSlot, abiValue: 0},
		{name: "wrong generation", abiOffset: abi.RecordGeneration, abiValue: generation + 1},
		{name: "out-of-range offset", abiOffset: abi.RecordMetadataOffset, abiValue: 0xffffffff},
	}
	for _, test := range scenarios {
		if err := replay(os.Args[1], test); err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", test.name, err)
			os.Exit(1)
		}
		fmt.Printf("PASS %s\n", test.name)
	}
}

type scenario struct {
	name        string
	wireOffset  int
	wireByte    byte
	invalidBody bool
	abiOffset   int
	abiValue    uint32
	manifest    []wire.Frame
	abortAt     string
}

func replay(nativeRunner string, test scenario) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := exec.CommandContext(ctx, nativeRunner)
	cmd.Stderr = os.Stderr
	input, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	replayErr := exchange(input, output, test)
	input.Close()
	if replayErr != nil {
		cancel()
	}
	waitErr := cmd.Wait()
	if replayErr != nil {
		return replayErr
	}
	return waitErr
}

func exchange(input io.Writer, output io.Reader, test scenario) error {
	raw, err := wire.HelloFrame().AppendTo(nil)
	if err != nil {
		return err
	}
	if test.wireOffset != 0 {
		raw[test.wireOffset] = test.wireByte
	}
	var config [abi.ConfigSize]byte
	binary.LittleEndian.PutUint32(config[abi.ConfigConnectionSlots:], 2)
	if _, err := input.Write(config[:]); err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventAttach, 0, nil, scenario{}); err != nil {
		return err
	}
	header, err := readRequest(output, abi.ActionReadHeader, 12)
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], test); err != nil {
		return err
	}
	if test.abiOffset != 0 {
		return expectStatus(output, abi.ErrorBatch)
	}
	if test.wireOffset != 0 && !test.invalidBody {
		return readSignal(output, abi.ActionAbortStream)
	}
	body, err := readRequest(output, abi.ActionReadHello, 8)
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, body, raw[12:], scenario{}); err != nil {
		return err
	}
	if test.invalidBody {
		return readSignal(output, abi.ActionAbortStream)
	}
	next, err := readRequest(output, abi.ActionReadHeader, 12)
	if err != nil {
		return err
	}
	if header == body || header == next || body == next {
		return fmt.Errorf("operation IDs were reused across reads: %d, %d, %d", header, body, next)
	}
	return exchangeManifest(input, output, next, test)
}

func declaration(channel uint32, name string, windowBytes, slots, messageBytes uint32) wire.Frame {
	body := binary.BigEndian.AppendUint32(nil, windowBytes)
	body = binary.BigEndian.AppendUint32(body, slots)
	body = binary.BigEndian.AppendUint32(body, messageBytes)
	return wire.Frame{Type: wire.Declare, Channel: channel, Body: append(body, name...)}
}

func exchangeManifest(input io.Writer, output io.Reader, header uint32, test scenario) error {
	for i, frame := range test.manifest {
		raw, err := frame.AppendTo(nil)
		if err != nil {
			return err
		}
		if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], scenario{}); err != nil {
			return err
		}
		last := i == len(test.manifest)-1
		if last && test.abortAt == "header" {
			return readSignal(output, abi.ActionAbortStream)
		}
		if frame.Type == wire.Ready {
			return readSignal(output, abi.ActionRemoteReady)
		}

		operation, err := readRequest(output, abi.ActionReadDeclaration, uint32(len(frame.Body)))
		if err != nil {
			return err
		}
		if err := writeEvent(input, abi.EventMetadataRead, operation, raw[12:], scenario{}); err != nil {
			return err
		}
		if last && test.abortAt == "body" {
			return readSignal(output, abi.ActionAbortStream)
		}
		header, err = readRequest(output, abi.ActionReadHeader, 12)
		if err != nil {
			return err
		}
	}
	return fmt.Errorf("scenario reached end of manifest without READY or abort")
}

func writeEvent(input io.Writer, kind, operation uint32, data []byte, test scenario) error {
	var record [abi.RecordSize]byte
	binary.LittleEndian.PutUint32(record[abi.RecordKind:], kind)
	binary.LittleEndian.PutUint32(record[abi.RecordOperationID:], operation)
	binary.LittleEndian.PutUint32(record[abi.RecordConnectionSlot:], slot)
	binary.LittleEndian.PutUint32(record[abi.RecordGeneration:], generation)
	binary.LittleEndian.PutUint32(record[abi.RecordMetadataBytes:], uint32(len(data)))
	if test.abiOffset != 0 {
		binary.LittleEndian.PutUint32(record[test.abiOffset:], test.abiValue)
	}
	_, err := input.Write(append(record[:], data...))
	return err
}

func expectStatus(output io.Reader, want int32) error {
	var result [4]byte
	if _, err := io.ReadFull(output, result[:]); err != nil {
		return err
	}
	if got := int32(binary.LittleEndian.Uint32(result[:])); got != want {
		return fmt.Errorf("step result %d, want %d", got, want)
	}
	return nil
}

func readSignal(output io.Reader, kind uint32) error {
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	var record [abi.RecordSize]byte
	if _, err := io.ReadFull(output, record[:]); err != nil {
		return err
	}
	var expected [abi.RecordSize]byte
	binary.LittleEndian.PutUint32(expected[abi.RecordKind:], kind)
	binary.LittleEndian.PutUint32(expected[abi.RecordConnectionSlot:], slot)
	binary.LittleEndian.PutUint32(expected[abi.RecordGeneration:], generation)
	if record != expected {
		return fmt.Errorf("unexpected record for action kind %d: %x", kind, record)
	}
	return nil
}

func readRequest(output io.Reader, kind, wanted uint32) (uint32, error) {
	if err := expectStatus(output, 1); err != nil {
		return 0, err
	}
	var record [abi.RecordSize]byte
	if _, err := io.ReadFull(output, record[:]); err != nil {
		return 0, err
	}
	var metadata [abi.ActionReadHeaderSize]byte
	size := binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:])
	if size != uint32(len(metadata)) {
		return 0, fmt.Errorf("request metadata size %d, want %d", size, len(metadata))
	}
	if _, err := io.ReadFull(output, metadata[:]); err != nil {
		return 0, err
	}
	fields := []struct {
		name string
		data []byte
		want uint32
	}{
		{"kind", record[abi.RecordKind:], kind},
		{"flags", record[abi.RecordFlags:], 0},
		{"connection slot", record[abi.RecordConnectionSlot:], slot},
		{"generation", record[abi.RecordGeneration:], generation},
		{"local channel", record[abi.RecordLocalChannelID:], 0},
		{"metadata offset", record[abi.RecordMetadataOffset:], 0},
		{"wanted bytes", metadata[abi.ActionReadHeaderWantedBytes:], wanted},
	}
	for _, field := range fields {
		if got := binary.LittleEndian.Uint32(field.data); got != field.want {
			return 0, fmt.Errorf("%s: got %d, want %d", field.name, got, field.want)
		}
	}
	operation := binary.LittleEndian.Uint32(record[abi.RecordOperationID:])
	if operation == 0 {
		return 0, fmt.Errorf("request kind %d has no operation ID", kind)
	}
	return operation, nil
}
