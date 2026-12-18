package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"

	"github.com/plectohq/plecto/internal/abi"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: replay NATIVE_RUNNER")
		os.Exit(2)
	}
	if err := replay(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("ATTACH produced one 12-byte header read request")
}

func replay(nativeRunner string) error {
	const slot = 1
	const generation = 9
	var input [abi.ConfigSize + abi.RecordSize]byte
	binary.LittleEndian.PutUint32(input[abi.ConfigConnectionSlots:], 2)
	record := input[abi.ConfigSize:]
	binary.LittleEndian.PutUint32(record[abi.RecordKind:], abi.EventAttach)
	binary.LittleEndian.PutUint32(record[abi.RecordConnectionSlot:], slot)
	binary.LittleEndian.PutUint32(record[abi.RecordGeneration:], generation)

	cmd := exec.Command(nativeRunner)
	cmd.Stdin = bytes.NewReader(input[:])
	cmd.Stderr = os.Stderr
	output, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("run native ATTACH: %w", err)
	}
	if len(output) != abi.RecordSize+abi.ActionReadHeaderSize {
		return fmt.Errorf("native ATTACH returned %d bytes", len(output))
	}

	metadata := output[abi.RecordSize:]
	fields := []struct {
		name string
		data []byte
		want uint32
	}{
		{"kind", output[abi.RecordKind:], abi.ActionReadHeader},
		{"flags", output[abi.RecordFlags:], 0},
		{"operation", output[abi.RecordOperationID:], slot + 1},
		{"connection slot", output[abi.RecordConnectionSlot:], slot},
		{"generation", output[abi.RecordGeneration:], generation},
		{"local channel", output[abi.RecordLocalChannelID:], 0},
		{"metadata offset", output[abi.RecordMetadataOffset:], 0},
		{"metadata bytes", output[abi.RecordMetadataBytes:], abi.ActionReadHeaderSize},
		{"wanted bytes", metadata[abi.ActionReadHeaderWantedBytes:], 12},
	}
	for _, field := range fields {
		if got := binary.LittleEndian.Uint32(field.data); got != field.want {
			return fmt.Errorf("%s: got %d, want %d", field.name, got, field.want)
		}
	}
	return nil
}
