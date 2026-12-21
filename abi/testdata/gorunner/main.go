// Command gorunner is a replay runner for the generated Go core. It speaks the same stdin and stdout protocol as
// replay.c and replay.mjs, so the unchanged replay.go can drive it in place of the native build.
package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"

	"github.com/plectohq/plecto/internal/abi"
	core "github.com/plectohq/plecto/internal/coregen"
)

var le = binary.LittleEndian

func main() {
	if err := run(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "gorunner:", err)
		os.Exit(1)
	}
}

func status(out *bufio.Writer, value int32) {
	var raw [4]byte
	le.PutUint32(raw[:], uint32(value))
	out.Write(raw[:])
}

func run(stdin io.Reader, stdout io.Writer) error {
	in, out := bufio.NewReader(stdin), bufio.NewWriter(stdout)
	defer out.Flush()
	m := core.New()
	mem := *m.Xmemory().Slice()
	region := func(kind int32) int { return int(uint32(m.Xregion(kind))) }
	capacity := func(kind int32) int { return int(uint32(m.Xcapacity(kind))) }

	var word [4]byte
	if _, err := io.ReadFull(in, word[:]); err != nil {
		return err
	}
	configBytes := int(le.Uint32(word[:]))
	if m.Xabi_version() != abi.Revision || configBytes > capacity(abi.RegionConfig) {
		return fmt.Errorf("could not initialize")
	}
	if _, err := io.ReadFull(in, mem[region(abi.RegionConfig):][:configBytes]); err != nil {
		return err
	}
	if code := m.Xinit(int32(configBytes)); code != 0 {
		status(out, code)
		return nil
	}
	now := uint64(0)
	for {
		var batch [16]byte
		if n, err := io.ReadFull(in, batch[:]); err == io.EOF && n == 0 {
			return nil
		} else if err != nil {
			return err
		}
		if supplied := uint64(le.Uint32(batch[4:]))<<32 | uint64(le.Uint32(batch[:])); supplied == 0 {
			now++
		} else {
			now = supplied
		}
		count, size := int(le.Uint32(batch[8:])), int(le.Uint32(batch[12:]))
		if count > abi.BatchSlots || size > capacity(abi.RegionInputMetadata) {
			return fmt.Errorf("rejected an event")
		}
		if _, err := io.ReadFull(in, mem[region(abi.RegionEvents):][:count*abi.RecordSize]); err != nil {
			return err
		}
		if _, err := io.ReadFull(in, mem[region(abi.RegionInputMetadata):][:size]); err != nil {
			return err
		}
		result := m.Xstep(int32(count), int32(size), int32(uint32(now)), int32(uint32(now>>32)))
		status(out, result)
		if result < 0 {
			return nil
		}
		if int(result) > count*abi.ActionsPerEvent || m.Xpending() != 0 {
			return fmt.Errorf("step result %d with pending work", result)
		}
		for i := 0; i < int(result); i++ {
			record := mem[region(abi.RegionActions)+i*abi.RecordSize:][:abi.RecordSize]
			offset, length := int(le.Uint32(record[abi.RecordMetadataOffset:])), int(le.Uint32(record[abi.RecordMetadataBytes:]))
			if offset > capacity(abi.RegionOutputMetadata) || length > capacity(abi.RegionOutputMetadata)-offset {
				return fmt.Errorf("could not write an action")
			}
			out.Write(record)
			out.Write(mem[region(abi.RegionOutputMetadata)+offset:][:length])
		}
		if err := out.Flush(); err != nil {
			return err
		}
	}
}
