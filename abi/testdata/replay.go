package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"

	"github.com/plectohq/plecto/internal/abi"
	"github.com/plectohq/plecto/internal/buffer"
	"github.com/plectohq/plecto/internal/wire"
)

const (
	slot          = 1
	generation    = 9
	timeoutMicros = 5000
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: replay NATIVE_RUNNER")
		os.Exit(2)
	}
	control := declaration(3, "control", 1024, 4, 512)
	ready := wire.Frame{Type: wire.Ready}
	scenarios := []scenario{
		{name: "batched peers keep channel matching independent", batchedChannels: true},
		{name: "partial READY write resumes with the remaining suffix",
			manifest: []wire.Frame{control, ready}, shortReady: true},
		{name: "crossed channel IDs match by name and unmatched receive channel is inactive",
			manifest: []wire.Frame{
				declaration(3, "preview", 1024, 4, 512),
				declaration(9, "control", 1024, 4, 512),
				ready,
			},
			localManifest: []wire.Frame{
				declaration(7, "control", 1024, 4, 512),
				declaration(11, "preview", 1024, 4, 512),
				declaration(13, "metrics", 1024, 4, 512),
			},
			data: &dataScenario{lengths: []uint32{2, 0}, payload: "hi", channel: 11, rejectChannel: 13}},
		{name: "batched receive budgets preserve an app-held delivery", manifest: []wire.Frame{control, ready},
			data: &dataScenario{lengths: []uint32{2, 0}, payload: "hi", lossAfter: true, budget: "all"}},
		{name: "aggregate payload budget alone", manifest: []wire.Frame{control, ready},
			data: &dataScenario{lengths: []uint32{2, 0}, payload: "hi", lossAfter: true, budget: "payload"}},
		{name: "aggregate slot budget alone", manifest: []wire.Frame{control, ready},
			data: &dataScenario{lengths: []uint32{2, 0}, payload: "hi", lossAfter: true, budget: "slots"}},
		{name: "aggregate metadata budget alone", manifest: []wire.Frame{control, ready},
			data: &dataScenario{lengths: []uint32{2, 0}, payload: "hi", lossAfter: true, budget: "metadata"}},
		{name: "valid HELLO, DECLARE, READY and multipart DATA", manifest: []wire.Frame{control, ready},
			data: &dataScenario{lengths: []uint32{2, 0}, payload: "hi"}},
		{name: "all-empty DATA", manifest: []wire.Frame{control, ready},
			data: &dataScenario{lengths: []uint32{0, 0}}},
		{name: "peer loss with application-held delivery", manifest: []wire.Frame{control, ready},
			data: &dataScenario{lengths: []uint32{2, 0}, payload: "hi", lossAfter: true}},
		{name: "peer loss before payload completion", manifest: []wire.Frame{control, ready},
			data: &dataScenario{lengths: []uint32{2, 0}, payload: "hi", lossBefore: true}},
		{name: "stale payload operation", manifest: []wire.Frame{control, ready},
			data: &dataScenario{lengths: []uint32{2, 0}, payload: "hi", stale: true}},
		{name: "duplicate application release", manifest: []wire.Frame{control, ready},
			data: &dataScenario{lengths: []uint32{2, 0}, payload: "hi", repeatRelease: true}},
		{name: "unmatched local channel", manifest: []wire.Frame{declaration(3, "preview", 1024, 4, 512), ready},
			data: &dataScenario{lengths: []uint32{2, 0}, payload: "hi", abort: "header"}},
		{name: "zero part count", manifest: []wire.Frame{control, ready},
			data: &dataScenario{payload: "junk", abort: "prefix"}},
		{name: "wide part-length overflow", manifest: []wire.Frame{control, ready},
			data: &dataScenario{lengths: []uint32{0xffffffff, 3}, payload: "hi", abort: "table"}},
		{name: "message exceeds local limit", manifest: []wire.Frame{control, ready},
			data: &dataScenario{lengths: []uint32{513}, payload: strings.Repeat("x", 513), abort: "table"}},
		{name: "local READY issued first", manifest: []wire.Frame{control, ready}, localFirst: true},
		{name: "exact negotiation expiry and replacement", timer: "expire"},
		{name: "early negotiation expiry", timer: "early"},
		{name: "transport cancellation precedes expiry", timer: "cancel"},
		{name: "ready precedes expiry", manifest: []wire.Frame{control, ready}, timer: "ready"},
		{name: "zero-byte write completion", badWrite: true},
		{name: "zero local receive slots", badConfig: true},
		{name: "empty manifest", manifest: []wire.Frame{ready}},
		{name: "duplicate channel ID", manifest: []wire.Frame{control, declaration(3, "preview", 1024, 4, 512)}, abortAt: "header"},
		{name: "duplicate channel name", manifest: []wire.Frame{control, declaration(4, "control", 1024, 4, 512)}, abortAt: "body"},
		{name: "invalid channel name", manifest: []wire.Frame{declaration(3, "control!", 1024, 4, 512)}, abortAt: "body"},
		{name: "oversized receive window", manifest: []wire.Frame{declaration(3, "control", (64<<20)+1, 4, 512)}, abortAt: "body"},
		{name: "oversized message window", manifest: []wire.Frame{declaration(3, "control", 1024, 4097, 512)}, abortAt: "body"},
		{name: "message larger than window", manifest: []wire.Frame{declaration(3, "control", 1024, 4, 1025)}, abortAt: "body"},
		{name: "wrong HELLO length", wireOffset: 11, wireByte: 9},
		{name: "malformed HELLO with outstanding write and peer reuse", wireOffset: 11, wireByte: 9, reuse: true},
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
	name            string
	wireOffset      int
	wireByte        byte
	invalidBody     bool
	abiOffset       int
	abiValue        uint32
	manifest        []wire.Frame
	localManifest   []wire.Frame
	abortAt         string
	localFirst      bool
	shortReady      bool
	batchedChannels bool
	badWrite        bool
	badConfig       bool
	reuse           bool
	timer           string
	data            *dataScenario
}

type dataScenario struct {
	lengths       []uint32
	payload       string
	abort         string
	lossBefore    bool
	lossAfter     bool
	stale         bool
	repeatRelease bool
	budget        string
	channel       uint32
	rejectChannel uint32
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
	if test.batchedChannels {
		return exchangeBatchedChannels(input, output)
	}
	raw, err := wire.HelloFrame().AppendTo(nil)
	if err != nil {
		return err
	}
	if test.wireOffset != 0 {
		raw[test.wireOffset] = test.wireByte
	}
	const localName = "control"
	const localChannel = 7
	local := declaration(localChannel, localName, 1024, 4, 512)
	localManifest := test.localManifest
	if len(localManifest) == 0 {
		localManifest = []wire.Frame{local}
	}
	config := make([]byte, abi.ConfigSize)
	const otherSlot, otherGeneration = 0, 24
	const refusedSlot, refusedGeneration = 2, 19
	peerSlots := uint32(2)
	payloadLimit, slotLimit, metadataLimit := uint32(1<<20), uint32(64), uint32(1<<16)
	budget := test.data != nil && test.data.budget != ""
	if budget {
		peerSlots = 3
		limit := test.data.budget
		if limit == "all" || limit == "payload" {
			payloadLimit = 2048
		}
		if limit == "all" || limit == "slots" {
			slotLimit = 8
		}
		if limit == "all" || limit == "metadata" {
			metadataLimit = 8 * abi.ActionDeliverMaxPayloadBytes
		}
	}
	binary.LittleEndian.PutUint32(config[abi.ConfigConnectionSlots:], peerSlots)
	binary.LittleEndian.PutUint32(config[abi.ConfigReceivePayloadLow:], payloadLimit)
	binary.LittleEndian.PutUint32(config[abi.ConfigReceiveSlotsLow:], slotLimit)
	binary.LittleEndian.PutUint32(config[abi.ConfigReceiveMetadataLow:], metadataLimit)
	binary.LittleEndian.PutUint32(config[abi.ConfigDeclarationCount:], uint32(len(localManifest)))
	binary.LittleEndian.PutUint32(config[abi.ConfigNegotiationTimeoutMicros:], timeoutMicros)
	if test.badConfig {
		localManifest = append([]wire.Frame(nil), localManifest...)
		localManifest[0].Body = append([]byte(nil), localManifest[0].Body...)
		binary.BigEndian.PutUint32(localManifest[0].Body[4:], 0)
	}
	for _, declaration := range localManifest {
		entry := make([]byte, abi.ConfigDeclarationSize)
		binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationChannel:], declaration.Channel)
		binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationWindowBytes:], binary.BigEndian.Uint32(declaration.Body))
		binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationWindowMessages:], binary.BigEndian.Uint32(declaration.Body[4:]))
		binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationMessageBytes:], binary.BigEndian.Uint32(declaration.Body[8:]))
		name := declaration.Body[12:]
		binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationNameBytes:], uint32(len(name)))
		config = append(config, entry...)
		config = append(config, name...)
	}
	prefix := binary.LittleEndian.AppendUint32(nil, uint32(len(config)))
	if _, err := input.Write(append(prefix, config...)); err != nil {
		return err
	}
	if test.badConfig {
		return expectStatus(output, abi.ErrorConfig)
	}
	var actionCount int32 = 3
	if budget {
		events := make([]byte, 0, 3*abi.RecordSize)
		for _, peer := range [][2]uint32{{slot, generation}, {otherSlot, otherGeneration}, {refusedSlot, refusedGeneration}} {
			event := eventRecord(abi.EventAttach, 0, peer[0], peer[1], 0, scenario{})
			events = append(events, event[:]...)
		}
		if err := writeBatch(input, 0, events, nil); err != nil {
			return err
		}
		actionCount = 7
	} else if err := writeEvent(input, abi.EventAttach, 0, nil, scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, actionCount); err != nil {
		return err
	}
	header, err := request(output, abi.ActionReadHeader, 12)
	if err != nil {
		return err
	}
	outboundHello, err := wire.HelloFrame().AppendTo(nil)
	if err != nil {
		return err
	}
	writeOp, err := readWrite(output, outboundHello)
	if err != nil {
		return err
	}
	deadline, err := readDeadline(output, slot, generation)
	if err != nil {
		return err
	}
	if deadline != timeoutMicros+1 {
		return fmt.Errorf("negotiation deadline %d, want %d", deadline, timeoutMicros+1)
	}
	if budget {
		if _, _, err := attachedActions(output, outboundHello, otherSlot, otherGeneration); err != nil {
			return err
		}
		if err := signalFor(output, abi.ActionAttachRefused, refusedSlot, refusedGeneration); err != nil {
			return err
		}
	}
	if test.timer != "" && test.timer != "ready" {
		return exerciseDeadline(input, output, deadline, outboundHello, test.timer)
	}
	if test.badWrite {
		if err := completeWrite(input, writeOp, 0); err != nil {
			return err
		}
		return expectStatus(output, abi.ErrorBatch)
	}
	const partial = 5
	if err := completeWrite(input, writeOp, partial); err != nil {
		return err
	}
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	resumed, err := readWrite(output, outboundHello[partial:])
	if err != nil {
		return err
	}
	if resumed == writeOp {
		return fmt.Errorf("partial write reused operation %d", resumed)
	}
	if err := completeWrite(input, resumed, uint32(len(outboundHello)-partial)); err != nil {
		return err
	}
	localDeclarations := make([][]byte, len(localManifest))
	for i, declaration := range localManifest {
		localDeclarations[i], err = declaration.AppendTo(nil)
		if err != nil {
			return err
		}
	}
	if len(localDeclarations) == 0 {
		return fmt.Errorf("local manifest is empty")
	}
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	localOp, localBytes, err := readWriteFor(output, localDeclarations[0], slot, generation)
	if err != nil {
		return err
	}
	for _, expected := range localDeclarations[1:] {
		if err := completeWrite(input, localOp, uint32(len(localBytes))); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		localOp, localBytes, err = readWriteFor(output, expected, slot, generation)
		if err != nil {
			return err
		}
	}
	localReady, err := (wire.Frame{Type: wire.Ready}).AppendTo(nil)
	if err != nil {
		return err
	}
	var readyOp uint32
	if test.localFirst {
		readyOp, _, err = issueReady(input, output, localOp, uint32(len(localBytes)), localReady, false, false)
		if err != nil {
			return err
		}
	}
	if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], test); err != nil {
		return err
	}
	if test.abiOffset != 0 {
		return expectStatus(output, abi.ErrorBatch)
	}
	if test.wireOffset != 0 && !test.invalidBody {
		if err := readSignal(output, abi.ActionAbortStream); err != nil || !test.reuse {
			return err
		}
		return exerciseReuse(input, output, outboundHello, localBytes, header, localOp)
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
	dataOp, err := exchangeManifest(input, output, next, test)
	if err != nil {
		return err
	}
	if test.abortAt != "" {
		return nil
	}
	if !test.localFirst {
		readyOp, dataOp, err = issueReady(input, output, localOp, uint32(len(localBytes)), localReady, true, test.shortReady)
		if err != nil {
			return err
		}
	}
	if test.shortReady {
		return nil
	}
	if test.data != nil {
		dataChannel := test.data.channel
		if dataChannel == 0 {
			dataChannel = localChannel
		}
		if err := exchangeData(input, output, dataOp, dataChannel, *test.data); err != nil {
			return err
		}
		if test.data.rejectChannel != 0 {
			return nil
		}
		if test.data.lossBefore || test.data.lossAfter || test.data.stale || test.data.repeatRelease {
			return nil
		}
	}
	if test.timer == "ready" {
		if err := timerEvent(input, generation, deadline); err != nil {
			return err
		}
		if err := expectStatus(output, 0); err != nil {
			return err
		}
	}
	if err := completeWrite(input, readyOp, uint32(len(localReady))); err != nil {
		return err
	}
	return expectStatus(output, 0)
}

func exchangeBatchedChannels(input io.Writer, output io.Reader) error {
	const localChannel = 7
	const peerA, generationA = 0, 31
	const peerB, generationB = 1, 32
	local := declaration(localChannel, "control", 1024, 4, 512)
	config := make([]byte, abi.ConfigSize)
	binary.LittleEndian.PutUint32(config[abi.ConfigConnectionSlots:], 2)
	binary.LittleEndian.PutUint32(config[abi.ConfigDeclarationCount:], 1)
	binary.LittleEndian.PutUint32(config[abi.ConfigNegotiationTimeoutMicros:], timeoutMicros)
	binary.LittleEndian.PutUint32(config[abi.ConfigReceivePayloadLow:], 1<<20)
	binary.LittleEndian.PutUint32(config[abi.ConfigReceiveSlotsLow:], 64)
	binary.LittleEndian.PutUint32(config[abi.ConfigReceiveMetadataLow:], 1<<16)
	entry := make([]byte, abi.ConfigDeclarationSize)
	binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationChannel:], local.Channel)
	binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationWindowBytes:], 1024)
	binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationWindowMessages:], 4)
	binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationMessageBytes:], 512)
	binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationNameBytes:], uint32(len("control")))
	config = append(config, entry...)
	config = append(config, "control"...)
	prefix := binary.LittleEndian.AppendUint32(nil, uint32(len(config)))
	if _, err := input.Write(append(prefix, config...)); err != nil {
		return err
	}

	attachA := eventRecord(abi.EventAttach, 0, peerA, generationA, 0, scenario{})
	attachB := eventRecord(abi.EventAttach, 0, peerB, generationB, 0, scenario{})
	if err := writeBatch(input, 0, append(attachA[:], attachB[:]...), nil); err != nil {
		return err
	}
	if err := expectStatus(output, 6); err != nil {
		return err
	}
	hello, err := wire.HelloFrame().AppendTo(nil)
	if err != nil {
		return err
	}
	peers := []struct {
		slot       uint32
		generation uint32
		headerOp   uint32
		writeOp    uint32
	}{
		{slot: peerA, generation: generationA},
		{slot: peerB, generation: generationB},
	}
	for i := range peers {
		peer := &peers[i]
		peer.headerOp, err = requestFor(output, abi.ActionReadHeader, 12, peer.slot, peer.generation)
		if err != nil {
			return err
		}
		peer.writeOp, _, err = readWriteFor(output, hello, peer.slot, peer.generation)
		if err != nil {
			return err
		}
		if _, err := readDeadline(output, peer.slot, peer.generation); err != nil {
			return err
		}
	}

	dataHeaders := make([]uint32, len(peers))
	for i, peer := range peers {
		remote := declaration(3, "control", 1024, 4, 512)
		if i == 1 {
			remote = declaration(3, "preview", 1024, 4, 512)
		}
		dataHeaders[i], err = negotiateBatchedPeer(input, output, peer.slot, peer.generation,
			peer.headerOp, peer.writeOp, local, remote)
		if err != nil {
			return fmt.Errorf("peer slot %d: %w", peer.slot, err)
		}
	}
	valid, err := (wire.Frame{
		Type: wire.Data, Flags: wire.First | wire.Last, Channel: localChannel,
		Body: []byte{0, 1, 0, 0, 0, 0, 0, 2, 'h', 'i'},
	}).AppendTo(nil)
	if err != nil {
		return err
	}
	unmatched, err := (wire.Frame{
		Type: wire.Data, Flags: wire.First | wire.Last, Channel: localChannel,
		Body: []byte{0, 1, 0, 0, 0, 0, 0, 2, 'n', 'o'},
	}).AppendTo(nil)
	if err != nil {
		return err
	}
	first := eventRecord(abi.EventMetadataRead, dataHeaders[0], peerA, generationA, 12, scenario{})
	second := eventRecord(abi.EventMetadataRead, dataHeaders[1], peerB, generationB, 12, scenario{})
	binary.LittleEndian.PutUint32(second[abi.RecordMetadataOffset:], 12)
	metadata := append(append([]byte(nil), valid[:12]...), unmatched[:12]...)
	if err := writeBatch(input, 0, append(first[:], second[:]...), metadata); err != nil {
		return err
	}
	if err := expectStatus(output, 2); err != nil {
		return err
	}
	if _, err := requestFor(output, abi.ActionReadDataMetadata, 4, peerA, generationA); err != nil {
		return err
	}
	return signalFor(output, abi.ActionAbortStream, peerB, generationB)
}

func negotiateBatchedPeer(input io.Writer, output io.Reader, peerSlot, peerGeneration, helloRead, helloWrite uint32,
	local, remote wire.Frame) (uint32, error) {
	remoteHello, err := wire.HelloFrame().AppendTo(nil)
	if err != nil {
		return 0, err
	}
	if err := completeWriteFor(input, helloWrite, uint32(len(remoteHello)), peerSlot, peerGeneration); err != nil {
		return 0, err
	}
	if err := expectStatus(output, 1); err != nil {
		return 0, err
	}
	localDeclaration, err := local.AppendTo(nil)
	if err != nil {
		return 0, err
	}
	localWrite, _, err := readWriteFor(output, localDeclaration, peerSlot, peerGeneration)
	if err != nil {
		return 0, err
	}
	if err := writeEventFor(input, abi.EventMetadataRead, helloRead, peerSlot, peerGeneration,
		remoteHello[:12], scenario{}); err != nil {
		return 0, err
	}
	if err := expectStatus(output, 1); err != nil {
		return 0, err
	}
	helloBody, err := requestFor(output, abi.ActionReadHello, 8, peerSlot, peerGeneration)
	if err != nil {
		return 0, err
	}
	if err := writeEventFor(input, abi.EventMetadataRead, helloBody, peerSlot, peerGeneration,
		remoteHello[12:], scenario{}); err != nil {
		return 0, err
	}
	if err := expectStatus(output, 1); err != nil {
		return 0, err
	}
	manifestHeader, err := requestFor(output, abi.ActionReadHeader, 12, peerSlot, peerGeneration)
	if err != nil {
		return 0, err
	}
	if err := completeWriteFor(input, localWrite, uint32(len(localDeclaration)), peerSlot, peerGeneration); err != nil {
		return 0, err
	}
	if err := expectStatus(output, 1); err != nil {
		return 0, err
	}
	ready, err := (wire.Frame{Type: wire.Ready}).AppendTo(nil)
	if err != nil {
		return 0, err
	}
	localReady, _, err := readWriteFor(output, ready, peerSlot, peerGeneration)
	if err != nil {
		return 0, err
	}
	remoteDeclaration, err := remote.AppendTo(nil)
	if err != nil {
		return 0, err
	}
	if err := writeEventFor(input, abi.EventMetadataRead, manifestHeader, peerSlot, peerGeneration,
		remoteDeclaration[:12], scenario{}); err != nil {
		return 0, err
	}
	if err := expectStatus(output, 1); err != nil {
		return 0, err
	}
	declarationBody, err := requestFor(output, abi.ActionReadDeclaration, uint32(len(remote.Body)), peerSlot, peerGeneration)
	if err != nil {
		return 0, err
	}
	if err := writeEventFor(input, abi.EventMetadataRead, declarationBody, peerSlot, peerGeneration,
		remoteDeclaration[12:], scenario{}); err != nil {
		return 0, err
	}
	if err := expectStatus(output, 1); err != nil {
		return 0, err
	}
	manifestHeader, err = requestFor(output, abi.ActionReadHeader, 12, peerSlot, peerGeneration)
	if err != nil {
		return 0, err
	}
	if err := writeEventFor(input, abi.EventMetadataRead, manifestHeader, peerSlot, peerGeneration,
		ready[:12], scenario{}); err != nil {
		return 0, err
	}
	if err := expectStatus(output, 3); err != nil {
		return 0, err
	}
	if err := signalFor(output, abi.ActionRemoteReady, peerSlot, peerGeneration); err != nil {
		return 0, err
	}
	if err := signalFor(output, abi.ActionPeerReady, peerSlot, peerGeneration); err != nil {
		return 0, err
	}
	dataHeader, err := requestFor(output, abi.ActionReadHeader, 12, peerSlot, peerGeneration)
	if err != nil {
		return 0, err
	}
	if err := completeWriteFor(input, localReady, uint32(len(ready)), peerSlot, peerGeneration); err != nil {
		return 0, err
	}
	if err := expectStatus(output, 0); err != nil {
		return 0, err
	}
	return dataHeader, nil
}

func timerEvent(input io.Writer, peerGeneration uint32, now uint64) error {
	return writeTimedEvent(input, abi.EventNegotiationExpired, 0, slot, peerGeneration, nil, scenario{}, now)
}

func readDeadline(output io.Reader, peerSlot, peerGeneration uint32) (uint64, error) {
	var record [abi.RecordSize]byte
	if _, err := io.ReadFull(output, record[:]); err != nil {
		return 0, err
	}
	if binary.LittleEndian.Uint32(record[abi.RecordKind:]) != abi.ActionNegotiationDeadline ||
		binary.LittleEndian.Uint32(record[abi.RecordConnectionSlot:]) != peerSlot ||
		binary.LittleEndian.Uint32(record[abi.RecordGeneration:]) != peerGeneration ||
		binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:]) != abi.ActionNegotiationDeadlineSize {
		return 0, fmt.Errorf("unexpected deadline action: %x", record)
	}
	var metadata [abi.ActionNegotiationDeadlineSize]byte
	if _, err := io.ReadFull(output, metadata[:]); err != nil {
		return 0, err
	}
	lo := binary.LittleEndian.Uint32(metadata[abi.ActionNegotiationDeadlineMicrosLow:])
	hi := binary.LittleEndian.Uint32(metadata[abi.ActionNegotiationDeadlineMicrosHigh:])
	return uint64(hi)<<32 | uint64(lo), nil
}

func exerciseDeadline(input io.Writer, output io.Reader, deadline uint64, hello []byte, control string) error {
	if control == "early" {
		if err := timerEvent(input, generation, deadline-1); err != nil {
			return err
		}
		return expectStatus(output, abi.ErrorBatch)
	}
	if control == "cancel" {
		if err := closePeer(input, output); err != nil {
			return err
		}
		if err := timerEvent(input, generation, deadline); err != nil {
			return err
		}
		return expectStatus(output, 0)
	}

	if err := timerEvent(input, generation, deadline); err != nil {
		return err
	}
	if err := readSignal(output, abi.ActionAbortStream); err != nil {
		return err
	}
	if err := closePeerFor(input, output, slot, generation, abi.CloseCanceled, abi.CloseTimeout); err != nil {
		return err
	}
	if err := writeEventFor(input, abi.EventAttach, 0, slot, generation+1, nil, scenario{}); err != nil {
		return err
	}
	if _, _, err := readAttach(output, hello, slot, generation+1); err != nil {
		return err
	}
	if err := timerEvent(input, generation, 0); err != nil {
		return err
	}
	return expectStatus(output, 0)
}

func exerciseReuse(input io.Writer, output io.Reader, hello, oldWrite []byte, readOp, writeOp uint32) error {
	var ledger buffer.Ledger
	writeBuffer, ok := ledger.Adopt(oldWrite)
	if !ok {
		return fmt.Errorf("host ledger refused the outstanding write")
	}
	const otherSlot, otherGeneration = 0, 24
	if err := writeEventFor(input, abi.EventAttach, 0, otherSlot, otherGeneration, nil, scenario{}); err != nil {
		return err
	}
	_, otherWrite, err := readAttach(output, hello, otherSlot, otherGeneration)
	if err != nil {
		return err
	}
	if err := closePeerFor(input, output, slot, generation, abi.CloseCanceled, abi.CloseProtocol); err != nil {
		return err
	}
	if !ledger.Release(writeBuffer) {
		return fmt.Errorf("host did not own the canceled write buffer")
	}
	const replacementGeneration = generation + 1
	if err := writeEventFor(input, abi.EventAttach, 0, slot, replacementGeneration, nil, scenario{}); err != nil {
		return err
	}
	replacementRead, replacementWrite, err := readAttach(output, hello, slot, replacementGeneration)
	if err != nil {
		return err
	}
	if replacementRead == readOp || replacementWrite == writeOp || replacementWrite == otherWrite {
		return fmt.Errorf("connection reuse duplicated a read or write operation")
	}
	newBuffer, ok := ledger.Adopt(hello)
	if !ok || newBuffer.Slot != writeBuffer.Slot || newBuffer.Generation == writeBuffer.Generation ||
		ledger.Release(writeBuffer) {
		return fmt.Errorf("a stale write handle reached its replacement buffer")
	}

	written := binary.LittleEndian.AppendUint32(nil, uint32(len(oldWrite)))
	if err := writeEvent(input, abi.EventWriteComplete, writeOp, written, scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 0); err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, readOp, hello[:12], scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 0); err != nil {
		return err
	}
	if err := writeEventFor(input, abi.EventMetadataRead, replacementRead, slot, replacementGeneration, hello[:12], scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	if _, err := requestFor(output, abi.ActionReadHello, 8, slot, replacementGeneration); err != nil {
		return err
	}

	written = binary.LittleEndian.AppendUint32(nil, uint32(len(hello)))
	if err := writeEventFor(input, abi.EventWriteComplete, otherWrite, otherSlot, otherGeneration, written, scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	declaration, err := declaration(7, "control", 1024, 4, 512).AppendTo(nil)
	if err != nil {
		return err
	}
	if _, _, err := readWriteFor(output, declaration, otherSlot, otherGeneration); err != nil {
		return err
	}
	if err := closePeerFor(input, output, slot, replacementGeneration, abi.CloseEof, abi.CloseTruncated); err != nil {
		return err
	}
	if !ledger.Release(newBuffer) {
		return fmt.Errorf("replacement buffer was already released")
	}
	return closePeerFor(input, output, otherSlot, otherGeneration, abi.CloseWriteError, abi.CloseWriteError)
}

func readAttach(output io.Reader, hello []byte, peerSlot, peerGeneration uint32) (uint32, uint32, error) {
	if err := expectStatus(output, 3); err != nil {
		return 0, 0, err
	}
	return attachedActions(output, hello, peerSlot, peerGeneration)
}

func attachedActions(output io.Reader, hello []byte, peerSlot, peerGeneration uint32) (uint32, uint32, error) {
	read, err := requestFor(output, abi.ActionReadHeader, 12, peerSlot, peerGeneration)
	if err != nil {
		return 0, 0, err
	}
	write, _, err := readWriteFor(output, hello, peerSlot, peerGeneration)
	if err != nil {
		return 0, 0, err
	}
	_, err = readDeadline(output, peerSlot, peerGeneration)
	return read, write, err
}

func issueReady(input io.Writer, output io.Reader, operation, size uint32, ready []byte, remoteReady, shortReady bool) (uint32, uint32, error) {
	if err := completeWrite(input, operation, size); err != nil {
		return 0, 0, err
	}
	count := int32(1)
	if remoteReady {
		count = 3
	}
	if err := expectStatus(output, count); err != nil {
		return 0, 0, err
	}
	readyOp, err := readWrite(output, ready)
	if err != nil || !remoteReady {
		return readyOp, 0, err
	}
	if err := signal(output, abi.ActionPeerReady); err != nil {
		return 0, 0, err
	}
	dataOp, err := request(output, abi.ActionReadHeader, 12)
	if err != nil || !shortReady {
		return readyOp, dataOp, err
	}
	const partial = 2
	if err := completeWrite(input, readyOp, partial); err != nil {
		return 0, 0, err
	}
	if err := expectStatus(output, 1); err != nil {
		return 0, 0, err
	}
	resumed, err := readWrite(output, ready[partial:])
	if err != nil {
		return 0, 0, err
	}
	if resumed == readyOp {
		return 0, 0, fmt.Errorf("partial READY write reused operation %d", resumed)
	}
	if err := completeWrite(input, resumed, uint32(len(ready)-partial)); err != nil {
		return 0, 0, err
	}
	if err := expectStatus(output, 0); err != nil {
		return 0, 0, err
	}
	return readyOp, dataOp, nil
}

func exchangeData(input io.Writer, output io.Reader, header, channel uint32, test dataScenario) error {
	body := binary.BigEndian.AppendUint16(nil, uint16(len(test.lengths)))
	body = binary.BigEndian.AppendUint16(body, 0)
	for _, length := range test.lengths {
		body = binary.BigEndian.AppendUint32(body, length)
	}
	body = append(body, test.payload...)
	raw, err := (wire.Frame{Type: wire.Data, Flags: wire.First | wire.Last, Channel: channel, Body: body}).AppendTo(nil)
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], scenario{}); err != nil {
		return err
	}
	if test.abort == "header" {
		return readSignal(output, abi.ActionAbortStream)
	}
	prefix, err := readRequest(output, abi.ActionReadDataMetadata, 4)
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, prefix, raw[12:16], scenario{}); err != nil {
		return err
	}
	if test.abort == "prefix" {
		return readSignal(output, abi.ActionAbortStream)
	}
	lengthBytes := 4 * len(test.lengths)
	table, err := readRequest(output, abi.ActionReadDataMetadata, uint32(lengthBytes))
	if err != nil {
		return err
	}
	payloadStart := 16 + lengthBytes
	if err := writeEvent(input, abi.EventMetadataRead, table, raw[16:payloadStart], scenario{}); err != nil {
		return err
	}
	if test.abort == "table" {
		return readSignal(output, abi.ActionAbortStream)
	}
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	var record [abi.RecordSize]byte
	var span [abi.ActionReadPayloadSize]byte
	if _, err := io.ReadFull(output, record[:]); err != nil {
		return err
	}
	if binary.LittleEndian.Uint32(record[abi.RecordKind:]) != abi.ActionReadPayload ||
		binary.LittleEndian.Uint32(record[abi.RecordLocalChannelID:]) != channel ||
		binary.LittleEndian.Uint32(record[abi.RecordOperationID:]) == 0 ||
		binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:]) != uint32(len(span)) {
		return fmt.Errorf("unexpected payload request record: %x", record)
	}
	if _, err := io.ReadFull(output, span[:]); err != nil {
		return err
	}
	wanted := binary.LittleEndian.Uint32(span[abi.ActionReadPayloadWantedBytes:])
	if wanted > 512 || int(wanted) != len(raw[payloadStart:]) {
		return fmt.Errorf("payload request wants %d bytes, producer has %d", wanted, len(raw[payloadStart:]))
	}
	operation := binary.LittleEndian.Uint32(record[abi.RecordOperationID:])
	var ledger buffer.Ledger
	handle, ok := ledger.Adopt(make([]byte, wanted))
	if !ok {
		return fmt.Errorf("host ledger rejected its first payload")
	}
	host, ok := ledger.Bytes(handle)
	if !ok {
		return fmt.Errorf("host ledger lost the payload before reading it")
	}
	copy(host, raw[payloadStart:])

	if test.lossBefore {
		if err := closePeer(input, output); err != nil {
			return err
		}
		if !ledger.Release(handle) {
			return fmt.Errorf("host could not retire its canceled read")
		}
	}
	if test.stale {
		operation++
	}
	var completion [abi.EventPayloadCompleteSize]byte
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferSlot:], handle.Slot)
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferGeneration:], handle.Generation)
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteWrittenBytes:], wanted)
	if err := writeEvent(input, abi.EventPayloadComplete, operation, completion[:], scenario{}); err != nil {
		return err
	}
	if test.lossBefore {
		return expectStatus(output, 0)
	}
	if test.stale {
		if !ledger.Release(handle) {
			return fmt.Errorf("host could not retire the rejected buffer")
		}
		return expectStatus(output, abi.ErrorBatch)
	}
	delivery, err := readDelivery(output, handle, wanted, channel, test.lengths)
	if err != nil {
		return err
	}
	if test.lossAfter {
		if err := closePeer(input, output); err != nil {
			return err
		}
	}
	if test.budget != "" {
		if err := writeEvent(input, abi.EventPayloadComplete, operation, completion[:], scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 0); err != nil {
			return err
		}
		if err := budgetAttach(input, output, 2, 20, false); err != nil {
			return err
		}
	}
	host, ok = ledger.Bytes(handle)
	if !ok || string(host) != test.payload {
		return fmt.Errorf("application buffer expired before release")
	}
	if err := writeEvent(input, abi.EventDeliveryReleased, delivery, nil, scenario{}); err != nil {
		return err
	}
	nextHeader, err := releaseBuffer(output, &ledger, handle, test.lossAfter)
	if err != nil {
		return err
	}
	if test.rejectChannel != 0 {
		unmatched, err := (wire.Frame{
			Type: wire.Data, Flags: wire.First | wire.Last, Channel: test.rejectChannel,
			Body: []byte{0, 1, 0, 0, 0, 0, 0, 0},
		}).AppendTo(nil)
		if err != nil {
			return err
		}
		if err := writeEvent(input, abi.EventMetadataRead, nextHeader, unmatched[:12], scenario{}); err != nil {
			return err
		}
		return readSignal(output, abi.ActionAbortStream)
	}
	if test.budget != "" {
		if err := budgetAttach(input, output, 2, 21, true); err != nil {
			return err
		}
		if err := closePeerFor(input, output, 2, 21, abi.CloseCanceled, abi.CloseCanceled); err != nil {
			return err
		}
		if err := closePeerFor(input, output, 0, 24, abi.CloseCanceled, abi.CloseCanceled); err != nil {
			return err
		}
	}
	if _, ok := ledger.Bytes(handle); ok || ledger.Release(handle) {
		return fmt.Errorf("released host buffer is still live")
	}
	replacement, ok := ledger.Adopt(nil)
	if !ok || replacement.Slot != handle.Slot || replacement.Generation == handle.Generation ||
		ledger.Release(handle) || !ledger.Release(replacement) {
		return fmt.Errorf("ledger did not protect a reused slot from a stale handle")
	}
	if !test.repeatRelease {
		return nil
	}
	if err := writeEvent(input, abi.EventDeliveryReleased, delivery, nil, scenario{}); err != nil {
		return err
	}
	return expectStatus(output, abi.ErrorBatch)
}

func budgetAttach(input io.Writer, output io.Reader, peerSlot, peerGeneration uint32, admitted bool) error {
	if err := writeEventFor(input, abi.EventAttach, 0, peerSlot, peerGeneration, nil, scenario{}); err != nil {
		return err
	}
	if !admitted {
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		return signalFor(output, abi.ActionAttachRefused, peerSlot, peerGeneration)
	}
	hello, err := wire.HelloFrame().AppendTo(nil)
	if err != nil {
		return err
	}
	_, _, err = readAttach(output, hello, peerSlot, peerGeneration)
	return err
}

func closePeer(input io.Writer, output io.Reader) error {
	return closePeerFor(input, output, slot, generation, abi.CloseCanceled, abi.CloseCanceled)
}

func closePeerFor(input io.Writer, output io.Reader, peerSlot, peerGeneration, reason, expected uint32) error {
	payload := binary.LittleEndian.AppendUint32(nil, reason)
	if err := writeEventFor(input, abi.EventTransportClosed, 0, peerSlot, peerGeneration, payload, scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	var record [abi.RecordSize]byte
	if _, err := io.ReadFull(output, record[:]); err != nil {
		return err
	}
	if binary.LittleEndian.Uint32(record[abi.RecordKind:]) != abi.ActionPeerClosed ||
		binary.LittleEndian.Uint32(record[abi.RecordConnectionSlot:]) != peerSlot ||
		binary.LittleEndian.Uint32(record[abi.RecordGeneration:]) != peerGeneration ||
		binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:]) != abi.ActionPeerClosedSize {
		return fmt.Errorf("unexpected peer closure record: %x", record)
	}
	var metadata [abi.ActionPeerClosedSize]byte
	if _, err := io.ReadFull(output, metadata[:]); err != nil {
		return err
	}
	if got := binary.LittleEndian.Uint32(metadata[abi.ActionPeerClosedReason:]); got != expected {
		return fmt.Errorf("peer close reason %d, want %d", got, expected)
	}
	return nil
}

func readDelivery(output io.Reader, handle buffer.Handle, wanted, channel uint32, lengths []uint32) (uint32, error) {
	if err := expectStatus(output, 1); err != nil {
		return 0, err
	}
	var record [abi.RecordSize]byte
	if _, err := io.ReadFull(output, record[:]); err != nil {
		return 0, err
	}
	operation := binary.LittleEndian.Uint32(record[abi.RecordOperationID:])
	size := binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:])
	if binary.LittleEndian.Uint32(record[abi.RecordKind:]) != abi.ActionDeliver ||
		binary.LittleEndian.Uint32(record[abi.RecordLocalChannelID:]) != channel ||
		operation == 0 || size != uint32(abi.ActionDeliverSize+4*len(lengths)) {
		return 0, fmt.Errorf("unexpected delivery record: %x", record)
	}
	var metadata [abi.ActionDeliverMaxPayloadBytes]byte
	if _, err := io.ReadFull(output, metadata[:size]); err != nil {
		return 0, err
	}
	if binary.LittleEndian.Uint32(metadata[abi.ActionDeliverBufferSlot:]) != handle.Slot ||
		binary.LittleEndian.Uint32(metadata[abi.ActionDeliverBufferGeneration:]) != handle.Generation ||
		binary.LittleEndian.Uint32(metadata[abi.ActionDeliverPayloadBytes:]) != wanted ||
		binary.LittleEndian.Uint32(metadata[abi.ActionDeliverPartCount:]) != uint32(len(lengths)) {
		return 0, fmt.Errorf("unexpected delivery ownership or size")
	}
	for i, want := range lengths {
		if got := binary.LittleEndian.Uint32(metadata[abi.ActionDeliverSize+4*i:]); got != want {
			return 0, fmt.Errorf("delivery part %d length %d, want %d", i, got, want)
		}
	}
	return operation, nil
}

func releaseBuffer(output io.Reader, ledger *buffer.Ledger, expected buffer.Handle, closed bool) (uint32, error) {
	count := int32(2)
	if closed {
		count = 1
	}
	if err := expectStatus(output, count); err != nil {
		return 0, err
	}
	var record [abi.RecordSize]byte
	if _, err := io.ReadFull(output, record[:]); err != nil {
		return 0, err
	}
	if binary.LittleEndian.Uint32(record[abi.RecordKind:]) != abi.ActionReleaseBuffer ||
		binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:]) != abi.ActionReleaseBufferSize {
		return 0, fmt.Errorf("unexpected buffer release: %x", record)
	}
	var metadata [abi.ActionReleaseBufferSize]byte
	if _, err := io.ReadFull(output, metadata[:]); err != nil {
		return 0, err
	}
	handle := buffer.Handle{
		Slot:       binary.LittleEndian.Uint32(metadata[abi.ActionReleaseBufferBufferSlot:]),
		Generation: binary.LittleEndian.Uint32(metadata[abi.ActionReleaseBufferBufferGeneration:]),
	}
	if handle != expected || !ledger.Release(handle) {
		return 0, fmt.Errorf("buffer release refers to the wrong or expired generation")
	}
	if !closed {
		return request(output, abi.ActionReadHeader, 12)
	}
	return 0, nil
}

func completeWrite(input io.Writer, operation, written uint32) error {
	return completeWriteFor(input, operation, written, slot, generation)
}

func completeWriteFor(input io.Writer, operation, written, peerSlot, peerGeneration uint32) error {
	payload := binary.LittleEndian.AppendUint32(nil, written)
	return writeEventFor(input, abi.EventWriteComplete, operation, peerSlot, peerGeneration, payload, scenario{})
}

func readWrite(output io.Reader, expected []byte) (uint32, error) {
	operation, _, err := readWriteFor(output, expected, slot, generation)
	return operation, err
}

func readWriteFor(output io.Reader, expected []byte, peerSlot, peerGeneration uint32) (uint32, []byte, error) {
	var record [abi.RecordSize]byte
	if _, err := io.ReadFull(output, record[:]); err != nil {
		return 0, nil, err
	}
	kind := binary.LittleEndian.Uint32(record[abi.RecordKind:])
	operation := binary.LittleEndian.Uint32(record[abi.RecordOperationID:])
	size := binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:])
	if kind != abi.ActionWriteFrame || operation == 0 || size != uint32(len(expected)) ||
		binary.LittleEndian.Uint32(record[abi.RecordConnectionSlot:]) != peerSlot ||
		binary.LittleEndian.Uint32(record[abi.RecordGeneration:]) != peerGeneration {
		return 0, nil, fmt.Errorf("unexpected frame write kind %d, operation %d, size %d", kind, operation, size)
	}
	var payload [abi.ActionWriteFrameMaxPayloadBytes]byte
	if _, err := io.ReadFull(output, payload[:size]); err != nil {
		return 0, nil, err
	}
	if !bytes.Equal(payload[:size], expected) {
		return 0, nil, fmt.Errorf("local wire bytes %x, want %x", payload[:size], expected)
	}
	return operation, payload[:size], nil
}

func declaration(channel uint32, name string, windowBytes, slots, messageBytes uint32) wire.Frame {
	body := binary.BigEndian.AppendUint32(nil, windowBytes)
	body = binary.BigEndian.AppendUint32(body, slots)
	body = binary.BigEndian.AppendUint32(body, messageBytes)
	return wire.Frame{Type: wire.Declare, Channel: channel, Body: append(body, name...)}
}

func exchangeManifest(input io.Writer, output io.Reader, header uint32, test scenario) (uint32, error) {
	for i, frame := range test.manifest {
		raw, err := frame.AppendTo(nil)
		if err != nil {
			return 0, err
		}
		if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], scenario{}); err != nil {
			return 0, err
		}
		last := i == len(test.manifest)-1
		if last && test.abortAt == "header" {
			return 0, readSignal(output, abi.ActionAbortStream)
		}
		if frame.Type == wire.Ready {
			if !test.localFirst {
				return 0, readSignal(output, abi.ActionRemoteReady)
			}
			if err := expectStatus(output, 3); err != nil {
				return 0, err
			}
			if err := signal(output, abi.ActionRemoteReady); err != nil {
				return 0, err
			}
			if err := signal(output, abi.ActionPeerReady); err != nil {
				return 0, err
			}
			return request(output, abi.ActionReadHeader, 12)
		}

		operation, err := readRequest(output, abi.ActionReadDeclaration, uint32(len(frame.Body)))
		if err != nil {
			return 0, err
		}
		if err := writeEvent(input, abi.EventMetadataRead, operation, raw[12:], scenario{}); err != nil {
			return 0, err
		}
		if last && test.abortAt == "body" {
			return 0, readSignal(output, abi.ActionAbortStream)
		}
		header, err = readRequest(output, abi.ActionReadHeader, 12)
		if err != nil {
			return 0, err
		}
	}
	return 0, fmt.Errorf("scenario reached end of manifest without READY or abort")
}

func writeEvent(input io.Writer, kind, operation uint32, data []byte, test scenario) error {
	return writeEventFor(input, kind, operation, slot, generation, data, test)
}

func writeEventFor(input io.Writer, kind, operation, peerSlot, peerGeneration uint32, data []byte, test scenario) error {
	return writeTimedEvent(input, kind, operation, peerSlot, peerGeneration, data, test, 0)
}

func writeTimedEvent(input io.Writer, kind, operation, peerSlot, peerGeneration uint32, data []byte, test scenario, now uint64) error {
	record := eventRecord(kind, operation, peerSlot, peerGeneration, uint32(len(data)), test)
	return writeBatch(input, now, record[:], data)
}

func eventRecord(kind, operation, peerSlot, peerGeneration, size uint32, test scenario) [abi.RecordSize]byte {
	var record [abi.RecordSize]byte
	binary.LittleEndian.PutUint32(record[abi.RecordKind:], kind)
	binary.LittleEndian.PutUint32(record[abi.RecordOperationID:], operation)
	binary.LittleEndian.PutUint32(record[abi.RecordConnectionSlot:], peerSlot)
	binary.LittleEndian.PutUint32(record[abi.RecordGeneration:], peerGeneration)
	binary.LittleEndian.PutUint32(record[abi.RecordMetadataBytes:], size)
	if test.abiOffset != 0 {
		binary.LittleEndian.PutUint32(record[test.abiOffset:], test.abiValue)
	}
	return record
}

func writeBatch(input io.Writer, now uint64, records, metadata []byte) error {
	prefix := binary.LittleEndian.AppendUint64(nil, now)
	prefix = binary.LittleEndian.AppendUint32(prefix, uint32(len(records)/abi.RecordSize))
	prefix = binary.LittleEndian.AppendUint32(prefix, uint32(len(metadata)))
	_, err := input.Write(append(append(prefix, records...), metadata...))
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
	return signal(output, kind)
}

func signal(output io.Reader, kind uint32) error {
	return signalFor(output, kind, slot, generation)
}

func signalFor(output io.Reader, kind, peerSlot, peerGeneration uint32) error {
	var record [abi.RecordSize]byte
	if _, err := io.ReadFull(output, record[:]); err != nil {
		return err
	}
	var expected [abi.RecordSize]byte
	binary.LittleEndian.PutUint32(expected[abi.RecordKind:], kind)
	binary.LittleEndian.PutUint32(expected[abi.RecordConnectionSlot:], peerSlot)
	binary.LittleEndian.PutUint32(expected[abi.RecordGeneration:], peerGeneration)
	if record != expected {
		return fmt.Errorf("unexpected record for action kind %d: %x", kind, record)
	}
	return nil
}

func readRequest(output io.Reader, kind, wanted uint32) (uint32, error) {
	if err := expectStatus(output, 1); err != nil {
		return 0, err
	}
	return request(output, kind, wanted)
}

func request(output io.Reader, kind, wanted uint32) (uint32, error) {
	return requestFor(output, kind, wanted, slot, generation)
}

func requestFor(output io.Reader, kind, wanted, peerSlot, peerGeneration uint32) (uint32, error) {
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
		{"connection slot", record[abi.RecordConnectionSlot:], peerSlot},
		{"generation", record[abi.RecordGeneration:], peerGeneration},
		{"local channel", record[abi.RecordLocalChannelID:], 0},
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
