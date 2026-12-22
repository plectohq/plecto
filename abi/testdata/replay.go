package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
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
		{name: "fragmented receive keeps per-channel state and transfers only on LAST", manifest: []wire.Frame{
			declaration(3, "control", 1024, 4, 512), declaration(9, "preview", 1024, 4, 512), ready,
		}, localManifest: []wire.Frame{
			declaration(7, "control", 1024, 4, 512), declaration(11, "preview", 1024, 4, 512),
		}, fragments: true},
		{name: "fragment rejects early LAST before allocating", manifest: []wire.Frame{control, ready},
			fragmentCase: "early-last"},
		{name: "fragment rejects missing LAST at declared total", manifest: []wire.Frame{control, ready},
			fragmentCase: "missing-last"},
		{name: "fragment completion rejects a changed continuation handle", manifest: []wire.Frame{control, ready},
			fragmentCase: "wrong-handle"},
		{name: "fragment completion rejects a changed continuation offset", manifest: []wire.Frame{control, ready},
			fragmentCase: "wrong-offset"},
		{name: "fragment completion rejects a changed buffer generation", manifest: []wire.Frame{control, ready},
			fragmentCase: "wrong-generation"},
		{name: "fragment completion rejects a changed buffer capacity", manifest: []wire.Frame{control, ready},
			fragmentCase: "wrong-capacity"},
		{name: "fragment completion rejects an inexact written byte count", manifest: []wire.Frame{control, ready},
			fragmentCase: "wrong-written"},
		{name: "continuation rejects early LAST", manifest: []wire.Frame{control, ready},
			fragmentCase: "early-continuation-last"},
		{name: "continuation rejects a missing LAST at the declared total", manifest: []wire.Frame{control, ready},
			fragmentCase: "missing-continuation-last"},
		{name: "assembly expiry settles and releases one late read", manifest: []wire.Frame{control, ready},
			fragmentCase: "timeout"},
		{name: "closed incomplete read cannot affect a reused generation", manifest: []wire.Frame{control, ready},
			fragmentCase: "close-reuse"},
		{name: "fragment accepts the maximum wire frame and rejects one byte over",
			manifest:            []wire.Frame{declaration(3, "control", 16376, 4, 16376), ready},
			localManifest:       []wire.Frame{declaration(7, "control", 16376, 4, 16376)},
			receivePayloadLimit: 16376, fragmentCase: "max-frame"},
		{name: "fragment accepts the declared 16 MiB message ceiling",
			manifest:            []wire.Frame{declaration(3, "control", 16<<20, 4, 16<<20), ready},
			localManifest:       []wire.Frame{declaration(7, "control", 16<<20, 4, 16<<20)},
			receivePayloadLimit: 16 << 20, fragmentCase: "max-message"},
		{name: "multipart delivery preserves empty parts at the 64-part limit",
			manifest: []wire.Frame{control, ready}, fragmentCase: "max-parts"},
		{name: "active assemblies reach their declared aggregate byte window exactly",
			manifest:            []wire.Frame{declaration(3, "control", 512, 2, 512), declaration(9, "preview", 512, 2, 512), ready},
			localManifest:       []wire.Frame{declaration(7, "control", 512, 2, 512), declaration(11, "preview", 512, 2, 512)},
			receivePayloadLimit: 1024, fragmentCase: "aggregate-exact"},
		{name: "aggregate receive budget rejects one byte below declared windows",
			manifest:            []wire.Frame{ready},
			localManifest:       []wire.Frame{declaration(7, "control", 512, 2, 512), declaration(11, "preview", 512, 2, 512)},
			receivePayloadLimit: 1023, expectAttachRefused: true},
		{name: "remote message declaration above 16 MiB is rejected",
			manifest: []wire.Frame{declaration(3, "control", (16<<20)+1, 2, (16<<20)+1)}, abortAt: "body"},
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
		{name: "delivery release returns exact CREDIT on receiver-local channel ID",
			manifest:      []wire.Frame{declaration(3, "preview", 1024, 4, 512), ready},
			localManifest: []wire.Frame{declaration(11, "preview", 1024, 4, 512)},
			data:          &dataScenario{lengths: []uint32{2}, payload: "hi", channel: 11, creditCase: "exact"}},
		{name: "zero-byte delivery returns one CREDIT slot and zero bytes", manifest: []wire.Frame{control, ready},
			data: &dataScenario{lengths: []uint32{0}, creditCase: "exact"}},
		{name: "CREDIT write resumes its exact partial suffix before the held header",
			manifest: []wire.Frame{control, ready}, data: &dataScenario{lengths: []uint32{2}, payload: "hi", creditCase: "partial"}},
		{name: "ordered co-batch accepts DATA after final CREDIT write completion",
			manifest:      []wire.Frame{declaration(3, "control", 2, 1, 2), ready},
			localManifest: []wire.Frame{declaration(7, "control", 2, 1, 2)},
			data:          &dataScenario{lengths: []uint32{2}, payload: "hi", creditCase: "ordered-batch"}},
		{name: "header delivered before CREDIT completion cannot exceed spent window",
			manifest:      []wire.Frame{declaration(3, "control", 2, 1, 2), ready},
			localManifest: []wire.Frame{declaration(7, "control", 2, 1, 2)},
			data:          &dataScenario{lengths: []uint32{2}, payload: "hi", creditCase: "header-before-credit"}},
		{name: "close discards an in-flight CREDIT and held header",
			manifest: []wire.Frame{control, ready}, data: &dataScenario{lengths: []uint32{2}, payload: "hi", creditCase: "close-inflight"}},
		{name: "released CREDIT waits behind READY and flushes once", manifest: []wire.Frame{control, ready},
			deferCredit: true, data: &dataScenario{lengths: []uint32{2}, payload: "hi", creditCase: "pending"}},
		{name: "close discards pending CREDIT behind READY", manifest: []wire.Frame{control, ready},
			deferCredit: true, closeDeferredCredit: true,
			data: &dataScenario{lengths: []uint32{2}, payload: "hi", creditCase: "pending"}},
		{name: "outbound DATA of two channels takes turns between frames and resumes the larger message",
			localManifest: []wire.Frame{declaration(7, "control", 1024, 4, 512),
				declaration(8, "preview", 40000, 4, 40000)},
			manifest: []wire.Frame{declaration(3, "control", 1024, 4, 512),
				declaration(4, "preview", 40000, 1, 40000), ready}, outbound: "alternate"},
		{name: "outbound single-part DATA resumes its partial prefix and releases after local write",
			manifest: []wire.Frame{declaration(3, "control", 8, 2, 8), ready}, outbound: "partial"},
		{name: "outbound DATA credit maps crossed channel IDs and restores prior outstanding window",
			manifest: []wire.Frame{declaration(9, "control", 4, 2, 4), ready}, outbound: "credit-crossed", outboundChannel: 9},
		{name: "prior CREDIT applies during a stalled final DATA write",
			manifest: []wire.Frame{declaration(3, "control", 4, 2, 4), ready}, outbound: "prior-credit-stalled"},
		{name: "byte-excess CREDIT defers its whole pair until final DATA completion",
			manifest: []wire.Frame{declaration(3, "control", 5, 2, 5), ready}, outbound: "defer-byte"},
		{name: "slot-excess CREDIT defers its whole pair until final DATA completion",
			manifest: []wire.Frame{declaration(3, "control", 5, 2, 5), ready}, outbound: "defer-slot"},
		{name: "deferred CREDIT holds further reads until write completion",
			manifest: []wire.Frame{declaration(3, "control", 5, 2, 5), ready}, outbound: "defer-no-second"},
		{name: "zero-byte outbound message consumes one slot and returns it",
			manifest: []wire.Frame{declaration(3, "control", 4, 1, 4), ready}, outbound: "zero"},
		{name: "outbound all-empty multipart preserves both empty parts",
			manifest: []wire.Frame{declaration(3, "control", 4, 1, 4), ready}, outbound: "empty-parts"},
		{name: "outbound admission rejects unavailable slot without taking buffer ownership",
			manifest: []wire.Frame{declaration(3, "control", 4, 1, 4), ready}, outbound: "reject-credit"},
		{name: "CREDIT with an unmatched remote channel aborts",
			manifest: []wire.Frame{declaration(3, "control", 4, 1, 4), ready}, outbound: "wrong-id"},
		{name: "CREDIT cannot return more than fully written DATA",
			manifest: []wire.Frame{declaration(3, "control", 4, 1, 4), ready}, outbound: "over-return"},
		{name: "settled close releases an accepted outbound buffer after I/O",
			manifest: []wire.Frame{declaration(3, "control", 4, 1, 4), ready}, outbound: "close-accepted"},
		{name: "accepted but unstarted DATA cannot justify a peer CREDIT",
			manifest: []wire.Frame{declaration(3, "control", 4, 1, 4), ready}, outbound: "reject-unstarted-credit"},
		{name: "settled close discards deferred CREDIT and releases an in-flight DATA buffer",
			manifest: []wire.Frame{declaration(3, "control", 5, 2, 5), ready}, outbound: "close-deferred"},
		{name: "outbound multipart crosses a part boundary across fragmented frames",
			manifest: []wire.Frame{declaration(3, "control", 20_000, 2, 20_000), ready}, outbound: "fragmented-parts"},
		{name: "outbound FIRST supports 64 parts including empty entries",
			manifest: []wire.Frame{declaration(3, "control", 1, 1, 1), ready}, outbound: "max-parts"},
		{name: "outbound exact 16 MiB fragmented message preserves every part",
			manifest: []wire.Frame{declaration(3, "control", 16<<20, 2, 16<<20), ready}, outbound: "max-message"},
		{name: "outbound rejects a part table whose sum differs from the payload",
			manifest: []wire.Frame{declaration(3, "control", 8, 2, 8), ready}, outbound: "malformed-parts"},
		{name: "CREDIT cannot be justified by an unfinished nonfinal fragment",
			manifest: []wire.Frame{declaration(3, "control", 32761, 2, 32761), ready}, outbound: "credit-nonfinal"},
		{name: "close during a nonfinal fragment settles and releases the send",
			manifest: []wire.Frame{declaration(3, "control", 32761, 2, 32761), ready}, outbound: "close-nonfinal"},
		{name: "fragmented LAST defers a mixed byte and slot CREDIT atomically",
			manifest: []wire.Frame{declaration(3, "control", 32770, 3, 32770), ready}, outbound: "fragmented-deferred-mixed"},
		{name: "outbound queue admits two sends in order and rejects exhausted credit",
			manifest: []wire.Frame{declaration(3, "control", 4, 2, 4), ready}, outbound: "queue-two"},
		{name: "settled close releases active and queued sends exactly once",
			manifest: []wire.Frame{declaration(3, "control", 4, 2, 4), ready}, outbound: "queue-close"},
		{name: "deferred CREDIT cannot include a queued unstarted send",
			manifest: []wire.Frame{declaration(3, "control", 6, 3, 6), ready}, outbound: "queue-credit"},
		{name: "queued send is admitted while a final-write CREDIT is deferred",
			manifest: []wire.Frame{declaration(3, "control", 4, 2, 4), ready}, outbound: "queue-deferred"},
		{name: "zero-byte active LAST can justify one deferred CREDIT slot",
			manifest: []wire.Frame{declaration(3, "control", 1, 1, 1), ready}, outbound: "queue-zero-credit"},
		{name: "fanout isolates duplicate peer operation IDs with recipient tokens",
			fanout: "admission"},
		{name: "one peer drains its queued sends while another write is partial",
			fanout: "queued-progress"},
		{name: "one peer close preserves another peer's queued sends",
			fanout: "queued-close"},
		{name: "closing both peers releases all shared send references",
			fanout: "queued-close-both"},
		{name: "fragmented fanout progresses peers independently",
			fanout: "fragmented"},
		{name: "malformed third fanout event rejects the whole batch before acceptance",
			fanout: "malformed-third"},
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
	if os.Getenv("PLECTO_REPLAY_LIST") != "" {
		for _, test := range scenarios {
			fmt.Println(test.name)
		}
		return
	}
	replayOnly := os.Getenv("PLECTO_REPLAY_ONLY")
	tracePath := os.Getenv("PLECTO_REPLAY_TRACE_OUT")
	if tracePath != "" && replayOnly == "" {
		fmt.Fprintln(os.Stderr, "PLECTO_REPLAY_TRACE_OUT requires PLECTO_REPLAY_ONLY")
		os.Exit(2)
	}
	if replayOnly != "" {
		selected := make([]scenario, 0, 1)
		for _, test := range scenarios {
			if test.name == replayOnly {
				selected = append(selected, test)
			}
		}
		if len(selected) != 1 {
			fmt.Fprintf(os.Stderr, "scenario selector matched %d entries, want exactly one\n", len(selected))
			os.Exit(2)
		}
		scenarios = selected
	}
	for _, test := range scenarios {
		if err := replay(os.Args[1], test, tracePath); err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", test.name, err)
			os.Exit(1)
		}
		fmt.Printf("PASS %s\n", test.name)
	}
}

type scenario struct {
	name                string
	wireOffset          int
	wireByte            byte
	invalidBody         bool
	abiOffset           int
	abiValue            uint32
	manifest            []wire.Frame
	localManifest       []wire.Frame
	abortAt             string
	localFirst          bool
	shortReady          bool
	batchedChannels     bool
	badWrite            bool
	badConfig           bool
	reuse               bool
	timer               string
	data                *dataScenario
	fragments           bool
	fragmentCase        string
	receivePayloadLimit uint32
	expectAttachRefused bool
	deferCredit         bool
	closeDeferredCredit bool
	outbound            string
	outboundChannel     uint32
	fanout              string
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
	creditCase    string
}

type outboundTestPeer struct {
	slot       uint32
	generation uint32
	headerOp   uint32
	writeOp    uint32
	sendOp     uint32
	token      uint64
	remote     wire.Frame
	remoteID   uint32
}

type replayTrace struct {
	Scenario         string   `json:"scenario"`
	Input            []byte   `json:"input"`
	Actions          []byte   `json:"actions"`
	Delivery         []byte   `json:"delivery"`
	Credit           []byte   `json:"credit"`
	DataFrames       [][]byte `json:"data_frames"`
	PeerCreditFrames [][]byte `json:"peer_credit_frames"`
}

func replay(nativeRunner string, test scenario, tracePath string) error {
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
	var trace *replayTrace
	var inputCapture, actionCapture bytes.Buffer
	var eventInput io.Writer = input
	var actionOutput io.Reader = output
	if tracePath != "" {
		trace = &replayTrace{Scenario: test.name}
		eventInput = io.MultiWriter(input, &inputCapture)
		actionOutput = io.TeeReader(output, &actionCapture)
	}
	replayErr := exchange(eventInput, actionOutput, test, trace)
	input.Close()
	if replayErr != nil {
		cancel()
	}
	waitErr := cmd.Wait()
	if replayErr != nil {
		return replayErr
	}
	if waitErr != nil {
		return waitErr
	}
	if trace != nil {
		trace.Input = inputCapture.Bytes()
		trace.Actions = actionCapture.Bytes()
		trace.Actions, replayErr = normalizeActionTrace(trace.Actions)
		if replayErr != nil {
			return replayErr
		}
		encoded, encodeErr := json.Marshal(trace)
		if encodeErr != nil {
			return encodeErr
		}
		if writeErr := os.WriteFile(tracePath, encoded, 0600); writeErr != nil {
			return writeErr
		}
	}
	return nil
}

func normalizeActionTrace(raw []byte) ([]byte, error) {
	canonical := make([]byte, 0, len(raw))
	for cursor := 0; cursor < len(raw); {
		if len(raw)-cursor < 4 {
			return nil, fmt.Errorf("action trace ends inside a step result")
		}
		status := int32(binary.LittleEndian.Uint32(raw[cursor:]))
		canonical = append(canonical, raw[cursor:cursor+4]...)
		cursor += 4
		if status < 0 {
			continue
		}
		if status > abi.BatchSlots*abi.ActionsPerEvent {
			return nil, fmt.Errorf("action trace has impossible step result %d", status)
		}
		for actionIndex := int32(0); actionIndex < status; actionIndex++ {
			if len(raw)-cursor < abi.RecordSize {
				return nil, fmt.Errorf("action trace ends inside action %d", actionIndex)
			}
			record := append([]byte(nil), raw[cursor:cursor+abi.RecordSize]...)
			kind := binary.LittleEndian.Uint32(record[abi.RecordKind:])
			metadataBytes := binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:])
			cursor += abi.RecordSize
			if uint64(metadataBytes) > uint64(len(raw)-cursor) {
				return nil, fmt.Errorf("action trace metadata exceeds remaining bytes")
			}
			metadata := append([]byte(nil), raw[cursor:cursor+int(metadataBytes)]...)
			cursor += int(metadataBytes)
			switch kind {
			case abi.ActionReadPayload:
				if err := zeroLocalHandle(metadata, abi.ActionReadPayloadBufferSlot,
					abi.ActionReadPayloadBufferGeneration); err != nil {
					return nil, err
				}
			case abi.ActionDeliver:
				if err := zeroLocalHandle(metadata, abi.ActionDeliverBufferSlot,
					abi.ActionDeliverBufferGeneration); err != nil {
					return nil, err
				}
			case abi.ActionReleaseBuffer:
				if err := zeroLocalHandle(metadata, abi.ActionReleaseBufferBufferSlot,
					abi.ActionReleaseBufferBufferGeneration); err != nil {
					return nil, err
				}
			case abi.ActionWriteDataFrame:
				if err := zeroLocalHandle(metadata, abi.ActionWriteDataFrameBufferSlot,
					abi.ActionWriteDataFrameBufferGeneration); err != nil {
					return nil, err
				}
			}
			canonical = append(canonical, record...)
			canonical = append(canonical, metadata...)
		}
	}
	return canonical, nil
}

func zeroLocalHandle(metadata []byte, slotOffset, generationOffset int) error {
	if slotOffset < 0 || generationOffset < 0 || slotOffset+4 > len(metadata) || generationOffset+4 > len(metadata) {
		return fmt.Errorf("action metadata is too short for local handle normalization")
	}
	clear(metadata[slotOffset : slotOffset+4])
	clear(metadata[generationOffset : generationOffset+4])
	return nil
}

func exchange(input io.Writer, output io.Reader, test scenario, trace *replayTrace) error {
	if test.fanout != "" {
		return exchangeOutboundFanout(input, output, test.fanout)
	}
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
	if test.receivePayloadLimit != 0 {
		payloadLimit = test.receivePayloadLimit
	}
	binary.LittleEndian.PutUint32(config[abi.ConfigConnectionSlots:], peerSlots)
	binary.LittleEndian.PutUint32(config[abi.ConfigReceivePayloadLow:], payloadLimit)
	binary.LittleEndian.PutUint32(config[abi.ConfigReceiveSlotsLow:], slotLimit)
	binary.LittleEndian.PutUint32(config[abi.ConfigReceiveMetadataLow:], metadataLimit)
	binary.LittleEndian.PutUint32(config[abi.ConfigDeclarationCount:], uint32(len(localManifest)))
	binary.LittleEndian.PutUint32(config[abi.ConfigNegotiationTimeoutMicros:], timeoutMicros)
	binary.LittleEndian.PutUint32(config[abi.ConfigAssemblyTimeoutMicrosLow:], timeoutMicros)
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
	} else if test.expectAttachRefused {
		if err := writeEvent(input, abi.EventAttach, 0, nil, scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		return signal(output, abi.ActionAttachRefused)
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
	readyWritten := false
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
		if test.deferCredit {
			readyOp, dataOp, err = issueReadyPending(input, output, localOp, uint32(len(localBytes)), localReady)
		} else {
			readyOp, dataOp, err = issueReady(input, output, localOp, uint32(len(localBytes)), localReady, true, test.shortReady)
		}
		if err != nil {
			return err
		}
	}
	if (test.data != nil || test.fragments || test.fragmentCase != "") &&
		!test.deferCredit && !test.shortReady && readyOp != 0 {
		if err := completeWrite(input, readyOp, uint32(len(localReady))); err != nil {
			return err
		}
		if err := expectStatus(output, 0); err != nil {
			return err
		}
		readyWritten = true
	}
	if test.shortReady && !test.deferCredit {
		return nil
	}
	if test.data != nil {
		dataChannel := test.data.channel
		if dataChannel == 0 {
			dataChannel = localChannel
		}
		if err := exchangeData(input, output, dataOp, dataChannel, *test.data, trace); err != nil {
			return err
		}
		if test.data.rejectChannel != 0 {
			return nil
		}
		if test.data.lossBefore || test.data.lossAfter || test.data.stale || test.data.repeatRelease {
			return nil
		}
	}
	if test.deferCredit {
		if test.closeDeferredCredit {
			return closePeer(input, output)
		}
		if err := completeWrite(input, readyOp, uint32(len(localReady))); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		creditBytes, err := creditWire(7, uint32(len(test.data.payload)))
		if err != nil {
			return err
		}
		creditOperation, _, err := readWriteFor(output, creditBytes, slot, generation)
		if err != nil {
			return err
		}
		if err := completeWrite(input, creditOperation, uint32(len(creditBytes))); err != nil {
			return err
		}
		if err := expectStatus(output, 0); err != nil {
			return err
		}
		readyWritten = true
		return closePeer(input, output)
	}
	if test.fragments {
		return exchangeFragments(input, output, dataOp)
	}
	if test.fragmentCase != "" {
		return exchangeFragmentControl(input, output, dataOp, test.fragmentCase)
	}
	if test.timer == "ready" {
		if err := timerEvent(input, generation, deadline); err != nil {
			return err
		}
		if err := expectStatus(output, 0); err != nil {
			return err
		}
	}
	if !readyWritten {
		if err := completeWrite(input, readyOp, uint32(len(localReady))); err != nil {
			return err
		}
		if err := expectStatus(output, 0); err != nil {
			return err
		}
	}
	if test.outbound != "" {
		return exchangeOutbound(input, output, test.outbound, dataOp, test.outboundChannel, trace)
	}
	return nil
}

func exchangeOutbound(input io.Writer, output io.Reader, mode string, headerOperation, remoteChannel uint32,
	trace *replayTrace) error {
	if remoteChannel == 0 {
		remoteChannel = 3
	}
	var ledger buffer.Ledger
	submitChannel := uint32(7)

	submitParts := func(data []byte, partLengths []uint32, operation uint32) (buffer.Handle, bool, error) {
		if len(partLengths) == 0 || len(partLengths) > 64 {
			return buffer.Handle{}, false, fmt.Errorf("invalid outbound test part count %d", len(partLengths))
		}
		var total uint64
		for _, size := range partLengths {
			total += uint64(size)
		}
		if total != uint64(len(data)) {
			return buffer.Handle{}, false, fmt.Errorf("outbound test parts total %d, payload %d", total, len(data))
		}
		backing := append([]byte("xx"), data...)
		backing = append(backing, "yy"...)
		handle, ok := ledger.Adopt(backing)
		if !ok {
			return buffer.Handle{}, false, fmt.Errorf("test host could not allocate send buffer")
		}
		metadata := make([]byte, abi.EventSubmitSendPartLength0+len(partLengths)*4)
		binary.LittleEndian.PutUint32(metadata[abi.EventSubmitSendBufferSlot:], handle.Slot)
		binary.LittleEndian.PutUint32(metadata[abi.EventSubmitSendBufferGeneration:], handle.Generation)
		binary.LittleEndian.PutUint32(metadata[abi.EventSubmitSendBufferOffset:], 2)
		binary.LittleEndian.PutUint32(metadata[abi.EventSubmitSendPayloadBytes:], uint32(len(data)))
		binary.LittleEndian.PutUint32(metadata[abi.EventSubmitSendPartCount:], uint32(len(partLengths)))
		for i, size := range partLengths {
			binary.LittleEndian.PutUint32(metadata[abi.EventSubmitSendPartLength0+i*4:], size)
		}
		record := eventRecord(abi.EventSubmitSend, operation, slot, generation, uint32(len(metadata)), scenario{})
		binary.LittleEndian.PutUint32(record[abi.RecordLocalChannelID:], submitChannel)
		if err := writeBatch(input, 0, record[:], metadata); err != nil {
			return buffer.Handle{}, false, err
		}
		var status [4]byte
		if _, err := io.ReadFull(output, status[:]); err != nil {
			return buffer.Handle{}, false, err
		}
		actionCount := int32(binary.LittleEndian.Uint32(status[:]))
		action, result, err := readAction(output, abi.ActionSendResult)
		if err != nil {
			return buffer.Handle{}, false, err
		}
		if binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != operation {
			return buffer.Handle{}, false, fmt.Errorf("send result operation does not match submission")
		}
		accepted := binary.LittleEndian.Uint32(result[abi.ActionSendResultResult:]) == 1
		reason := binary.LittleEndian.Uint32(result[abi.ActionSendResultReason:])
		if accepted && reason != 0 || !accepted && reason == 0 {
			return buffer.Handle{}, false, fmt.Errorf("send admission result and reason disagree")
		}
		if (mode == "queue-two" || mode == "fragmented-deferred-mixed") && operation == 903 && reason != 6 ||
			mode == "queue-deferred" && operation == 904 && reason != 6 ||
			mode == "empty-parts" && operation == 902 && reason != 6 {
			return buffer.Handle{}, false, fmt.Errorf("over-credit send reason %d, want exhausted credit", reason)
		}
		wantCount := int32(1)
		queued := (mode == "queue-two" || mode == "alternate") && operation == 902 ||
			(mode == "queue-close" || mode == "queue-credit") && operation == 903 ||
			mode == "queue-close" && operation == 902 ||
			mode == "queue-deferred" && (operation == 902 || operation == 903) ||
			mode == "fragmented-deferred-mixed" && operation == 902
		if accepted && !queued {
			wantCount = 2
		}
		if actionCount != wantCount {
			return buffer.Handle{}, false, fmt.Errorf("send submission returned %d actions, want %d", actionCount, wantCount)
		}
		if !accepted {
			if binary.LittleEndian.Uint32(result[abi.ActionSendResultResult:]) != 0 {
				return buffer.Handle{}, false, fmt.Errorf("rejected send had an invalid result")
			}
			return handle, false, nil
		}
		return handle, true, nil
	}
	submit := func(data []byte, operation uint32) (buffer.Handle, bool, error) {
		return submitParts(data, []uint32{uint32(len(data))}, operation)
	}

	frameFor := func(data []byte) ([]byte, error) {
		return outboundFrame(remoteChannel, wire.First|wire.Last, []uint32{uint32(len(data))}, data)
	}

	start := func(handle buffer.Handle, bufferOffset uint32, data []byte, operation uint32,
		expected []byte) (uint32, []byte, uint32, error) {
		writeOperation, available, cursor, err := readDataWrite(output, handle, bufferOffset, data, operation, expected)
		if err != nil {
			return 0, nil, 0, err
		}
		record := eventRecord(abi.EventSendWriteStarted, operation, slot, generation, 0, scenario{})
		if err := writeBatch(input, 0, record[:], nil); err != nil {
			return 0, nil, 0, err
		}
		if err := expectStatus(output, 0); err != nil {
			return 0, nil, 0, err
		}
		return writeOperation, available, cursor, nil
	}

	finish := func(operation uint32, written uint32, finalExpected []byte, handle buffer.Handle,
		data []byte, sendOperation uint32, expected []byte, expectedActions int32, oldHeader uint32) (uint32, error) {
		if err := completeWrite(input, operation, written); err != nil {
			return 0, err
		}
		if err := expectStatus(output, expectedActions); err != nil {
			return 0, err
		}
		action, done, err := readAction(output, abi.ActionSendLocalDone)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != sendOperation ||
			binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 1 {
			return 0, fmt.Errorf("send local completion did not report successful local settlement: %v", err)
		}
		action, release, err := readAction(output, abi.ActionReleaseBuffer)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != sendOperation {
			return 0, fmt.Errorf("send release action was not paired with its submission: %v", err)
		}
		released := buffer.Handle{
			Slot:       binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferSlot:]),
			Generation: binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferGeneration:]),
		}
		if released != handle || !ledger.Release(released) {
			return 0, fmt.Errorf("send released the wrong or already released buffer generation")
		}
		if !bytes.Equal(finalExpected, expected) {
			return 0, fmt.Errorf("written wire frame %x, want %x", finalExpected, expected)
		}
		if trace != nil {
			trace.DataFrames = append(trace.DataFrames, append([]byte(nil), finalExpected...))
		}
		if expectedActions == 3 {
			headerOperation, err := request(output, abi.ActionReadHeader, 12)
			if err != nil {
				return 0, err
			}
			return headerOperation, nil
		}
		return oldHeader, nil
	}

	finishWhole := func(data []byte, operation uint32, header uint32, partial bool) (uint32, error) {
		handle, accepted, err := submit(data, operation)
		if err != nil || !accepted {
			return 0, fmt.Errorf("send %d was rejected: %v", operation, err)
		}
		expected, err := frameFor(data)
		if err != nil {
			return 0, err
		}
		writeOperation, available, cursor, err := start(handle, 2, data, operation, expected)
		if err != nil {
			return 0, err
		}
		writtenFrame := make([]byte, 0, len(expected))
		if partial {
			for _, n := range []uint32{7, 5, uint32(len(expected) - 12)} {
				if n > uint32(len(available)) {
					return 0, fmt.Errorf("partial test write %d exceeds remaining action bytes", n)
				}
				writtenFrame = append(writtenFrame, available[:n]...)
				if len(writtenFrame) == len(expected) {
					header, err = finish(writeOperation, n, writtenFrame, handle, data, operation, expected, 2, header)
					return header, err
				}
				writeOperation, available, cursor, err = writeDataSuffix(input, output, writeOperation, n, handle,
					2, data, operation, expected)
				if err != nil {
					return 0, err
				}
				_ = cursor
			}
			return 0, fmt.Errorf("partial DATA write did not finish its frame")
		}
		writtenFrame = append(writtenFrame, available...)
		return finish(writeOperation, uint32(len(available)), writtenFrame, handle, data, operation, expected, 2, header)
	}

	receiveCredit := func(header uint32, channel, creditBytes, slots uint32, deferred bool) (uint32, error) {
		frame, err := (wire.Frame{Type: wire.Credit, Channel: channel,
			Body: binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, creditBytes), slots)}).AppendTo(nil)
		if err != nil {
			return 0, err
		}
		if trace != nil {
			trace.PeerCreditFrames = append(trace.PeerCreditFrames, append([]byte(nil), frame...))
		}
		if err := writeEvent(input, abi.EventMetadataRead, header, frame[:12], scenario{}); err != nil {
			return 0, err
		}
		if err := expectStatus(output, 1); err != nil {
			return 0, err
		}
		bodyOp, err := request(output, abi.ActionReadDataMetadata, 8)
		if err != nil {
			return 0, err
		}
		if err := writeEvent(input, abi.EventMetadataRead, bodyOp, frame[12:], scenario{}); err != nil {
			return 0, err
		}
		if deferred {
			var status [4]byte
			if _, err := io.ReadFull(output, status[:]); err != nil {
				return 0, err
			}
			count := int32(binary.LittleEndian.Uint32(status[:]))
			if count != 0 {
				var record [abi.RecordSize]byte
				if count > 0 {
					if _, err := io.ReadFull(output, record[:]); err != nil {
						return 0, err
					}
					return 0, fmt.Errorf("deferred CREDIT returned %d actions; first kind=%d metadata_bytes=%d",
						count, binary.LittleEndian.Uint32(record[abi.RecordKind:]),
						binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:]))
				}
				return 0, fmt.Errorf("deferred CREDIT returned status %d", count)
			}
			return 0, nil
		}
		if err := expectStatus(output, 1); err != nil {
			return 0, err
		}
		return request(output, abi.ActionReadHeader, 12)
	}

	if mode == "alternate" {
		// A preview of three frames is in flight when a control message is submitted. The control frame goes
		// out after the preview's first frame, and the preview then resumes where it stopped.
		preview := bytes.Repeat([]byte("0123456789"), 3300)
		small := []byte("stop")
		const first, second = 16376, 16376 + 16384 // payload bytes written after one and two preview frames
		frames := make([][]byte, 4)
		for i, part := range []struct {
			channel uint32
			flags   uint8
			lengths []uint32
			data    []byte
		}{
			{4, wire.First, []uint32{uint32(len(preview))}, preview[:first]},
			{3, wire.First | wire.Last, []uint32{uint32(len(small))}, small},
			{4, 0, nil, preview[first:second]},
			{4, wire.Last, nil, preview[second:]},
		} {
			frame, err := outboundFrame(part.channel, part.flags, part.lengths, part.data)
			if err != nil {
				return err
			}
			frames[i] = frame
		}
		submitChannel = 8
		previewHandle, accepted, err := submit(preview, 901)
		if err != nil || !accepted {
			return fmt.Errorf("preview admission failed: %v", err)
		}
		var smallHandle buffer.Handle
		// write checks the pending DATA action against frames[i], reports its start and completes it.
		write := func(i int, handle buffer.Handle, offset int, data []byte, operation, channel uint32,
			queue bool, actions int32) error {
			writeOperation, available, _, err := readDataWriteFor(output, handle, uint32(2+offset), data, operation,
				frames[i], slot, generation, channel)
			if err != nil {
				return fmt.Errorf("frame %d: %w", i, err)
			}
			record := eventRecord(abi.EventSendWriteStarted, operation, slot, generation, 0, scenario{})
			if err := writeBatch(input, 0, record[:], nil); err != nil {
				return err
			}
			if err := expectStatus(output, 0); err != nil {
				return err
			}
			if queue {
				submitChannel = 7
				if smallHandle, accepted, err = submit(small, 902); err != nil || !accepted {
					return fmt.Errorf("control admission failed: %v", err)
				}
			}
			if trace != nil {
				trace.DataFrames = append(trace.DataFrames, append([]byte(nil), frames[i]...))
			}
			if err := completeWrite(input, writeOperation, uint32(len(available))); err != nil {
				return err
			}
			return expectStatus(output, actions)
		}
		settled := func(handle buffer.Handle, operation uint32) error {
			action, done, err := readAction(output, abi.ActionSendLocalDone)
			if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != operation ||
				binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 1 {
				return fmt.Errorf("send %d did not settle: %v", operation, err)
			}
			_, release, err := readAction(output, abi.ActionReleaseBuffer)
			if err != nil || binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferSlot:]) != handle.Slot ||
				!ledger.Release(handle) {
				return fmt.Errorf("send %d did not release its buffer: %v", operation, err)
			}
			return nil
		}
		if err := write(0, previewHandle, 0, preview[:first], 901, 8, true, 1); err != nil {
			return err
		}
		if err := write(1, smallHandle, 0, small, 902, 7, false, 3); err != nil {
			return err
		}
		if err := settled(smallHandle, 902); err != nil {
			return err
		}
		if err := write(2, previewHandle, first, preview[first:second], 901, 8, false, 1); err != nil {
			return err
		}
		if err := write(3, previewHandle, second, preview[second:], 901, 8, false, 2); err != nil {
			return err
		}
		return settled(previewHandle, 901)
	}
	if mode == "queue-two" {
		firstData := []byte("ab")
		firstHandle, accepted, err := submit(firstData, 901)
		if err != nil || !accepted {
			return fmt.Errorf("first queued-send setup failed: %v", err)
		}
		firstFrame, err := frameFor(firstData)
		if err != nil {
			return err
		}
		firstWrite, firstBytes, _, err := start(firstHandle, 2, firstData, 901, firstFrame)
		if err != nil || !bytes.Equal(firstBytes, firstFrame) {
			return fmt.Errorf("first queued-send frame mismatch: %v", err)
		}

		secondData := []byte("cd")
		secondHandle, accepted, err := submit(secondData, 902)
		if err != nil || !accepted {
			return fmt.Errorf("second queued-send admission failed: %v", err)
		}
		thirdHandle, accepted, err := submit([]byte("e"), 903)
		if err != nil || accepted {
			return fmt.Errorf("send beyond remote credit was not rejected: %v", err)
		}
		if _, ok := ledger.Bytes(thirdHandle); !ok || !ledger.Release(thirdHandle) {
			return fmt.Errorf("credit rejection did not retain third caller buffer ownership")
		}

		if err := completeWrite(input, firstWrite, uint32(len(firstFrame))); err != nil {
			return err
		}
		if err := expectStatus(output, 3); err != nil {
			return err
		}
		action, done, err := readAction(output, abi.ActionSendLocalDone)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 901 ||
			binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 1 {
			return fmt.Errorf("first queued send did not settle before the second: %v", err)
		}
		action, released, err := readAction(output, abi.ActionReleaseBuffer)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 901 {
			return fmt.Errorf("first queued send did not release in order: %v", err)
		}
		firstReleased := buffer.Handle{
			Slot:       binary.LittleEndian.Uint32(released[abi.ActionReleaseBufferBufferSlot:]),
			Generation: binary.LittleEndian.Uint32(released[abi.ActionReleaseBufferBufferGeneration:]),
		}
		if firstReleased != firstHandle || !ledger.Release(firstReleased) {
			return fmt.Errorf("first queued send released the wrong buffer")
		}
		secondFrame, err := frameFor(secondData)
		if err != nil {
			return err
		}
		secondWrite, secondBytes, secondCursor, err := readDataWrite(output, secondHandle, 2,
			secondData, 902, secondFrame)
		if err != nil || secondCursor != 0 || !bytes.Equal(secondBytes, secondFrame) {
			return fmt.Errorf("waiting send did not start after the first settled: %v", err)
		}
		startSecond := eventRecord(abi.EventSendWriteStarted, 902, slot, generation, 0, scenario{})
		if err := writeBatch(input, 0, startSecond[:], nil); err != nil {
			return err
		}
		if err := expectStatus(output, 0); err != nil {
			return err
		}
		if err := completeWrite(input, secondWrite, uint32(len(secondFrame))); err != nil {
			return err
		}
		if err := expectStatus(output, 2); err != nil {
			return err
		}
		action, done, err = readAction(output, abi.ActionSendLocalDone)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 902 ||
			binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 1 {
			return fmt.Errorf("second queued send did not settle: %v", err)
		}
		action, released, err = readAction(output, abi.ActionReleaseBuffer)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 902 {
			return fmt.Errorf("second queued send did not release after first: %v", err)
		}
		secondReleased := buffer.Handle{
			Slot:       binary.LittleEndian.Uint32(released[abi.ActionReleaseBufferBufferSlot:]),
			Generation: binary.LittleEndian.Uint32(released[abi.ActionReleaseBufferBufferGeneration:]),
		}
		if secondReleased != secondHandle || !ledger.Release(secondReleased) {
			return fmt.Errorf("second queued send released the wrong buffer")
		}
		return closePeer(input, output)
	}

	if mode == "queue-close" {
		firstData := []byte("ab")
		firstHandle, accepted, err := submit(firstData, 901)
		if err != nil || !accepted {
			return fmt.Errorf("first close-queue setup failed: %v", err)
		}
		firstFrame, err := frameFor(firstData)
		if err != nil {
			return err
		}
		if _, _, _, err := start(firstHandle, 2, firstData, 901, firstFrame); err != nil {
			return err
		}
		secondData := []byte("cd")
		secondHandle, accepted, err := submit(secondData, 902)
		if err != nil || !accepted {
			return fmt.Errorf("second close-queue admission failed: %v", err)
		}
		if err := writeEvent(input, abi.EventTransportClosed, 0,
			binary.LittleEndian.AppendUint32(nil, abi.CloseWriteError), scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 5); err != nil {
			return err
		}
		for i, handle := range []buffer.Handle{firstHandle, secondHandle} {
			operation := uint32(901 + i)
			action, done, err := readAction(output, abi.ActionSendLocalDone)
			if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != operation ||
				binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 2 {
				return fmt.Errorf("settled close did not fail queued send %d: %v", i, err)
			}
			action, released, err := readAction(output, abi.ActionReleaseBuffer)
			if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != operation {
				return fmt.Errorf("settled close did not release queued send %d: %v", i, err)
			}
			releasedHandle := buffer.Handle{
				Slot:       binary.LittleEndian.Uint32(released[abi.ActionReleaseBufferBufferSlot:]),
				Generation: binary.LittleEndian.Uint32(released[abi.ActionReleaseBufferBufferGeneration:]),
			}
			if releasedHandle != handle || !ledger.Release(releasedHandle) {
				return fmt.Errorf("settled close released the wrong buffer for send %d", i)
			}
		}
		return readPeerClosedFor(output, slot, generation, abi.CloseWriteError)
	}

	if mode == "queue-credit" {
		var err error
		headerOperation, err = finishWhole([]byte("ab"), 901, headerOperation, false)
		if err != nil {
			return err
		}
		activeData := []byte("cd")
		activeHandle, accepted, err := submit(activeData, 902)
		if err != nil || !accepted {
			return fmt.Errorf("active queued-credit send admission failed: %v", err)
		}
		activeFrame, err := frameFor(activeData)
		if err != nil {
			return err
		}
		_, activeBytes, _, err := start(activeHandle, 2, activeData, 902, activeFrame)
		if err != nil || !bytes.Equal(activeBytes, activeFrame) {
			return fmt.Errorf("active queued-credit frame mismatch: %v", err)
		}
		queuedData := []byte("ef")
		queuedHandle, accepted, err := submit(queuedData, 903)
		if err != nil || !accepted {
			return fmt.Errorf("queued-credit send admission failed: %v", err)
		}

		credit, err := (wire.Frame{Type: wire.Credit, Channel: remoteChannel,
			Body: binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 6), 3)}).AppendTo(nil)
		if err != nil {
			return err
		}
		if err := writeEvent(input, abi.EventMetadataRead, headerOperation, credit[:12], scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		creditBody, err := request(output, abi.ActionReadDataMetadata, 8)
		if err != nil {
			return err
		}
		if err := writeEvent(input, abi.EventMetadataRead, creditBody, credit[12:], scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		if _, _, err := readAction(output, abi.ActionAbortStream); err != nil {
			return fmt.Errorf("CREDIT including queued bytes did not abort the peer: %v", err)
		}
		if err := writeEvent(input, abi.EventTransportClosed, 0,
			binary.LittleEndian.AppendUint32(nil, abi.CloseCanceled), scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 5); err != nil {
			return err
		}
		for i, handle := range []buffer.Handle{activeHandle, queuedHandle} {
			operation := uint32(902 + i)
			action, done, err := readAction(output, abi.ActionSendLocalDone)
			if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != operation ||
				binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 2 {
				return fmt.Errorf("protocol close did not fail send %d: %v", i, err)
			}
			action, released, err := readAction(output, abi.ActionReleaseBuffer)
			if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != operation {
				return fmt.Errorf("protocol close did not release send %d: %v", i, err)
			}
			releasedHandle := buffer.Handle{
				Slot:       binary.LittleEndian.Uint32(released[abi.ActionReleaseBufferBufferSlot:]),
				Generation: binary.LittleEndian.Uint32(released[abi.ActionReleaseBufferBufferGeneration:]),
			}
			if releasedHandle != handle || !ledger.Release(releasedHandle) {
				return fmt.Errorf("protocol close released the wrong buffer for send %d", i)
			}
		}
		return readPeerClosedFor(output, slot, generation, abi.CloseProtocol)
	}

	if mode == "queue-zero-credit" {
		data := []byte{}
		handle, accepted, err := submit(data, 901)
		if err != nil || !accepted {
			return fmt.Errorf("zero-byte active send admission failed: %v", err)
		}
		frame, err := frameFor(data)
		if err != nil {
			return err
		}
		writeOperation, available, cursor, err := start(handle, 2, data, 901, frame)
		if err != nil || cursor != 0 || !bytes.Equal(available, frame) {
			return fmt.Errorf("zero-byte active frame mismatch: %v", err)
		}
		if _, err := receiveCredit(headerOperation, remoteChannel, 0, 1, true); err != nil {
			return err
		}
		headerOperation, err = finish(writeOperation, uint32(len(frame)), frame, handle, data,
			901, frame, 3, headerOperation)
		if err != nil {
			return err
		}
		nextHandle, accepted, err := submit(data, 902)
		if err != nil || !accepted {
			return fmt.Errorf("deferred zero-byte CREDIT did not restore the sole slot: %v", err)
		}
		nextFrame, err := frameFor(data)
		if err != nil {
			return err
		}
		nextWrite, nextBytes, nextCursor, err := start(nextHandle, 2, data, 902, nextFrame)
		if err != nil || nextCursor != 0 || !bytes.Equal(nextBytes, nextFrame) {
			return fmt.Errorf("restored zero-byte send frame mismatch: %v", err)
		}
		headerOperation, err = finish(nextWrite, uint32(len(nextFrame)), nextFrame, nextHandle, data,
			902, nextFrame, 2, headerOperation)
		if err != nil {
			return err
		}
		return closePeer(input, output)
	}

	if mode == "queue-deferred" {
		firstData := []byte("ab")
		firstHandle, accepted, err := submit(firstData, 901)
		if err != nil || !accepted {
			return fmt.Errorf("deferred-credit active send admission failed: %v", err)
		}
		firstFrame, err := frameFor(firstData)
		if err != nil {
			return err
		}
		firstWrite, firstBytes, _, err := start(firstHandle, 2, firstData, 901, firstFrame)
		if err != nil || !bytes.Equal(firstBytes, firstFrame) {
			return fmt.Errorf("deferred-credit active frame mismatch: %v", err)
		}
		if _, err := receiveCredit(headerOperation, remoteChannel, 2, 1, true); err != nil {
			return fmt.Errorf("active final-write CREDIT did not defer: %v", err)
		}

		secondData := []byte("cd")
		secondHandle, accepted, err := submit(secondData, 902)
		if err != nil || !accepted {
			return fmt.Errorf("waiting send was not admitted during deferred CREDIT: %v", err)
		}

		if err := completeWrite(input, firstWrite, uint32(len(firstFrame))); err != nil {
			return err
		}
		if err := expectStatus(output, 3); err != nil {
			return err
		}
		action, done, err := readAction(output, abi.ActionSendLocalDone)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 901 ||
			binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 1 {
			return fmt.Errorf("active send did not settle before its queued successor: %v", err)
		}
		action, released, err := readAction(output, abi.ActionReleaseBuffer)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 901 {
			return fmt.Errorf("active send did not release before its queued successor: %v", err)
		}
		firstReleased := buffer.Handle{
			Slot:       binary.LittleEndian.Uint32(released[abi.ActionReleaseBufferBufferSlot:]),
			Generation: binary.LittleEndian.Uint32(released[abi.ActionReleaseBufferBufferGeneration:]),
		}
		if firstReleased != firstHandle || !ledger.Release(firstReleased) {
			return fmt.Errorf("active deferred-credit send released the wrong buffer")
		}
		secondFrame, err := frameFor(secondData)
		if err != nil {
			return err
		}
		secondWrite, secondBytes, secondCursor, err := readDataWrite(output, secondHandle, 2,
			secondData, 902, secondFrame)
		if err != nil || secondCursor != 0 || !bytes.Equal(secondBytes, secondFrame) {
			return fmt.Errorf("queued send did not start after deferred CREDIT settled: %v", err)
		}
		secondStarted := eventRecord(abi.EventSendWriteStarted, 902, slot, generation, 0, scenario{})
		if err := writeBatch(input, 0, secondStarted[:], nil); err != nil {
			return err
		}
		if err := expectStatus(output, 0); err != nil {
			return err
		}

		thirdData := []byte("ef")
		thirdHandle, accepted, err := submit(thirdData, 903)
		if err != nil || !accepted {
			return fmt.Errorf("deferred CREDIT did not restore exactly one send slot: %v", err)
		}
		extraHandle, accepted, err := submit([]byte("g"), 904)
		if err != nil || accepted {
			return fmt.Errorf("deferred CREDIT restored more than its exact pair: %v", err)
		}
		if _, ok := ledger.Bytes(extraHandle); !ok || !ledger.Release(extraHandle) {
			return fmt.Errorf("rejected over-credit send lost caller buffer ownership")
		}

		if err := completeWrite(input, secondWrite, uint32(len(secondFrame))); err != nil {
			return err
		}
		if err := expectStatus(output, 3); err != nil {
			return err
		}
		action, done, err = readAction(output, abi.ActionSendLocalDone)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 902 ||
			binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 1 {
			return fmt.Errorf("first queued send did not settle before its successor: %v", err)
		}
		action, released, err = readAction(output, abi.ActionReleaseBuffer)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 902 {
			return fmt.Errorf("first queued send did not release before its successor: %v", err)
		}
		secondReleased := buffer.Handle{
			Slot:       binary.LittleEndian.Uint32(released[abi.ActionReleaseBufferBufferSlot:]),
			Generation: binary.LittleEndian.Uint32(released[abi.ActionReleaseBufferBufferGeneration:]),
		}
		if secondReleased != secondHandle || !ledger.Release(secondReleased) {
			return fmt.Errorf("first queued send released the wrong buffer")
		}
		thirdFrame, err := frameFor(thirdData)
		if err != nil {
			return err
		}
		thirdWrite, thirdBytes, thirdCursor, err := readDataWrite(output, thirdHandle, 2,
			thirdData, 903, thirdFrame)
		if err != nil || thirdCursor != 0 || !bytes.Equal(thirdBytes, thirdFrame) {
			return fmt.Errorf("second queued send did not start after its predecessor: %v", err)
		}
		thirdStarted := eventRecord(abi.EventSendWriteStarted, 903, slot, generation, 0, scenario{})
		if err := writeBatch(input, 0, thirdStarted[:], nil); err != nil {
			return err
		}
		if err := expectStatus(output, 0); err != nil {
			return err
		}
		headerOperation, err = finish(thirdWrite, uint32(len(thirdFrame)), thirdFrame,
			thirdHandle, thirdData, 903, thirdFrame, 3, 0)
		if err != nil {
			return err
		}
		return closePeer(input, output)
	}

	if mode == "close-accepted" {
		h, accepted, err := submit([]byte("hi"), 901)
		if err != nil || !accepted {
			return fmt.Errorf("accepted-send setup failed: %v", err)
		}
		firstFrame, _ := frameFor([]byte("hi"))
		if _, _, _, err := readDataWrite(output, h, 2, []byte("hi"), 901, firstFrame); err != nil {
			return err
		}
		rejectedHandle, secondAccepted, err := submit([]byte("hi"), 902)
		if err != nil || secondAccepted {
			return fmt.Errorf("single-slot peer accepted a send without credit: %v", err)
		}
		if _, ok := ledger.Bytes(rejectedHandle); !ok || !ledger.Release(rejectedHandle) {
			return fmt.Errorf("busy rejection did not retain caller ownership")
		}
		if err := writeEvent(input, abi.EventTransportClosed, 0,
			binary.LittleEndian.AppendUint32(nil, abi.CloseEof), scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 3); err != nil {
			return err
		}
		action, done, err := readAction(output, abi.ActionSendLocalDone)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 901 ||
			binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 2 {
			return fmt.Errorf("settled close did not fail the accepted send: %v", err)
		}
		_, release, err := readAction(output, abi.ActionReleaseBuffer)
		if err != nil {
			return err
		}
		released := buffer.Handle{Slot: binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferSlot:]),
			Generation: binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferGeneration:])}
		if released != h || !ledger.Release(released) {
			return fmt.Errorf("closed send released the wrong host buffer")
		}
		return readPeerClosedFor(output, slot, generation, abi.CloseEof)
	}

	if mode == "wrong-id" {
		frame, _ := (wire.Frame{Type: wire.Credit, Channel: 9,
			Body: binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 0), 1)}).AppendTo(nil)
		if err := writeEvent(input, abi.EventMetadataRead, headerOperation, frame[:12], scenario{}); err != nil {
			return err
		}
		if err := readSignal(output, abi.ActionAbortStream); err != nil {
			return err
		}
		return nil
	}
	if mode == "reject-unstarted-credit" {
		h, accepted, err := submit([]byte("hi"), 901)
		if err != nil || !accepted {
			return fmt.Errorf("unstarted-send setup failed: %v", err)
		}
		firstFrame, _ := frameFor([]byte("hi"))
		if _, _, _, err := readDataWrite(output, h, 2, []byte("hi"), 901, firstFrame); err != nil {
			return err
		}
		frame, _ := (wire.Frame{Type: wire.Credit, Channel: remoteChannel,
			Body: binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 2), 1)}).AppendTo(nil)
		if err := writeEvent(input, abi.EventMetadataRead, headerOperation, frame[:12], scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		bodyOp, err := request(output, abi.ActionReadDataMetadata, 8)
		if err != nil {
			return err
		}
		if err := writeEvent(input, abi.EventMetadataRead, bodyOp, frame[12:], scenario{}); err != nil {
			return err
		}
		if err := readSignal(output, abi.ActionAbortStream); err != nil {
			return err
		}
		if err := writeEvent(input, abi.EventTransportClosed, 0,
			binary.LittleEndian.AppendUint32(nil, abi.CloseCanceled), scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 3); err != nil {
			return err
		}
		action, done, err := readAction(output, abi.ActionSendLocalDone)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 901 ||
			binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 2 {
			return fmt.Errorf("unstarted accepted send was not settled as failed: %v", err)
		}
		_, release, err := readAction(output, abi.ActionReleaseBuffer)
		if err != nil || binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferSlot:]) != h.Slot ||
			binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferGeneration:]) != h.Generation ||
			!ledger.Release(h) {
			return fmt.Errorf("unstarted accepted send released the wrong buffer: %v", err)
		}
		return readPeerClosedFor(output, slot, generation, abi.CloseProtocol)
	}

	if mode == "partial" {
		_, err := finishWhole([]byte("hello"), 901, headerOperation, true)
		return err
	}
	if mode == "credit-crossed" {
		header, err := finishWhole([]byte("hi"), 901, headerOperation, false)
		if err != nil {
			return err
		}
		header, err = receiveCredit(header, remoteChannel, 2, 1, false)
		if err != nil {
			return err
		}
		_, err = finishWhole([]byte("hi"), 902, header, false)
		return err
	}
	if mode == "reject-credit" {
		if _, err := finishWhole([]byte("1234"), 901, headerOperation, false); err != nil {
			return err
		}
		h, accepted, err := submit(nil, 902)
		if err != nil || accepted {
			return fmt.Errorf("send without a free slot was accepted or retained caller ownership: %v", err)
		}
		if _, ok := ledger.Bytes(h); !ok || !ledger.Release(h) {
			return fmt.Errorf("rejected send did not retain caller buffer ownership")
		}
		if err := closePeer(input, output); err != nil {
			return err
		}
		return nil
	}
	if mode == "over-return" {
		header, err := finishWhole([]byte("hi"), 901, headerOperation, false)
		if err != nil {
			return err
		}
		frame, _ := (wire.Frame{Type: wire.Credit, Channel: remoteChannel,
			Body: binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 3), 1)}).AppendTo(nil)
		if err := writeEvent(input, abi.EventMetadataRead, header, frame[:12], scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		bodyOp, err := request(output, abi.ActionReadDataMetadata, 8)
		if err != nil {
			return err
		}
		if err := writeEvent(input, abi.EventMetadataRead, bodyOp, frame[12:], scenario{}); err != nil {
			return err
		}
		return readSignal(output, abi.ActionAbortStream)
	}
	if mode == "zero" {
		header, err := finishWhole(nil, 901, headerOperation, false)
		if err != nil {
			return err
		}
		_, err = receiveCredit(header, remoteChannel, 0, 1, false)
		return err
	}
	if mode == "empty-parts" {
		handle, accepted, err := submitParts(nil, []uint32{0, 0}, 901)
		if err != nil || !accepted {
			return fmt.Errorf("all-empty multipart admission failed: %v", err)
		}
		expected, err := outboundFrame(remoteChannel, wire.First|wire.Last, []uint32{0, 0}, nil)
		if err != nil || len(expected) != 24 {
			return fmt.Errorf("all-empty multipart expected frame length %d: %v", len(expected), err)
		}
		writeOperation, available, cursor, err := start(handle, 2, nil, 901, expected)
		if err != nil || cursor != 0 || !bytes.Equal(available, expected) {
			return fmt.Errorf("all-empty multipart write mismatch: %v", err)
		}
		rejectedHandle, accepted, err := submitParts(nil, []uint32{0, 0}, 902)
		if err != nil || accepted {
			return fmt.Errorf("all-empty multipart exceeded its one-slot credit: %v", err)
		}
		if _, ok := ledger.Bytes(rejectedHandle); !ok || !ledger.Release(rejectedHandle) {
			return fmt.Errorf("rejected all-empty multipart did not retain caller buffer ownership")
		}
		frame, err := wire.ReadFrame(bytes.NewReader(available))
		if err != nil || frame.Type != wire.Data || frame.Flags != wire.First|wire.Last ||
			frame.Channel != remoteChannel || len(frame.Body) != 12 ||
			binary.BigEndian.Uint16(frame.Body[:2]) != 2 || binary.BigEndian.Uint16(frame.Body[2:4]) != 0 ||
			binary.BigEndian.Uint32(frame.Body[4:8]) != 0 || binary.BigEndian.Uint32(frame.Body[8:12]) != 0 {
			return fmt.Errorf("all-empty multipart wire body mismatch: %v", err)
		}
		if _, err := finish(writeOperation, uint32(len(available)), available, handle, nil,
			901, expected, 2, headerOperation); err != nil {
			return err
		}
		return closePeer(input, output)
	}
	if mode == "prior-credit-stalled" {
		header, err := finishWhole([]byte("hi"), 901, headerOperation, false)
		if err != nil {
			return err
		}
		h, accepted, err := submit([]byte("hi"), 902)
		if err != nil || !accepted {
			return fmt.Errorf("second send was not admitted: %v", err)
		}
		expected, _ := frameFor([]byte("hi"))
		writeOperation, available, _, err := start(h, 2, []byte("hi"), 902, expected)
		if err != nil {
			return err
		}
		header, err = receiveCredit(header, remoteChannel, 2, 1, false)
		if err != nil {
			return err
		}
		writtenFrame := append([]byte(nil), available...)
		header, err = finish(writeOperation, uint32(len(available)), writtenFrame, h, []byte("hi"), 902, expected, 2, header)
		if err != nil {
			return err
		}
		_, err = finishWhole([]byte("hi"), 903, header, false)
		return err
	}
	if mode == "defer-byte" || mode == "defer-slot" || mode == "defer-no-second" {
		header, err := finishWhole([]byte("1234"), 901, headerOperation, false)
		if err != nil {
			return err
		}
		h, accepted, err := submit([]byte("x"), 902)
		if err != nil || !accepted {
			return fmt.Errorf("current message was not admitted: %v", err)
		}
		expected, _ := frameFor([]byte("x"))
		writeOperation, available, _, err := start(h, 2, []byte("x"), 902, expected)
		if err != nil {
			return err
		}
		creditBytes, creditSlots := uint32(5), uint32(1)
		if mode == "defer-slot" {
			creditBytes, creditSlots = 1, 2
		}
		if mode == "defer-no-second" {
			creditBytes, creditSlots = 1, 2
		}
		header, err = receiveCredit(header, remoteChannel, creditBytes, creditSlots, true)
		if err != nil {
			return err
		}
		if mode == "defer-no-second" {
			// No header-read action exists until this deferred pair is settled.
		}
		writtenFrame := append([]byte(nil), available...)
		header, err = finish(writeOperation, uint32(len(available)), writtenFrame, h, []byte("x"), 902, expected, 3, 0)
		if err != nil {
			return err
		}
		header, err = finishWhole([]byte("x"), 903, header, false)
		if err != nil || mode != "defer-no-second" {
			return err
		}
		header, err = receiveCredit(header, remoteChannel, 4, 1, false)
		if err != nil {
			return err
		}
		_, err = finishWhole([]byte("1234"), 904, header, false)
		return err
	}
	if mode == "fragmented-parts" {
		partLengths := []uint32{16_373, 2}
		data := []byte(strings.Repeat("a", int(partLengths[0])) + "bc")
		handle, accepted, err := submitParts(data, partLengths, 901)
		if err != nil || !accepted {
			return fmt.Errorf("fragmented multipart send was rejected: %v", err)
		}
		firstBytes := uint32(wire.MaxBodySize - 4 - 4*len(partLengths))
		firstPayload := data[:firstBytes]
		firstFrame, err := outboundFrame(remoteChannel, wire.First, partLengths, firstPayload)
		if err != nil {
			return err
		}
		writeOperation, available, _, err := start(handle, 2, firstPayload, 901, firstFrame)
		if err != nil {
			return err
		}
		written := append([]byte(nil), available[:23]...)
		if err := completeWrite(input, writeOperation, 23); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		writeOperation, available, _, err = readDataWrite(output, handle, 2, firstPayload, 901, firstFrame)
		if err != nil {
			return err
		}
		if len(available) < 2 {
			return fmt.Errorf("partial FIRST suffix cannot cross the table-to-payload boundary")
		}
		written = append(written, available[:2]...)
		if err := completeWrite(input, writeOperation, 2); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		writeOperation, available, _, err = readDataWrite(output, handle, 2, firstPayload, 901, firstFrame)
		if err != nil {
			return err
		}
		written = append(written, available...)
		if err := completeWrite(input, writeOperation, uint32(len(available))); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		secondPayload := data[firstBytes:]
		secondFrame, err := outboundFrame(remoteChannel, wire.Last, nil, secondPayload)
		if err != nil {
			return err
		}
		writeOperation, available, _, err = start(handle, 2+firstBytes, secondPayload, 901, secondFrame)
		if err != nil {
			return err
		}
		written = append(written, available[:5]...)
		if err := completeWrite(input, writeOperation, 5); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		writeOperation, available, _, err = readDataWrite(output, handle, 2+firstBytes, secondPayload, 901, secondFrame)
		if err != nil {
			return err
		}
		written = append(written, available...)
		if err := completeWrite(input, writeOperation, uint32(len(available))); err != nil {
			return err
		}
		if err := expectStatus(output, 2); err != nil {
			return err
		}
		action, done, err := readAction(output, abi.ActionSendLocalDone)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 901 ||
			binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 1 {
			return fmt.Errorf("fragmented send did not settle after LAST: %v", err)
		}
		_, release, err := readAction(output, abi.ActionReleaseBuffer)
		if err != nil || binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferSlot:]) != handle.Slot ||
			binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferGeneration:]) != handle.Generation ||
			!ledger.Release(handle) {
			return fmt.Errorf("fragmented send released the wrong buffer: %v", err)
		}
		if err := verifyOutboundParts(written, remoteChannel, partLengths, data); err != nil {
			return err
		}
		return nil
	}
	if mode == "malformed-parts" {
		backing := []byte("xxpayloadyy")
		handle, ok := ledger.Adopt(backing)
		if !ok {
			return fmt.Errorf("test host could not allocate malformed-send buffer")
		}
		metadata := make([]byte, abi.EventSubmitSendPartLength0+8)
		binary.LittleEndian.PutUint32(metadata[abi.EventSubmitSendBufferSlot:], handle.Slot)
		binary.LittleEndian.PutUint32(metadata[abi.EventSubmitSendBufferGeneration:], handle.Generation)
		binary.LittleEndian.PutUint32(metadata[abi.EventSubmitSendBufferOffset:], 2)
		binary.LittleEndian.PutUint32(metadata[abi.EventSubmitSendPayloadBytes:], 7)
		binary.LittleEndian.PutUint32(metadata[abi.EventSubmitSendPartCount:], 2)
		binary.LittleEndian.PutUint32(metadata[abi.EventSubmitSendPartLength0:], 6)
		binary.LittleEndian.PutUint32(metadata[abi.EventSubmitSendPartLength0+4:], 0)
		record := eventRecord(abi.EventSubmitSend, 901, slot, generation, uint32(len(metadata)), scenario{})
		binary.LittleEndian.PutUint32(record[abi.RecordLocalChannelID:], 7)
		if err := writeBatch(input, 0, record[:], metadata); err != nil {
			return err
		}
		if err := expectStatus(output, -3); err != nil {
			return err
		}
		if !ledger.Release(handle) {
			return fmt.Errorf("host could not release buffer after invalid batch rejection")
		}
		return nil
	}
	if mode == "credit-nonfinal" || mode == "close-nonfinal" {
		data := []byte(strings.Repeat("n", 32_761))
		partLengths := []uint32{uint32(len(data))}
		handle, accepted, err := submitParts(data, partLengths, 901)
		if err != nil || !accepted {
			return fmt.Errorf("nonfinal control send was rejected: %v", err)
		}
		firstBytes := uint32(wire.MaxBodySize - 8)
		firstPayload := data[:firstBytes]
		firstFrame, err := outboundFrame(remoteChannel, wire.First, partLengths, firstPayload)
		if err != nil {
			return err
		}
		firstWrite, firstAvailable, _, err := start(handle, 2, firstPayload, 901, firstFrame)
		if err != nil {
			return err
		}
		if err := completeWrite(input, firstWrite, uint32(len(firstAvailable))); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		secondPayload := data[firstBytes : firstBytes+wire.MaxBodySize]
		secondFrame, err := outboundFrame(remoteChannel, 0, nil, secondPayload)
		if err != nil {
			return err
		}
		secondWrite, secondAvailable, _, err := start(handle, 2+firstBytes, secondPayload, 901, secondFrame)
		if err != nil {
			return err
		}
		if mode == "credit-nonfinal" {
			frame, err := (wire.Frame{Type: wire.Credit, Channel: remoteChannel,
				Body: binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 1), 1)}).AppendTo(nil)
			if err != nil {
				return err
			}
			if err := writeEvent(input, abi.EventMetadataRead, headerOperation, frame[:12], scenario{}); err != nil {
				return err
			}
			if err := expectStatus(output, 1); err != nil {
				return err
			}
			bodyOperation, err := request(output, abi.ActionReadDataMetadata, 8)
			if err != nil {
				return err
			}
			if err := writeEvent(input, abi.EventMetadataRead, bodyOperation, frame[12:], scenario{}); err != nil {
				return err
			}
			if err := readSignal(output, abi.ActionAbortStream); err != nil {
				return err
			}
			if err := writeEvent(input, abi.EventTransportClosed, 0,
				binary.LittleEndian.AppendUint32(nil, abi.CloseCanceled), scenario{}); err != nil {
				return err
			}
			if err := expectStatus(output, 3); err != nil {
				return err
			}
			action, done, err := readAction(output, abi.ActionSendLocalDone)
			if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 901 ||
				binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 2 {
				return fmt.Errorf("nonfinal CREDIT did not abort the active send: %v", err)
			}
			_, release, err := readAction(output, abi.ActionReleaseBuffer)
			if err != nil || binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferSlot:]) != handle.Slot ||
				binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferGeneration:]) != handle.Generation ||
				!ledger.Release(handle) {
				return fmt.Errorf("nonfinal CREDIT abort released the wrong buffer: %v", err)
			}
			return readPeerClosedFor(output, slot, generation, abi.CloseProtocol)
		}
		if len(secondAvailable) < 1 || secondWrite == 0 {
			return fmt.Errorf("nonfinal continuation writer did not start")
		}
		if err := writeEvent(input, abi.EventTransportClosed, 0,
			binary.LittleEndian.AppendUint32(nil, abi.CloseCanceled), scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 3); err != nil {
			return err
		}
		action, done, err := readAction(output, abi.ActionSendLocalDone)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 901 ||
			binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 2 {
			return fmt.Errorf("close during nonfinal continuation did not fail the send: %v", err)
		}
		_, release, err := readAction(output, abi.ActionReleaseBuffer)
		if err != nil || binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferSlot:]) != handle.Slot ||
			binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferGeneration:]) != handle.Generation ||
			!ledger.Release(handle) {
			return fmt.Errorf("close during nonfinal continuation released the wrong buffer: %v", err)
		}
		return readPeerClosedFor(output, slot, generation, abi.CloseCanceled)
	}
	if mode == "fragmented-deferred-mixed" {
		header, err := finishWhole([]byte("old"), 900, headerOperation, false)
		if err != nil {
			return err
		}
		data := []byte(strings.Repeat("m", 32_761))
		partLengths := []uint32{uint32(len(data))}
		handle, accepted, err := submitParts(data, partLengths, 901)
		if err != nil || !accepted {
			return fmt.Errorf("fragmented mixed-credit send was rejected: %v", err)
		}
		firstBytes := uint32(wire.MaxBodySize - 8)
		firstPayload := data[:firstBytes]
		firstFrame, err := outboundFrame(remoteChannel, wire.First, partLengths, firstPayload)
		if err != nil {
			return err
		}
		firstWrite, firstAvailable, _, err := start(handle, 2, firstPayload, 901, firstFrame)
		if err != nil {
			return err
		}
		if err := completeWrite(input, firstWrite, uint32(len(firstAvailable))); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		secondOffset := firstBytes
		secondPayload := data[secondOffset : secondOffset+wire.MaxBodySize]
		secondFrame, err := outboundFrame(remoteChannel, 0, nil, secondPayload)
		if err != nil {
			return err
		}
		secondWrite, secondAvailable, _, err := start(handle, 2+secondOffset, secondPayload, 901, secondFrame)
		if err != nil {
			return err
		}
		queuedData := []byte("busy")
		queuedHandle, secondAccepted, err := submit(queuedData, 902)
		if err != nil || !secondAccepted {
			return fmt.Errorf("a second send was not queued while a continuation was active: %v", err)
		}
		if err := completeWrite(input, secondWrite, uint32(len(secondAvailable))); err != nil {
			return err
		}
		if err := expectStatus(output, 1); err != nil {
			return err
		}
		lastOffset := secondOffset + wire.MaxBodySize
		lastPayload := data[lastOffset:]
		lastFrame, err := outboundFrame(remoteChannel, wire.Last, nil, lastPayload)
		if err != nil {
			return err
		}
		lastWrite, lastAvailable, _, err := start(handle, 2+lastOffset, lastPayload, 901, lastFrame)
		if err != nil {
			return err
		}
		header, err = receiveCredit(header, remoteChannel, 5, 1, true)
		if err != nil {
			return err
		}
		if err := completeWrite(input, lastWrite, uint32(len(lastAvailable))); err != nil {
			return err
		}
		if err := expectStatus(output, 3); err != nil {
			return err
		}
		action, done, err := readAction(output, abi.ActionSendLocalDone)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 901 ||
			binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 1 {
			return fmt.Errorf("fragmented active send did not settle before queued send: %v", err)
		}
		action, release, err := readAction(output, abi.ActionReleaseBuffer)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 901 ||
			binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferSlot:]) != handle.Slot ||
			binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferGeneration:]) != handle.Generation ||
			!ledger.Release(handle) {
			return fmt.Errorf("fragmented active send released the wrong buffer: %v", err)
		}
		queuedFrame, err := frameFor(queuedData)
		if err != nil {
			return err
		}
		queuedWrite, queuedBytes, queuedCursor, err := readDataWrite(output, queuedHandle, 2, queuedData, 902, queuedFrame)
		if err != nil || queuedCursor != 0 || !bytes.Equal(queuedBytes, queuedFrame) {
			return fmt.Errorf("queued send did not start after fragmented send settlement: %v", err)
		}
		startQueued := eventRecord(abi.EventSendWriteStarted, 902, slot, generation, 0, scenario{})
		if err := writeBatch(input, 0, startQueued[:], nil); err != nil {
			return err
		}
		if err := expectStatus(output, 0); err != nil {
			return err
		}
		header, err = finish(queuedWrite, uint32(len(queuedBytes)), queuedFrame, queuedHandle,
			queuedData, 902, queuedFrame, 3, 0)
		if err != nil {
			return err
		}
		tooMuch, accepted, err := submit([]byte(strings.Repeat("x", 8)), 903)
		if err != nil || accepted {
			return fmt.Errorf("deferred mixed CREDIT returned more than 7 bytes: %v", err)
		}
		if !ledger.Release(tooMuch) {
			return fmt.Errorf("host could not release over-budget rejected send buffer")
		}
		if _, err := finishWhole([]byte(strings.Repeat("y", 7)), 904, header, false); err != nil {
			return fmt.Errorf("deferred mixed CREDIT did not return exactly 7 bytes: %v", err)
		}
		return nil
	}
	if mode == "max-parts" || mode == "max-message" {
		var partLengths []uint32
		var data []byte
		if mode == "max-parts" {
			partLengths = make([]uint32, 64)
			partLengths[len(partLengths)-1] = 1
			data = []byte("x")
		} else {
			partLengths = []uint32{8 << 20, 0, 8 << 20}
			data = make([]byte, 16<<20)
			for index := range data {
				data[index] = byte(index % 251)
			}
		}
		handle, accepted, err := submitParts(data, partLengths, 901)
		if err != nil || !accepted {
			return fmt.Errorf("boundary send was rejected: %v", err)
		}
		var stream []byte
		var offset uint32
		for frameIndex := 0; ; frameIndex++ {
			first := frameIndex == 0
			prefixBytes := uint32(0)
			flags := uint8(0)
			if first {
				prefixBytes = uint32(4 + 4*len(partLengths))
				flags = wire.First
			}
			capacity := uint32(wire.MaxBodySize) - prefixBytes
			remaining := uint32(len(data)) - offset
			chunk := remaining
			if chunk > capacity {
				chunk = capacity
			}
			last := offset+chunk == uint32(len(data))
			if last {
				flags |= wire.Last
			}
			if frameIndex != 0 && last {
				flags = wire.Last
			}
			payload := data[offset : offset+chunk]
			frame, err := outboundFrame(remoteChannel, flags, func() []uint32 {
				if first {
					return partLengths
				}
				return nil
			}(), payload)
			if err != nil {
				return err
			}
			writeOperation, available, _, err := start(handle, 2+offset, payload, 901, frame)
			if err != nil {
				return err
			}
			stream = append(stream, available...)
			if err := completeWrite(input, writeOperation, uint32(len(available))); err != nil {
				return err
			}
			if last {
				break
			}
			if err := expectStatus(output, 1); err != nil {
				return err
			}
			offset += chunk
		}
		if err := expectStatus(output, 2); err != nil {
			return err
		}
		action, done, err := readAction(output, abi.ActionSendLocalDone)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 901 ||
			binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 1 {
			return fmt.Errorf("boundary send did not settle after LAST: %v", err)
		}
		_, release, err := readAction(output, abi.ActionReleaseBuffer)
		if err != nil || binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferSlot:]) != handle.Slot ||
			binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferGeneration:]) != handle.Generation ||
			!ledger.Release(handle) {
			return fmt.Errorf("boundary send released the wrong buffer: %v", err)
		}
		return verifyOutboundParts(stream, remoteChannel, partLengths, data)
	}
	if mode == "close-deferred" {
		_, err := finishWhole([]byte("1234"), 901, headerOperation, false)
		if err != nil {
			return err
		}
		h, accepted, err := submit([]byte("x"), 902)
		if err != nil || !accepted {
			return fmt.Errorf("close-deferred send setup failed: %v", err)
		}
		expected, _ := frameFor([]byte("x"))
		writeOperation, available, _, err := start(h, 2, []byte("x"), 902, expected)
		if err != nil || writeOperation == 0 || len(available) == 0 {
			return fmt.Errorf("close-deferred DATA writer did not start: %v", err)
		}
		if _, err := receiveCredit(headerOperation, remoteChannel, 1, 2, true); err != nil {
			return err
		}
		if err := writeEvent(input, abi.EventTransportClosed, 0,
			binary.LittleEndian.AppendUint32(nil, abi.CloseWriteError), scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 3); err != nil {
			return err
		}
		action, done, err := readAction(output, abi.ActionSendLocalDone)
		if err != nil || binary.LittleEndian.Uint32(action[abi.RecordOperationID:]) != 902 ||
			binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 2 {
			return fmt.Errorf("deferred close did not settle the outbound send as failed: %v", err)
		}
		_, release, err := readAction(output, abi.ActionReleaseBuffer)
		if err != nil || binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferSlot:]) != h.Slot ||
			binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferGeneration:]) != h.Generation ||
			!ledger.Release(h) {
			return fmt.Errorf("deferred close released the wrong buffer: %v", err)
		}
		return readPeerClosedFor(output, slot, generation, abi.CloseWriteError)
	}
	return fmt.Errorf("unknown outbound test mode %q", mode)
}

func outboundFrame(channel uint32, flags uint8, partLengths []uint32, payload []byte) ([]byte, error) {
	body := make([]byte, 0, 4+4*len(partLengths)+len(payload))
	if flags&wire.First != 0 {
		if len(partLengths) == 0 || len(partLengths) > 64 {
			return nil, fmt.Errorf("outbound FIRST has invalid part count %d", len(partLengths))
		}
		body = binary.BigEndian.AppendUint16(body, uint16(len(partLengths)))
		body = binary.BigEndian.AppendUint16(body, 0)
		for _, size := range partLengths {
			body = binary.BigEndian.AppendUint32(body, size)
		}
	} else if len(partLengths) != 0 {
		return nil, fmt.Errorf("outbound continuation has a part table")
	}
	body = append(body, payload...)
	return (wire.Frame{Type: wire.Data, Flags: flags, Channel: channel, Body: body}).AppendTo(nil)
}

func verifyOutboundParts(stream []byte, channel uint32, lengths []uint32, expected []byte) error {
	reader := bytes.NewReader(stream)
	var message []byte
	var frameIndex uint32
	for reader.Len() > 0 {
		frame, err := wire.ReadFrame(reader)
		if err != nil {
			return fmt.Errorf("Go wire decoder rejected emitted frame %d: %w", frameIndex, err)
		}
		wantFlags := uint8(0)
		if frameIndex == 0 {
			wantFlags = wire.First
		}
		if frameIndex > 0 && reader.Len() == 0 {
			wantFlags = wire.Last
		}
		if frameIndex == 0 && reader.Len() == 0 {
			wantFlags |= wire.Last
		}
		if frame.Type != wire.Data || frame.Channel != channel || frame.Flags != wantFlags {
			return fmt.Errorf("emitted frame %d has type, channel or flags mismatch", frameIndex)
		}
		if frameIndex == 0 {
			if len(frame.Body) < 4 || binary.BigEndian.Uint16(frame.Body[2:4]) != 0 ||
				int(binary.BigEndian.Uint16(frame.Body[:2])) != len(lengths) ||
				len(frame.Body) < 4+4*len(lengths) {
				return fmt.Errorf("Go wire decoder observed invalid multipart FIRST metadata")
			}
			for i, size := range lengths {
				if binary.BigEndian.Uint32(frame.Body[4+i*4:]) != size {
					return fmt.Errorf("Go wire decoder observed part %d length mismatch", i)
				}
			}
			message = append(message, frame.Body[4+4*len(lengths):]...)
		} else {
			message = append(message, frame.Body...)
		}
		frameIndex++
	}
	if frameIndex == 0 || !bytes.Equal(message, expected) {
		return fmt.Errorf("Go wire decoder reconstructed %d frames and %d bytes, want nonzero frames and %d bytes",
			frameIndex, len(message), len(expected))
	}
	var offset uint64
	for index, size := range lengths {
		end := offset + uint64(size)
		if end > uint64(len(expected)) || !bytes.Equal(message[offset:end], expected[offset:end]) {
			return fmt.Errorf("Go wire decoder reconstructed part %d incorrectly", index)
		}
		offset = end
	}
	if offset != uint64(len(expected)) {
		return fmt.Errorf("Go wire decoder reconstructed %d payload bytes, want %d", offset, len(expected))
	}
	return nil
}

func writeDataSuffix(input io.Writer, output io.Reader, operation, written uint32, handle buffer.Handle,
	bufferOffset uint32, payload []byte, sendOperation uint32, expected []byte) (uint32, []byte, uint32, error) {
	if err := completeWrite(input, operation, written); err != nil {
		return 0, nil, 0, err
	}
	if err := expectStatus(output, 1); err != nil {
		return 0, nil, 0, err
	}
	return readDataWrite(output, handle, bufferOffset, payload, sendOperation, expected)
}

func readDataWrite(output io.Reader, handle buffer.Handle, bufferOffset uint32, payload []byte,
	sendOperation uint32, expected []byte) (uint32, []byte, uint32, error) {
	return readDataWriteFor(output, handle, bufferOffset, payload, sendOperation, expected, slot, generation, 7)
}

func readDataWriteFor(output io.Reader, handle buffer.Handle, bufferOffset uint32, payload []byte,
	sendOperation uint32, expected []byte, peerSlot, peerGeneration, localChannel uint32) (uint32, []byte, uint32, error) {
	record, metadata, err := readActionFor(output, abi.ActionWriteDataFrame, peerSlot, peerGeneration)
	if err != nil {
		return 0, nil, 0, err
	}
	prefix := metadata[:abi.ActionWriteDataFrameBufferSlot]
	flags := expected[3]
	prefixBytes := uint32(12)
	if flags&wire.First != 0 {
		if len(prefix) < 16 {
			return 0, nil, 0, fmt.Errorf("outbound FIRST prefix is truncated")
		}
		partCount := uint32(binary.BigEndian.Uint16(prefix[12:14]))
		prefixBytes += 4 + partCount*4
	}
	if prefixBytes > uint32(len(prefix)) || uint32(len(expected)) < prefixBytes ||
		len(metadata) != abi.ActionWriteDataFrameMaxPayloadBytes ||
		binary.LittleEndian.Uint32(record[abi.RecordLocalChannelID:]) != localChannel ||
		binary.LittleEndian.Uint32(metadata[abi.ActionWriteDataFrameBufferSlot:]) != handle.Slot ||
		binary.LittleEndian.Uint32(metadata[abi.ActionWriteDataFrameBufferGeneration:]) != handle.Generation ||
		binary.LittleEndian.Uint32(metadata[abi.ActionWriteDataFrameBufferOffset:]) != bufferOffset ||
		binary.LittleEndian.Uint32(metadata[abi.ActionWriteDataFramePayloadBytes:]) != uint32(len(payload)) ||
		binary.LittleEndian.Uint32(metadata[abi.ActionWriteDataFrameSendOperationID:]) != sendOperation ||
		!bytes.Equal(prefix[:prefixBytes], expected[:prefixBytes]) {
		return 0, nil, 0, fmt.Errorf("outbound DATA action did not preserve the exact prefix or pinned range")
	}
	cursor := binary.LittleEndian.Uint32(metadata[abi.ActionWriteDataFrameFrameOffset:])
	if cursor > uint32(len(expected)) || uint32(len(expected)) != prefixBytes+uint32(len(payload)) {
		return 0, nil, 0, fmt.Errorf("outbound DATA action cursor or frame size is invalid")
	}
	var available []byte
	if cursor < prefixBytes {
		available = append(available, prefix[cursor:prefixBytes]...)
		available = append(available, payload...)
	} else {
		available = append(available, payload[cursor-prefixBytes:]...)
	}
	if !bytes.Equal(available, expected[cursor:]) {
		return 0, nil, 0, fmt.Errorf("DATA write suffix differs at frame offset %d", cursor)
	}
	return binary.LittleEndian.Uint32(record[abi.RecordOperationID:]), available, cursor, nil
}

func readAction(output io.Reader, kind uint32) ([abi.RecordSize]byte, []byte, error) {
	return readActionFor(output, kind, slot, generation)
}

func readActionFor(output io.Reader, kind, peerSlot, peerGeneration uint32) ([abi.RecordSize]byte, []byte, error) {
	var record [abi.RecordSize]byte
	if _, err := io.ReadFull(output, record[:]); err != nil {
		return record, nil, err
	}
	size := binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:])
	if binary.LittleEndian.Uint32(record[abi.RecordKind:]) != kind || size > abi.ActionMetadataStride ||
		binary.LittleEndian.Uint32(record[abi.RecordConnectionSlot:]) != peerSlot ||
		binary.LittleEndian.Uint32(record[abi.RecordGeneration:]) != peerGeneration {
		return record, nil, fmt.Errorf("unexpected action kind or bounds: %x", record)
	}
	metadata := make([]byte, size)
	if _, err := io.ReadFull(output, metadata); err != nil {
		return record, nil, err
	}
	return record, metadata, nil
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
	binary.LittleEndian.PutUint32(config[abi.ConfigAssemblyTimeoutMicrosLow:], timeoutMicros)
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

func exchangeQueuedPeerProgress(input io.Writer, output io.Reader, peers []outboundTestPeer,
	localChannel uint32, closePeerA, closePeerB bool) error {
	if len(peers) != 2 {
		return fmt.Errorf("queued peer progress needs two peers, got %d", len(peers))
	}
	data := []byte("ok")
	backing := append([]byte("xx"), data...)
	backing = append(backing, "yy"...)
	var ledger buffer.Ledger
	handle, ok := ledger.Adopt(backing)
	if !ok {
		return fmt.Errorf("host could not allocate shared queued-send buffer")
	}
	var tokens [2][2]uint64
	metadataStride := abi.EventSubmitSendPartLength0 + 4
	metadata := make([]byte, 2*metadataStride)
	makeSubmissions := func(messageIndex int) ([]byte, []byte, error) {
		records := make([]byte, 0, len(peers)*abi.RecordSize)
		for peerIndex, peer := range peers {
			token := uint64(9201 + peerIndex*2 + messageIndex)
			tokens[peerIndex][messageIndex] = token
			if !ledger.Retain(handle, token) {
				return nil, nil, fmt.Errorf("host could not retain peer %d message %d", peerIndex, messageIndex)
			}
			descriptor := metadata[peerIndex*metadataStride : (peerIndex+1)*metadataStride]
			binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendBufferSlot:], handle.Slot)
			binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendBufferGeneration:], handle.Generation)
			binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendBufferOffset:], 2)
			binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendPayloadBytes:], uint32(len(data)))
			binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendPartCount:], 1)
			binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendPartLength0:], uint32(len(data)))
			record := eventRecord(abi.EventSubmitSend, uint32(701+messageIndex),
				peer.slot, peer.generation, uint32(metadataStride), scenario{})
			binary.LittleEndian.PutUint32(record[abi.RecordLocalChannelID:], localChannel)
			binary.LittleEndian.PutUint32(record[abi.RecordMetadataOffset:], uint32(peerIndex*metadataStride))
			records = append(records, record[:]...)
		}
		return records, metadata, nil
	}
	activeRecords, activeMetadata, err := makeSubmissions(0)
	if err != nil {
		return err
	}
	if err := writeBatch(input, 0, activeRecords, activeMetadata); err != nil {
		return err
	}
	if err := expectStatus(output, 4); err != nil {
		return err
	}
	var firstWrites [2]uint32
	for peerIndex, peer := range peers {
		activeResult, result, err := readActionFor(output, abi.ActionSendResult, peer.slot, peer.generation)
		if err != nil || binary.LittleEndian.Uint32(activeResult[abi.RecordOperationID:]) != 701 ||
			binary.LittleEndian.Uint32(result[abi.ActionSendResultResult:]) != 1 ||
			binary.LittleEndian.Uint32(result[abi.ActionSendResultReason:]) != 0 {
			return fmt.Errorf("peer %d active send was not accepted: %v", peerIndex, err)
		}
		firstFrame, err := outboundFrame(peer.remoteID, wire.First|wire.Last,
			[]uint32{uint32(len(data))}, data)
		if err != nil {
			return err
		}
		var firstBytes []byte
		var firstCursor uint32
		firstWrites[peerIndex], firstBytes, firstCursor, err = readDataWriteFor(output, handle, 2, data, 701,
			firstFrame, peer.slot, peer.generation, localChannel)
		if err != nil || firstCursor != 0 || !bytes.Equal(firstBytes, firstFrame) {
			return fmt.Errorf("peer %d active DATA action mismatch at cursor %d: %v", peerIndex, firstCursor, err)
		}
	}
	queuedRecords, queuedMetadata, err := makeSubmissions(1)
	if err != nil {
		return err
	}
	if err := writeBatch(input, 0, queuedRecords, queuedMetadata); err != nil {
		return err
	}
	if err := expectStatus(output, 2); err != nil {
		return err
	}
	for peerIndex, peer := range peers {
		queuedResult, queued, err := readActionFor(output, abi.ActionSendResult, peer.slot, peer.generation)
		if err != nil || binary.LittleEndian.Uint32(queuedResult[abi.RecordOperationID:]) != 702 ||
			binary.LittleEndian.Uint32(queued[abi.ActionSendResultResult:]) != 1 ||
			binary.LittleEndian.Uint32(queued[abi.ActionSendResultReason:]) != 0 {
			return fmt.Errorf("peer %d waiting send was not accepted: %v", peerIndex, err)
		}
	}
	if !ledger.Release(handle) {
		return fmt.Errorf("host could not drop caller reference after queue admission")
	}
	startRecords := make([]byte, 0, 2*abi.RecordSize)
	for _, peer := range peers {
		record := eventRecord(abi.EventSendWriteStarted, 701, peer.slot, peer.generation, 0, scenario{})
		startRecords = append(startRecords, record[:]...)
	}
	if err := writeBatch(input, 0, startRecords, nil); err != nil {
		return err
	}
	if err := expectStatus(output, 0); err != nil {
		return fmt.Errorf("peer active send-write-start batch: %w", err)
	}

	firstFrameA, err := outboundFrame(peers[0].remoteID, wire.First|wire.Last,
		[]uint32{uint32(len(data))}, data)
	if err != nil {
		return err
	}
	if err := completeWriteFor(input, firstWrites[0], 7, peers[0].slot, peers[0].generation); err != nil {
		return err
	}
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	resumeA, suffixA, cursorA, err := readDataWriteFor(output, handle, 2, data, 701,
		firstFrameA, peers[0].slot, peers[0].generation, localChannel)
	if err != nil || cursorA != 7 || !bytes.Equal(suffixA, firstFrameA[7:]) {
		return fmt.Errorf("peer A partial DATA write lost its suffix: %v", err)
	}
	if closePeerA {
		closeMetadata := binary.LittleEndian.AppendUint32(nil, abi.CloseCanceled)
		if err := writeEventFor(input, abi.EventTransportClosed, 0,
			peers[0].slot, peers[0].generation, closeMetadata, scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 5); err != nil {
			return fmt.Errorf("peer A settled close: %w", err)
		}
		if err := releaseFanoutSend(output, &ledger, handle, tokens[0][0], 701, 2, peers[0]); err != nil {
			return err
		}
		if err := releaseFanoutSend(output, &ledger, handle, tokens[0][1], 702, 2, peers[0]); err != nil {
			return err
		}
		if err := readPeerClosedFor(output, peers[0].slot, peers[0].generation, abi.CloseCanceled); err != nil {
			return err
		}
		if _, ok := ledger.Bytes(handle); !ok {
			return fmt.Errorf("peer A close freed the buffer while peer B still held references")
		}
		if closePeerB {
			closeMetadata := binary.LittleEndian.AppendUint32(nil, abi.CloseCanceled)
			if err := writeEventFor(input, abi.EventTransportClosed, 0,
				peers[1].slot, peers[1].generation, closeMetadata, scenario{}); err != nil {
				return err
			}
			if err := expectStatus(output, 5); err != nil {
				return fmt.Errorf("peer B settled close: %w", err)
			}
			if err := releaseFanoutSend(output, &ledger, handle, tokens[1][0], 701, 2, peers[1]); err != nil {
				return err
			}
			if err := releaseFanoutSend(output, &ledger, handle, tokens[1][1], 702, 2, peers[1]); err != nil {
				return err
			}
			if err := readPeerClosedFor(output, peers[1].slot, peers[1].generation, abi.CloseCanceled); err != nil {
				return err
			}
			if _, ok := ledger.Bytes(handle); ok {
				return fmt.Errorf("shared queued-send buffer remained live after both peers closed")
			}
			return nil
		}
	}

	if err := completeWriteFor(input, firstWrites[1], uint32(len(firstFrameA)),
		peers[1].slot, peers[1].generation); err != nil {
		return err
	}
	if err := expectStatus(output, 3); err != nil {
		return err
	}
	if err := releaseFanoutSend(output, &ledger, handle, tokens[1][0], 701, 1, peers[1]); err != nil {
		return err
	}
	secondFrame, err := outboundFrame(peers[1].remoteID, wire.First|wire.Last,
		[]uint32{uint32(len(data))}, data)
	if err != nil {
		return err
	}
	secondWrite, secondBytes, secondCursor, err := readDataWriteFor(output, handle, 2, data, 702,
		secondFrame, peers[1].slot, peers[1].generation, localChannel)
	if err != nil || secondCursor != 0 || !bytes.Equal(secondBytes, secondFrame) {
		return fmt.Errorf("peer B queued DATA action: %v", err)
	}
	if err := writeEventFor(input, abi.EventSendWriteStarted, 702,
		peers[1].slot, peers[1].generation, nil, scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 0); err != nil {
		return fmt.Errorf("peer B queued send-write-start: %w", err)
	}
	if err := completeWriteFor(input, secondWrite, uint32(len(secondFrame)),
		peers[1].slot, peers[1].generation); err != nil {
		return err
	}
	if err := expectStatus(output, 2); err != nil {
		return err
	}
	if err := releaseFanoutSend(output, &ledger, handle, tokens[1][1], 702, 1, peers[1]); err != nil {
		return err
	}
	if closePeerA {
		if _, ok := ledger.Bytes(handle); ok {
			return fmt.Errorf("shared queued-send buffer remained live after all recipients settled")
		}
	} else if _, ok := ledger.Bytes(handle); !ok {
		return fmt.Errorf("peer B releases freed the buffer while peer A still held references")
	}

	if !closePeerA {
		if err := completeWriteFor(input, resumeA, uint32(len(suffixA)), peers[0].slot, peers[0].generation); err != nil {
			return err
		}
		if err := expectStatus(output, 3); err != nil {
			return err
		}
		if err := releaseFanoutSend(output, &ledger, handle, tokens[0][0], 701, 1, peers[0]); err != nil {
			return err
		}
		queuedFrame, err := outboundFrame(peers[0].remoteID, wire.First|wire.Last,
			[]uint32{uint32(len(data))}, data)
		if err != nil {
			return err
		}
		queuedWrite, queuedBytes, queuedCursor, err := readDataWriteFor(output, handle, 2, data, 702,
			queuedFrame, peers[0].slot, peers[0].generation, localChannel)
		if err != nil || queuedCursor != 0 || !bytes.Equal(queuedBytes, queuedFrame) {
			return fmt.Errorf("peer A queued DATA action: %v", err)
		}
		if err := writeEventFor(input, abi.EventSendWriteStarted, 702,
			peers[0].slot, peers[0].generation, nil, scenario{}); err != nil {
			return err
		}
		if err := expectStatus(output, 0); err != nil {
			return err
		}
		if err := completeWriteFor(input, queuedWrite, uint32(len(queuedFrame)),
			peers[0].slot, peers[0].generation); err != nil {
			return err
		}
		if err := expectStatus(output, 2); err != nil {
			return err
		}
		if err := releaseFanoutSend(output, &ledger, handle, tokens[0][1], 702, 1, peers[0]); err != nil {
			return err
		}
		if _, ok := ledger.Bytes(handle); ok {
			return fmt.Errorf("shared queued-send buffer remained live after all recipients settled")
		}
	}
	for _, peer := range peers {
		if closePeerA && peer.slot == peers[0].slot {
			continue
		}
		if err := closePeerFor(input, output, peer.slot, peer.generation,
			abi.CloseCanceled, abi.CloseCanceled); err != nil {
			return err
		}
	}
	return nil
}

func releaseFanoutSend(output io.Reader, ledger *buffer.Ledger, handle buffer.Handle,
	token uint64, operation, result uint32, peer outboundTestPeer) error {
	doneAction, done, err := readActionFor(output, abi.ActionSendLocalDone, peer.slot, peer.generation)
	if err != nil || binary.LittleEndian.Uint32(doneAction[abi.RecordOperationID:]) != operation ||
		binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != result {
		return fmt.Errorf("peer %d send %d local settlement mismatch: %v", peer.slot, operation, err)
	}
	releaseAction, release, err := readActionFor(output, abi.ActionReleaseBuffer, peer.slot, peer.generation)
	if err != nil || binary.LittleEndian.Uint32(releaseAction[abi.RecordOperationID:]) != operation ||
		binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferSlot:]) != handle.Slot ||
		binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferGeneration:]) != handle.Generation ||
		!ledger.ReleaseRetained(handle, token) {
		return fmt.Errorf("peer %d send %d released the wrong shared buffer reference: %v", peer.slot, operation, err)
	}
	return nil
}

func exchangeFragmentedFanout(input io.Writer, output io.Reader, peers []outboundTestPeer,
	localChannel uint32) error {
	if len(peers) != 2 {
		return fmt.Errorf("fragmented fanout needs two peers, got %d", len(peers))
	}
	data := make([]byte, 16_377)
	for i := range data {
		data[i] = byte(i % 251)
	}
	backing := append([]byte("xx"), data...)
	backing = append(backing, "yy"...)
	var ledger buffer.Ledger
	handle, ok := ledger.Adopt(backing)
	if !ok {
		return fmt.Errorf("host could not allocate fragmented fanout buffer")
	}
	var tokens [2]uint64
	metadataStride := abi.EventSubmitSendPartLength0 + 4
	metadata := make([]byte, 2*metadataStride)
	records := make([]byte, 0, 2*abi.RecordSize)
	for peerIndex, peer := range peers {
		token := uint64(9301 + peerIndex)
		tokens[peerIndex] = token
		if !ledger.Retain(handle, token) {
			return fmt.Errorf("host could not retain fragmented peer %d buffer reference", peerIndex)
		}
		descriptor := metadata[peerIndex*metadataStride : (peerIndex+1)*metadataStride]
		binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendBufferSlot:], handle.Slot)
		binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendBufferGeneration:], handle.Generation)
		binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendBufferOffset:], 2)
		binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendPayloadBytes:], uint32(len(data)))
		binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendPartCount:], 1)
		binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendPartLength0:], uint32(len(data)))
		record := eventRecord(abi.EventSubmitSend, 701, peer.slot, peer.generation,
			uint32(metadataStride), scenario{})
		binary.LittleEndian.PutUint32(record[abi.RecordLocalChannelID:], localChannel)
		binary.LittleEndian.PutUint32(record[abi.RecordMetadataOffset:], uint32(peerIndex*metadataStride))
		records = append(records, record[:]...)
	}
	if err := writeBatch(input, 0, records, metadata); err != nil {
		return err
	}
	if err := expectStatus(output, 4); err != nil {
		return err
	}
	firstPayload := data[:16_376]
	firstFrames := [2][]byte{}
	firstWrites := [2]uint32{}
	for peerIndex, peer := range peers {
		resultRecord, result, err := readActionFor(output, abi.ActionSendResult, peer.slot, peer.generation)
		if err != nil || binary.LittleEndian.Uint32(resultRecord[abi.RecordOperationID:]) != 701 ||
			binary.LittleEndian.Uint32(result[abi.ActionSendResultResult:]) != 1 ||
			binary.LittleEndian.Uint32(result[abi.ActionSendResultReason:]) != 0 {
			return fmt.Errorf("fragmented peer %d send was not accepted: %v", peerIndex, err)
		}
		firstFrames[peerIndex], err = outboundFrame(peer.remoteID, wire.First,
			[]uint32{uint32(len(data))}, firstPayload)
		if err != nil {
			return err
		}
		firstWrites[peerIndex], _, _, err = readDataWriteFor(output, handle, 2, firstPayload, 701,
			firstFrames[peerIndex], peer.slot, peer.generation, localChannel)
		if err != nil {
			return fmt.Errorf("fragmented peer %d FIRST action mismatch: %w", peerIndex, err)
		}
	}
	if !ledger.Release(handle) {
		return fmt.Errorf("host could not drop caller reference after fragmented fanout admission")
	}
	startRecords := make([]byte, 0, 2*abi.RecordSize)
	for _, peer := range peers {
		record := eventRecord(abi.EventSendWriteStarted, 701, peer.slot, peer.generation, 0, scenario{})
		startRecords = append(startRecords, record[:]...)
	}
	if err := writeBatch(input, 0, startRecords, nil); err != nil {
		return err
	}
	if err := expectStatus(output, 0); err != nil {
		return err
	}
	if err := completeWriteFor(input, firstWrites[0], 7, peers[0].slot, peers[0].generation); err != nil {
		return err
	}
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	resumeA, suffixA, cursorA, err := readDataWriteFor(output, handle, 2, firstPayload, 701,
		firstFrames[0], peers[0].slot, peers[0].generation, localChannel)
	if err != nil || cursorA != 7 || !bytes.Equal(suffixA, firstFrames[0][7:]) {
		return fmt.Errorf("fragmented peer A lost the FIRST suffix at cursor %d: %v", cursorA, err)
	}

	if err := completeWriteFor(input, firstWrites[1], uint32(len(firstFrames[1])),
		peers[1].slot, peers[1].generation); err != nil {
		return err
	}
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	lastFrameB, err := outboundFrame(peers[1].remoteID, wire.Last, nil, data[16_376:])
	if err != nil {
		return err
	}
	lastWriteB, lastBytesB, lastCursorB, err := readDataWriteFor(output, handle, 2+16_376, data[16_376:],
		701, lastFrameB, peers[1].slot, peers[1].generation, localChannel)
	if err != nil || lastCursorB != 0 || !bytes.Equal(lastBytesB, lastFrameB) {
		return fmt.Errorf("fragmented peer B LAST action mismatch: %v", err)
	}
	if err := writeEventFor(input, abi.EventSendWriteStarted, 701,
		peers[1].slot, peers[1].generation, nil, scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 0); err != nil {
		return err
	}
	if err := completeWriteFor(input, lastWriteB, uint32(len(lastFrameB)),
		peers[1].slot, peers[1].generation); err != nil {
		return err
	}
	if err := expectStatus(output, 2); err != nil {
		return err
	}
	if err := releaseFanoutSend(output, &ledger, handle, tokens[1], 701, 1, peers[1]); err != nil {
		return err
	}
	if _, ok := ledger.Bytes(handle); !ok {
		return fmt.Errorf("peer B release freed the buffer while peer A still held a reference")
	}

	if err := completeWriteFor(input, resumeA, uint32(len(suffixA)), peers[0].slot, peers[0].generation); err != nil {
		return err
	}
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	lastFrameA, err := outboundFrame(peers[0].remoteID, wire.Last, nil, data[16_376:])
	if err != nil {
		return err
	}
	lastWriteA, lastBytesA, lastCursorA, err := readDataWriteFor(output, handle, 2+16_376, data[16_376:],
		701, lastFrameA, peers[0].slot, peers[0].generation, localChannel)
	if err != nil || lastCursorA != 0 || !bytes.Equal(lastBytesA, lastFrameA) {
		return fmt.Errorf("fragmented peer A LAST action mismatch: %v", err)
	}
	if err := writeEventFor(input, abi.EventSendWriteStarted, 701,
		peers[0].slot, peers[0].generation, nil, scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 0); err != nil {
		return err
	}
	if err := completeWriteFor(input, lastWriteA, uint32(len(lastFrameA)),
		peers[0].slot, peers[0].generation); err != nil {
		return err
	}
	if err := expectStatus(output, 2); err != nil {
		return err
	}
	if err := releaseFanoutSend(output, &ledger, handle, tokens[0], 701, 1, peers[0]); err != nil {
		return err
	}
	if _, ok := ledger.Bytes(handle); ok {
		return fmt.Errorf("fragmented fanout buffer remained live after both recipients settled")
	}
	for _, peer := range peers {
		if err := closePeerFor(input, output, peer.slot, peer.generation,
			abi.CloseCanceled, abi.CloseCanceled); err != nil {
			return err
		}
	}
	return nil
}

func exchangeOutboundFanout(input io.Writer, output io.Reader, mode string) error {
	const localChannel = 7
	local := declaration(localChannel, "control", 512, 4, 512)
	config := make([]byte, abi.ConfigSize)
	binary.LittleEndian.PutUint32(config[abi.ConfigConnectionSlots:], 3)
	binary.LittleEndian.PutUint32(config[abi.ConfigDeclarationCount:], 1)
	binary.LittleEndian.PutUint32(config[abi.ConfigNegotiationTimeoutMicros:], timeoutMicros)
	binary.LittleEndian.PutUint32(config[abi.ConfigAssemblyTimeoutMicrosLow:], timeoutMicros)
	binary.LittleEndian.PutUint32(config[abi.ConfigReceivePayloadLow:], 1<<20)
	binary.LittleEndian.PutUint32(config[abi.ConfigReceiveSlotsLow:], 64)
	binary.LittleEndian.PutUint32(config[abi.ConfigReceiveMetadataLow:], 1<<16)
	entry := make([]byte, abi.ConfigDeclarationSize)
	binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationChannel:], local.Channel)
	binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationWindowBytes:], 512)
	binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationWindowMessages:], 4)
	binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationMessageBytes:], 512)
	binary.LittleEndian.PutUint32(entry[abi.ConfigDeclarationNameBytes:], uint32(len("control")))
	config = append(config, entry...)
	config = append(config, "control"...)
	prefix := binary.LittleEndian.AppendUint32(nil, uint32(len(config)))
	if _, err := input.Write(append(prefix, config...)); err != nil {
		return err
	}
	peerWindow, peerMessage := uint32(5), uint32(5)
	if mode == "queued-progress" || mode == "queued-close" || mode == "queued-close-both" {
		peerWindow, peerMessage = 4, 4
	} else if mode == "fragmented" {
		peerWindow, peerMessage = 16_377, 16_377
	}
	peers := []outboundTestPeer{
		{slot: 0, generation: 41, remote: declaration(9, "control", peerWindow, 2, peerMessage), remoteID: 9},
		{slot: 1, generation: 42, remote: declaration(3, "control", peerWindow, 2, peerMessage), remoteID: 3},
		{slot: 2, generation: 43, remote: declaration(5, "control", 4, 2, 4), remoteID: 5},
	}
	if mode == "queued-progress" || mode == "queued-close" || mode == "queued-close-both" || mode == "fragmented" {
		peers = peers[:2]
	}
	hello, err := wire.HelloFrame().AppendTo(nil)
	if err != nil {
		return err
	}
	records := make([]byte, 0, len(peers)*abi.RecordSize)
	for _, peer := range peers {
		record := eventRecord(abi.EventAttach, 0, peer.slot, peer.generation, 0, scenario{})
		records = append(records, record[:]...)
	}
	if err := writeBatch(input, 0, records, nil); err != nil {
		return err
	}
	if err := expectStatus(output, int32(len(peers)*3)); err != nil {
		return err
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
	for i := range peers {
		peer := &peers[i]
		peer.headerOp, err = negotiateBatchedPeer(input, output, peer.slot, peer.generation,
			peer.headerOp, peer.writeOp, local, peer.remote)
		if err != nil {
			return fmt.Errorf("fanout peer slot %d negotiation: %w", peer.slot, err)
		}
	}
	if mode == "queued-progress" || mode == "queued-close" || mode == "queued-close-both" {
		return exchangeQueuedPeerProgress(input, output, peers, localChannel,
			mode != "queued-progress", mode == "queued-close-both")
	}
	if mode == "fragmented" {
		return exchangeFragmentedFanout(input, output, peers, localChannel)
	}

	data := []byte("hello")
	backing := append([]byte("xx"), data...)
	backing = append(backing, "yy"...)
	var ledger buffer.Ledger
	handle, ok := ledger.Adopt(backing)
	if !ok {
		return fmt.Errorf("host could not allocate shared fanout buffer")
	}
	metadata := make([]byte, len(peers)*(abi.EventSubmitSendPartLength0+4))
	batchRecords := make([]byte, 0, len(peers)*abi.RecordSize)
	for i, peer := range peers {
		operationToken := uint64(9001 + i)
		if !ledger.Retain(handle, operationToken) {
			return fmt.Errorf("host could not provision recipient reference %d", i)
		}
		peers[i].token = operationToken
		// Operation IDs are connection-scoped and may be equal across peers.
		peers[i].sendOp = 701
		partLength := uint32(len(data))
		if mode == "malformed-third" && i == 2 {
			partLength++
		}
		descriptor := metadata[i*(abi.EventSubmitSendPartLength0+4) : (i+1)*(abi.EventSubmitSendPartLength0+4)]
		binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendBufferSlot:], handle.Slot)
		binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendBufferGeneration:], handle.Generation)
		binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendBufferOffset:], 2)
		binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendPayloadBytes:], uint32(len(data)))
		binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendPartCount:], 1)
		binary.LittleEndian.PutUint32(descriptor[abi.EventSubmitSendPartLength0:], partLength)
		sendOperation := peers[i].sendOp
		record := eventRecord(abi.EventSubmitSend, sendOperation, peer.slot, peer.generation,
			uint32(len(descriptor)), scenario{})
		binary.LittleEndian.PutUint32(record[abi.RecordLocalChannelID:], localChannel)
		binary.LittleEndian.PutUint32(record[abi.RecordMetadataOffset:], uint32(i*(abi.EventSubmitSendPartLength0+4)))
		batchRecords = append(batchRecords, record[:]...)
	}
	if err := writeBatch(input, 0, batchRecords, metadata); err != nil {
		return err
	}
	if mode == "malformed-third" {
		if err := expectStatus(output, -3); err != nil {
			return err
		}
		for i := range peers {
			if !ledger.ReleaseRetained(handle, peers[i].token) {
				return fmt.Errorf("host could not release provisional reference after batch rejection")
			}
		}
		if !ledger.Release(handle) {
			return fmt.Errorf("host could not release caller reference after batch rejection")
		}
		if _, ok := ledger.Bytes(handle); ok {
			return fmt.Errorf("invalid batch transferred a buffer reference before rejection")
		}
		return nil
	}
	if err := expectStatus(output, 5); err != nil {
		return err
	}
	for i, peer := range peers {
		operation := peer.sendOp
		record, result, err := readActionFor(output, abi.ActionSendResult, peer.slot, peer.generation)
		if err != nil || binary.LittleEndian.Uint32(record[abi.RecordOperationID:]) != operation {
			return fmt.Errorf("fanout recipient %d result identity mismatch: %v", i, err)
		}
		accepted := i < 2
		if got := binary.LittleEndian.Uint32(result[abi.ActionSendResultResult:]); accepted != (got == 1) {
			return fmt.Errorf("fanout recipient %d acceptance result mismatch", i)
		}
		wantReason := uint32(0)
		if !accepted {
			wantReason = 4
		}
		if got := binary.LittleEndian.Uint32(result[abi.ActionSendResultReason:]); got != wantReason {
			return fmt.Errorf("fanout recipient %d rejection reason %d, want %d", i, got, wantReason)
		}
		if !accepted {
			if !ledger.ReleaseRetained(handle, peer.token) {
				return fmt.Errorf("host could not release rejected recipient reference")
			}
			continue
		}
		frame, err := outboundFrame(peer.remoteID, wire.First|wire.Last, []uint32{uint32(len(data))}, data)
		if err != nil {
			return err
		}
		writeOperation, available, cursor, err := readDataWriteFor(output, handle, 2, data, operation,
			frame, peer.slot, peer.generation, localChannel)
		if err != nil || cursor != 0 || !bytes.Equal(available, frame) {
			return fmt.Errorf("fanout recipient %d DATA action mismatch: %v", i, err)
		}
		peers[i].writeOp = writeOperation
		peers[i].headerOp = 0
	}
	if !ledger.Release(handle) {
		return fmt.Errorf("host could not drop caller reference after fanout admission")
	}
	if _, ok := ledger.Bytes(handle); !ok {
		return fmt.Errorf("shared buffer disappeared while accepted sends still held references")
	}

	startA := eventRecord(abi.EventSendWriteStarted, peers[0].sendOp,
		peers[0].slot, peers[0].generation, 0, scenario{})
	startB := eventRecord(abi.EventSendWriteStarted, peers[1].sendOp,
		peers[1].slot, peers[1].generation, 0, scenario{})
	if err := writeBatch(input, 0, append(startA[:], startB[:]...), nil); err != nil {
		return err
	}
	if err := expectStatus(output, 0); err != nil {
		return err
	}
	frameA, _ := outboundFrame(peers[0].remoteID, wire.First|wire.Last, []uint32{uint32(len(data))}, data)
	if err := completeWriteFor(input, peers[0].writeOp, 7, peers[0].slot, peers[0].generation); err != nil {
		return err
	}
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	resumeA, suffixA, cursorA, err := readDataWriteFor(output, handle, 2, data, peers[0].sendOp, frameA,
		peers[0].slot, peers[0].generation, localChannel)
	if err != nil || resumeA == 0 || cursorA != 7 || !bytes.Equal(suffixA, frameA[7:]) {
		return fmt.Errorf("peer A partial write did not preserve its suffix: %v", err)
	}
	if err := writeEventFor(input, abi.EventTransportClosed, 0, peers[0].slot, peers[0].generation,
		binary.LittleEndian.AppendUint32(nil, abi.CloseWriteError), scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 3); err != nil {
		return err
	}
	result, done, err := readActionFor(output, abi.ActionSendLocalDone, peers[0].slot, peers[0].generation)
	if err != nil || binary.LittleEndian.Uint32(result[abi.RecordOperationID:]) != peers[0].sendOp ||
		binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 2 {
		return fmt.Errorf("peer A close did not fail its local send: %v", err)
	}
	result, release, err := readActionFor(output, abi.ActionReleaseBuffer, peers[0].slot, peers[0].generation)
	if err != nil || binary.LittleEndian.Uint32(result[abi.RecordOperationID:]) != peers[0].sendOp ||
		binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferSlot:]) != handle.Slot ||
		binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferGeneration:]) != handle.Generation ||
		!ledger.ReleaseRetained(handle, peers[0].token) {
		return fmt.Errorf("peer A close did not release only its shared-buffer reference: %v", err)
	}
	if err := readPeerClosedFor(output, peers[0].slot, peers[0].generation, abi.CloseWriteError); err != nil {
		return err
	}
	if _, ok := ledger.Bytes(handle); !ok {
		return fmt.Errorf("peer A close released peer B's shared buffer reference")
	}
	if err := completeWriteFor(input, peers[1].writeOp, uint32(len(frameA)), peers[1].slot, peers[1].generation); err != nil {
		return err
	}
	if err := expectStatus(output, 2); err != nil {
		return err
	}
	result, done, err = readActionFor(output, abi.ActionSendLocalDone, peers[1].slot, peers[1].generation)
	if err != nil || binary.LittleEndian.Uint32(result[abi.RecordOperationID:]) != peers[1].sendOp ||
		binary.LittleEndian.Uint32(done[abi.ActionSendLocalDoneResult:]) != 1 {
		return fmt.Errorf("peer B did not complete its accepted send: %v", err)
	}
	result, release, err = readActionFor(output, abi.ActionReleaseBuffer, peers[1].slot, peers[1].generation)
	if err != nil || binary.LittleEndian.Uint32(result[abi.RecordOperationID:]) != peers[1].sendOp ||
		binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferSlot:]) != handle.Slot ||
		binary.LittleEndian.Uint32(release[abi.ActionReleaseBufferBufferGeneration:]) != handle.Generation ||
		!ledger.ReleaseRetained(handle, peers[1].token) {
		return fmt.Errorf("peer B did not release its own shared-buffer reference: %v", err)
	}
	if _, ok := ledger.Bytes(handle); ok {
		return fmt.Errorf("shared buffer remained live after every accepted recipient settled")
	}
	if err := closePeerFor(input, output, peers[1].slot, peers[1].generation,
		abi.CloseCanceled, abi.CloseCanceled); err != nil {
		return err
	}
	return closePeerFor(input, output, peers[2].slot, peers[2].generation,
		abi.CloseCanceled, abi.CloseCanceled)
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

func issueReadyPending(input io.Writer, output io.Reader, operation, size uint32, ready []byte) (uint32, uint32, error) {
	if err := completeWrite(input, operation, size); err != nil {
		return 0, 0, err
	}
	if err := expectStatus(output, 3); err != nil {
		return 0, 0, err
	}
	readyOperation, err := readWrite(output, ready)
	if err != nil {
		return 0, 0, err
	}
	if err := signal(output, abi.ActionPeerReady); err != nil {
		return 0, 0, err
	}
	dataOperation, err := request(output, abi.ActionReadHeader, 12)
	return readyOperation, dataOperation, err
}

func creditWire(channel, payloadBytes uint32) ([]byte, error) {
	body := make([]byte, 8)
	binary.BigEndian.PutUint32(body, payloadBytes)
	binary.BigEndian.PutUint32(body[4:], 1)
	return (wire.Frame{Type: wire.Credit, Channel: channel, Body: body}).AppendTo(nil)
}

func exchangeData(input io.Writer, output io.Reader, header, channel uint32, test dataScenario,
	trace *replayTrace) error {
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
	if err := expectStatus(output, 2); err != nil {
		return err
	}
	timer, deadline, err := readAssemblyDeadlineAction(output, channel, false)
	if err != nil {
		return err
	}
	if deadline <= timeoutMicros {
		return fmt.Errorf("assembly deadline %d, want an absolute time after %d", deadline, timeoutMicros)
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
	capacity := binary.LittleEndian.Uint32(span[abi.ActionReadPayloadBufferCapacityBytes:])
	bufferSlot := binary.LittleEndian.Uint32(span[abi.ActionReadPayloadBufferSlot:])
	bufferGeneration := binary.LittleEndian.Uint32(span[abi.ActionReadPayloadBufferGeneration:])
	bufferOffset := binary.LittleEndian.Uint32(span[abi.ActionReadPayloadBufferOffset:])
	wanted := binary.LittleEndian.Uint32(span[abi.ActionReadPayloadWantedBytes:])
	if wanted > 512 || int(wanted) != len(raw[payloadStart:]) {
		return fmt.Errorf("payload request wants %d bytes, producer has %d", wanted, len(raw[payloadStart:]))
	}
	if capacity != wanted || bufferSlot != ^uint32(0) || bufferGeneration != 0 || bufferOffset != 0 {
		return fmt.Errorf("unexpected FIRST buffer allocation request: capacity=%d slot=%d generation=%d offset=%d",
			capacity, bufferSlot, bufferGeneration, bufferOffset)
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
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferCapacityBytes:], capacity)
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferSlot:], handle.Slot)
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferGeneration:], handle.Generation)
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferOffset:], bufferOffset)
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
	if err := expectStatus(output, 3); err != nil {
		return err
	}
	canceledTimer, _, err := readAssemblyDeadlineAction(output, channel, true)
	if err != nil {
		return err
	}
	if canceledTimer != timer {
		return fmt.Errorf("assembly cancellation token %d, want %d", canceledTimer, timer)
	}
	delivery, err := readDeliveryAction(output, handle, wanted, channel, test.lengths)
	if err != nil {
		return err
	}
	// LAST leaves the next connection read outstanding while the application owns the payload.
	nextHeader, err := request(output, abi.ActionReadHeader, 12)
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
	if trace != nil {
		trace.Delivery = append([]byte(nil), host...)
	}
	if err := writeEvent(input, abi.EventDeliveryReleased, delivery, nil, scenario{}); err != nil {
		return err
	}
	if !test.lossAfter && test.creditCase != "pending" {
		mode := test.creditCase
		if mode == "" {
			mode = "exact"
		}
		nextHeader, err = releaseBufferCredit(output, input, &ledger, handle, mode, channel,
			sumLengths(test.lengths), nextHeader, trace)
	} else {
		nextHeader, err = releaseBuffer(output, &ledger, handle, test.lossAfter, nextHeader)
	}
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

type fragmentState struct {
	handle     buffer.Handle
	capacity   uint32
	offset     uint32
	lengths    []uint32
	timer      uint32
	deadline   uint64
	delivery   uint32
	channel    uint32
	nextHeader uint32
}

func exchangeFragments(input io.Writer, output io.Reader, header uint32) error {
	var ledger buffer.Ledger
	stateA := &fragmentState{lengths: []uint32{3, 2}}
	stateB := &fragmentState{lengths: []uint32{2}}
	var err error

	header, err = receiveFragment(input, output, header, 7, wire.First, stateA, &ledger, "ab")
	if err != nil {
		return fmt.Errorf("channel A FIRST: %w", err)
	}
	header, err = receiveFragment(input, output, header, 11, wire.First, stateB, &ledger, "x")
	if err != nil {
		return fmt.Errorf("channel B interleaved FIRST: %w", err)
	}
	header, err = receiveFragment(input, output, header, 7, 0, stateA, &ledger, "cd")
	if err != nil {
		return fmt.Errorf("channel A middle fragment: %w", err)
	}
	stateB, err = receiveFinalFragment(input, output, header, 11, wire.Last, stateB, &ledger, "y")
	if err != nil {
		return fmt.Errorf("channel B LAST: %w", err)
	}
	pendingHeader := stateB.nextHeader
	header, err = releaseFragment(input, output, stateB, &ledger)
	if err != nil {
		return err
	}
	if header != pendingHeader {
		return fmt.Errorf("channel B release changed pending header operation %d to %d", pendingHeader, header)
	}
	stateA, err = receiveFinalFragment(input, output, header, 7, wire.Last, stateA, &ledger, "e")
	if err != nil {
		return fmt.Errorf("channel A LAST: %w", err)
	}
	if got, ok := ledger.Bytes(stateA.handle); !ok || string(got) != "abcde" {
		return fmt.Errorf("channel A delivered bytes %q, want abcde", got)
	}
	header, err = releaseFragment(input, output, stateA, &ledger)
	if err != nil {
		return err
	}
	replacement := &fragmentState{lengths: []uint32{2}}
	header, err = receiveFragment(input, output, header, 7, wire.First, replacement, &ledger, "z")
	if err != nil {
		return fmt.Errorf("replacement channel A FIRST: %w", err)
	}
	if replacement.deadline <= stateA.deadline {
		return fmt.Errorf("replacement deadline %d did not follow old deadline %d",
			replacement.deadline, stateA.deadline)
	}
	if err := staleAssemblyExpiry(input, output, stateA.timer, 7, stateA.deadline); err != nil {
		return err
	}
	replacement, err = receiveFinalFragment(input, output, header, 7, wire.Last, replacement, &ledger, "!")
	if err != nil {
		return fmt.Errorf("replacement channel A LAST: %w", err)
	}
	if got, ok := ledger.Bytes(replacement.handle); !ok || string(got) != "z!" {
		return fmt.Errorf("replacement channel A bytes %q, want z!", got)
	}
	header, err = releaseFragment(input, output, replacement, &ledger)
	if err != nil {
		return err
	}
	if err := exchangeEmptyMessage(input, output, header, 7); err != nil {
		return err
	}
	return nil
}

func receiveFragment(input io.Writer, output io.Reader, header, channel uint32, flags uint8,
	state *fragmentState, ledger *buffer.Ledger, chunk string) (uint32, error) {
	state.channel = channel
	raw, err := fragmentFrame(channel, flags, state.lengths, chunk)
	if err != nil {
		return 0, err
	}
	if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], scenario{}); err != nil {
		return 0, err
	}
	payloadStart := 12
	if flags&wire.First != 0 {
		prefix, err := readRequest(output, abi.ActionReadDataMetadata, 4)
		if err != nil {
			return 0, err
		}
		if err := writeEvent(input, abi.EventMetadataRead, prefix, raw[payloadStart:payloadStart+4], scenario{}); err != nil {
			return 0, err
		}
		payloadStart += 4
		tableSize := uint32(4 * len(state.lengths))
		table, err := readRequest(output, abi.ActionReadDataMetadata, tableSize)
		if err != nil {
			return 0, err
		}
		if err := writeEvent(input, abi.EventMetadataRead, table, raw[payloadStart:payloadStart+int(tableSize)], scenario{}); err != nil {
			return 0, err
		}
		payloadStart += int(tableSize)
	}
	if flags&wire.First != 0 {
		if err := expectStatus(output, 2); err != nil {
			return 0, err
		}
		state.timer, state.deadline, err = readAssemblyDeadlineAction(output, channel, false)
		if err != nil {
			return 0, err
		}
		total := sumLengths(state.lengths)
		state.capacity = total
	} else if err := expectStatus(output, 1); err != nil {
		return 0, err
	}
	operation, capacity, offset, wanted, slot, gen, err := readPayloadAction(output, channel)
	if err != nil {
		return 0, err
	}
	if capacity != state.capacity || offset != state.offset || wanted != uint32(len(chunk)) {
		return 0, fmt.Errorf("fragment request capacity/offset/size %d/%d/%d, want %d/%d/%d",
			capacity, offset, wanted, state.capacity, state.offset, len(chunk))
	}
	if flags&wire.First != 0 {
		if slot != ^uint32(0) || gen != 0 || offset != 0 {
			return 0, fmt.Errorf("FIRST did not request a fresh host buffer")
		}
		state.handle, err = adoptBuffer(ledger, capacity)
		if err != nil {
			return 0, err
		}
	} else if slot != state.handle.Slot || gen != state.handle.Generation {
		return 0, fmt.Errorf("continuation changed host buffer handle")
	}
	if err := writeFragmentBytes(ledger, state.handle, offset, chunk); err != nil {
		return 0, err
	}
	if err := completePayloadFragment(input, operation, state, wanted); err != nil {
		return 0, err
	}
	state.offset += wanted
	if flags&wire.Last != 0 {
		return 0, fmt.Errorf("receiveFragment requires a non-LAST frame")
	}
	if err := expectStatus(output, 1); err != nil {
		return 0, err
	}
	return request(output, abi.ActionReadHeader, 12)
}

func receiveFinalFragment(input io.Writer, output io.Reader, header, channel uint32, flags uint8,
	state *fragmentState, ledger *buffer.Ledger, chunk string) (*fragmentState, error) {
	state.channel = channel
	raw, err := fragmentFrame(channel, flags, nil, chunk)
	if err != nil {
		return nil, err
	}
	if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], scenario{}); err != nil {
		return nil, err
	}
	if err := expectStatus(output, 1); err != nil {
		return nil, err
	}
	operation, capacity, offset, wanted, slot, gen, err := readPayloadAction(output, channel)
	if err != nil {
		return nil, err
	}
	if capacity != state.capacity || offset != state.offset || wanted != uint32(len(chunk)) ||
		slot != state.handle.Slot || gen != state.handle.Generation {
		return nil, fmt.Errorf("LAST request changed capacity, offset, length, or host handle")
	}
	if err := writeFragmentBytes(ledger, state.handle, offset, chunk); err != nil {
		return nil, err
	}
	if err := completePayloadFragment(input, operation, state, wanted); err != nil {
		return nil, err
	}
	state.offset += wanted
	if state.offset != state.capacity {
		return nil, fmt.Errorf("LAST ended at %d of %d bytes", state.offset, state.capacity)
	}
	if err := expectStatus(output, 3); err != nil {
		return nil, err
	}
	cancelToken, _, err := readAssemblyDeadlineAction(output, channel, true)
	if err != nil {
		return nil, err
	}
	if cancelToken != state.timer {
		return nil, fmt.Errorf("assembly cancellation token %d, want %d", cancelToken, state.timer)
	}
	delivery, err := readDeliveryAction(output, state.handle, state.capacity, channel, state.lengths)
	if err != nil {
		return nil, err
	}
	state.delivery = delivery
	state.nextHeader, err = request(output, abi.ActionReadHeader, 12)
	if err != nil {
		return nil, err
	}
	return state, nil
}

func fragmentFrame(channel uint32, flags uint8, lengths []uint32, chunk string) ([]byte, error) {
	body := make([]byte, 0, 4+4*len(lengths)+len(chunk))
	if flags&wire.First != 0 {
		body = binary.BigEndian.AppendUint16(body, uint16(len(lengths)))
		body = binary.BigEndian.AppendUint16(body, 0)
		for _, length := range lengths {
			body = binary.BigEndian.AppendUint32(body, length)
		}
	}
	body = append(body, chunk...)
	return (wire.Frame{Type: wire.Data, Flags: flags, Channel: channel, Body: body}).AppendTo(nil)
}

func sumLengths(lengths []uint32) uint32 {
	var total uint32
	for _, length := range lengths {
		total += length
	}
	return total
}

func adoptBuffer(ledger *buffer.Ledger, capacity uint32) (buffer.Handle, error) {
	handle, ok := ledger.Adopt(make([]byte, capacity))
	if !ok {
		return buffer.Handle{}, fmt.Errorf("host ledger rejected bounded assembly buffer")
	}
	return handle, nil
}

func writeFragmentBytes(ledger *buffer.Ledger, handle buffer.Handle, offset uint32, chunk string) error {
	data, ok := ledger.Bytes(handle)
	if !ok || uint64(offset)+uint64(len(chunk)) > uint64(len(data)) {
		return fmt.Errorf("host buffer does not cover fragment offset and size")
	}
	copy(data[offset:], chunk)
	return nil
}

func completePayloadFragment(input io.Writer, operation uint32, state *fragmentState, wanted uint32) error {
	var completion [abi.EventPayloadCompleteSize]byte
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferCapacityBytes:], state.capacity)
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferSlot:], state.handle.Slot)
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferGeneration:], state.handle.Generation)
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferOffset:], state.offset)
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteWrittenBytes:], wanted)
	return writeEvent(input, abi.EventPayloadComplete, operation, completion[:], scenario{})
}

func readPayloadAction(output io.Reader, channel uint32) (uint32, uint32, uint32, uint32, uint32, uint32, error) {
	var record [abi.RecordSize]byte
	if _, err := io.ReadFull(output, record[:]); err != nil {
		return 0, 0, 0, 0, 0, 0, err
	}
	if binary.LittleEndian.Uint32(record[abi.RecordKind:]) != abi.ActionReadPayload ||
		binary.LittleEndian.Uint32(record[abi.RecordLocalChannelID:]) != channel ||
		binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:]) != abi.ActionReadPayloadSize {
		return 0, 0, 0, 0, 0, 0, fmt.Errorf("unexpected fragment request record: %x", record)
	}
	var metadata [abi.ActionReadPayloadSize]byte
	if _, err := io.ReadFull(output, metadata[:]); err != nil {
		return 0, 0, 0, 0, 0, 0, err
	}
	return binary.LittleEndian.Uint32(record[abi.RecordOperationID:]),
		binary.LittleEndian.Uint32(metadata[abi.ActionReadPayloadBufferCapacityBytes:]),
		binary.LittleEndian.Uint32(metadata[abi.ActionReadPayloadBufferOffset:]),
		binary.LittleEndian.Uint32(metadata[abi.ActionReadPayloadWantedBytes:]),
		binary.LittleEndian.Uint32(metadata[abi.ActionReadPayloadBufferSlot:]),
		binary.LittleEndian.Uint32(metadata[abi.ActionReadPayloadBufferGeneration:]), nil
}

func readAssemblyDeadlineAction(output io.Reader, channel uint32, cancel bool) (uint32, uint64, error) {
	var record [abi.RecordSize]byte
	if _, err := io.ReadFull(output, record[:]); err != nil {
		return 0, 0, err
	}
	if binary.LittleEndian.Uint32(record[abi.RecordKind:]) != abi.ActionAssemblyDeadline ||
		binary.LittleEndian.Uint32(record[abi.RecordConnectionSlot:]) != slot ||
		binary.LittleEndian.Uint32(record[abi.RecordGeneration:]) != generation ||
		binary.LittleEndian.Uint32(record[abi.RecordLocalChannelID:]) != channel ||
		binary.LittleEndian.Uint32(record[abi.RecordOperationID:]) == 0 ||
		binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:]) != abi.ActionAssemblyDeadlineSize {
		return 0, 0, fmt.Errorf("unexpected assembly deadline record: %x", record)
	}
	var metadata [abi.ActionAssemblyDeadlineSize]byte
	if _, err := io.ReadFull(output, metadata[:]); err != nil {
		return 0, 0, err
	}
	deadline := uint64(binary.LittleEndian.Uint32(metadata[abi.ActionAssemblyDeadlineMicrosHigh:]))<<32 |
		uint64(binary.LittleEndian.Uint32(metadata[abi.ActionAssemblyDeadlineMicrosLow:]))
	if cancel != (deadline == 0) {
		return 0, 0, fmt.Errorf("assembly deadline %d, cancel=%v", deadline, cancel)
	}
	return binary.LittleEndian.Uint32(record[abi.RecordOperationID:]), deadline, nil
}

func releaseFragment(input io.Writer, output io.Reader, state *fragmentState, ledger *buffer.Ledger) (uint32, error) {
	if err := writeEvent(input, abi.EventDeliveryReleased, state.delivery, nil, scenario{}); err != nil {
		return 0, err
	}
	header, err := releaseBufferCredit(output, input, ledger, state.handle, "exact", state.channel,
		state.capacity, state.nextHeader, nil)
	if err != nil {
		return 0, err
	}
	if _, ok := ledger.Bytes(state.handle); ok || ledger.Release(state.handle) {
		return 0, fmt.Errorf("released assembly buffer remains live")
	}
	return header, nil
}

func staleAssemblyExpiry(input io.Writer, output io.Reader, token, channel uint32, deadline uint64) error {
	var record [abi.RecordSize]byte
	binary.LittleEndian.PutUint32(record[abi.RecordKind:], abi.EventAssemblyExpired)
	binary.LittleEndian.PutUint32(record[abi.RecordOperationID:], token)
	binary.LittleEndian.PutUint32(record[abi.RecordConnectionSlot:], slot)
	binary.LittleEndian.PutUint32(record[abi.RecordGeneration:], generation)
	binary.LittleEndian.PutUint32(record[abi.RecordLocalChannelID:], channel)
	if err := writeBatch(input, deadline, record[:], nil); err != nil {
		return err
	}
	return expectStatus(output, 0)
}

func exchangeEmptyMessage(input io.Writer, output io.Reader, header, channel uint32) error {
	raw, err := fragmentFrame(channel, wire.First|wire.Last, []uint32{0}, "")
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], scenario{}); err != nil {
		return err
	}
	prefix, err := readRequest(output, abi.ActionReadDataMetadata, 4)
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, prefix, raw[12:16], scenario{}); err != nil {
		return err
	}
	table, err := readRequest(output, abi.ActionReadDataMetadata, 4)
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, table, raw[16:20], scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 2); err != nil {
		return err
	}
	timer, _, err := readAssemblyDeadlineAction(output, channel, false)
	if err != nil {
		return err
	}
	operation, capacity, offset, wanted, bufferSlot, bufferGeneration, err := readPayloadAction(output, channel)
	if err != nil {
		return err
	}
	if capacity != 0 || offset != 0 || wanted != 0 || bufferSlot != ^uint32(0) || bufferGeneration != 0 {
		return fmt.Errorf("empty FIRST|LAST did not reserve an empty host buffer")
	}
	var ledger buffer.Ledger
	handle, err := adoptBuffer(&ledger, 0)
	if err != nil {
		return err
	}
	state := &fragmentState{handle: handle, capacity: 0, lengths: []uint32{0}}
	state.channel = channel
	if err := completePayloadFragment(input, operation, state, 0); err != nil {
		return err
	}
	if err := expectStatus(output, 3); err != nil {
		return err
	}
	cancelToken, _, err := readAssemblyDeadlineAction(output, channel, true)
	if err != nil {
		return err
	}
	if cancelToken != timer {
		return fmt.Errorf("empty assembly cancellation token %d, want %d", cancelToken, timer)
	}
	delivery, err := readDeliveryAction(output, handle, 0, channel, []uint32{0})
	if err != nil {
		return err
	}
	state.delivery = delivery
	state.nextHeader, err = request(output, abi.ActionReadHeader, 12)
	if err != nil {
		return err
	}
	_, err = releaseFragment(input, output, state, &ledger)
	if err != nil {
		return err
	}
	_ = timer
	return nil
}

func exchangeFragmentControl(input io.Writer, output io.Reader, header uint32, control string) error {
	switch control {
	case "early-last":
		return rejectFirstFragment(input, output, header, wire.First|wire.Last, []uint32{3, 2}, "ab")
	case "missing-last":
		return rejectFirstFragment(input, output, header, wire.First, []uint32{3, 2}, "abcde")
	case "wrong-handle", "wrong-offset", "wrong-generation", "wrong-capacity", "wrong-written":
		var ledger buffer.Ledger
		state := &fragmentState{lengths: []uint32{3, 2}}
		header, err := receiveFragment(input, output, header, 7, wire.First, state, &ledger, "ab")
		if err != nil {
			return err
		}
		return rejectContinuationCompletion(input, output, header, state, &ledger, control)
	case "early-continuation-last", "missing-continuation-last":
		var ledger buffer.Ledger
		state := &fragmentState{lengths: []uint32{3, 2}}
		header, err := receiveFragment(input, output, header, 7, wire.First, state, &ledger, "ab")
		if err != nil {
			return err
		}
		flags, chunk := uint8(wire.Last), "cd"
		if control == "missing-continuation-last" {
			flags, chunk = 0, "cde"
		}
		if err := rejectContinuationFlags(input, output, header, state, &ledger, flags, chunk); err != nil {
			return err
		}
		return nil
	case "timeout":
		return expireOutstandingRead(input, output, header)
	case "close-reuse":
		return closeBeforeLateCompletion(input, output, header)
	case "max-frame":
		return exerciseMaximumFrame(input, output, header)
	case "max-message":
		return exerciseMaximumMessage(input, output, header)
	case "max-parts":
		lengths := make([]uint32, wire.MaxParts)
		lengths[17] = 1
		state := &fragmentState{lengths: lengths}
		var ledger buffer.Ledger
		_, err := receiveFinalFirst(input, output, header, 7, state, &ledger, "q")
		if err != nil {
			return err
		}
		data, ok := ledger.Bytes(state.handle)
		if !ok || len(data) != 1 || data[0] != 'q' {
			return fmt.Errorf("64-part delivery lost its nonempty part")
		}
		_, err = releaseFragment(input, output, state, &ledger)
		return err
	case "aggregate-exact":
		return exerciseExactAggregate(input, output, header)
	default:
		return fmt.Errorf("unknown fragment control %q", control)
	}
}

func exerciseMaximumFrame(input io.Writer, output io.Reader, header uint32) error {
	const size = wire.MaxBodySize - 8
	state := &fragmentState{lengths: []uint32{size}}
	var ledger buffer.Ledger
	header, err := receiveFinalFirst(input, output, header, 7, state, &ledger, strings.Repeat("m", size))
	if err != nil {
		return err
	}
	if got, ok := ledger.Bytes(state.handle); !ok || len(got) != size || !bytes.Equal(got, bytes.Repeat([]byte{'m'}, size)) {
		return fmt.Errorf("maximum frame delivery differs from its %d input bytes", size)
	}
	header, err = releaseFragment(input, output, state, &ledger)
	if err != nil {
		return err
	}
	badHeader := make([]byte, abi.WireHeaderBytes)
	binary.BigEndian.PutUint16(badHeader, 0x504d)
	badHeader[2] = byte(wire.Data)
	badHeader[3] = wire.First | wire.Last
	binary.BigEndian.PutUint32(badHeader[4:], 7)
	binary.BigEndian.PutUint32(badHeader[8:], wire.MaxBodySize+1)
	if err := writeEvent(input, abi.EventMetadataRead, header, badHeader, scenario{}); err != nil {
		return err
	}
	return readSignal(output, abi.ActionAbortStream)
}

func receiveFinalFirst(input io.Writer, output io.Reader, header, channel uint32, state *fragmentState,
	ledger *buffer.Ledger, chunk string) (uint32, error) {
	state.channel = channel
	raw, err := fragmentFrame(channel, wire.First|wire.Last, state.lengths, chunk)
	if err != nil {
		return 0, err
	}
	if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], scenario{}); err != nil {
		return 0, err
	}
	prefix, err := readRequest(output, abi.ActionReadDataMetadata, 4)
	if err != nil {
		return 0, err
	}
	if err := writeEvent(input, abi.EventMetadataRead, prefix, raw[12:16], scenario{}); err != nil {
		return 0, err
	}
	table, err := readRequest(output, abi.ActionReadDataMetadata, uint32(4*len(state.lengths)))
	if err != nil {
		return 0, err
	}
	payloadStart := 16 + 4*len(state.lengths)
	if err := writeEvent(input, abi.EventMetadataRead, table, raw[16:payloadStart], scenario{}); err != nil {
		return 0, err
	}
	if err := expectStatus(output, 2); err != nil {
		return 0, err
	}
	state.timer, state.deadline, err = readAssemblyDeadlineAction(output, channel, false)
	if err != nil {
		return 0, err
	}
	operation, capacity, offset, wanted, slot, generation, err := readPayloadAction(output, channel)
	if err != nil {
		return 0, err
	}
	if capacity != sumLengths(state.lengths) || offset != 0 || wanted != uint32(len(chunk)) ||
		slot != ^uint32(0) || generation != 0 {
		return 0, fmt.Errorf("maximum FIRST request had unexpected bounds")
	}
	state.capacity = capacity
	state.handle, err = adoptBuffer(ledger, capacity)
	if err != nil {
		return 0, err
	}
	if err := writeFragmentBytes(ledger, state.handle, 0, chunk); err != nil {
		return 0, err
	}
	if err := completePayloadFragment(input, operation, state, wanted); err != nil {
		return 0, err
	}
	if err := expectStatus(output, 3); err != nil {
		return 0, err
	}
	cancelToken, _, err := readAssemblyDeadlineAction(output, channel, true)
	if err != nil {
		return 0, err
	}
	if cancelToken != state.timer {
		return 0, fmt.Errorf("maximum FIRST cancellation token %d, want %d", cancelToken, state.timer)
	}
	state.offset = wanted
	state.delivery, err = readDeliveryAction(output, state.handle, state.capacity, channel, state.lengths)
	if err != nil {
		return 0, err
	}
	state.nextHeader, err = request(output, abi.ActionReadHeader, 12)
	return state.nextHeader, err
}

func exerciseMaximumMessage(input io.Writer, output io.Reader, header uint32) error {
	const total = uint32(16 << 20)
	state := &fragmentState{lengths: []uint32{total}}
	var ledger buffer.Ledger
	chunk := strings.Repeat("m", wire.MaxBodySize-8)
	var err error
	header, err = receiveFragment(input, output, header, 7, wire.First, state, &ledger, chunk)
	if err != nil {
		return err
	}
	fullChunk := strings.Repeat("m", wire.MaxBodySize)
	for i := 0; i < 1023; i++ {
		header, err = receiveFragment(input, output, header, 7, 0, state, &ledger, fullChunk)
		if err != nil {
			return fmt.Errorf("maximum message continuation %d: %w", i, err)
		}
	}
	state, err = receiveFinalFragment(input, output, header, 7, wire.Last, state, &ledger, "mmmmmmmm")
	if err != nil {
		return err
	}
	got, ok := ledger.Bytes(state.handle)
	if !ok || len(got) != int(total) {
		return fmt.Errorf("maximum message buffer length differs from %d", total)
	}
	for i, value := range got {
		if value != 'm' {
			return fmt.Errorf("maximum message byte %d is %d, want 'm'", i, value)
		}
	}
	_, err = releaseFragment(input, output, state, &ledger)
	return err
}

func exerciseExactAggregate(input io.Writer, output io.Reader, header uint32) error {
	var ledger buffer.Ledger
	control := &fragmentState{lengths: []uint32{512}}
	preview := &fragmentState{lengths: []uint32{512}}
	header, err := receiveFragment(input, output, header, 7, wire.First, control, &ledger, "c")
	if err != nil {
		return err
	}
	header, err = receiveFragment(input, output, header, 11, wire.First, preview, &ledger, "p")
	if err != nil {
		return err
	}
	if err := closePeerFor(input, output, slot, generation, abi.CloseCanceled, abi.CloseCanceled); err != nil {
		return err
	}
	for _, state := range []*fragmentState{control, preview} {
		if !ledger.Release(state.handle) || ledger.Release(state.handle) {
			return fmt.Errorf("aggregate assembly handle %d did not release once", state.handle.Slot)
		}
	}
	_ = header
	return nil
}

func closeBeforeLateCompletion(input io.Writer, output io.Reader, header uint32) error {
	state := &fragmentState{lengths: []uint32{3, 2}}
	raw, err := fragmentFrame(7, wire.First, state.lengths, "ab")
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], scenario{}); err != nil {
		return err
	}
	prefix, err := readRequest(output, abi.ActionReadDataMetadata, 4)
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, prefix, raw[12:16], scenario{}); err != nil {
		return err
	}
	table, err := readRequest(output, abi.ActionReadDataMetadata, 8)
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, table, raw[16:24], scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 2); err != nil {
		return err
	}
	state.timer, state.deadline, err = readAssemblyDeadlineAction(output, 7, false)
	if err != nil {
		return err
	}
	operation, capacity, offset, wanted, bufferSlot, bufferGeneration, err := readPayloadAction(output, 7)
	if err != nil {
		return err
	}
	if capacity != 5 || offset != 0 || wanted != 2 || bufferSlot != ^uint32(0) || bufferGeneration != 0 {
		return fmt.Errorf("incomplete FIRST read had unexpected buffer request")
	}
	var ledger buffer.Ledger
	state.handle, err = adoptBuffer(&ledger, capacity)
	if err != nil {
		return err
	}
	state.capacity = capacity
	if err := writeFragmentBytes(&ledger, state.handle, 0, "ab"); err != nil {
		return err
	}
	if err := closePeerFor(input, output, slot, generation, abi.CloseCanceled, abi.CloseCanceled); err != nil {
		return err
	}
	if !ledger.Release(state.handle) || ledger.Release(state.handle) {
		return fmt.Errorf("closed incomplete buffer was not released exactly once")
	}
	var late [abi.EventPayloadCompleteSize]byte
	binary.LittleEndian.PutUint32(late[abi.EventPayloadCompleteBufferCapacityBytes:], capacity)
	binary.LittleEndian.PutUint32(late[abi.EventPayloadCompleteBufferSlot:], state.handle.Slot)
	binary.LittleEndian.PutUint32(late[abi.EventPayloadCompleteBufferGeneration:], state.handle.Generation)
	binary.LittleEndian.PutUint32(late[abi.EventPayloadCompleteBufferOffset:], 0)
	binary.LittleEndian.PutUint32(late[abi.EventPayloadCompleteWrittenBytes:], wanted)
	if err := writeEvent(input, abi.EventPayloadComplete, operation, late[:], scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 0); err != nil {
		return err
	}
	newGeneration := uint32(generation + 1)
	if err := writeEventFor(input, abi.EventAttach, 0, slot, newGeneration, nil, scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 3); err != nil {
		return err
	}
	newHeader, err := requestFor(output, abi.ActionReadHeader, 12, slot, newGeneration)
	if err != nil {
		return err
	}
	hello, err := wire.HelloFrame().AppendTo(nil)
	if err != nil {
		return err
	}
	_, _, err = readWriteFor(output, hello, slot, newGeneration)
	if err != nil {
		return err
	}
	if _, err := readDeadline(output, slot, newGeneration); err != nil {
		return err
	}
	if err := writeEventFor(input, abi.EventPayloadComplete, operation, slot, generation, late[:], scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 0); err != nil {
		return err
	}
	if err := writeEventFor(input, abi.EventMetadataRead, newHeader, slot, newGeneration, hello[:12], scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	if _, err := requestFor(output, abi.ActionReadHello, 8, slot, newGeneration); err != nil {
		return err
	}
	if err := closePeerFor(input, output, slot, newGeneration, abi.CloseCanceled, abi.CloseCanceled); err != nil {
		return err
	}
	return nil
}

func rejectFirstFragment(input io.Writer, output io.Reader, header uint32, flags uint8, lengths []uint32,
	chunk string) error {
	raw, err := fragmentFrame(7, flags, lengths, chunk)
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], scenario{}); err != nil {
		return err
	}
	prefix, err := readRequest(output, abi.ActionReadDataMetadata, 4)
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, prefix, raw[12:16], scenario{}); err != nil {
		return err
	}
	tableSize := 4 * len(lengths)
	table, err := readRequest(output, abi.ActionReadDataMetadata, uint32(tableSize))
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, table, raw[16:16+tableSize], scenario{}); err != nil {
		return err
	}
	return readSignal(output, abi.ActionAbortStream)
}

func rejectContinuationCompletion(input io.Writer, output io.Reader, header uint32, state *fragmentState,
	ledger *buffer.Ledger, control string) error {
	raw, err := fragmentFrame(7, 0, nil, "cd")
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 1); err != nil {
		return err
	}
	operation, capacity, offset, wanted, slot, gen, err := readPayloadAction(output, 7)
	if err != nil {
		return err
	}
	if capacity != state.capacity || offset != state.offset || wanted != 2 ||
		slot != state.handle.Slot || gen != state.handle.Generation {
		return fmt.Errorf("continuation request did not preserve host buffer state")
	}
	if err := writeFragmentBytes(ledger, state.handle, offset, "cd"); err != nil {
		return err
	}
	badCapacity, badSlot, badGeneration := capacity, slot, gen
	badOffset, badWritten := offset, wanted
	switch control {
	case "wrong-handle":
		badSlot = (slot + 1) % buffer.Capacity
	case "wrong-offset":
		badOffset++
	case "wrong-generation":
		badGeneration++
	case "wrong-capacity":
		badCapacity++
	case "wrong-written":
		badWritten--
	}
	var completion [abi.EventPayloadCompleteSize]byte
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferCapacityBytes:], badCapacity)
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferSlot:], badSlot)
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferGeneration:], badGeneration)
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteBufferOffset:], badOffset)
	binary.LittleEndian.PutUint32(completion[abi.EventPayloadCompleteWrittenBytes:], badWritten)
	if err := writeEvent(input, abi.EventPayloadComplete, operation, completion[:], scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, abi.ErrorBatch); err != nil {
		return err
	}
	if !ledger.Release(state.handle) || ledger.Release(state.handle) {
		return fmt.Errorf("invalid completion cleanup did not release the incomplete buffer exactly once")
	}
	return nil
}

func rejectContinuationFlags(input io.Writer, output io.Reader, header uint32, state *fragmentState,
	ledger *buffer.Ledger, flags uint8, chunk string) error {
	raw, err := fragmentFrame(7, flags, nil, chunk)
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], scenario{}); err != nil {
		return err
	}
	if err := readSignal(output, abi.ActionAbortStream); err != nil {
		return err
	}
	if err := closePeerFor(input, output, slot, generation, abi.CloseCanceled, abi.CloseProtocol); err != nil {
		return err
	}
	if !ledger.Release(state.handle) || ledger.Release(state.handle) {
		return fmt.Errorf("protocol-aborted incomplete buffer was not released exactly once")
	}
	return nil
}

func expireOutstandingRead(input io.Writer, output io.Reader, header uint32) error {
	state := &fragmentState{lengths: []uint32{3, 2}}
	raw, err := fragmentFrame(7, wire.First, state.lengths, "ab")
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, header, raw[:12], scenario{}); err != nil {
		return err
	}
	prefix, err := readRequest(output, abi.ActionReadDataMetadata, 4)
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, prefix, raw[12:16], scenario{}); err != nil {
		return err
	}
	table, err := readRequest(output, abi.ActionReadDataMetadata, 8)
	if err != nil {
		return err
	}
	if err := writeEvent(input, abi.EventMetadataRead, table, raw[16:24], scenario{}); err != nil {
		return err
	}
	if err := expectStatus(output, 2); err != nil {
		return err
	}
	state.timer, state.deadline, err = readAssemblyDeadlineAction(output, 7, false)
	if err != nil {
		return err
	}
	operation, capacity, offset, wanted, bufferSlot, bufferGeneration, err := readPayloadAction(output, 7)
	if err != nil {
		return err
	}
	if capacity != 5 || offset != 0 || wanted != 2 || bufferSlot != ^uint32(0) || bufferGeneration != 0 {
		return fmt.Errorf("outstanding FIRST read had unexpected allocation request")
	}
	var ledger buffer.Ledger
	state.handle, err = adoptBuffer(&ledger, capacity)
	if err != nil {
		return err
	}
	state.capacity = capacity
	if err := writeFragmentBytes(&ledger, state.handle, 0, "ab"); err != nil {
		return err
	}
	if err := writeAssemblyExpiry(input, output, state.timer, 7, state.deadline); err != nil {
		return err
	}
	if err := completePayloadFragment(input, operation, state, wanted); err != nil {
		return err
	}
	if err := expectStatus(output, 0); err != nil {
		return err
	}
	if !ledger.Release(state.handle) || ledger.Release(state.handle) {
		return fmt.Errorf("timed-out incomplete buffer was not released exactly once after I/O settled")
	}
	if err := closePeerFor(input, output, slot, generation, abi.CloseCanceled, abi.CloseTimeout); err != nil {
		return err
	}
	return staleAssemblyExpiry(input, output, state.timer, 7, state.deadline+10)
}

func writeAssemblyExpiry(input io.Writer, output io.Reader, token, channel uint32, deadline uint64) error {
	var record [abi.RecordSize]byte
	binary.LittleEndian.PutUint32(record[abi.RecordKind:], abi.EventAssemblyExpired)
	binary.LittleEndian.PutUint32(record[abi.RecordOperationID:], token)
	binary.LittleEndian.PutUint32(record[abi.RecordConnectionSlot:], slot)
	binary.LittleEndian.PutUint32(record[abi.RecordGeneration:], generation)
	binary.LittleEndian.PutUint32(record[abi.RecordLocalChannelID:], channel)
	if err := writeBatch(input, deadline, record[:], nil); err != nil {
		return err
	}
	if err := readSignal(output, abi.ActionAbortStream); err != nil {
		return err
	}
	return nil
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
	return readPeerClosedFor(output, peerSlot, peerGeneration, expected)
}

func readPeerClosedFor(output io.Reader, peerSlot, peerGeneration, expected uint32) error {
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
	return readDeliveryAction(output, handle, wanted, channel, lengths)
}

func readDeliveryAction(output io.Reader, handle buffer.Handle, wanted, channel uint32, lengths []uint32) (uint32, error) {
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

func releaseBuffer(output io.Reader, ledger *buffer.Ledger, expected buffer.Handle, closed bool,
	pendingHeader uint32) (uint32, error) {
	if !closed && pendingHeader == 0 {
		return 0, fmt.Errorf("buffer release has no outstanding header operation")
	}
	if err := expectStatus(output, 1); err != nil {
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
		return pendingHeader, nil
	}
	return 0, nil
}

func releaseBufferCredit(output io.Reader, input io.Writer, ledger *buffer.Ledger, expected buffer.Handle,
	mode string, channel, payloadBytes, pendingHeader uint32, trace *replayTrace) (uint32, error) {
	if pendingHeader == 0 {
		return 0, fmt.Errorf("CREDIT release has no outstanding header operation")
	}
	if err := expectStatus(output, 2); err != nil {
		return 0, err
	}
	var record [abi.RecordSize]byte
	if _, err := io.ReadFull(output, record[:]); err != nil {
		return 0, err
	}
	if binary.LittleEndian.Uint32(record[abi.RecordKind:]) != abi.ActionReleaseBuffer ||
		binary.LittleEndian.Uint32(record[abi.RecordMetadataBytes:]) != abi.ActionReleaseBufferSize {
		return 0, fmt.Errorf("unexpected CREDIT release action: %x", record)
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
		return 0, fmt.Errorf("CREDIT release refers to the wrong buffer generation")
	}

	expectedWire, err := creditWire(channel, payloadBytes)
	if err != nil {
		return 0, err
	}
	operation, actualWire, err := readWriteFor(output, expectedWire, slot, generation)
	if err != nil {
		return 0, err
	}
	if trace != nil {
		trace.Credit = append([]byte(nil), actualWire...)
	}
	frame, err := wire.ReadFrame(bytes.NewReader(actualWire))
	if err != nil || frame.Type != wire.Credit || frame.Flags != 0 || frame.Channel != channel ||
		binary.BigEndian.Uint32(frame.Body) != payloadBytes || binary.BigEndian.Uint32(frame.Body[4:]) != 1 {
		return 0, fmt.Errorf("decoded CREDIT frame did not preserve receiver ID and exact deltas: %v", err)
	}
	header := pendingHeader
	if mode == "close-inflight" {
		if err := closePeer(input, output); err != nil {
			return 0, err
		}
		return header, nil
	}
	if mode == "ordered-batch" {
		nextFrame, err := creditFollowupData(channel)
		if err != nil {
			return 0, err
		}
		writeRecord := eventRecord(abi.EventWriteComplete, operation, slot, generation, 4, scenario{})
		binary.LittleEndian.PutUint32(writeRecord[abi.RecordMetadataOffset:], 0)
		readRecord := eventRecord(abi.EventMetadataRead, header, slot, generation, 12, scenario{})
		binary.LittleEndian.PutUint32(readRecord[abi.RecordMetadataOffset:], 4)
		metadata := binary.LittleEndian.AppendUint32(nil, uint32(len(expectedWire)))
		metadata = append(metadata, nextFrame[:12]...)
		if err := writeBatch(input, 0, append(writeRecord[:], readRecord[:]...), metadata); err != nil {
			return 0, err
		}
		if err := expectStatus(output, 1); err != nil {
			return 0, err
		}
		if _, err := request(output, abi.ActionReadDataMetadata, 4); err != nil {
			return 0, err
		}
		if err := closePeer(input, output); err != nil {
			return 0, err
		}
		return header, nil
	}
	if mode == "header-before-credit" {
		nextFrame, err := creditFollowupData(channel)
		if err != nil {
			return 0, err
		}
		if err := writeEvent(input, abi.EventMetadataRead, header, nextFrame[:12], scenario{}); err != nil {
			return 0, err
		}
		if err := expectStatus(output, 1); err != nil {
			return 0, err
		}
		prefix, err := request(output, abi.ActionReadDataMetadata, 4)
		if err != nil {
			return 0, err
		}
		if err := writeEvent(input, abi.EventMetadataRead, prefix, nextFrame[12:16], scenario{}); err != nil {
			return 0, err
		}
		if err := expectStatus(output, 1); err != nil {
			return 0, err
		}
		table, err := request(output, abi.ActionReadDataMetadata, 4)
		if err != nil {
			return 0, err
		}
		if err := writeEvent(input, abi.EventMetadataRead, table, nextFrame[16:20], scenario{}); err != nil {
			return 0, err
		}
		if err := readSignal(output, abi.ActionAbortStream); err != nil {
			return 0, err
		}
		if err := closePeerFor(input, output, slot, generation, abi.CloseCanceled, abi.CloseProtocol); err != nil {
			return 0, err
		}
		return header, nil
	}
	if mode == "partial" {
		const partial = 5
		if err := completeWrite(input, operation, partial); err != nil {
			return 0, err
		}
		if err := expectStatus(output, 1); err != nil {
			return 0, err
		}
		resumed, suffix, err := readWriteFor(output, expectedWire[partial:], slot, generation)
		if err != nil || resumed == operation || !bytes.Equal(suffix, expectedWire[partial:]) {
			return 0, fmt.Errorf("partial CREDIT did not resume its exact suffix: %v", err)
		}
		if err := completeWrite(input, resumed, uint32(len(expectedWire)-partial)); err != nil {
			return 0, err
		}
		if err := expectStatus(output, 0); err != nil {
			return 0, err
		}
	} else if mode != "close-inflight" {
		if err := completeWrite(input, operation, uint32(len(expectedWire))); err != nil {
			return 0, err
		}
		if err := expectStatus(output, 0); err != nil {
			return 0, err
		}
	}
	return header, nil
}

func creditFollowupData(channel uint32) ([]byte, error) {
	body := []byte{0, 1, 0, 0, 0, 0, 0, 2, 'o', 'k'}
	return (wire.Frame{Type: wire.Data, Flags: wire.First | wire.Last, Channel: channel, Body: body}).AppendTo(nil)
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
