package core

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/plectohq/plecto/internal/abi"
	"github.com/plectohq/plecto/internal/wire"
)

// These tests drive the generated core through Xinit and Xstep only, as a host would. Each fuzz input picks a
// configuration and a stream of event batches. Every step must keep the ABI's promises about its return value, its
// action records and the memory the host owns between regions. Two fresh modules receive the same batches, and
// their agreement checks determinism only: it says nothing about whether the answers are right.

var le = binary.LittleEndian

type rawEvent struct {
	kind, op, slot, gen, channel uint32
	meta                         []byte
}

type action struct {
	kind, op uint32
	meta     []byte
}

var (
	schemaOnce  sync.Once
	schemaLegal map[uint32][]string // each event kind's legal record fields, from the ABI schema
	schemaErr   error
)

func legalFields(t testing.TB) map[uint32][]string {
	t.Helper()
	schemaOnce.Do(func() {
		raw, err := os.ReadFile("../../abi/revision1.json")
		if err != nil {
			schemaErr = err
			return
		}
		var schema struct {
			Events []struct {
				ID     uint32   `json:"id"`
				Fields []string `json:"record_fields"`
			} `json:"events"`
		}
		if schemaErr = json.Unmarshal(raw, &schema); schemaErr != nil {
			return
		}
		schemaLegal = map[uint32][]string{}
		for _, e := range schema.Events {
			schemaLegal[e.ID] = e.Fields
		}
	})
	if schemaErr != nil {
		t.Fatal(schemaErr)
	}
	return schemaLegal
}

type channelConfig struct {
	id, windowBytes, windowMessages, messageBytes uint32
	name                                          string
}

// configs are valid local configurations: one channel, two channels, and one with a window of a single tiny message.
var configs = [][]channelConfig{
	{{3, 1024, 4, 512, "control"}},
	{{3, 1024, 4, 512, "control"}, {9, 1024, 4, 512, "preview"}},
	{{3, 16, 1, 8, "control"}},
}

// harness is one module with the checks every step must pass.
type harness struct {
	t     testing.TB
	m     *Module
	legal map[uint32][]string
	sp    int32
	size  int
	guard [][2]int // bytes the core has no business writing: the gaps between ABI regions
	ops   map[uint32][]uint32
}

func newHarness(t testing.TB, cfg []channelConfig) *harness {
	t.Helper()
	m := New()
	size := abi.ConfigSize
	for _, c := range cfg {
		size += abi.ConfigDeclarationSize + len(c.name)
	}
	config := make([]byte, size)
	le.PutUint32(config[abi.ConfigConnectionSlots:], 2)
	le.PutUint32(config[abi.ConfigDeclarationCount:], uint32(len(cfg)))
	le.PutUint32(config[abi.ConfigNegotiationTimeoutMicros:], 5_000_000)
	le.PutUint64(config[abi.ConfigReceivePayloadLow:], 1<<20)
	le.PutUint64(config[abi.ConfigReceiveSlotsLow:], 8)
	le.PutUint64(config[abi.ConfigReceiveMetadataLow:], 4096)
	le.PutUint64(config[abi.ConfigAssemblyTimeoutMicrosLow:], 5_000_000)
	next := abi.ConfigSize
	for _, c := range cfg {
		d := config[next:]
		le.PutUint32(d[abi.ConfigDeclarationChannel:], c.id)
		le.PutUint32(d[abi.ConfigDeclarationWindowBytes:], c.windowBytes)
		le.PutUint32(d[abi.ConfigDeclarationWindowMessages:], c.windowMessages)
		le.PutUint32(d[abi.ConfigDeclarationMessageBytes:], c.messageBytes)
		le.PutUint32(d[abi.ConfigDeclarationNameBytes:], uint32(len(c.name)))
		copy(d[abi.ConfigDeclarationSize:], c.name)
		next += abi.ConfigDeclarationSize + len(c.name)
	}
	mem := *m.Xmemory().Slice()
	copy(mem[m.Xregion(abi.RegionConfig):], config)
	if status := m.Xinit(int32(len(config))); status != 0 {
		t.Fatalf("Xinit rejected a valid configuration: %d", status)
	}
	h := &harness{t: t, m: m, legal: legalFields(t), sp: m.___stack_pointer, size: len(mem), ops: map[uint32][]uint32{}}
	h.guard = append(h.guard, [2]int{int(m.Xregion(abi.RegionConfig)) - 16, int(m.Xregion(abi.RegionConfig))})
	for id := int32(abi.RegionConfig); id < abi.RegionOutputMetadata; id++ {
		h.guard = append(h.guard, [2]int{int(m.Xregion(id) + m.Xcapacity(id)), int(m.Xregion(id + 1))})
	}
	return h
}

// step submits one batch and returns the core's result and actions. It fails the test on any broken promise.
func (h *harness) step(now uint64, events []rawEvent) (int32, []action) {
	h.t.Helper()
	m := h.m
	mem := *m.Xmemory().Slice()
	var meta []byte
	for i, ev := range events {
		rec := mem[int(m.Xregion(abi.RegionEvents))+i*abi.RecordSize:][:abi.RecordSize]
		clear(rec)
		le.PutUint32(rec[abi.RecordKind:], ev.kind)
		for _, name := range h.legal[ev.kind] {
			switch name {
			case "operation_id":
				le.PutUint32(rec[abi.RecordOperationID:], ev.op)
			case "connection_slot":
				le.PutUint32(rec[abi.RecordConnectionSlot:], ev.slot)
			case "generation":
				le.PutUint32(rec[abi.RecordGeneration:], ev.gen)
			case "local_channel_id":
				le.PutUint32(rec[abi.RecordLocalChannelID:], ev.channel)
			case "metadata_offset":
				le.PutUint32(rec[abi.RecordMetadataOffset:], uint32(len(meta)))
			case "metadata_bytes":
				le.PutUint32(rec[abi.RecordMetadataBytes:], uint32(len(ev.meta)))
			}
		}
		meta = append(meta, ev.meta...)
	}
	copy(mem[m.Xregion(abi.RegionInputMetadata):], meta)
	var before [][]byte
	for _, g := range h.guard {
		before = append(before, bytes.Clone(mem[g[0]:g[1]]))
	}
	// A step that never returns would hang the fuzzer silently; crashing the process saves the input that did it.
	watchdog := time.AfterFunc(10*time.Second, func() { panic("Xstep did not return within 10 s") })
	code := m.Xstep(int32(len(events)), int32(len(meta)), int32(uint32(now)), int32(uint32(now>>32)))
	watchdog.Stop()
	mem = *m.Xmemory().Slice()
	if len(mem) != h.size || m.___stack_pointer != h.sp {
		h.t.Fatalf("after step: memory %d bytes and stack pointer %d, want %d and %d", len(mem), m.___stack_pointer, h.size, h.sp)
	}
	for i, g := range h.guard {
		if !bytes.Equal(before[i], mem[g[0]:g[1]]) {
			h.t.Fatalf("the core wrote the unowned bytes [%d,%d) between ABI regions", g[0], g[1])
		}
	}
	if code < 0 {
		if code != abi.ErrorState && code != abi.ErrorConfig && code != abi.ErrorBatch {
			h.t.Fatalf("Xstep returned %d, not an ABI error", code)
		}
		return code, nil
	}
	if int(code) > len(events)*abi.ActionsPerEvent {
		h.t.Fatalf("%d actions for %d events, at most %d each", code, len(events), abi.ActionsPerEvent)
	}
	var out []action
	for i := 0; i < int(code); i++ {
		r := mem[int(m.Xregion(abi.RegionActions))+i*abi.RecordSize:][:abi.RecordSize]
		a := action{kind: le.Uint32(r[abi.RecordKind:]), op: le.Uint32(r[abi.RecordOperationID:])}
		off, n := le.Uint32(r[abi.RecordMetadataOffset:]), le.Uint32(r[abi.RecordMetadataBytes:])
		if a.kind < 1 || a.kind > abi.ActionSendLocalDone || off > abi.CapacityOutputMetadata || n > abi.CapacityOutputMetadata-off {
			h.t.Fatalf("action %d is invalid: kind %d (want 1 to %d), metadata [%d+%d] (output region is %d bytes)",
				i, a.kind, abi.ActionSendLocalDone, off, n, abi.CapacityOutputMetadata)
		}
		a.meta = bytes.Clone(mem[int(m.Xregion(abi.RegionOutputMetadata))+int(off):][:n])
		out = append(out, a)
	}
	return code, out
}

// completes lists the event kinds that can finish an operation an action started.
var completes = map[uint32]uint32{abi.ActionReadHeader: abi.EventMetadataRead, abi.ActionReadHello: abi.EventMetadataRead,
	abi.ActionReadDeclaration: abi.EventMetadataRead, abi.ActionReadDataMetadata: abi.EventMetadataRead,
	abi.ActionWriteFrame: abi.EventWriteComplete, abi.ActionWriteDataFrame: abi.EventWriteComplete,
	abi.ActionReadPayload: abi.EventPayloadComplete}

func (h *harness) remember(actions []action) {
	for _, a := range actions {
		if kind, ok := completes[a.kind]; ok {
			h.ops[kind] = append(h.ops[kind], a.op)
		}
	}
}

// decode reads one event: kind, operation choice, slot, generation, channel, metadata length, metadata.
func (h *harness) decode(c *cursor, metaLeft *int) rawEvent {
	ev := rawEvent{kind: uint32(c.next() % 12)}
	sel := c.next()
	if ops := h.ops[ev.kind]; len(ops) > 0 && sel < 200 {
		ev.op = ops[int(sel)%len(ops)]
	} else {
		ev.op = uint32(sel)
	}
	ev.slot, ev.gen, ev.channel = uint32(c.next()%3), uint32(c.next()%4), []uint32{3, 9, 5, 0}[c.next()%4]
	if n := int(c.next() % 48); n <= *metaLeft {
		ev.meta, *metaLeft = c.take(n), *metaLeft-n
	}
	return ev
}

type cursor struct{ b []byte }

func (c *cursor) next() byte {
	if len(c.b) == 0 {
		return 0
	}
	v := c.b[0]
	c.b = c.b[1:]
	return v
}

func (c *cursor) take(n int) []byte {
	got := make([]byte, n)
	copy(got, c.b)
	c.b = c.b[min(n, len(c.b)):]
	return got
}

// run feeds one input to two fresh modules in lockstep and requires identical results.
func run(t testing.TB, data []byte) {
	t.Helper()
	if len(data) > 4096 {
		t.Skip("input over 4 KiB")
	}
	c := &cursor{data}
	cfg := configs[int(c.next())%len(configs)]
	a, b := newHarness(t, cfg), newHarness(t, cfg)
	now := uint64(0)
	for batch := 0; batch < 64 && len(c.b) > 0; batch++ {
		metaLeft := abi.CapacityInputMetadata
		var events []rawEvent
		for n := 1 + int(c.next())%abi.BatchSlots; n > 0; n-- {
			events = append(events, a.decode(c, &metaLeft))
		}
		now += 1 + uint64(c.next())*50_000
		codeA, actsA := a.step(now, events)
		codeB, actsB := b.step(now, events)
		if codeA != codeB || !slices.EqualFunc(actsA, actsB, func(x, y action) bool {
			return x.kind == y.kind && x.op == y.op && bytes.Equal(x.meta, y.meta)
		}) {
			t.Fatalf("batch %d: two fresh modules disagree on the same input: %d actions and %d actions, codes %d and %d",
				batch, len(actsA), len(actsB), codeA, codeB)
		}
		if codeA < 0 {
			return // a negative result ends the instance
		}
		a.remember(actsA)
	}
}

// The first real case: ATTACH, then the HELLO header and body, against the real core with every check active.
func TestAttachAndHello(t *testing.T) {
	h := newHarness(t, configs[0])
	hello, err := wire.HelloFrame().AppendTo(nil)
	if err != nil {
		t.Fatal(err)
	}
	wanted := func(a action) uint32 { return le.Uint32(a.meta) }
	code, acts := h.step(1, []rawEvent{{kind: abi.EventAttach, slot: 0, gen: 1}})
	if code != 3 || acts[0].kind != abi.ActionReadHeader || wanted(acts[0]) != 12 || acts[1].kind != abi.ActionWriteFrame ||
		acts[2].kind != abi.ActionNegotiationDeadline || le.Uint32(acts[2].meta) != 1+5_000_000 {
		t.Fatalf("attach: %d actions %+v, want a 12-byte header read, the local HELLO write and a deadline 5 s after the clock", code, acts)
	}
	code, acts = h.step(2, []rawEvent{{kind: abi.EventMetadataRead, op: acts[0].op, slot: 0, gen: 1, meta: hello[:12]}})
	if code != 1 || acts[0].kind != abi.ActionReadHello || wanted(acts[0]) != 8 {
		t.Fatalf("HELLO header: %d actions %+v, want an 8-byte body read", code, acts)
	}
	code, acts = h.step(3, []rawEvent{{kind: abi.EventMetadataRead, op: acts[0].op, slot: 0, gen: 1, meta: hello[12:]}})
	if code != 1 || acts[0].kind != abi.ActionReadHeader || wanted(acts[0]) != 12 {
		t.Fatalf("HELLO body: %d actions %+v, want the next 12-byte header read", code, acts)
	}
	if code, _ = h.step(4, []rawEvent{{kind: 11}}); code != abi.ErrorBatch {
		t.Fatalf("an unknown event kind returned %d, want the batch error %d", code, abi.ErrorBatch)
	}
}

// ev and seed build fuzz inputs: a configuration byte, then per batch an event count, the events and a clock step.
type ev struct {
	kind, sel, slot, gen, channel byte
	meta                          []byte
}

func seed(cfg byte, batches ...[]ev) []byte {
	out := []byte{cfg}
	for _, events := range batches {
		out = append(out, byte(len(events)-1))
		for _, e := range events {
			out = append(out, e.kind, e.sel, e.slot, e.gen, e.channel, byte(len(e.meta)))
			out = append(out, e.meta...)
		}
		out = append(out, 0)
	}
	return out
}

func FuzzCoreEvents(f *testing.F) {
	hello, _ := wire.HelloFrame().AppendTo(nil)
	attach := ev{kind: abi.EventAttach, gen: 1}
	// The seeds reach ATTACH, the HELLO exchange, close, a timer and a submit_send event. None carries a valid DECLARE,
	// READY or DATA, so those paths are reached only by mutation.
	f.Add(seed(0, []ev{attach}))
	// The first real case, as the replay does it: ATTACH, then the HELLO header and body the core asked to read.
	f.Add(seed(0, []ev{attach}, []ev{{kind: abi.EventMetadataRead, gen: 1, meta: hello[:12]}},
		[]ev{{kind: abi.EventMetadataRead, gen: 1, meta: hello[12:]}}))
	f.Add(seed(0, []ev{attach}, []ev{{kind: abi.EventTransportClosed, gen: 1, meta: []byte{0, 0, 0, 0}}}))
	f.Add(seed(1, []ev{attach}, []ev{{kind: abi.EventNegotiationExpired, gen: 1}}))
	f.Add(seed(2, []ev{attach}, []ev{{kind: abi.EventSubmitSend, gen: 1, channel: 0}}))
	f.Fuzz(func(t *testing.T, data []byte) { run(t, data) })
}
