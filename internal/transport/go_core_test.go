package transport

import (
	"encoding/binary"
	"testing"

	"github.com/plectohq/plecto/internal/abi"
)

func TestNestedCoreStepLeavesQueuedReadsForOuterOwner(t *testing.T) {
	host := &coreHost{
		stepDepth:    2,
		pendingReads: []abiAction{{kind: abi.ActionReadHeader, op: 9}},
	}
	if err := host.drainQueuedReads(); err != nil {
		t.Fatalf("nested step drained a read: %v", err)
	}
	if len(host.pendingReads) != 1 || host.pendingReads[0].op != 9 {
		t.Fatal("nested step removed the outer pending read")
	}
}

func TestSendResultsStayCorrelatedAcrossQueuedOperations(t *testing.T) {
	host := &coreHost{results: make(map[uint32]uint32)}
	firstMeta := make([]byte, abi.ActionSendResultSize)
	binary.LittleEndian.PutUint32(firstMeta[abi.ActionSendResultResult:], 1)
	secondMeta := make([]byte, abi.ActionSendResultSize)
	binary.LittleEndian.PutUint32(secondMeta[abi.ActionSendResultResult:], 0)
	if err := host.readAction(abiAction{kind: abi.ActionSendResult, op: 701, meta: firstMeta}); err != nil {
		t.Fatalf("record operation 701 result: %v", err)
	}
	if err := host.readAction(abiAction{kind: abi.ActionSendResult, op: 702, meta: secondMeta}); err != nil {
		t.Fatalf("record operation 702 result: %v", err)
	}

	first, ok := host.takeSendResult(701)
	if !ok || first != 1 {
		t.Fatalf("operation 701 result = (%d, %v), want (1, true)", first, ok)
	}
	second, ok := host.takeSendResult(702)
	if !ok || second != 0 {
		t.Fatalf("operation 702 result = (%d, %v), want (0, true)", second, ok)
	}
	if len(host.results) != 0 {
		t.Fatalf("retained %d send results after both were consumed", len(host.results))
	}
}

func TestOwnerQueueDrainsSendsBeforeNextBlockingRead(t *testing.T) {
	sends := []sendIntent{{generation: 1}}
	reads := []abiAction{{op: 11}, {op: 12}}
	var order []string
	settleClose := func() (bool, error) { return false, nil }
	send := func(intent sendIntent) error {
		order = append(order, "send/write-settled")
		return nil
	}
	read := func(action abiAction) error {
		if action.op == 11 {
			order = append(order, "read-1")
			sends = append(sends, sendIntent{generation: 2})
			return nil
		}
		order = append(order, "read-2")
		return nil
	}

	if err := drainOwnerQueue(&sends, &reads, settleClose, send, read); err != nil {
		t.Fatalf("drain owner queue: %v", err)
	}
	want := []string{"send/write-settled", "read-1", "send/write-settled", "read-2"}
	if len(order) != len(want) {
		t.Fatalf("owner queue order has %d entries, want %d: %v", len(order), len(want), order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("owner queue order at %d = %q, want %q", i, order[i], want[i])
		}
	}
}

func TestOwnerQueueSettlesCloseBeforeQueuedSend(t *testing.T) {
	var sends []sendIntent
	reads := []abiAction{{op: 11}, {op: 12}}
	var order []string
	closeRequested := false
	settleClose := func() (bool, error) {
		if !closeRequested {
			return false, nil
		}
		order = append(order, "close-settled")
		return true, nil
	}
	send := func(sendIntent) error {
		order = append(order, "send")
		return nil
	}
	read := func(action abiAction) error {
		if action.op == 11 {
			order = append(order, "read-1")
			closeRequested = true
			sends = append(sends, sendIntent{generation: 2})
		}
		return nil
	}

	if err := drainOwnerQueue(&sends, &reads, settleClose, send, read); err != nil {
		t.Fatalf("drain owner queue: %v", err)
	}
	want := []string{"read-1", "close-settled"}
	if len(order) != len(want) {
		t.Fatalf("owner queue order has %d entries, want %d: %v", len(order), len(want), order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("owner queue order at %d = %q, want %q", i, order[i], want[i])
		}
	}
	if len(sends) != 1 || sends[0].generation != 2 {
		t.Fatalf("close did not preserve the unsent queued operation: %v", sends)
	}
}
