package transport

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/plectohq/plecto/internal/abi"
)

type peerReady struct {
	Host string `json:"host"`
	Port int    `json:"port"`
}

type peerResult struct {
	Deliveries []struct {
		Channel uint32   `json:"channel"`
		Parts   []string `json:"parts"`
	} `json:"deliveries"`
	Credits         []string `json:"credits"`
	ReceivedCredits []string `json:"receivedCredits"`
	Releases        int      `json:"releases"`
	Allocations     []struct {
		Slot       uint32 `json:"slot"`
		Generation uint32 `json:"generation"`
		Capacity   uint32 `json:"capacity"`
	} `json:"allocations"`
	ReleaseHandles []struct {
		Slot       uint32 `json:"slot"`
		Generation uint32 `json:"generation"`
	} `json:"releaseHandles"`
	DataFrames            []string         `json:"dataFrames"`
	SentDataFrames        []string         `json:"sentDataFrames"`
	DataWireOperations    []uint32         `json:"dataWireOperations"`
	EarlyCreditOperations []uint32         `json:"earlyCreditOperations"`
	SendAccepted          bool             `json:"sendAccepted"`
	SendLocalDone         []sendCompletion `json:"sendLocalDone"`
	SendLifecycle         []string         `json:"sendLifecycle"`
	WriteLifecycle        []string         `json:"writeLifecycle"`
	SendReleaseHandles    []struct {
		Slot       uint32 `json:"slot"`
		Generation uint32 `json:"generation"`
	} `json:"sendReleaseHandles"`
	LiveBuffers int `json:"liveBuffers"`
}

type sendCompletion struct {
	Operation uint32 `json:"operation"`
	Result    uint32 `json:"result"`
}

type lockedLog struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *lockedLog) Write(p []byte) (int, error) {
	original := len(p)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.text.Len() >= 16*1024 {
		return original, nil
	}
	if remaining := 16*1024 - l.text.Len(); len(p) > remaining {
		p = p[:remaining]
	}
	_, _ = l.text.Write(p)
	return original, nil
}

func (l *lockedLog) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.text.String() }

func TestGeneratedGoNodeLoopback(t *testing.T) {
	for _, test := range []struct {
		name        string
		nodeDialsGo bool
		fragmented  bool
	}{
		{name: "Go dials Node"},
		{name: "Node dials Go", nodeDialsGo: true},
		{name: "fragmented multipart in both directions", fragmented: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			runGeneratedGoNodeLoopback(t, test.nodeDialsGo, test.fragmented)
		})
	}
}

func TestGeneratedGoNodePeerLossReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	wasm := filepath.Join("..", "coregen", "core.wasm")

	firstPeer, firstReady := startNodeListener(t, ctx, wasm, "--fragmented", "--abort-first")
	firstConn := dialNodeListener(t, firstReady)
	if err := firstConn.SetDeadline(time.Now().Add(8 * time.Second)); err != nil {
		t.Fatal(err)
	}
	firstHost, err := newCoreHost(firstConn, 20_000, 8)
	if err != nil {
		t.Fatal(err)
	}
	firstHost.fragmented = true
	firstHost.keepConnectionOpen = true
	if err := firstHost.start(); err != nil {
		t.Fatalf("first Go core connection: %v; Go trace=%q; Node stderr=%s",
			err, firstHost.trace, firstPeer.stderr.String())
	}
	firstResult := readNodeResult(t, firstPeer, 128*1024)
	if !firstHost.peerClosed || firstHost.incompleteRead == nil ||
		firstHost.incompleteRead.bytesRead == 0 ||
		firstHost.incompleteRead.bytesRead+1 != firstHost.incompleteRead.wanted {
		t.Fatalf("FIRST payload did not end partway through its read: closed=%v read=%+v",
			firstHost.peerClosed, firstHost.incompleteRead)
	}
	oldRead := firstHost.incompleteRead
	oldBuffer := bufferKey(oldRead.slot, oldRead.generation)
	if len(firstHost.receiveAllocations) != 1 || firstHost.receiveAllocations[0] != oldBuffer ||
		len(firstHost.receiveCanceled) != 1 || firstHost.receiveCanceled[0] != oldBuffer ||
		len(firstHost.receiveBuffers) != 0 || len(firstHost.buffers) != 0 {
		t.Fatalf("truncated FIRST buffer was not retired once: allocated=%v canceled=%v receiveLive=%d sendLive=%d",
			firstHost.receiveAllocations, firstHost.receiveCanceled, len(firstHost.receiveBuffers), len(firstHost.buffers))
	}
	if len(firstResult.Deliveries) != 1 || !equalStrings(firstResult.Deliveries[0].Parts, fragmentedParts()) ||
		firstResult.LiveBuffers != 0 || !firstResult.SendAccepted ||
		!equalSendCompletions(firstResult.SendLocalDone, []sendCompletion{{Operation: 901, Result: 2}}) ||
		!equalStrings(firstResult.SendLifecycle, []string{"local_done", "release"}) ||
		len(firstResult.SendReleaseHandles) != 1 || len(firstResult.SentDataFrames) != 1 ||
		countString(firstResult.WriteLifecycle, "wire_truncated") != 1 ||
		firstHost.credits != 1 || firstHost.localDone != 1 || firstHost.releases != 1 {
		t.Fatalf("Node did not settle the interrupted send: deliveries=%d live=%d accepted=%v done=%v lifecycle=%v writes=%v",
			len(firstResult.Deliveries), firstResult.LiveBuffers, firstResult.SendAccepted,
			firstResult.SendLocalDone, firstResult.SendLifecycle, firstResult.WriteLifecycle)
	}
	incompleteFrame, err := base64.StdEncoding.DecodeString(firstResult.SentDataFrames[0])
	if err != nil || len(incompleteFrame) < 12 || incompleteFrame[3]&1 == 0 || incompleteFrame[3]&2 != 0 ||
		int(binary.BigEndian.Uint32(incompleteFrame[8:12])) != len(incompleteFrame)-12 {
		t.Fatalf("Node did not close during an incomplete FIRST message: err=%v", err)
	}

	secondPeer, secondReady := startNodeListener(t, ctx, wasm)
	secondConn := dialNodeListener(t, secondReady)
	if err := secondConn.SetDeadline(time.Now().Add(8 * time.Second)); err != nil {
		t.Fatal(err)
	}
	secondHost := reconnectCoreHost(firstHost, secondConn, connGen+1, false)
	late := make([]byte, abi.EventPayloadCompleteSize)
	binary.LittleEndian.PutUint32(late[abi.EventPayloadCompleteBufferCapacityBytes:], oldRead.capacity)
	binary.LittleEndian.PutUint32(late[abi.EventPayloadCompleteBufferSlot:], oldRead.slot)
	binary.LittleEndian.PutUint32(late[abi.EventPayloadCompleteBufferGeneration:], oldRead.generation)
	binary.LittleEndian.PutUint32(late[abi.EventPayloadCompleteBufferOffset:], oldRead.offset)
	binary.LittleEndian.PutUint32(late[abi.EventPayloadCompleteWrittenBytes:], oldRead.wanted)
	secondHost.staleBeforeRead = &abiEvent{kind: abi.EventPayloadComplete, op: oldRead.operation, gen: connGen, meta: late}
	if err := secondHost.start(); err != nil {
		t.Fatalf("replacement Go core connection: %v; Go trace=%q; Node stderr=%s",
			err, secondHost.trace, secondPeer.stderr.String())
	}
	secondResult := readNodeResult(t, secondPeer, 16*1024)
	if !secondHost.staleIgnored || secondHost.staleBeforeRead != nil || secondHost.generation != connGen+1 {
		t.Fatalf("stale completion was not isolated from the replacement: ignored=%v pending=%v generation=%d",
			secondHost.staleIgnored, secondHost.staleBeforeRead != nil, secondHost.generation)
	}
	if len(secondHost.receiveParts) != 1 || !equalStrings(secondHost.receiveParts[0], []string{"up", ""}) ||
		len(secondHost.receiveAllocations) != 1 || len(secondHost.receiveReleases) != 1 ||
		secondHost.receiveAllocations[0] != secondHost.receiveReleases[0] ||
		uint32(secondHost.receiveAllocations[0]>>32) != uint32(oldBuffer>>32) ||
		uint32(secondHost.receiveAllocations[0]) != uint32(oldBuffer)+1 {
		t.Fatalf("replacement delivery or buffer reuse mismatch: parts=%v allocated=%v released=%v",
			secondHost.receiveParts, secondHost.receiveAllocations, secondHost.receiveReleases)
	}
	if len(secondResult.Deliveries) != 2 || secondResult.LiveBuffers != 0 || len(secondHost.buffers) != 0 ||
		!equalSendCompletions(secondResult.SendLocalDone, []sendCompletion{{Operation: 901, Result: 1}}) ||
		len(secondHost.receiveBuffers) != 0 || secondHost.localDone != 2 || secondHost.releases != 3 {
		t.Fatalf("replacement connection did not complete cleanly: node deliveries=%d live=%d go done=%d releases=%d buffers=%d/%d",
			len(secondResult.Deliveries), secondResult.LiveBuffers, secondHost.localDone, secondHost.releases,
			len(secondHost.buffers), len(secondHost.receiveBuffers))
	}
}

type nodeListener struct {
	child  *exec.Cmd
	reader *bufio.Reader
	stderr *lockedLog
	waited bool
}

func startNodeListener(t *testing.T, ctx context.Context, wasm string, flags ...string) (*nodeListener, peerReady) {
	t.Helper()
	args := append([]string{"testdata/node_peer.mjs", wasm}, flags...)
	child := exec.CommandContext(ctx, "node", args...)
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := &lockedLog{}
	child.Stderr = stderr
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	peer := &nodeListener{child: child, reader: bufio.NewReader(stdout), stderr: stderr}
	t.Cleanup(func() {
		if peer.waited {
			return
		}
		_ = child.Process.Kill()
		_ = child.Wait()
	})
	line, err := readBoundedLine(peer.reader, 4096)
	if err != nil {
		t.Fatalf("Node child did not report its listener: %v; stderr=%s", err, stderr.String())
	}
	var ready peerReady
	if err := json.Unmarshal([]byte(line), &ready); err != nil {
		t.Fatalf("invalid Node listener record: %v", err)
	}
	if ready.Host != "127.0.0.1" || ready.Port < 1 || ready.Port > 65535 {
		t.Fatalf("Node listener is not bounded loopback: %#v", ready)
	}
	return peer, ready
}

func dialNodeListener(t *testing.T, ready peerReady) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(ready.Host, fmt.Sprint(ready.Port)), time.Second)
	if err != nil {
		t.Fatalf("dial Node loopback listener: %v", err)
	}
	if !conn.LocalAddr().(*net.TCPAddr).IP.IsLoopback() || !conn.RemoteAddr().(*net.TCPAddr).IP.IsLoopback() {
		_ = conn.Close()
		t.Fatal("loopback connection resolved to a non-loopback address")
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close loopback connection: %v", err)
		}
	})
	return conn
}

func readNodeResult(t *testing.T, peer *nodeListener, limit int) peerResult {
	t.Helper()
	line, err := readBoundedLine(peer.reader, limit)
	if err != nil {
		t.Fatalf("Node result record missing: %v; stderr=%s", err, peer.stderr.String())
	}
	if err := peer.child.Wait(); err != nil {
		peer.waited = true
		t.Fatalf("Node peer failed: %v; stderr=%s", err, peer.stderr.String())
	}
	peer.waited = true
	var result peerResult
	if err := json.Unmarshal([]byte(line), &result); err != nil {
		t.Fatalf("invalid Node result record: %v", err)
	}
	return result
}

func runGeneratedGoNodeLoopback(t *testing.T, nodeDialsGo, fragmented bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	wasm := filepath.Join("..", "coregen", "core.wasm")
	args := []string{"testdata/node_peer.mjs", wasm}
	var listener net.Listener
	if nodeDialsGo {
		var err error
		listener, err = net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen for Node loopback dial: %v", err)
		}
		defer func() {
			if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				t.Errorf("close Go loopback listener: %v", err)
			}
		}()
		args = append(args, "--connect", "127.0.0.1", fmt.Sprint(listener.Addr().(*net.TCPAddr).Port))
	}
	if fragmented {
		args = append(args, "--fragmented")
	}
	child := exec.CommandContext(ctx, "node", args...)
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr lockedLog
	child.Stderr = &stderr
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	defer func() {
		if !waited {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	}()
	reader := bufio.NewReader(stdout)
	var conn net.Conn
	if nodeDialsGo {
		tcpListener, ok := listener.(*net.TCPListener)
		if !ok {
			t.Fatal("Go listener is not TCP")
		}
		if err := tcpListener.SetDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatalf("set Go listener deadline: %v", err)
		}
		conn, err = listener.Accept()
		if err != nil {
			t.Fatalf("accept Node loopback dial: %v; stderr=%s", err, stderr.String())
		}
	} else {
		readyLine, err := readBoundedLine(reader, 4096)
		if err != nil {
			t.Fatalf("Node child did not report its listener: %v; stderr=%s", err, stderr.String())
		}
		var ready peerReady
		if err := json.Unmarshal([]byte(readyLine), &ready); err != nil {
			t.Fatalf("invalid Node ready record: %v", err)
		}
		if ready.Host != "127.0.0.1" || ready.Port < 1 || ready.Port > 65535 {
			t.Fatalf("Node listener is not bounded loopback: %#v", ready)
		}
		conn, err = net.DialTimeout("tcp", net.JoinHostPort(ready.Host, fmt.Sprint(ready.Port)), time.Second)
		if err != nil {
			t.Fatalf("dial Node loopback listener: %v", err)
		}
	}
	if !conn.LocalAddr().(*net.TCPAddr).IP.IsLoopback() || !conn.RemoteAddr().(*net.TCPAddr).IP.IsLoopback() {
		_ = conn.Close()
		t.Fatal("loopback connection resolved to a non-loopback address")
	}
	_ = conn.SetDeadline(time.Now().Add(8 * time.Second))
	defer func() {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close loopback connection: %v", err)
		}
	}()
	localBytes := uint32(1024)
	if fragmented {
		localBytes = 20_000
	}
	host, err := newCoreHost(conn, localBytes, 8)
	if err != nil {
		t.Fatal(err)
	}
	host.fragmented = fragmented
	host.keepConnectionOpen = fragmented
	if err := host.start(); err != nil {
		t.Fatalf("Go core loopback: %v; Go trace=%q; Node stderr=%s", err, host.trace, stderr.String())
	}
	resultLimit := 16 * 1024
	if fragmented {
		resultLimit = 64 * 1024
	}
	resultLine, err := readBoundedLine(reader, resultLimit)
	if err != nil {
		t.Fatalf("Node result record missing: %v; stderr=%s", err, stderr.String())
	}
	if err := child.Wait(); err != nil {
		waited = true
		t.Fatalf("Node peer failed: %v; stderr=%s", err, stderr.String())
	}
	waited = true
	var result peerResult
	if err := json.Unmarshal([]byte(resultLine), &result); err != nil {
		t.Fatalf("invalid Node result record: %v", err)
	}
	expectedTransfers := 2
	expectedNodeReleases := 3
	if fragmented {
		expectedTransfers = 1
		expectedNodeReleases = 2
	}
	if len(result.Deliveries) != expectedTransfers || result.Releases != expectedNodeReleases || result.LiveBuffers != 0 {
		t.Fatalf("Node delivery/release state mismatch: deliveries=%d releases=%d live=%d", len(result.Deliveries), result.Releases, result.LiveBuffers)
	}
	if len(result.Allocations) != expectedTransfers || len(result.ReleaseHandles) != expectedTransfers {
		t.Fatalf("Node allocation/release count mismatch: allocations=%d releases=%d", len(result.Allocations), len(result.ReleaseHandles))
	}
	for i := range result.Allocations {
		if result.Allocations[i].Generation == 0 ||
			result.ReleaseHandles[i].Slot != result.Allocations[i].Slot ||
			result.ReleaseHandles[i].Generation != result.Allocations[i].Generation ||
			(i > 0 && (result.Allocations[i].Slot != result.Allocations[i-1].Slot ||
				result.Allocations[i].Generation != result.Allocations[i-1].Generation+1)) {
			t.Fatalf("Node buffer allocation/release handles mismatch: allocations=%+v releases=%+v",
				result.Allocations, result.ReleaseHandles)
		}
	}
	if fragmented {
		if result.Deliveries[0].Channel != 3 || !equalStrings(result.Deliveries[0].Parts, fragmentedParts()) {
			t.Fatal("Node received unexpected fragmented multipart data")
		}
	} else if result.Deliveries[0].Channel != 3 || !equalStrings(result.Deliveries[0].Parts, []string{"hi", ""}) ||
		result.Deliveries[1].Channel != 3 || !equalStrings(result.Deliveries[1].Parts, []string{"hey"}) {
		t.Fatalf("Node received unexpected channel parts: %#v", result.Deliveries)
	}
	if host.credits != expectedTransfers || host.localDone != expectedTransfers ||
		host.releases != expectedTransfers+1 || len(host.buffers) != 0 {
		t.Fatalf("Go send settlement mismatch: credits=%d localDone=%d releases=%d live=%d",
			host.credits, host.localDone, host.releases, len(host.buffers))
	}
	expectedFrames := 2
	expectedCredits := 2
	expectedNodeFrames := 1
	if fragmented {
		expectedFrames = 2
		expectedCredits = 1
		expectedNodeFrames = 2
	}
	if len(host.frames) != expectedFrames || len(result.DataFrames) != expectedFrames ||
		len(result.Credits) != expectedCredits || len(result.SentDataFrames) != expectedNodeFrames {
		t.Fatalf("wire frame count mismatch: goDATA=%d nodeDATA=%d credits=%d nodeSent=%d",
			len(host.frames), len(result.DataFrames), len(result.Credits), len(result.SentDataFrames))
	}
	if fragmented {
		if err := checkFragmentedDataFrames(host.frames, 3, fragmentedParts()); err != nil {
			t.Fatalf("Go-to-Node DATA: %v", err)
		}
		observedFrames, err := decodeFrames(result.DataFrames)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkFragmentedDataFrames(observedFrames, 3, fragmentedParts()); err != nil {
			t.Fatalf("Node observed Go DATA: %v", err)
		}
		nodeFrames, err := decodeFrames(result.SentDataFrames)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkFragmentedDataFrames(nodeFrames, 7, fragmentedParts()); err != nil {
			t.Fatalf("Node-to-Go DATA: %v", err)
		}
	} else {
		for i, expected := range [][]string{{"hi", ""}, {"hey"}} {
			if err := checkDataFrame(host.frames[i], 3, expected); err != nil {
				t.Fatalf("Go DATA frame %d: %v", i, err)
			}
			nodeFrame, err := base64.StdEncoding.DecodeString(result.DataFrames[i])
			if err != nil {
				t.Fatal(err)
			}
			if err := checkDataFrame(nodeFrame, 3, expected); err != nil {
				t.Fatalf("Node observed DATA frame %d: %v", i, err)
			}
		}
	}
	for i, encoded := range result.Credits {
		frame, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			t.Fatal(err)
		}
		wantBytes := uint32(2)
		if fragmented {
			wantBytes = loopbackFragmentedPayloadBytes
		} else if i == 1 {
			wantBytes = 3
		}
		if len(frame) != 20 || frame[2] != 5 || frame[3] != 0 || binary.BigEndian.Uint32(frame[4:8]) != 3 ||
			binary.BigEndian.Uint32(frame[8:12]) != 8 || binary.BigEndian.Uint32(frame[12:16]) != wantBytes ||
			binary.BigEndian.Uint32(frame[16:20]) != 1 {
			t.Fatalf("Node CREDIT %d has unexpected wire fields", i)
		}
	}
	startCount := countString(result.WriteLifecycle, "send_started")
	wireCount := countString(result.WriteLifecycle, "wire_written")
	completeCount := countString(result.WriteLifecycle, "write_complete_submitted")
	creditCount := countString(result.WriteLifecycle, "credit_received")
	wireBeforeComplete := indexString(result.WriteLifecycle, "wire_written", false) <
		indexString(result.WriteLifecycle, "write_complete_submitted", false)
	completeBeforeCredit := indexString(result.WriteLifecycle, "write_complete_submitted", false) <
		indexString(result.WriteLifecycle, "credit_received", false)
	writeLifecycleOK := startCount == 1 && wireCount == 1 && completeCount == 1 && creditCount == 1 &&
		wireBeforeComplete && completeBeforeCredit && len(result.EarlyCreditOperations) == 0
	var earlyCreditMatchesFinal bool
	var finalWireBeforeCredit bool
	var creditBeforeFinalComplete bool
	if fragmented {
		earlyCreditMatchesFinal = len(result.DataWireOperations) == 2 &&
			len(result.EarlyCreditOperations) == 1 &&
			result.EarlyCreditOperations[0] == result.DataWireOperations[1]
		finalWireBeforeCredit = indexString(result.WriteLifecycle, "wire_written", true) <
			indexString(result.WriteLifecycle, "credit_received", false)
		creditBeforeFinalComplete = indexString(result.WriteLifecycle, "credit_received", false) <
			indexString(result.WriteLifecycle, "write_complete_submitted", true)
		writeLifecycleOK = startCount == 2 && wireCount == 2 && completeCount == 2 && creditCount == 1 &&
			finalWireBeforeCredit && creditBeforeFinalComplete && earlyCreditMatchesFinal
	}
	if !result.SendAccepted || len(result.SendReleaseHandles) != 1 || result.SendReleaseHandles[0].Slot != 63 ||
		result.SendReleaseHandles[0].Generation != 1 || len(result.ReceivedCredits) != 1 ||
		!equalSendCompletions(result.SendLocalDone, []sendCompletion{{Operation: 901, Result: 1}}) ||
		!equalStrings(result.SendLifecycle, []string{"local_done", "release"}) ||
		!writeLifecycleOK {
		t.Fatalf("Node send ownership mismatch: accepted=%v done=%v releases=%+v lifecycle=%v write=%v returnedCredits=%d dataWireOps=%v earlyCreditOps=%v counts=%d/%d/%d/%d order=%v/%v/%v/%v earlyCreditMatchesFinal=%v",
			result.SendAccepted, result.SendLocalDone, result.SendReleaseHandles, result.SendLifecycle,
			result.WriteLifecycle, len(result.ReceivedCredits), result.DataWireOperations,
			result.EarlyCreditOperations, startCount, wireCount, completeCount, creditCount,
			wireBeforeComplete, completeBeforeCredit, finalWireBeforeCredit, creditBeforeFinalComplete,
			earlyCreditMatchesFinal)
	}
	if fragmented && !host.peerClosed {
		t.Fatal("fragmented loopback ended without the peer closing after settlement")
	}
	nodeInbound, err := base64.StdEncoding.DecodeString(result.SentDataFrames[0])
	if err != nil {
		t.Fatal(err)
	}
	if !fragmented {
		if err := checkDataFrame(nodeInbound, 7, []string{"up", ""}); err != nil {
			t.Fatalf("Node-to-Go DATA frame: %v", err)
		}
	}
	expectedParts := []string{"up", ""}
	if fragmented {
		expectedParts = fragmentedParts()
	}
	if len(host.receiveParts) != 1 || host.receiveChannels[0] != 7 ||
		!equalStrings(host.receiveParts[0], expectedParts) ||
		len(host.receiveAllocations) != 1 || len(host.receiveReleases) != 1 ||
		host.receiveAllocations[0] != host.receiveReleases[0] || len(host.receiveBuffers) != 0 {
		if fragmented {
			t.Fatal("Go inbound fragmented buffer lifecycle mismatch")
		} else {
			t.Fatalf("Go inbound buffer lifecycle mismatch: channels=%v parts=%v allocated=%v released=%v live=%d",
				host.receiveChannels, host.receiveParts, host.receiveAllocations, host.receiveReleases, len(host.receiveBuffers))
		}
	}
	returnedCredit, err := base64.StdEncoding.DecodeString(result.ReceivedCredits[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(returnedCredit) != 20 || returnedCredit[2] != 5 || returnedCredit[3] != 0 ||
		binary.BigEndian.Uint32(returnedCredit[4:8]) != 7 || binary.BigEndian.Uint32(returnedCredit[8:12]) != 8 ||
		binary.BigEndian.Uint32(returnedCredit[12:16]) != expectedNodeCreditBytes(fragmented) ||
		binary.BigEndian.Uint32(returnedCredit[16:20]) != 1 {
		t.Fatalf("Go CREDIT returned incorrect bytes or slot count")
	}
	if len(host.writeCredits) != 1 || !bytes.Equal(host.writeCredits[0], returnedCredit) || len(host.buffers) != 0 {
		t.Fatalf("Go credit/release output mismatch: credits=%d liveSendBuffers=%d", len(host.writeCredits), len(host.buffers))
	}
}

func fragmentedParts() []string {
	return []string{strings.Repeat("a", loopbackFragmentedFirstPartBytes), "bc"}
}

func expectedNodeCreditBytes(fragmented bool) uint32 {
	if fragmented {
		return loopbackFragmentedPayloadBytes
	}
	return 2
}

func countString(values []string, want string) int {
	count := 0
	for _, value := range values {
		if value == want {
			count++
		}
	}
	return count
}

func indexString(values []string, want string, last bool) int {
	if last {
		for index := len(values) - 1; index >= 0; index-- {
			if values[index] == want {
				return index
			}
		}
		return -1
	}
	for index, value := range values {
		if value == want {
			return index
		}
	}
	return -1
}

func decodeFrames(encoded []string) ([][]byte, error) {
	frames := make([][]byte, len(encoded))
	for i, frame := range encoded {
		decoded, err := base64.StdEncoding.DecodeString(frame)
		if err != nil {
			return nil, fmt.Errorf("decode frame %d: %w", i, err)
		}
		frames[i] = decoded
	}
	return frames, nil
}

func checkFragmentedDataFrames(frames [][]byte, channel uint32, parts []string) error {
	if len(frames) != 2 {
		return fmt.Errorf("got %d frames, want 2", len(frames))
	}
	first, continuation := frames[0], frames[1]
	if len(first) != 12+16_384 || len(continuation) != 12+1 ||
		binary.BigEndian.Uint16(first[:2]) != 0x504d || first[2] != 4 || first[3] != 1 ||
		binary.BigEndian.Uint32(first[4:8]) != channel || binary.BigEndian.Uint32(first[8:12]) != 16_384 ||
		binary.BigEndian.Uint16(first[12:14]) != uint16(len(parts)) || binary.BigEndian.Uint16(first[14:16]) != 0 ||
		binary.BigEndian.Uint32(first[16:20]) != uint32(len(parts[0])) ||
		binary.BigEndian.Uint32(first[20:24]) != uint32(len(parts[1])) ||
		binary.BigEndian.Uint16(continuation[:2]) != 0x504d || continuation[2] != 4 || continuation[3] != 2 ||
		binary.BigEndian.Uint32(continuation[4:8]) != channel || binary.BigEndian.Uint32(continuation[8:12]) != 1 {
		return fmt.Errorf("frame lengths, flags, channel, or part table do not match")
	}
	payload := []byte(strings.Join(parts, ""))
	firstPayload := first[24:]
	if len(firstPayload) != len(payload)-1 || !bytes.Equal(firstPayload, payload[:len(firstPayload)]) ||
		!bytes.Equal(continuation[12:], payload[len(payload)-1:]) {
		return fmt.Errorf("fragment payload bytes or multipart split do not match")
	}
	return nil
}

func readBoundedLine(reader *bufio.Reader, limit int) ([]byte, error) {
	var line bytes.Buffer
	for line.Len() <= limit {
		part, err := reader.ReadSlice('\n')
		if line.Len()+len(part) > limit {
			return nil, fmt.Errorf("child stdout line exceeds %d bytes", limit)
		}
		_, _ = line.Write(part)
		if err == nil {
			return line.Bytes(), nil
		}
		if err != bufio.ErrBufferFull {
			return nil, err
		}
	}
	return nil, fmt.Errorf("child stdout line exceeds %d bytes", limit)
}

func checkDataFrame(frame []byte, channel uint32, parts []string) error {
	if len(frame) < 20 || binary.BigEndian.Uint16(frame) != 0x504d || frame[2] != 4 || frame[3] != 3 ||
		binary.BigEndian.Uint32(frame[4:8]) != channel || int(binary.BigEndian.Uint32(frame[8:12])) != len(frame)-12 {
		return fmt.Errorf("invalid DATA header")
	}
	body := frame[12:]
	count := int(binary.BigEndian.Uint16(body))
	if count != len(parts) || binary.BigEndian.Uint16(body[2:4]) != 0 || len(body) < 4+4*count {
		return fmt.Errorf("invalid DATA part table")
	}
	cursor := 4 + 4*count
	for i, part := range parts {
		length := int(binary.BigEndian.Uint32(body[4+i*4:]))
		if length != len(part) || cursor+length > len(body) || string(body[cursor:cursor+length]) != part {
			return fmt.Errorf("DATA part %d mismatch", i)
		}
		cursor += length
	}
	if cursor != len(body) {
		return fmt.Errorf("DATA body has %d trailing bytes", len(body)-cursor)
	}
	return nil
}

func equalStrings(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func equalSendCompletions(got, want []sendCompletion) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}
