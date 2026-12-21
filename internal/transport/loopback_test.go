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
	DataFrames         []string `json:"dataFrames"`
	SentDataFrames     []string `json:"sentDataFrames"`
	SendAccepted       bool     `json:"sendAccepted"`
	SendLocalDone      []uint32 `json:"sendLocalDone"`
	SendLifecycle      []string `json:"sendLifecycle"`
	WriteLifecycle     []string `json:"writeLifecycle"`
	SendReleaseHandles []struct {
		Slot       uint32 `json:"slot"`
		Generation uint32 `json:"generation"`
	} `json:"sendReleaseHandles"`
	LiveBuffers int `json:"liveBuffers"`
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
	}{
		{name: "Go dials Node"},
		{name: "Node dials Go", nodeDialsGo: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			runGeneratedGoNodeLoopback(t, test.nodeDialsGo)
		})
	}
}

func runGeneratedGoNodeLoopback(t *testing.T, nodeDialsGo bool) {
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
	host, err := newCoreHost(conn, 1024, 8)
	if err != nil {
		t.Fatal(err)
	}
	if err := host.start(); err != nil {
		t.Fatalf("Go core loopback: %v; Go trace=%q; Node stderr=%s", err, host.trace, stderr.String())
	}
	resultLine, err := readBoundedLine(reader, 16*1024)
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
	if len(result.Deliveries) != 2 || result.Releases != 3 || result.LiveBuffers != 0 {
		t.Fatalf("Node delivery/release state mismatch: deliveries=%d releases=%d live=%d", len(result.Deliveries), result.Releases, result.LiveBuffers)
	}
	if len(result.Allocations) != 2 || len(result.ReleaseHandles) != 2 ||
		result.Allocations[0].Slot != result.Allocations[1].Slot ||
		result.Allocations[0].Generation == 0 ||
		result.Allocations[1].Generation != result.Allocations[0].Generation+1 ||
		result.ReleaseHandles[0].Slot != result.Allocations[0].Slot ||
		result.ReleaseHandles[0].Generation != result.Allocations[0].Generation ||
		result.ReleaseHandles[1].Slot != result.Allocations[1].Slot ||
		result.ReleaseHandles[1].Generation != result.Allocations[1].Generation {
		t.Fatalf("Node buffer allocation/release handles mismatch: allocations=%+v releases=%+v",
			result.Allocations, result.ReleaseHandles)
	}
	if result.Deliveries[0].Channel != 3 || !equalStrings(result.Deliveries[0].Parts, []string{"hi", ""}) ||
		result.Deliveries[1].Channel != 3 || !equalStrings(result.Deliveries[1].Parts, []string{"hey"}) {
		t.Fatalf("Node received unexpected channel parts: %#v", result.Deliveries)
	}
	if host.credits != 2 || host.localDone != 2 || host.releases != 3 || len(host.buffers) != 0 {
		t.Fatalf("Go send settlement mismatch: credits=%d localDone=%d releases=%d live=%d",
			host.credits, host.localDone, host.releases, len(host.buffers))
	}
	if len(host.frames) != 2 || len(result.DataFrames) != 2 || len(result.Credits) != 2 || len(result.SentDataFrames) != 1 {
		t.Fatalf("wire frame count mismatch: goDATA=%d nodeDATA=%d credits=%d nodeSent=%d",
			len(host.frames), len(result.DataFrames), len(result.Credits), len(result.SentDataFrames))
	}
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
	for i, encoded := range result.Credits {
		frame, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			t.Fatal(err)
		}
		wantBytes := uint32(2)
		if i == 1 {
			wantBytes = 3
		}
		if len(frame) != 20 || frame[2] != 5 || frame[3] != 0 || binary.BigEndian.Uint32(frame[4:8]) != 3 ||
			binary.BigEndian.Uint32(frame[8:12]) != 8 || binary.BigEndian.Uint32(frame[12:16]) != wantBytes ||
			binary.BigEndian.Uint32(frame[16:20]) != 1 {
			t.Fatalf("Node CREDIT %d has unexpected wire fields", i)
		}
	}
	if !result.SendAccepted || len(result.SendReleaseHandles) != 1 || result.SendReleaseHandles[0].Slot != 63 ||
		result.SendReleaseHandles[0].Generation != 1 || len(result.ReceivedCredits) != 1 ||
		!equalUint32s(result.SendLocalDone, []uint32{901}) ||
		!equalStrings(result.SendLifecycle, []string{"local_done", "release"}) ||
		!equalStrings(result.WriteLifecycle,
			[]string{"send_started", "read_deferred", "wire_written", "read_serviced", "credit_received", "write_complete_submitted"}) {
		t.Fatalf("Node send ownership mismatch: accepted=%v done=%v releases=%+v lifecycle=%v write=%v returnedCredits=%d",
			result.SendAccepted, result.SendLocalDone, result.SendReleaseHandles, result.SendLifecycle,
			result.WriteLifecycle, len(result.ReceivedCredits))
	}
	nodeInbound, err := base64.StdEncoding.DecodeString(result.SentDataFrames[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDataFrame(nodeInbound, 7, []string{"up", ""}); err != nil {
		t.Fatalf("Node-to-Go DATA frame: %v", err)
	}
	if len(host.receiveParts) != 1 || host.receiveChannels[0] != 7 ||
		!equalStrings(host.receiveParts[0], []string{"up", ""}) ||
		len(host.receiveAllocations) != 1 || len(host.receiveReleases) != 1 ||
		host.receiveAllocations[0] != host.receiveReleases[0] || len(host.receiveBuffers) != 0 {
		t.Fatalf("Go inbound buffer lifecycle mismatch: channels=%v parts=%v allocated=%v released=%v live=%d",
			host.receiveChannels, host.receiveParts, host.receiveAllocations, host.receiveReleases, len(host.receiveBuffers))
	}
	returnedCredit, err := base64.StdEncoding.DecodeString(result.ReceivedCredits[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(returnedCredit) != 20 || returnedCredit[2] != 5 || returnedCredit[3] != 0 ||
		binary.BigEndian.Uint32(returnedCredit[4:8]) != 7 || binary.BigEndian.Uint32(returnedCredit[8:12]) != 8 ||
		binary.BigEndian.Uint32(returnedCredit[12:16]) != 2 || binary.BigEndian.Uint32(returnedCredit[16:20]) != 1 {
		t.Fatalf("Go CREDIT returned incorrect bytes or slot count")
	}
	if len(host.writeCredits) != 1 || !bytes.Equal(host.writeCredits[0], returnedCredit) || len(host.buffers) != 0 {
		t.Fatalf("Go credit/release output mismatch: credits=%d liveSendBuffers=%d", len(host.writeCredits), len(host.buffers))
	}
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

func equalUint32s(got, want []uint32) bool {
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
