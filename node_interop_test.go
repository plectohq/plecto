package plecto_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/plectohq/plecto"
)

// The Node peer is the existing scripted peer in internal/transport/testdata, run against the pinned core.
// These tests drive it through the public Conn only. It exchanges fixed messages on the channel "control".

type nodeResult struct {
	Deliveries []struct {
		Channel uint32   `json:"channel"`
		Parts   []string `json:"parts"`
	} `json:"deliveries"`
	LiveBuffers int `json:"liveBuffers"`
	err         error
}

type nodePeer struct {
	addr   string            // where to dial, when the peer listens
	result <-chan nodeResult // the peer's report once its connection has ended
	kill   func()
}

// startNode runs the peer. With a listener it dials that listener; otherwise it listens on loopback.
func startNode(t *testing.T, ln net.Listener, fragmented bool) nodePeer {
	t.Helper()
	args := []string{"internal/transport/testdata/node_peer.mjs", "internal/coregen/core.wasm"}
	if ln != nil {
		args = append(args, "--connect", "127.0.0.1", fmt.Sprint(ln.Addr().(*net.TCPAddr).Port))
	}
	if fragmented {
		args = append(args, "--fragmented")
	}
	p, err := spawn(t, ln == nil, 10*time.Second, "node", args...)
	noErr(t, err)
	return p
}

// spawn starts a peer process. A listening peer must print its address within wait, or spawn kills it and fails.
// Cleanup always reaps the process, including when startup fails.
func spawn(t *testing.T, listens bool, wait time.Duration, name string, args ...string) (nodePeer, error) {
	t.Helper()
	child := exec.Command(name, args...)
	out, err := child.StdoutPipe()
	noErr(t, err)
	var errs strings.Builder
	child.Stderr = &errs
	noErr(t, child.Start())
	exited := make(chan struct{})
	kill := func() { _ = child.Process.Kill() }
	t.Cleanup(func() { kill(); <-exited })
	ready, res := make(chan string, 1), make(chan nodeResult, 1)
	go func() { // the only reader of stdout, started before anything else can fail
		rd := bufio.NewReader(out)
		var r nodeResult
		var line string
		var err error
		for i := 0; i < 2 && err == nil; i++ {
			if line, err = rd.ReadString('\n'); err == nil && i == 0 && listens {
				ready <- line
				continue
			}
			break
		}
		_ = child.Wait() // after the last read; stderr is complete once the process is reaped
		close(exited)
		if err == nil {
			err = json.Unmarshal([]byte(line), &r)
		} else {
			err = fmt.Errorf("no output line: %v; stderr=%q", err, errs.String())
		}
		r.err = err
		res <- r
	}()
	p := nodePeer{kill: kill, result: res}
	if !listens {
		return p, nil
	}
	select {
	case line := <-ready:
		var addr struct {
			Host string
			Port int
		}
		if err := json.Unmarshal([]byte(line), &addr); err != nil {
			return p, err
		}
		p.addr = net.JoinHostPort(addr.Host, fmt.Sprint(addr.Port))
		return p, nil
	case r := <-res:
		return p, fmt.Errorf("the peer ended before it listened: %v", r.err)
	case <-time.After(wait):
		kill()
		<-exited
		return p, fmt.Errorf("the peer did not report an address within %v; stderr=%q", wait, errs.String())
	}
}

// tapConn closes reached once the Conn has read target bytes. The Node peer fails if its socket closes while it
// still has frames to write, so a test waits for the peer's last frame before closing.
type tapConn struct {
	net.Conn
	n       atomic.Int64
	target  int64
	reached chan struct{}
	once    sync.Once
}

func newTap(nc net.Conn, target int64) *tapConn {
	return &tapConn{Conn: nc, target: target, reached: make(chan struct{})}
}

func (c *tapConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if c.n.Add(int64(n)) >= c.target {
		c.once.Do(func() { close(c.reached) })
	}
	return n, err
}

// smallBytes is everything the peer writes in the small exchange: its hello and declaration, one DATA frame
// and two credits.
const smallBytes = 129

func newConn(t *testing.T, ctx context.Context, nc net.Conn, target int64) (*plecto.Conn, *tapConn) {
	t.Helper()
	tap := newTap(nc, target)
	c, err := plecto.NewConn(ctx, tap, plecto.Config{Channel: "control"})
	noErr(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c, tap
}

func outcome(t *testing.T, p nodePeer) nodeResult {
	t.Helper()
	select {
	case r := <-p.result:
		noErr(t, r.err)
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("the Node peer never reported")
		return nodeResult{}
	}
}

func parts(r nodeResult) (got [][]string) {
	for _, d := range r.Deliveries {
		got = append(got, d.Parts)
	}
	return got
}

// smallExchange sends "hi"+empty and "hey", receives "up"+empty and releases it, and returns once the peer has
// written everything it will write.
func smallExchange(t *testing.T, ctx context.Context, c *plecto.Conn, tap *tapConn) {
	t.Helper()
	ch := c.Channel("control")
	noErr(t, ch.Send(ctx, []byte("hi"), nil))
	noErr(t, ch.Send(ctx, []byte("hey")))
	d, err := ch.Receive(ctx)
	noErr(t, err)
	if got := d.Parts(); len(got) != 2 || string(got[0]) != "up" || len(got[1]) != 0 {
		t.Fatalf("received %q, want [up \"\"]", got)
	}
	d.Release()
	select {
	case <-tap.reached:
	case <-time.After(10 * time.Second):
		t.Fatalf("the peer wrote %d of %d bytes", tap.n.Load(), tap.target)
	}
}

func checkSmall(t *testing.T, r nodeResult) {
	t.Helper()
	if want := [][]string{{"hi", ""}, {"hey"}}; !reflect.DeepEqual(parts(r), want) || r.LiveBuffers != 0 {
		t.Fatalf("the peer received %q with %d buffers live, want %q and none", parts(r), r.LiveBuffers, want)
	}
}

// The Go side dials the Node peer: exact multipart bytes both ways, and every delivery released.
func TestGoDialsNodePeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(testCtx(t), 20*time.Second)
	defer cancel()
	p := startNode(t, nil, false)
	nc, err := net.DialTimeout("tcp", p.addr, time.Second)
	noErr(t, err)
	c, tap := newConn(t, ctx, nc, smallBytes)
	smallExchange(t, ctx, c, tap)
	noErr(t, c.Close())
	checkSmall(t, outcome(t, p))
}

// The Node peer dials the Go side, which listens.
func TestNodePeerDialsGo(t *testing.T) {
	ctx, cancel := context.WithTimeout(testCtx(t), 20*time.Second)
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	noErr(t, err)
	defer ln.Close()
	p := startNode(t, ln, false)
	noErr(t, ln.(*net.TCPListener).SetDeadline(time.Now().Add(10*time.Second)))
	nc, err := ln.Accept()
	noErr(t, err)
	c, tap := newConn(t, ctx, nc, smallBytes)
	smallExchange(t, ctx, c, tap)
	noErr(t, c.Close())
	checkSmall(t, outcome(t, p))
}

// A message larger than one frame crosses in both directions byte for byte. While Go holds the peer's message
// unreleased the peer stays open, and it finishes only after the release returns its credit.
func TestLargeMultipartAndSlowReceiver(t *testing.T) {
	ctx, cancel := context.WithTimeout(testCtx(t), 20*time.Second)
	defer cancel()
	p := startNode(t, nil, true)
	nc, err := net.DialTimeout("tcp", p.addr, time.Second)
	noErr(t, err)
	c, _ := newConn(t, ctx, nc, 1<<62)
	big, tail := bytes.Repeat([]byte{'a'}, 16371), []byte("bc")
	ch := c.Channel("control")
	noErr(t, ch.Send(ctx, big, tail)) // the peer answers once it has received this
	d, err := ch.Receive(ctx)
	noErr(t, err)
	if got := d.Parts(); len(got) != 2 || !bytes.Equal(got[0], big) || !bytes.Equal(got[1], tail) {
		t.Fatalf("received %d parts, want %d and %d bytes", len(got), len(big), len(tail))
	}
	select {
	case r := <-p.result:
		t.Fatalf("the peer finished while its message was still held (%d deliveries, error %v)", len(r.Deliveries), r.err)
	case <-time.After(300 * time.Millisecond):
	}
	d.Release()
	r := outcome(t, p)
	if want := [][]string{{string(big), "bc"}}; !reflect.DeepEqual(parts(r), want) || r.LiveBuffers != 0 {
		t.Fatalf("the peer received %d deliveries with %d buffers live", len(r.Deliveries), r.LiveBuffers)
	}
}

// When the peer is killed, Receive and Send fail promptly and a new connection to a new peer works.
func TestPeerLossThenReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(testCtx(t), 30*time.Second)
	defer cancel()
	first := startNode(t, nil, false)
	nc, err := net.DialTimeout("tcp", first.addr, time.Second)
	noErr(t, err)
	c, _ := newConn(t, ctx, nc, 1<<62)
	ch := c.Channel("control")
	noErr(t, ch.Send(ctx, []byte("hi"), nil)) // the peer answers once it has received this
	d, err := ch.Receive(ctx)
	noErr(t, err)
	d.Release()
	first.kill()
	// The failure is the connection's (a reset or end of stream), reached well before the test's deadline.
	if _, err := ch.Receive(ctx); err == nil || ctx.Err() != nil {
		t.Fatalf("Receive after peer loss: %v", err)
	}
	if err := ch.Send(ctx, []byte("late")); err == nil || ctx.Err() != nil {
		t.Fatalf("Send after peer loss: %v", err)
	}
	second := startNode(t, nil, false)
	nc, err = net.DialTimeout("tcp", second.addr, time.Second)
	noErr(t, err)
	c2, tap := newConn(t, ctx, nc, smallBytes)
	smallExchange(t, ctx, c2, tap)
	noErr(t, c2.Close())
	checkSmall(t, outcome(t, second))
}

// A peer that never reports an address, or ends first, fails startup promptly instead of hanging the test.
func TestStartupFailuresAreBounded(t *testing.T) {
	start := time.Now()
	if _, err := spawn(t, true, 300*time.Millisecond, "sleep", "30"); err == nil || !strings.Contains(err.Error(), "did not report") {
		t.Fatalf("a silent peer: error %v, want the missing-address timeout", err)
	}
	if _, err := spawn(t, true, 10*time.Second, "sh", "-c", "echo boom >&2; exit 3"); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("a peer that exits at once: error %v, want its stderr", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("startup failures took %v, want well under the 10 s bound", time.Since(start))
	}
}
