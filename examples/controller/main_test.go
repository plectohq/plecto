package main

import (
	"context"
	"net"
	"runtime"
	"slices"
	"testing"
	"time"
)

func runOnce(t *testing.T) *Report {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rep, err := run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return rep
}

// The stalled worker keeps answering control commands while it holds a preview, the second preview is refused
// for it alone, and the retry after its release reaches only it, so no worker receives a message twice.
func TestStalledWorkerKeepsControlAndRetryReachesOnlyRefused(t *testing.T) {
	rep := runOnce(t)
	if !slices.Equal(rep.Refused, []string{"stalled"}) {
		t.Fatalf("refused %v, want only the stalled worker", rep.Refused)
	}
	for _, name := range []string{"fast", "slow", "stalled"} {
		if rep.Previews[name] != 2 {
			t.Errorf("%s received %d previews, want exactly 2 (one per round, no duplicate from the retry)", name, rep.Previews[name])
		}
		if want := []int{3, 2, 1}; !slices.Equal(rep.Replies[name], want) { // later commands answer sooner
			t.Errorf("%s replies arrived as %v, want %v: every command answered once, overtaking each other", name, rep.Replies[name], want)
		}
	}
}

type remoteConn struct {
	net.Conn
	addr net.Addr
}

func (c remoteConn) RemoteAddr() net.Addr { return c.addr }

// Whether a connection may attach is the caller's decision; the example admits loopback peers only.
func TestAuthorizeIsTheCallersDecision(t *testing.T) {
	for addr, want := range map[string]bool{"127.0.0.1:9": true, "[::1]:9": true, "203.0.113.7:9": false, "not-an-address": false} {
		tcp, err := net.ResolveTCPAddr("tcp", addr)
		var a net.Addr = tcp
		if err != nil {
			a = &net.UnixAddr{Name: addr, Net: "unix"}
		}
		if got := authorize(remoteConn{addr: a}); got != want {
			t.Errorf("authorize(%s) = %v, want %v", addr, got, want)
		}
	}
}

func TestRunLeavesNoGoroutinesBehind(t *testing.T) {
	before := runtime.NumGoroutine()
	runOnce(t)
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before+2 {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines remain, started with %d", runtime.NumGoroutine(), before)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
