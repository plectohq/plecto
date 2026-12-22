package plecto_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/plectohq/plecto"
)

// The JavaScript consumer runs against the package as npm would install it: packed, then installed into an
// empty directory. It exchanges messages with a Go Node over loopback TCP.
func TestPackedJavaScriptPackage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, consumer := installPackage(ctx, t, "testdata/consumer.mjs")

	address, err := net.ResolveTCPAddr("tcp", "127.0.0.1:0")
	noErr(t, err)
	ln, err := net.ListenTCP("tcp", address)
	noErr(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	node, err := plecto.NewNode(plecto.Config{Channel: "control", WindowBytes: 64 << 10, WindowMessages: 1,
		Channels: []plecto.ChannelConfig{{Name: "preview", WindowBytes: 64 << 10, WindowMessages: 1}}})
	noErr(t, err)
	t.Cleanup(func() { _ = node.Close() })

	done := make(chan string, 1)
	consumer.Args = append(consumer.Args, fmt.Sprint(ln.Addr().(*net.TCPAddr).Port))
	var output safeOutput
	stdin, err := consumer.StdinPipe()
	noErr(t, err)
	consumer.Stdout, consumer.Stderr = &output, &output
	noErr(t, consumer.Start())
	go func() {
		err := consumer.Wait()
		done <- fmt.Sprintf("%v: %.4000s", err, output.String())
		cancel() // a consumer that exits early ends the waits below
	}()
	fail := func(step string, err error) {
		if err != nil {
			cancel()
			t.Fatalf("%s: %v\nconsumer: %s", step, err, <-done)
		}
	}
	noErr(t, ln.SetDeadline(time.Now().Add(10*time.Second)))

	peers := make([]*plecto.Peer, 2)
	for i := range peers {
		nc, err := ln.Accept()
		fail(fmt.Sprintf("accept %d", i), err)
		peers[i], err = node.Attach(ctx, nc)
		fail(fmt.Sprintf("attach %d", i), err)
	}

	// The consumer echoes each message on the channel it arrived on.
	rounds := []struct {
		channel string
		first   []byte
	}{
		{"control", []byte("one")},
		{"preview", []byte("two")},
		{"control", []byte("three")},
		{"preview", bytes.Repeat([]byte("0123456789"), 5000)},
	}
	targets := []*plecto.Peer{peers[0], peers[1], peers[1], peers[0]}
	for i, r := range rounds {
		fail(fmt.Sprintf("send %d", i), targets[i].Channel(r.channel).Send(ctx, r.first, nil))
		d, err := node.Channel(r.channel).Receive(ctx)
		fail(fmt.Sprintf("receive %d", i), err)
		p := d.Parts()
		if d.Peer() != targets[i] || len(p) != 2 || !bytes.Equal(p[0], r.first) || len(p[1]) != 0 {
			t.Fatalf("round %d: got %d parts or wrong bytes", i, len(p))
		}
		d.Release()
	}
	noErr(t, peers[0].Close())
	select {
	case <-time.After(2 * time.Second):
		t.Fatalf("consumer did not observe peer0 close: %.4000s", output.String())
	case <-func() chan struct{} {
		ch := make(chan struct{})
		go func() {
			for !strings.Contains(output.String(), "peer0 closed") {
				time.Sleep(time.Millisecond)
			}
			close(ch)
		}()
		return ch
	}():
	}
	_, err = io.WriteString(stdin, "reconnect\n")
	noErr(t, err)
	noErr(t, stdin.Close())
	nc, err := ln.Accept()
	fail("accept replacement", err)
	replacement, err := node.Attach(ctx, nc)
	fail("attach replacement", err)
	if replacement == peers[0] {
		t.Fatal("replacement did not receive a fresh peer generation")
	}
	for _, peer := range []*plecto.Peer{peers[1], replacement} {
		fail("send after reconnect", peer.Channel("control").Send(ctx, []byte("still-live"), nil))
		d, err := node.Channel("control").Receive(ctx)
		fail("receive after reconnect", err)
		if d.Peer() != peer || !bytes.Equal(d.Parts()[0], []byte("still-live")) {
			t.Fatal("wrong peer or payload after reconnect")
		}
		d.Release()
	}
	t.Log("closing peer1")
	noErr(t, peers[1].Close())
	t.Log("closed peer1")
	t.Log("closing replacement")
	noErr(t, replacement.Close())
	t.Log("closed replacement")
	got := <-done
	for _, milestone := range []string{"<nil>: peer0 done ", "peer0 closed\n", "replacement ready\n",
		"peer1 done eof:", "replacement done ", "ok\n"} {
		if !strings.Contains(got, milestone) {
			t.Fatalf("consumer output lacks %q: %s", milestone, got)
		}
	}
}

func TestPackedJavaScriptCrossPeerOutboundWake(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, consumer := installPackage(ctx, t, "testdata/one-handle-wakeup.mjs")

	address, err := net.ResolveTCPAddr("tcp", "127.0.0.1:0")
	noErr(t, err)
	ln, err := net.ListenTCP("tcp", address)
	noErr(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	node, err := plecto.NewNode(plecto.Config{Channel: "control", WindowBytes: 64 << 10, WindowMessages: 1,
		MaxPeers: 2})
	noErr(t, err)
	t.Cleanup(func() { _ = node.Close() })

	done := make(chan string, 1)
	consumer.Args = append(consumer.Args, fmt.Sprint(ln.Addr().(*net.TCPAddr).Port))
	var output safeOutput
	consumer.Stdout, consumer.Stderr = &output, &output
	noErr(t, consumer.Start())
	go func() {
		err := consumer.Wait()
		done <- fmt.Sprintf("%v: %.4000s", err, output.String())
		cancel()
	}()
	fail := func(step string, err error) {
		if err != nil {
			cancel()
			t.Fatalf("%s: %v\nconsumer: %s", step, err, <-done)
		}
	}
	noErr(t, ln.SetDeadline(time.Now().Add(10*time.Second)))

	peers := make([]*plecto.Peer, 2)
	for i := range peers {
		nc, err := ln.Accept()
		fail(fmt.Sprintf("accept %d", i), err)
		peers[i], err = node.Attach(ctx, nc)
		fail(fmt.Sprintf("attach %d", i), err)
	}

	expected := map[string]struct{}{"from-a": {}, "from-b": {}}
	seenPeers := make(map[*plecto.Peer]struct{}, 2)
	for range 2 {
		delivery, err := node.Channel("control").Receive(ctx)
		fail("receive", err)
		parts := delivery.Parts()
		if len(parts) != 1 {
			t.Fatalf("received %d payload parts", len(parts))
		}
		value := string(parts[0])
		if _, exists := expected[value]; !exists {
			t.Fatalf("received unexpected payload %q", value)
		}
		delete(expected, value)
		if _, exists := seenPeers[delivery.Peer()]; exists {
			t.Fatalf("both payloads arrived from peer %p", delivery.Peer())
		}
		seenPeers[delivery.Peer()] = struct{}{}
		delivery.Release()
	}
	if len(expected) != 0 || len(seenPeers) != 2 {
		t.Fatalf("received %d expected payloads from %d peers, want 2 from 2 peers",
			2-len(expected), len(seenPeers))
	}
	if got := <-done; got != "<nil>: all sent\n" {
		t.Fatalf("consumer: %s", got)
	}
}

type safeOutput struct {
	mu sync.Mutex
	b  strings.Builder
}

func (o *safeOutput) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.b.Len()+len(p) > 4000 {
		p = p[:4000-o.b.Len()]
	}
	return o.b.Write(p)
}

func (o *safeOutput) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.b.String()
}

// installPackage packs the repository as npm would publish it, installs the tarball into an empty directory and
// copies script there. It returns that directory and a command, not yet started, that runs the script in it.
func installPackage(ctx context.Context, t *testing.T, script string) (string, *exec.Cmd) {
	t.Helper()
	app := t.TempDir()
	run := func(dir, name string, args ...string) string {
		cmd := exec.CommandContext(ctx, name, args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "npm_config_cache="+filepath.Join(app, ".npm"), "npm_config_offline=true",
			"npm_config_update_notifier=false")
		var stderr strings.Builder
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("%s %v: %v\n%.4000s", name, args, err, stderr.String())
		}
		return strings.TrimSpace(string(out))
	}
	root, err := os.Getwd()
	noErr(t, err)
	tarball := run(root, "npm", "pack", "--silent", "--pack-destination", app)
	noErr(t, os.WriteFile(filepath.Join(app, "package.json"), []byte(`{"private":true}`), 0o600))
	run(app, "npm", "install", "--silent", "--no-audit", "--no-fund", filepath.Join(app, tarball))
	source, err := os.ReadFile(script)
	noErr(t, err)
	noErr(t, os.WriteFile(filepath.Join(app, "consumer.mjs"), source, 0o600))
	cmd := exec.CommandContext(ctx, "node", "consumer.mjs")
	cmd.Dir = app
	return app, cmd
}
