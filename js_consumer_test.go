package plecto_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	noErr(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	node, err := plecto.NewNode(plecto.Config{Channel: "control", WindowBytes: 64 << 10, WindowMessages: 1,
		Channels: []plecto.ChannelConfig{{Name: "preview", WindowBytes: 64 << 10, WindowMessages: 1}}})
	noErr(t, err)
	t.Cleanup(func() { _ = node.Close() })

	done := make(chan string, 1)
	consumer.Args = append(consumer.Args, fmt.Sprint(ln.Addr().(*net.TCPAddr).Port))
	var output strings.Builder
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

	nc, err := ln.Accept()
	noErr(t, err)
	peer, err := node.Attach(ctx, nc)
	fail("attach", err)
	spare, err := ln.Accept() // the stream the consumer's refused second attach destroys
	noErr(t, err)
	t.Cleanup(func() { _ = spare.Close() })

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
	for i, r := range rounds {
		fail(fmt.Sprintf("send %d", i), peer.Channel(r.channel).Send(ctx, r.first, nil))
		d, err := node.Channel(r.channel).Receive(ctx)
		fail(fmt.Sprintf("receive %d", i), err)
		p := d.Parts()
		if d.Peer() != peer || len(p) != 2 || !bytes.Equal(p[0], r.first) || len(p[1]) != 0 {
			t.Fatalf("round %d: got %d parts or wrong bytes", i, len(p))
		}
		d.Release()
	}
	noErr(t, peer.Close())
	if got := <-done; got != "<nil>: ok\n" {
		t.Fatalf("consumer: %s", got)
	}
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
