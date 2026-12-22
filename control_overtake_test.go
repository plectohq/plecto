package plecto_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/plectohq/plecto"
)

// holdConn pauses the Go side's second full DATA frame until resume is closed, so the first frame is out and
// the rest of the message is certainly still to be written when the test queues something else.
type holdConn struct {
	net.Conn
	full   int // full frames written; only the connection's writer touches it
	paused chan struct{}
	resume chan struct{}
}

func (c *holdConn) Write(b []byte) (int, error) {
	if len(b) > 16000 {
		if c.full++; c.full == 2 {
			close(c.paused)
			<-c.resume
		}
	}
	return c.Conn.Write(b)
}

// parkedSends counts the goroutines that are blocked in a select inside Channel.Send.
func parkedSends() int {
	stacks := make([]byte, 1<<20)
	n := 0
	for _, g := range strings.Split(string(stacks[:runtime.Stack(stacks, true)]), "\n\n") {
		header, frames, _ := strings.Cut(g, "\n")
		if strings.Contains(header, "[select") && strings.Contains(frames, "plecto.(*Channel).Send(") {
			n++
		}
	}
	return n
}

func overtakeConfig() plecto.Config {
	return plecto.Config{Channel: "control", WindowMessages: 1,
		Channels: []plecto.ChannelConfig{{Name: "preview", WindowMessages: 1}}}
}

func TestControlOvertakesPreview(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, consumer := installPackage(ctx, t, "testdata/overtake.mjs")

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	noErr(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	node, err := plecto.NewNode(overtakeConfig())
	noErr(t, err)
	t.Cleanup(func() { _ = node.Close() })

	consumer.Args = append(consumer.Args, fmt.Sprint(ln.Addr().(*net.TCPAddr).Port))
	stdin, err := consumer.StdinPipe()
	noErr(t, err)
	var output strings.Builder
	consumer.Stdout, consumer.Stderr = &output, &output
	noErr(t, consumer.Start())
	done := make(chan string, 1)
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
	held := &holdConn{Conn: nc, paused: make(chan struct{}), resume: make(chan struct{})}
	peer, err := node.Attach(ctx, held)
	fail("attach", err)

	large := bytes.Repeat([]byte("0123456789"), 1<<20/10+1)[:1<<20]
	sent := make(chan error, 2)
	go func() { sent <- peer.Channel("preview").Send(ctx, large) }()
	select {
	case <-held.paused:
	case <-ctx.Done():
		fail("waiting for the second preview frame", ctx.Err())
	}
	go func() { sent <- peer.Channel("control").Send(ctx, []byte("stop")) }()
	// The connection is inside Write, so it cannot take the control send yet. Release the frame only once that
	// send is waiting for it: the preview's sender and the control's are then both parked inside Send.
	for parkedSends() < 2 {
		if ctx.Err() != nil {
			fail("waiting for the control send to queue", ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
	close(held.resume)
	for range 2 {
		fail("send", <-sent)
	}
	for _, name := range []string{"preview", "control"} {
		fail("send again on "+name, peer.Channel(name).Send(ctx, []byte("again")))
	}

	// JavaScript to Go: control arrives while the consumer still holds part of its preview back.
	receive := func(ctx context.Context, channel string, want []byte) {
		d, err := node.Channel(channel).Receive(ctx)
		fail("receive on "+channel, err)
		if p := d.Parts(); len(p) != 1 || !bytes.Equal(p[0], want) {
			t.Fatalf("%s: got %d parts or wrong bytes", channel, len(p))
		}
		d.Release()
	}
	// The consumer writes no further than its tenth preview frame until it hears from us, so a control message
	// that arrives now has overtaken the preview.
	soon, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	receive(soon, "control", []byte("stop"))
	_, err = io.WriteString(stdin, "go\n")
	noErr(t, err)
	receive(ctx, "preview", large)
	for _, name := range []string{"preview", "control"} {
		receive(ctx, name, []byte("again"))
	}
	noErr(t, peer.Close())
	if got := <-done; got != "<nil>: ok\n" {
		t.Fatalf("consumer: %s", got)
	}
}
