package main

import (
	"context"
	"errors"
	"net"
	"reflect"
	"runtime"
	"testing"
	"time"

	"github.com/plectohq/plecto"
)

type fixture struct {
	ctx     context.Context
	hub     *Hub
	peers   []*plecto.Peer
	clients []*client
}

// newFixture attaches n workers over real TCP.
func newFixture(t *testing.T, n int) *fixture { return newFixtureAck(t, n, 2*time.Second) }

func newFixtureAck(t *testing.T, n int, ackWait time.Duration) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	hub, err := newHub(ctx, ackWait)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hub.node.Close() })
	f := &fixture{ctx: ctx, hub: hub}
	for range n {
		p, c, err := attach(ctx, ln, hub.node)
		if err != nil {
			t.Fatal(err)
		}
		f.peers, f.clients = append(f.peers, p), append(f.clients, c)
	}
	return f
}

func (f *fixture) subscribe(t *testing.T, worker int, topic string) {
	t.Helper()
	if err := f.clients[worker].request(f.ctx, "sub", topic); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) topics() int {
	f.hub.mu.Lock()
	defer f.hub.mu.Unlock()
	return len(f.hub.subs)
}

// take returns the next event a worker receives within d, released, or "" if none arrives in time.
// Any other failure ends the test.
func (f *fixture) take(t *testing.T, worker int, d time.Duration) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(f.ctx, d)
	defer cancel()
	topic, body, dl, err := f.clients[worker].next(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		return ""
	} else if err != nil {
		t.Fatalf("worker %d: %v", worker, err)
	}
	dl.Release()
	return topic + ": " + body
}

// Only subscribers receive a topic, and each receives it once.
func TestOnlySubscribersReceive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	got, err := run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{"a": {"news: hello news"}, "b": {"news: hello news", "sports: hello sports"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("received %q, want %q (c subscribed to nothing)", got, want)
	}
}

func TestUnsubscribeStopsDelivery(t *testing.T) {
	f := newFixture(t, 1)
	f.subscribe(t, 0, "news")
	if left, err := f.hub.Publish(f.ctx, "news", []byte("1")); err != nil || len(left) > 0 || f.take(t, 0, 5*time.Second) != "news: 1" {
		t.Fatalf("subscribed: %d unreached, %v", len(left), err)
	}
	if err := f.clients[0].request(f.ctx, "unsub", "news"); err != nil {
		t.Fatal(err)
	}
	if left, err := f.hub.Publish(f.ctx, "news", []byte("2")); err != nil || len(left) > 0 {
		t.Fatalf("no subscribers is not an error: %d unreached, %v", len(left), err)
	}
	if got := f.take(t, 0, 300*time.Millisecond); got != "" {
		t.Fatalf("an unsubscribed worker received %q", got)
	}
	if n := f.topics(); n != 0 {
		t.Fatalf("%d empty topics remain after the last unsubscribe", n)
	}
}

// A subscriber that holds its event refuses the next one, but the other subscriber still gets it at once, and the
// retry for the refused one alone delivers exactly one more copy to it.
func TestSlowSubscriberDoesNotBlockOthers(t *testing.T) {
	f := newFixture(t, 2)
	f.subscribe(t, 0, "news")
	f.subscribe(t, 1, "news")
	if left, err := f.hub.Publish(f.ctx, "news", []byte("1")); err != nil || len(left) > 0 {
		t.Fatalf("first publish: %d unreached, %v", len(left), err)
	}
	_, _, held, err := f.clients[0].next(f.ctx) // worker 0 keeps its event unreleased
	if err != nil {
		t.Fatal(err)
	}
	if got := f.take(t, 1, 5*time.Second); got != "news: 1" {
		t.Fatalf("worker 1 received %q", got)
	}
	short, cancel := context.WithTimeout(f.ctx, 300*time.Millisecond)
	defer cancel()
	left, err := f.hub.Publish(short, "news", []byte("2"))
	if !errors.Is(err, context.DeadlineExceeded) || len(left) != 1 || left[0] != f.peers[0] {
		t.Fatalf("%d unreached, %v; want only the slow subscriber and the deadline", len(left), err)
	}
	if got := f.take(t, 1, 5*time.Second); got != "news: 2" {
		t.Fatalf("worker 1 received %q while worker 0 held its event", got)
	}
	held.Release()
	if left, err := send(f.ctx, f.hub.node.Channel("events"), left, []byte("news"), []byte("2")); err != nil || len(left) > 0 {
		t.Fatalf("retry: %d unreached, %v", len(left), err)
	}
	if got := f.take(t, 0, 5*time.Second); got != "news: 2" {
		t.Fatalf("worker 0 received %q after the release", got)
	}
	if got := f.take(t, 1, 300*time.Millisecond); got != "" {
		t.Fatalf("the retry duplicated a message to worker 1: %q", got)
	}
}

// A lost subscriber leaves the topic as soon as its connection ends, with no publish needed, and the others keep
// receiving. When the last one is lost the topic itself is gone.
func TestLostSubscriberLeavesTheTopic(t *testing.T) {
	f := newFixture(t, 2)
	f.subscribe(t, 0, "news")
	f.subscribe(t, 1, "news")
	_ = f.clients[1].conn.Close()
	<-f.peers[1].Done()
	f.waitMembers(t, 1)
	if left, err := f.hub.Publish(f.ctx, "news", []byte("1")); err != nil || len(left) > 0 {
		t.Fatalf("publish after loss: %d unreached, %v", len(left), err)
	}
	if got := f.take(t, 0, 5*time.Second); got != "news: 1" {
		t.Fatalf("the surviving subscriber received %q", got)
	}
	_ = f.clients[0].conn.Close()
	f.waitMembers(t, 0)
	if n := f.topics(); n != 0 {
		t.Fatalf("%d topics remain with no members", n)
	}
}

// waitMembers waits for the membership of "news" to reach n; the hub removes lost peers in the background.
func (f *fixture) waitMembers(t *testing.T, n int) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		f.hub.mu.Lock()
		got := len(f.hub.subs["news"])
		f.hub.mu.Unlock()
		if got == n {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("%d members, want %d", got, n)
		}
	}
}

// Once the hub has stopped serving, Publish says so instead of reporting success.
func TestPublishFailsAfterTheHubStops(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	hub, err := newHub(ctx, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer hub.node.Close()
	stop()
	<-hub.stopped
	if left, err := hub.Publish(context.Background(), "news", nil); err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("%d unreached, error %v; want the hub's stop reason", len(left), err)
	}
}

// A listener that cannot be the TCP kind attach needs is refused before any worker is started.
func TestAttachRefusesNonTCPListenerWithoutStartingWork(t *testing.T) {
	before := runtime.NumGoroutine()
	node, err := plecto.NewNode(config())
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if _, _, err := attach(context.Background(), struct{ net.Listener }{}, node); err == nil {
		t.Fatal("attach accepted a listener that is not a TCP listener")
	}
	if n := runtime.NumGoroutine(); n > before {
		t.Fatalf("%d goroutines started, want none", n-before)
	}
}

// Setting up a worker ends when the context does, even if nobody connects.
func TestAttachIsBoundedByContext(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	node, err := plecto.NewNode(config())
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan error, 1)
	go func() { _, _, err := attach(ctx, ln, node); done <- err }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("attach succeeded with an ended context")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("attach did not return after its context ended")
	}
}

// A parent deadline is an error, not the quiet end of an idle drain.
func TestDrainReportsAnEndedContext(t *testing.T) {
	f := newFixture(t, 1)
	ended, cancel := context.WithDeadline(f.ctx, time.Now().Add(-time.Second))
	defer cancel()
	if events, err := drain(ended, f.clients[0]); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain returned %q and error %v, want the context's deadline", events, err)
	}
	if events, err := drain(f.ctx, f.clients[0]); err != nil || len(events) != 0 {
		t.Fatalf("an idle drain returned %q and error %v, want nothing and no error", events, err)
	}
}

// drain releases every event it receives, even when it then returns the parent's cancellation. The parent here is
// canceled by Err alone, so the receive itself still succeeds, and the next event must be admitted afterwards.
type errCtx struct{ context.Context }

func (errCtx) Err() error { return context.Canceled }

func TestDrainReleasesTheEventItReceivedBeforeCanceling(t *testing.T) {
	f := newFixture(t, 1)
	f.subscribe(t, 0, "news")
	if left, err := f.hub.Publish(f.ctx, "news", []byte("1")); err != nil || len(left) > 0 {
		t.Fatalf("first publish: %d unreached, %v", len(left), err)
	}
	if _, err := drain(errCtx{f.ctx}, f.clients[0]); !errors.Is(err, context.Canceled) {
		t.Fatalf("drain error %v, want the cancellation", err)
	}
	short, cancel := context.WithTimeout(f.ctx, 2*time.Second)
	defer cancel()
	if left, err := f.hub.Publish(short, "news", []byte("2")); err != nil || len(left) > 0 {
		t.Fatalf("the window is still held: %d unreached, %v", len(left), err)
	}
}

// A worker that never reads its acknowledgments is closed once one cannot be sent, and leaves its topics.
func TestUnreadAcknowledgmentsCloseThePeer(t *testing.T) {
	f := newFixtureAck(t, 1, 50*time.Millisecond)
	ctl := f.clients[0].conn.Channel("control")
	for range 12 { // the control window holds 8 unread answers
		// This worker reads nothing, so once the hub closes it the worker cannot see that and a send can wait
		// for credit that never comes. Each send is therefore bounded.
		sctx, cancel := context.WithTimeout(f.ctx, 300*time.Millisecond)
		err := ctl.Send(sctx, []byte("sub"), []byte("news"))
		cancel()
		if err != nil {
			break
		}
	}
	select {
	case <-f.peers[0].Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the hub kept a peer that cannot take its acknowledgments")
	}
	f.waitMembers(t, 0)
}

// An event whose subscribers were fixed before an unsubscribe was acknowledged still arrives afterwards, as the
// envelope page says; events published after the acknowledgment do not.
func TestInFlightEventSurvivesUnsubscribe(t *testing.T) {
	f := newFixture(t, 1)
	f.subscribe(t, 0, "news")
	inFlight := f.hub.subscribers("news") // what a Publish that began just before the unsubscribe would hold
	if err := f.clients[0].request(f.ctx, "unsub", "news"); err != nil {
		t.Fatal(err)
	}
	if left, err := send(f.ctx, f.hub.node.Channel("events"), inFlight, []byte("news"), []byte("late")); err != nil || len(left) > 0 {
		t.Fatalf("in-flight send: %d unreached, %v", len(left), err)
	}
	if got := f.take(t, 0, 5*time.Second); got != "news: late" {
		t.Fatalf("the in-flight event arrived as %q", got)
	}
	if left, err := f.hub.Publish(f.ctx, "news", []byte("after")); err != nil || len(left) > 0 {
		t.Fatalf("publish after the acknowledgment: %d unreached, %v", len(left), err)
	}
	if got := f.take(t, 0, 300*time.Millisecond); got != "" {
		t.Fatalf("an event published after the acknowledgment arrived: %q", got)
	}
}

// A malformed envelope is refused, and the hub keeps serving.
func TestMalformedEnvelopeIsRefused(t *testing.T) {
	f := newFixture(t, 1)
	if err := f.clients[0].request(f.ctx, "bogus", "news"); err == nil {
		t.Fatal("an unknown verb was accepted")
	}
	f.subscribe(t, 0, "news")
}
