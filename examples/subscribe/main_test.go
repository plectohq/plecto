package main

import (
	"context"
	"errors"
	"net"
	"reflect"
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
func newFixture(t *testing.T, n int) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	hub, err := newHub(ctx)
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

// take returns the next event a worker receives within d, released, or "" if none arrives.
func (f *fixture) take(worker int, d time.Duration) string {
	ctx, cancel := context.WithTimeout(f.ctx, d)
	defer cancel()
	topic, body, dl, err := f.clients[worker].next(ctx)
	if err != nil {
		return ""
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
	if left, err := f.hub.Publish(f.ctx, "news", []byte("1")); err != nil || len(left) > 0 || f.take(0, 5*time.Second) != "news: 1" {
		t.Fatalf("subscribed: %d unreached, %v", len(left), err)
	}
	if err := f.clients[0].request(f.ctx, "unsub", "news"); err != nil {
		t.Fatal(err)
	}
	if left, err := f.hub.Publish(f.ctx, "news", []byte("2")); err != nil || len(left) > 0 {
		t.Fatalf("no subscribers is not an error: %d unreached, %v", len(left), err)
	}
	if got := f.take(0, 300*time.Millisecond); got != "" {
		t.Fatalf("an unsubscribed worker received %q", got)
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
	if got := f.take(1, 5*time.Second); got != "news: 1" {
		t.Fatalf("worker 1 received %q", got)
	}
	short, cancel := context.WithTimeout(f.ctx, 300*time.Millisecond)
	defer cancel()
	left, err := f.hub.Publish(short, "news", []byte("2"))
	if !errors.Is(err, context.DeadlineExceeded) || len(left) != 1 || left[0] != f.peers[0] {
		t.Fatalf("%d unreached, %v; want only the slow subscriber and the deadline", len(left), err)
	}
	if got := f.take(1, 5*time.Second); got != "news: 2" {
		t.Fatalf("worker 1 received %q while worker 0 held its event", got)
	}
	held.Release()
	if left, err := send(f.ctx, f.hub.node.Channel("events"), left, []byte("news"), []byte("2")); err != nil || len(left) > 0 {
		t.Fatalf("retry: %d unreached, %v", len(left), err)
	}
	if got := f.take(0, 5*time.Second); got != "news: 2" {
		t.Fatalf("worker 0 received %q after the release", got)
	}
	if got := f.take(1, 300*time.Millisecond); got != "" {
		t.Fatalf("the retry duplicated a message to worker 1: %q", got)
	}
}

// A lost subscriber leaves the topic, without an error, and the others keep receiving.
func TestLostSubscriberLeavesTheTopic(t *testing.T) {
	f := newFixture(t, 2)
	f.subscribe(t, 0, "news")
	f.subscribe(t, 1, "news")
	_ = f.clients[1].conn.Close()
	<-f.peers[1].Done()
	if left, err := f.hub.Publish(f.ctx, "news", []byte("1")); err != nil || len(left) > 0 {
		t.Fatalf("publish after loss: %d unreached, %v", len(left), err)
	}
	if got := f.take(0, 5*time.Second); got != "news: 1" {
		t.Fatalf("the surviving subscriber received %q", got)
	}
	f.hub.mu.Lock()
	defer f.hub.mu.Unlock()
	if n := len(f.hub.subs["news"]); n != 1 {
		t.Fatalf("%d members left on the topic, want 1", n)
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
