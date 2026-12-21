package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/plectohq/plecto"
)

// authorize is the caller's decision about who may attach. Plecto never infers identity from a
// channel name or address; this example accepts loopback peers only.
func authorize(nc net.Conn) bool {
	host, _, err := net.SplitHostPort(nc.RemoteAddr().String())
	ip := net.ParseIP(host)
	return err == nil && ip != nil && ip.IsLoopback()
}

// client is a worker's end of its connection to the hub.
type client struct{ conn *plecto.Conn }

// attach starts a worker and brings it into the node: the caller accepts the connection, decides with
// authorize whether it may attach, and only then hands it to Node.Attach.
func attach(ctx context.Context, ln net.Listener, node *plecto.Node) (*plecto.Peer, *client, error) {
	type dialed struct {
		c   *client
		err error
	}
	joined := make(chan dialed, 1) // the worker's negotiation finishes only once the node attaches it
	go func() {
		c, err := dial(ctx, ln.Addr().String())
		joined <- dialed{c, err}
	}()
	tcp, ok := ln.(*net.TCPListener)
	if !ok {
		return nil, nil, errors.New("listener is not TCP")
	}
	stop := context.AfterFunc(ctx, func() { _ = tcp.SetDeadline(time.Now()) }) // ends Accept when ctx ends
	nc, err := ln.Accept()
	stop()
	if err != nil {
		return nil, nil, err
	}
	if !authorize(nc) {
		_ = nc.Close()
		return nil, nil, fmt.Errorf("%s refused by authorize", nc.RemoteAddr())
	}
	p, err := node.Attach(ctx, nc)
	if err != nil {
		return nil, nil, err
	}
	j := <-joined
	return p, j.c, j.err
}

func dial(ctx context.Context, addr string) (*client, error) {
	nc, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	conn, err := plecto.NewConn(ctx, nc, config())
	if err != nil {
		return nil, err
	}
	go func() { <-ctx.Done(); _ = conn.Close() }()
	return &client{conn}, nil
}

// request sends a subscribe or unsubscribe envelope and waits for the hub's ["ok", topic] answer.
func (c *client) request(ctx context.Context, verb, topic string) error {
	ctl := c.conn.Channel("control")
	if err := ctl.Send(ctx, []byte(verb), []byte(topic)); err != nil {
		return err
	}
	d, err := ctl.Receive(ctx)
	if err != nil {
		return err
	}
	defer d.Release()
	if p := d.Parts(); len(p) != 2 || string(p[0]) != "ok" || string(p[1]) != topic {
		return fmt.Errorf("%s %s refused: %q", verb, topic, p)
	}
	return nil
}

// next receives one event envelope [topic, body]. The caller releases the delivery.
func (c *client) next(ctx context.Context) (topic, body string, d *plecto.Delivery, err error) {
	if d, err = c.conn.Channel("events").Receive(ctx); err != nil {
		return "", "", nil, err
	}
	p := d.Parts()
	if len(p) != 2 {
		d.Release()
		return "", "", nil, fmt.Errorf("event has %d parts, want 2", len(p))
	}
	return string(p[0]), string(p[1]), d, nil
}
