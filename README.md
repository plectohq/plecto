# Plecto

Plecto is a brokerless peer messaging library. A `Node` accepts caller-authorized peers, routes messages by channel,
and sends to selected peers. The caller supplies a `net.Conn` for each attachment.

```go
node, err := plecto.NewNode(plecto.Config{Channels: []plecto.ChannelConfig{{Name: "control"}}})
if err != nil {
	return err
}
defer node.Close()

peer, err := node.Attach(ctx, netConn)
if err != nil {
	return err
}
_ = peer
```

For a single connection without Node peer routing, use `NewConn`. The controller and worker example is in
[`examples/controller`](examples/controller). See [`docs/wire-0.1.md`](docs/wire-0.1.md) for the experimental wire
protocol.

Run the tests with:

```sh
go test ./...
```
