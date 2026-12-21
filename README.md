# Plecto

Plecto is a brokerless peer messaging library. A `Node` manages attached `Peer` connections and routes messages by
channel. The caller supplies and authorizes a `net.Conn` for each attachment. `NodeChannel.TrySend` reports whether
the message was accepted for sending; acceptance does not mean the peer received it.

See [`examples/controller`](examples/controller) for runnable Node and Peer code, and
[`docs/wire-0.1.md`](docs/wire-0.1.md) for the experimental wire protocol.

Run the tests with:

```sh
go test ./...
```
