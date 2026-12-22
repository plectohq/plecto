# Plecto

Plecto is a brokerless peer messaging library. A `Node` manages attached `Peer` connections and routes messages by
channel. The caller supplies and authorizes a `net.Conn` for each attachment. `NodeChannel.TrySend` reports whether
the message was accepted for sending; acceptance does not mean the peer received it.

See [`examples/controller`](examples/controller) for runnable Node and Peer code, and
[`docs/wire-0.1.md`](docs/wire-0.1.md) for the experimental wire protocol.

## JavaScript

The repository root is also an npm package for Node.js, tested with versions 18 and 22. It is not published to a
registry; build a tarball with `npm pack` and install that file. A `Node` holds one live peer at a time in this
version.

```js
import { createNode } from 'plecto';

const node = await createNode({ channels: [{ name: 'control' }] });
const peer = await node.attach(socket); // a connected, authorized net.Socket
const control = node.channel('control');
await control.sendTo(peer, [Buffer.from('hello')]);
const delivery = await control.receive();
delivery.release();
await node.close();
```

Run the tests with:

```sh
go test ./...
```
