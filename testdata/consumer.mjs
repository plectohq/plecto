// A consumer of the installed package: it imports "plecto" by name and nothing from the repository.
import assert from 'node:assert/strict';
import { createConnection } from 'node:net';

import { createNode } from 'plecto';

const signal = AbortSignal.timeout(10_000);
const connect = () => new Promise((resolve, reject) => {
  const socket = createConnection({ host: '127.0.0.1', port: Number(process.argv[2]) }, () => resolve(socket));
  socket.once('error', reject);
});

const limits = { windowBytes: 64 << 10, windowMessages: 1 };
const node = await createNode({ channels: [{ name: 'control', ...limits }, { name: 'preview', ...limits }] });
const peer = await node.attach(await connect(), { signal });
assert.deepEqual(node.peers(), [peer]);
await assert.rejects(node.attach(await connect()), { code: 'busy' });

// Echo rounds with a one-message window on each side: a second round on a channel needs both releases to have
// returned credit. The last message is longer than one DATA frame.
for (const name of ['control', 'preview', 'control', 'preview']) {
  const channel = node.channel(name);
  const delivery = await channel.receive({ signal });
  assert.equal(delivery.peer, peer);
  assert.equal(delivery.parts.length, 2);
  await channel.sendTo(delivery.peer, delivery.parts, { signal });
  delivery.release();
}

// Go closes its side; this side must see the loss.
assert.equal((await peer.done).code, 'eof');
assert.deepEqual(node.peers(), []);
await node.close();
console.log('ok');
