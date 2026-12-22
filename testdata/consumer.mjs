// A consumer of the installed package: it imports "plecto" by name and nothing from the repository.
import assert from 'node:assert/strict';
import { once } from 'node:events';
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
const second = await node.attach(await connect(), { signal });
assert.deepEqual(node.peers(), [peer, second]);
const describeClose = (error) => {
  const cause = error.cause ? `${error.cause.name}: ${error.cause.message}` : 'none';
  return `${error.code}: ${error.message}; cause=${cause}`.replace(/[\r\n]/g, ' ').slice(0, 400);
};

// Echo rounds with a one-message window on each side: a second round on a channel needs both releases to have
// returned credit. The last message is longer than one DATA frame.
for (const [name, target] of [['control', peer], ['preview', second], ['control', second], ['preview', peer]]) {
  const channel = node.channel(name);
  const delivery = await channel.receive({ signal });
  assert.equal(delivery.parts.length, 2);
  assert.equal(delivery.peer, target);
  await channel.sendTo(target, delivery.parts, { signal });
  delivery.release();
}

// Go closes peer0, then asks this consumer to reconnect while peer1 stays live.
const peerDone = await peer.done;
process.stdout.write(`peer0 done ${describeClose(peerDone)}\n`);
assert.ok(peerDone.code === 'eof' ||
  (peerDone.code === 'transport' && peerDone.cause?.code === 'ECONNRESET'), describeClose(peerDone));
process.stdout.write('peer0 closed\n');
await once(process.stdin, 'data');
const replacement = await node.attach(await connect(), { signal });
assert.equal(replacement.slot, peer.slot);
assert.ok(replacement.generation > peer.generation);
process.stdout.write('replacement ready\n');
for (const target of [second, replacement]) {
  const delivery = await node.channel('control').receive({ signal });
  assert.equal(delivery.peer, target);
  await node.channel('control').sendTo(target, delivery.parts, { signal });
  delivery.release();
}

// Go closes its side; this side must see the loss.
const secondDone = await second.done;
process.stdout.write(`peer1 done ${describeClose(secondDone)}\n`);
assert.equal(secondDone.code, 'eof');
const replacementDone = await replacement.done;
process.stdout.write(`replacement done ${describeClose(replacementDone)}\n`);
assert.ok(replacementDone.code === 'eof' ||
  (replacementDone.code === 'transport' && replacementDone.cause?.code === 'ECONNRESET'), describeClose(replacementDone));
assert.deepEqual(node.peers(), []);
await node.close();
console.log('ok');
