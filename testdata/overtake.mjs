// A consumer of the installed package: a small control message must get past a large preview that is in flight,
// first from Go to JavaScript and then back.
import assert from 'node:assert/strict';
import { createConnection } from 'node:net';

import { createNode } from 'plecto';

const signal = AbortSignal.timeout(20_000);
const socket = createConnection({ host: '127.0.0.1', port: Number(process.argv[2]) });
await new Promise((resolve, reject) => socket.once('connect', resolve).once('error', reject));

// One message per channel window, so a held delivery cannot be what orders the two.
const limits = { windowMessages: 1 };
const node = await createNode({ channels: [{ name: 'control', ...limits }, { name: 'preview', ...limits }] });
const preview = node.channel('preview');
const control = node.channel('control');
const peer = await node.attach(socket, { signal });
const pattern = (length) => Buffer.alloc(length, '0123456789');

const arrived = [];
const receive = (channel) => channel.receive({ signal }).then((delivery) => {
  arrived.push(channel.name);
  return delivery;
});
const [large, small] = await Promise.all([receive(preview), receive(control)]);
assert.deepEqual(arrived, ['control', 'preview'], 'control must arrive before the preview completes');
assert.deepEqual(small.parts.map(String), ['stop']);
assert.equal(large.parts.length, 1);
assert.ok(large.parts[0].equals(pattern(1 << 20)), 'preview payload differs');
small.release();
large.release();

// Both windows hold one message, so these arrive only if both releases returned credit.
for (const channel of [preview, control]) {
  const delivery = await channel.receive({ signal });
  assert.deepEqual(delivery.parts.map(String), ['again']);
  delivery.release();
}
// The other direction. Queue control while the preview's second frame is being written, then hold a later frame
// until Go says on stdin that it has the control message, so the preview cannot have finished by then. Without
// that message the frame stays held and Go's receive times out.
const write = socket.write.bind(socket);
const resumed = new Promise((resolve) => process.stdin.once('data', resolve));
let frames = 0;
let urgent;
socket.write = (chunk, done) => {
  if (chunk.length > 16000) frames += 1;
  if (frames === 2) urgent ??= control.sendTo(peer, [Buffer.from('stop')], { signal });
  if (frames !== 10 || chunk.length <= 16000) return write(chunk, done);
  resumed.then(() => write(chunk, done));
  return true;
};
await preview.sendTo(peer, [pattern(1 << 20)], { signal });
await urgent;
process.stdin.destroy();
for (const channel of [preview, control]) await channel.sendTo(peer, [Buffer.from('again')], { signal });

await peer.done; // Go may close before it has read the last credit, so the reason can be a reset
await node.close();
console.log('ok');
