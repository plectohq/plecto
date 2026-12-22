import { createConnection } from 'node:net';

import { Core, receiveSlots } from './node_modules/plecto/js/core.mjs';
import * as abi from './node_modules/plecto/js/abi_gen.mjs';
import { createNode } from 'plecto';

let pinned = null;
let blockedAttempts = 0;
let frees = 0;
const alloc = Core.prototype.alloc;
const free = Core.prototype.free;
Core.prototype.alloc = function (low, high, buffer) {
  if (low === receiveSlots && high === abi.MAX_CONNECTIONS) {
    if (pinned) {
      blockedAttempts += 1;
      return null;
    }
    pinned = alloc.call(this, low, high, buffer);
    return pinned;
  }
  return alloc.call(this, low, high, buffer);
};
Core.prototype.free = function (slot, generation) {
  const released = free.call(this, slot, generation);
  if (released && pinned?.slot === slot && pinned.generation === generation) {
    pinned = null;
    frees += 1;
  }
  return released;
};

const connect = () => new Promise((resolve, reject) => {
  const socket = createConnection({ host: '127.0.0.1', port: Number(process.argv[2]) });
  socket.once('connect', () => resolve(socket));
  socket.once('error', reject);
});
const node = await createNode({
  channels: [{ name: 'control', windowBytes: 64 << 10, windowMessages: 1 }],
});
const peers = await Promise.all(Array.from({ length: 2 }, async () => node.attach(await connect())));
const sends = [
  node.channel('control').sendTo(peers[0], [Buffer.from('from-a')]),
  node.channel('control').sendTo(peers[1], [Buffer.from('from-b')]),
];
await Promise.all(sends);
const deadline = Date.now() + 5000;
while (frees < 2 && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 10));
if (blockedAttempts < 1 || frees !== 2) {
  throw new Error(`outbound handle attempts=${blockedAttempts}, frees=${frees}`);
}
console.log('all sent');
await node.close();
