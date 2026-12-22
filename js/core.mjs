// One instance of the Wasm messaging core: its configuration, event and action records, clock and buffer
// handles. A Node owns exactly one Core; every peer of that Node runs on it.
import { readFile } from 'node:fs/promises';

import * as abi from './abi_gen.mjs';

const wasmURL = new URL('../internal/coregen/core.wasm', import.meta.url);

// Buffer handles 0-31 hold inbound payloads and 32-63 outbound ones, so neither direction starves the other.
export const receiveSlots = 32;

export class Core {
  #exports;
  #start = process.hrtime.bigint();
  #now = 0n;
  #used = new Array(abi.MAX_CONNECTIONS).fill(false);
  #generations = new Array(abi.MAX_CONNECTIONS).fill(0);
  #buffers = new Map();

  // load instantiates the core and configures a bounded number of connection slots with the given channels.
  static async load({ channels, maxPeers, negotiationMicros, assemblyMicros }) {
    const { instance } = await WebAssembly.instantiate(await readFile(wasmURL));
    const core = new Core();
    core.#exports = instance.exports;
    if (instance.exports.abi_version() !== abi.REVISION) throw new Error('plecto: core ABI revision mismatch');
    core.#init(channels, maxPeers, negotiationMicros, assemblyMicros);
    return core;
  }

  #init(channels, maxPeers, negotiationMicros, assemblyMicros) {
    const names = channels.map((channel) => Buffer.from(channel.name, 'ascii'));
    const size = names.reduce((sum, name) => sum + abi.CONFIG_DECLARATION_SIZE + name.length, abi.CONFIG_SIZE);
    if (size > abi.CAPACITY_CONFIG) throw new Error('plecto: too many channels');
    const config = Buffer.alloc(size);
    const bytes = channels.reduce((sum, channel) => sum + channel.windowBytes, 0);
    const slots = channels.reduce((sum, channel) => sum + channel.windowMessages, 0);
    config.writeUInt32LE(maxPeers, abi.CONFIG_CONNECTION_SLOTS);
    config.writeUInt32LE(channels.length, abi.CONFIG_DECLARATION_COUNT);
    config.writeUInt32LE(negotiationMicros, abi.CONFIG_NEGOTIATION_TIMEOUT_MICROS);
    config.writeBigUInt64LE(BigInt(bytes * maxPeers), abi.CONFIG_RECEIVE_PAYLOAD_LOW);
    config.writeBigUInt64LE(BigInt(slots * maxPeers), abi.CONFIG_RECEIVE_SLOTS_LOW);
    config.writeBigUInt64LE(BigInt(slots * 512 * maxPeers), abi.CONFIG_RECEIVE_METADATA_LOW);
    config.writeBigUInt64LE(BigInt(assemblyMicros), abi.CONFIG_ASSEMBLY_TIMEOUT_MICROS_LOW);
    let next = abi.CONFIG_SIZE;
    channels.forEach((channel, index) => {
      config.writeUInt32LE(index + 1, next + abi.CONFIG_DECLARATION_CHANNEL);
      config.writeUInt32LE(channel.windowBytes, next + abi.CONFIG_DECLARATION_WINDOW_BYTES);
      config.writeUInt32LE(channel.windowMessages, next + abi.CONFIG_DECLARATION_WINDOW_MESSAGES);
      config.writeUInt32LE(channel.maxMessageBytes, next + abi.CONFIG_DECLARATION_MESSAGE_BYTES);
      config.writeUInt32LE(names[index].length, next + abi.CONFIG_DECLARATION_NAME_BYTES);
      names[index].copy(config, next + abi.CONFIG_DECLARATION_SIZE);
      next += abi.CONFIG_DECLARATION_SIZE + names[index].length;
    });
    this.#region(abi.REGION_CONFIG, config.length).set(config);
    const status = this.#exports.init(config.length) | 0;
    if (status !== 0) throw new Error(`plecto: core rejected the configuration (${status})`);
  }

  #region(id, length) {
    return new Uint8Array(this.#exports.memory.buffer, this.#exports.region(id), length);
  }

  // now is monotonic microseconds, strictly increasing across steps.
  now() {
    return this.#now;
  }

  // step gives the core one event and returns its actions. Action metadata is copied out of Wasm memory.
  step({ kind, op = 0, slot = 0, generation, channel = 0, meta = Buffer.alloc(0) }) {
    const record = Buffer.alloc(abi.RECORD_SIZE);
    record.writeUInt32LE(kind, abi.RECORD_KIND);
    record.writeUInt32LE(op, abi.RECORD_OPERATION_ID);
    record.writeUInt32LE(slot, abi.RECORD_CONNECTION_SLOT);
    record.writeUInt32LE(generation, abi.RECORD_GENERATION);
    record.writeUInt32LE(channel, abi.RECORD_LOCAL_CHANNEL_ID);
    record.writeUInt32LE(meta.length, abi.RECORD_METADATA_BYTES);
    this.#region(abi.REGION_EVENTS, record.length).set(record);
    this.#region(abi.REGION_INPUT_METADATA, meta.length).set(meta);
    const elapsed = (process.hrtime.bigint() - this.#start) / 1000n;
    this.#now = elapsed > this.#now ? elapsed : this.#now + 1n;
    const count = this.#exports.step(1, meta.length, Number(this.#now & 0xffffffffn), Number(this.#now >> 32n)) | 0;
    if (count < 0 || count > abi.ACTIONS_PER_EVENT) throw new Error(`plecto: core step returned ${count}`);
    const records = Buffer.from(this.#region(abi.REGION_ACTIONS, count * abi.RECORD_SIZE));
    return Array.from({ length: count }, (_, index) => {
      const at = index * abi.RECORD_SIZE;
      const offset = records.readUInt32LE(at + abi.RECORD_METADATA_OFFSET);
      const length = records.readUInt32LE(at + abi.RECORD_METADATA_BYTES);
      if (offset + length > abi.CAPACITY_OUTPUT_METADATA) throw new Error('plecto: action metadata exceeds its region');
      const output = this.#region(abi.REGION_OUTPUT_METADATA, offset + length);
      return {
        kind: records.readUInt32LE(at + abi.RECORD_KIND),
        op: records.readUInt32LE(at + abi.RECORD_OPERATION_ID),
        slot: records.readUInt32LE(at + abi.RECORD_CONNECTION_SLOT),
        channel: records.readUInt32LE(at + abi.RECORD_LOCAL_CHANNEL_ID),
        meta: Buffer.from(output.subarray(offset, offset + length)),
      };
    });
  }

  // alloc pins buffer under a free handle in [low, high), or returns null when the range is full.
  alloc(low, high, buffer) {
    for (let slot = low; slot < high; slot += 1) {
      if (this.#used[slot] || this.#generations[slot] === 0xffffffff) continue;
      this.#used[slot] = true;
      this.#generations[slot] += 1;
      const handle = { slot, generation: this.#generations[slot] };
      this.#buffers.set(`${handle.slot}/${handle.generation}`, buffer);
      return handle;
    }
    return null;
  }

  buffer(slot, generation) {
    return this.#buffers.get(`${slot}/${generation}`);
  }

  // free drops a pinned buffer. Unknown handles are ignored.
  free(slot, generation) {
    if (!this.#buffers.delete(`${slot}/${generation}`)) return false;
    this.#used[slot] = false;
    return true;
  }
}
