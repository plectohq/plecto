// Plecto for JavaScript: one Node runs a Wasm messaging core for its configured peers and drives each stream the
// caller has already connected and authorized.
import * as abi from './abi_gen.mjs';
import { Core, receiveSlots } from './core.mjs';

const maxMessageBytes = 16 << 20;
const maxReadBytes = 256;
const maxWaitingSends = 64; // per channel
const maxWaitingBytes = 8 << 20; // per peer
const noBuffer = 0xffffffff;
// Refusal reasons in send_result.
const [notReady, busy, unmatched, messageLimit, frameLimit, noCredit] = [1, 2, 3, 4, 5, 6];
const readActions = [
  abi.ACTION_READ_HEADER, abi.ACTION_READ_HELLO, abi.ACTION_READ_DECLARATION,
  abi.ACTION_READ_DATA_METADATA, abi.ACTION_READ_PAYLOAD,
];
const closeCodes = {
  [abi.CLOSE_EOF]: 'eof',
  [abi.CLOSE_TRUNCATED]: 'truncated',
  [abi.CLOSE_PROTOCOL]: 'protocol',
  [abi.CLOSE_TIMEOUT]: 'timeout',
};

// PlectoError.code is one of closed, eof, truncated, protocol, timeout, transport, refused, overloaded,
// too_large, no_channel or busy.
export class PlectoError extends Error {
  constructor(code, message, options) {
    super(`plecto: ${message}`, options);
    this.name = 'PlectoError';
    this.code = code;
  }
}

function u32(value) {
  const bytes = Buffer.alloc(4);
  bytes.writeUInt32LE(value);
  return bytes;
}

function positive(value, max, name) {
  if (!Number.isInteger(value) || value < 1 || value > max) throw new RangeError(`plecto: invalid ${name}`);
  return value;
}

// abortable settles with the promise built by start, or rejects with the signal's reason if it aborts first.
function abortable(signal, start) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    let cancel;
    const onAbort = () => {
      cancel?.();
      reject(signal.reason);
    };
    const done = (settle) => (value) => {
      signal?.removeEventListener('abort', onAbort);
      settle(value);
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    cancel = start(done(resolve), done(reject));
  });
}

// createNode declares the channels every attached stream carries. Each channel takes a name and, optionally,
// windowBytes, windowMessages and maxMessageBytes, which are the receive limits granted to the peer.
export async function createNode({
  channels,
  maxSendMessageBytes = 1 << 20,
  maxPeers = 2,
  negotiationTimeoutMs = 10_000,
  assemblyTimeoutMs = 10_000,
}) {
  if (!Array.isArray(channels) || channels.length < 1) throw new RangeError('plecto: at least one channel is needed');
  const declared = channels.map(({ name, windowBytes = 1 << 20, windowMessages = 8, maxMessageBytes: max }) => {
    if (typeof name !== 'string' || !/^[A-Za-z0-9._/-]{1,128}$/.test(name)) {
      throw new RangeError('plecto: invalid channel name');
    }
    positive(windowBytes, 64 << 20, 'windowBytes');
    positive(windowMessages, receiveSlots, 'windowMessages');
    const limit = max ?? Math.min(windowBytes, maxMessageBytes);
    positive(limit, Math.min(windowBytes, maxMessageBytes), 'maxMessageBytes');
    return { name, windowBytes, windowMessages, maxMessageBytes: limit };
  });
  if (new Set(declared.map((channel) => channel.name)).size !== declared.length) {
    throw new RangeError('plecto: duplicate channel name');
  }
  if (declared.reduce((sum, channel) => sum + channel.windowMessages, 0) > receiveSlots) {
    throw new RangeError('plecto: channel windows exceed the 32 inbound message slots');
  }
  positive(maxPeers, abi.MAX_CONNECTIONS, 'maxPeers');
  const core = await Core.load({
    channels: declared,
    maxPeers,
    negotiationMicros: positive(negotiationTimeoutMs, 3_600_000, 'negotiationTimeoutMs') * 1000,
    assemblyMicros: positive(assemblyTimeoutMs, 3_600_000, 'assemblyTimeoutMs') * 1000,
  });
  return new Node(core, declared, positive(maxSendMessageBytes, maxMessageBytes, 'maxSendMessageBytes'), maxPeers);
}

class Node {
  #core;
  #channels;
  #maxPeers;
  #peers = new Map();
  #generations = new Uint32Array(abi.MAX_CONNECTIONS);
  #events = [];
  #stepping = false;
  #wakeScheduled = false;
  #closed = false;

  constructor(core, declared, maxSend, maxPeers) {
    this.#core = core;
    this.#maxPeers = maxPeers;
    this.#channels = new Map(declared.map((channel, index) =>
      [channel.name, new Channel(this, channel.name, index + 1, maxSend)]));
  }

  // attach negotiates over socket and returns the ready Peer. It takes ownership of socket and destroys it on
  // every error. It is refused when the configured peer slots are full.
  async attach(socket, { signal } = {}) {
    let refusal;
    if (this.#closed) refusal = new PlectoError('closed', 'node is closed');
    else if (signal?.aborted) refusal = signal.reason;
    let slot = -1;
    if (!refusal) {
      for (let i = 0; i < this.#maxPeers; i += 1) {
        if (!this.#peers.has(i) && this.#generations[i] < 0xffffffff) { slot = i; break; }
      }
      if (slot < 0) refusal = new PlectoError('busy', 'no connection slot is available');
    }
    if (refusal) {
      socket.destroy();
      throw refusal;
    }
    const generation = ++this.#generations[slot];
    const peer = new Peer(this, this.#core, slot, generation, socket, [...this.#channels.values()]);
    this.#peers.set(slot, peer);
    try {
      await abortable(signal, (resolve, reject) => {
        peer.ready.then(resolve, reject);
        peer.start();
      });
    } catch (error) {
      await peer.close();
      throw error;
    }
    return peer;
  }

  channel(name) {
    return this.#channels.get(name);
  }

  peers() {
    return [...this.#peers.values()].filter((peer) => peer.live);
  }

  step(peer, event) {
    this.#events.push({ peer, event });
    if (this.#stepping) return;
    this.#stepping = true;
    try {
      while (this.#events.length) {
        const next = this.#events.shift();
        for (const action of this.#core.step({ ...next.event, slot: next.peer.slot,
          generation: next.peer.generation })) {
          const target = this.#peers.get(action.slot);
          if (!target) throw new PlectoError('protocol', `core action targets unused peer slot ${action.slot}`);
          target.dispatch(action);
        }
      }
    } finally {
      this.#stepping = false;
    }
  }

  retire(peer) {
    if (peer.idle && this.#peers.get(peer.slot) === peer) this.#peers.delete(peer.slot);
  }

  free(slot, generation) {
    if (!this.#core.free(slot, generation) || slot < receiveSlots || this.#wakeScheduled) return;
    this.#wakeScheduled = true;
    queueMicrotask(() => {
      this.#wakeScheduled = false;
      for (const peer of this.#peers.values()) peer.wakeForBuffer();
    });
  }

  // close closes the peer, rejects pending receives and releases queued messages.
  async close() {
    this.#closed = true;
    for (const channel of this.#channels.values()) channel.shutdown();
    await Promise.all([...this.#peers.values()].map((peer) => peer.close()));
  }
}

class Channel {
  #node;
  #maxSend;
  #queue = [];
  #receivers = [];
  #closed = false;

  constructor(node, name, id, maxSend) {
    this.#node = node;
    this.#maxSend = maxSend;
    this.name = name;
    this.id = id;
  }

  // receive resolves with the next Delivery. Call release() on it to return the peer's credit.
  receive({ signal } = {}) {
    return abortable(signal, (resolve, reject) => {
      if (this.#closed) reject(new PlectoError('closed', 'node is closed'));
      else if (this.#queue.length) resolve(this.#queue.shift());
      else {
        const receiver = { resolve, reject };
        this.#receivers.push(receiver);
        return () => this.#receivers.splice(this.#receivers.indexOf(receiver), 1);
      }
      return undefined;
    });
  }

  // sendTo copies parts and resolves once they are written to the stream, which does not mean the peer got them.
  // It waits for the peer's credit. Aborting after the core accepted the message does not take it back.
  sendTo(peer, parts, { signal } = {}) {
    return abortable(signal, (resolve, reject) => {
      if (!(peer instanceof Peer) || peer.node !== this.#node) {
        reject(new TypeError('plecto: peer does not belong to this Node'));
        return undefined;
      }
      if (!Array.isArray(parts) || parts.length < 1 || parts.length > 64 ||
          !parts.every((part) => part instanceof Uint8Array)) {
        reject(new TypeError('plecto: a message is 1 to 64 Uint8Array parts'));
        return undefined;
      }
      if (parts.reduce((sum, part) => sum + part.length, 0) > this.#maxSend) {
        reject(new PlectoError('too_large', 'message exceeds maxSendMessageBytes'));
        return undefined;
      }
      return peer.send(this.id, parts, resolve, reject);
    });
  }

  deliver(delivery) {
    if (this.#closed) delivery.release();
    else if (this.#receivers.length) this.#receivers.shift().resolve(delivery);
    else this.#queue.push(delivery);
  }

  shutdown() {
    this.#closed = true;
    for (const receiver of this.#receivers.splice(0)) receiver.reject(new PlectoError('closed', 'node is closed'));
    for (const delivery of this.#queue.splice(0)) delivery.release();
  }
}

// Peer is one attached stream. A later attach makes a new Peer with a higher generation.
//
// pump is the only code that steps the core. It handles the core's own follow-up work (events, then writes, then
// waiting sends) before any outside input, so a read completion is never handled while a frame is half written.
class Peer {
  #core;
  #socket;
  #channels;
  #events = [];
  #writes = [];
  #reads = [];
  #inbox = [];
  #read = null; // the one outstanding stream read
  #sends; // waiting sends per channel
  #waitingBytes = 0;
  #inflight = new Map();
  #results = new Map();
  #timers = new Map();
  #nextSend = 0;
  #turn = 0;
  #held = 0;
  #pumping = false;
  #isReady = false;
  #closing = null;
  #closeSent = false;
  #settled = false;
  #ended = false;
  #dead = false;
  #blockedOnBuffer = false;

  constructor(node, core, slot, generation, socket, channels) {
    this.#core = core;
    this.#socket = socket;
    this.#channels = channels;
    this.#sends = channels.map(() => []);
    this.generation = generation;
    this.slot = slot;
    this.node = node;
    this.ready = new Promise((resolve, reject) => {
      this.onReady = resolve;
      this.onRefused = reject;
    });
    this.ready.catch(() => {});
    // done resolves with the reason once the peer is lost or closed.
    this.done = new Promise((resolve) => { this.onDone = resolve; });
  }

  get live() {
    return this.#isReady && !this.#closing;
  }

  get idle() {
    return this.#settled && this.#held === 0;
  }

  start() {
    this.#socket.on('readable', () => this.#tryRead());
    this.#socket.on('end', () => {
      this.#ended = true;
      this.#tryRead();
    });
    this.#socket.on('error', (error) => this.#fail(abi.CLOSE_READ_ERROR, error));
    this.#socket.on('close', () => {
      if (!this.#ended) this.#fail(abi.CLOSE_READ_ERROR);
    });
    this.#events.push({ kind: abi.EVENT_ATTACH });
    this.#pump();
  }

  close() {
    this.#fail(abi.CLOSE_CANCELED, new PlectoError('closed', 'peer is closed'));
    return this.done.then(() => {});
  }

  send(channel, parts, resolve, reject) {
    const payload = Buffer.concat(parts);
    const queue = this.#sends[channel - 1];
    if (this.#closing) reject(this.#closing.error);
    else if (queue.length >= maxWaitingSends || this.#waitingBytes + payload.length > maxWaitingBytes) {
      reject(new PlectoError('overloaded', 'too many sends are waiting'));
    } else {
      const request = { channel, payload, lengths: parts.map((part) => part.length), resolve, reject };
      queue.push(request);
      this.#waitingBytes += payload.length;
      this.#input(() => {}); // wake pump
      return () => {
        const at = queue.indexOf(request);
        if (at >= 0) this.#waitingBytes -= queue.splice(at, 1)[0].payload.length;
      };
    }
    return undefined;
  }

  #input(handle) {
    this.#inbox.push(handle);
    this.#pump();
  }

  async #pump() {
    if (this.#pumping) return;
    this.#pumping = true;
    try {
      for (;;) {
        if (this.#closing && !this.#closeSent) {
          this.#closeSent = true;
          if (this.#dead) this.#settle();
          else this.#step({ kind: abi.EVENT_TRANSPORT_CLOSED, meta: u32(this.#closing.reason) });
        } else if (this.#events.length) this.#step(this.#events.shift());
        else if (this.#admit()) continue; // before writes: a small message must not wait for a large one
        else if (this.#writes.length) await this.#write(this.#writes.shift());
        else if (this.#inbox.length) this.#inbox.shift()();
        else {
          this.#startRead();
          break;
        }
      }
    } catch (error) {
      this.#dead = true;
      this.#fail(abi.CLOSE_CANCELED, error);
      this.#settle();
    } finally {
      this.#pumping = false;
    }
  }

  #step(event) {
    if (this.#dead) return;
    this.node.step(this, event);
  }

  dispatch(action) {
    this.#dispatch(action);
  }

  wakeForBuffer() {
    if (!this.#blockedOnBuffer) return;
    this.#blockedOnBuffer = false;
    if (this.#sends.some((queue) => queue.length)) this.#input(() => {});
  }

  // fail stops all I/O and closes the stream. pump then tells the core.
  #fail(reason, cause) {
    if (this.#closing) return;
    const code = closeCodes[reason] ?? 'transport';
    const error = cause instanceof PlectoError ? cause
      : new PlectoError(code, `connection ended (${code})`, cause && { cause });
    this.#closing = { reason, error };
    this.#events = [];
    this.#writes = [];
    this.#reads = [];
    if (this.#read?.handle) this.node.free(this.#read.handle.slot, this.#read.handle.generation);
    this.#read = null;
    this.#socket.destroy();
    this.#pump();
  }

  #dispatch(action) {
    const { kind, op, meta } = action;
    if (readActions.includes(kind)) {
      if (!this.#closing) this.#reads.push(action);
      return;
    }
    switch (kind) {
      case abi.ACTION_WRITE_FRAME:
      case abi.ACTION_WRITE_DATA_FRAME:
        if (!this.#closing) this.#writes.push(action);
        break;
      case abi.ACTION_PEER_READY:
        this.#isReady = true;
        this.onReady();
        break;
      case abi.ACTION_DELIVER:
        this.#deliver(action);
        break;
      case abi.ACTION_RELEASE_BUFFER:
        this.node.free(meta.readUInt32LE(abi.ACTION_RELEASE_BUFFER_BUFFER_SLOT),
          meta.readUInt32LE(abi.ACTION_RELEASE_BUFFER_BUFFER_GENERATION));
        break;
      case abi.ACTION_PEER_CLOSED: {
        const reason = meta.readUInt32LE(abi.ACTION_PEER_CLOSED_REASON);
        if (!this.#closing) this.#fail(reason);
        else if (this.#closing.aborted) { // the core aborted the stream, and only now says why
          const code = closeCodes[reason] ?? 'transport';
          this.#closing.error = new PlectoError(code, `connection ended (${code})`);
        }
        this.#closeSent = true;
        this.#settle();
        break;
      }
      case abi.ACTION_NEGOTIATION_DEADLINE:
        this.#arm('negotiation', meta.readBigUInt64LE(abi.ACTION_NEGOTIATION_DEADLINE_MICROS_LOW),
          { kind: abi.EVENT_NEGOTIATION_EXPIRED });
        break;
      case abi.ACTION_ASSEMBLY_DEADLINE:
        this.#arm(op, meta.readBigUInt64LE(abi.ACTION_ASSEMBLY_DEADLINE_MICROS_LOW),
          { kind: abi.EVENT_ASSEMBLY_EXPIRED, op, channel: action.channel });
        break;
      case abi.ACTION_SEND_RESULT:
        this.#results.set(op, {
          accepted: meta.readUInt32LE(abi.ACTION_SEND_RESULT_RESULT) === 1,
          reason: meta.readUInt32LE(abi.ACTION_SEND_RESULT_REASON),
        });
        break;
      case abi.ACTION_SEND_LOCAL_DONE: {
        const request = this.#inflight.get(op);
        this.#inflight.delete(op);
        if (meta.readUInt32LE(abi.ACTION_SEND_LOCAL_DONE_RESULT) === 1) request?.resolve();
        else request?.reject(this.#closing?.error ?? new PlectoError('transport', 'send failed'));
        break;
      }
      case abi.ACTION_ABORT_STREAM:
        if (this.#closing) break;
        this.#fail(abi.CLOSE_CANCELED);
        this.#closing.aborted = true;
        break;
      case abi.ACTION_ATTACH_REFUSED:
        this.#fail(abi.CLOSE_CANCELED, new PlectoError('refused', 'receive budget refused the connection'));
        break;
      case abi.ACTION_REMOTE_READY:
        break;
      default:
        throw new Error(`plecto: unsupported core action ${kind}`);
    }
  }

  // arm replaces the timer under key; a zero deadline only removes it.
  #arm(key, deadline, event) {
    clearTimeout(this.#timers.get(key));
    this.#timers.delete(key);
    if (deadline === 0n) return;
    const left = deadline > this.#core.now() ? deadline - this.#core.now() : 0n;
    this.#timers.set(key, setTimeout(() => this.#input(() => {
      if (!this.#closing && this.#timers.delete(key)) this.#events.push(event);
    }), Number(left / 1000n) + 1));
    if (key === 'negotiation') {
      this.ready.then(() => {
        clearTimeout(this.#timers.get(key));
        this.#timers.delete(key);
      }, () => {});
    }
  }

  #deliver({ op, channel, meta }) {
    const slot = meta.readUInt32LE(abi.ACTION_DELIVER_BUFFER_SLOT);
    const generation = meta.readUInt32LE(abi.ACTION_DELIVER_BUFFER_GENERATION);
    const buffer = this.#core.buffer(slot, generation);
    const count = meta.readUInt32LE(abi.ACTION_DELIVER_PART_COUNT);
    let cursor = 0;
    const parts = Array.from({ length: count }, (_, index) => {
      const length = meta.readUInt32LE(abi.ACTION_DELIVER_SIZE + index * 4);
      const part = buffer.subarray(cursor, cursor + length);
      cursor += length;
      return part;
    });
    let released = false;
    this.#held += 1;
    this.#channels[channel - 1].deliver({
      peer: this,
      parts,
      release: () => {
        if (released) return;
        released = true;
        this.#input(() => {
          this.#held -= 1;
          this.#step({ kind: abi.EVENT_DELIVERY_RELEASED, op });
          this.node.retire(this);
        });
      },
    });
  }

  async #write({ kind, op, meta }) {
    let frame = meta;
    if (kind === abi.ACTION_WRITE_DATA_FRAME) {
      const field = (at) => meta.readUInt32LE(at);
      const buffer = this.#core.buffer(field(abi.ACTION_WRITE_DATA_FRAME_BUFFER_SLOT),
        field(abi.ACTION_WRITE_DATA_FRAME_BUFFER_GENERATION));
      const offset = field(abi.ACTION_WRITE_DATA_FRAME_BUFFER_OFFSET);
      const payload = field(abi.ACTION_WRITE_DATA_FRAME_PAYLOAD_BYTES);
      const prefix = abi.WIRE_HEADER_BYTES + meta.readUInt32BE(8) - payload; // bytes 8-11: the frame's body length
      frame = Buffer.concat([meta.subarray(0, prefix), buffer.subarray(offset, offset + payload)]);
      this.#step({ kind: abi.EVENT_SEND_WRITE_STARTED, op: field(abi.ACTION_WRITE_DATA_FRAME_SEND_OPERATION_ID) });
    }
    if (this.#closing) return;
    const failed = await new Promise((resolve) => this.#socket.write(frame, resolve));
    if (this.#closing) return;
    if (failed) this.#fail(abi.CLOSE_WRITE_ERROR, failed);
    else this.#step({ kind: abi.EVENT_WRITE_COMPLETE, op, meta: u32(frame.length) });
  }

  // admit offers one waiting send to the core, taking channels in turn. It reports whether one was settled.
  #admit() {
    if (!this.live) return false;
    for (let i = 0; i < this.#sends.length; i += 1) {
      const index = (this.#turn + i) % this.#sends.length;
      const queue = this.#sends[index];
      // The core alternates two messages, which only helps if they are on different channels.
      if (!queue.length || this.#sending(index + 1) || !this.#submit(queue[0])) continue;
      this.#waitingBytes -= queue.shift().payload.length;
      this.#turn = index + 1;
      return true;
    }
    return false;
  }

  #sending(channel) {
    return [...this.#inflight.values()].some((request) => request.channel === channel);
  }

  // submit returns false when the core has no room for the message yet.
  #submit(request) {
    const { channel, payload, lengths } = request;
    const handle = this.#core.alloc(receiveSlots, abi.MAX_CONNECTIONS, payload);
    if (!handle) {
      this.#blockedOnBuffer = true;
      return false;
    }
    const meta = Buffer.alloc(abi.EVENT_SUBMIT_SEND_PART_LENGTH_0 + lengths.length * 4);
    meta.writeUInt32LE(handle.slot, abi.EVENT_SUBMIT_SEND_BUFFER_SLOT);
    meta.writeUInt32LE(handle.generation, abi.EVENT_SUBMIT_SEND_BUFFER_GENERATION);
    meta.writeUInt32LE(payload.length, abi.EVENT_SUBMIT_SEND_PAYLOAD_BYTES);
    meta.writeUInt32LE(lengths.length, abi.EVENT_SUBMIT_SEND_PART_COUNT);
    lengths.forEach((length, i) => meta.writeUInt32LE(length, abi.EVENT_SUBMIT_SEND_PART_LENGTH_0 + i * 4));
    this.#nextSend += 1;
    const op = this.#nextSend;
    this.#step({ kind: abi.EVENT_SUBMIT_SEND, op, channel, meta });
    const result = this.#results.get(op);
    this.#results.delete(op);
    if (result?.accepted) {
      this.#inflight.set(op, request);
      return true;
    }
    this.node.free(handle.slot, handle.generation);
    if (!result || [notReady, busy, noCredit].includes(result.reason)) return false;
    const code = result.reason === unmatched ? 'no_channel'
      : [messageLimit, frameLimit].includes(result.reason) ? 'too_large' : 'refused';
    request.reject(new PlectoError(code, `send refused (${code})`));
    return true;
  }

  #startRead() {
    if (this.#read || this.#closing || !this.#reads.length) return;
    const { kind, op, meta } = this.#reads.shift();
    const read = { kind, op };
    if (kind !== abi.ACTION_READ_PAYLOAD) {
      read.wanted = meta.readUInt32LE(abi.ACTION_READ_HEADER_WANTED_BYTES);
      if (read.wanted < 1 || read.wanted > maxReadBytes) throw new Error(`plecto: invalid read size ${read.wanted}`);
    } else {
      read.capacity = meta.readUInt32LE(abi.ACTION_READ_PAYLOAD_BUFFER_CAPACITY_BYTES);
      read.offset = meta.readUInt32LE(abi.ACTION_READ_PAYLOAD_BUFFER_OFFSET);
      read.wanted = meta.readUInt32LE(abi.ACTION_READ_PAYLOAD_WANTED_BYTES);
      if (read.capacity > maxMessageBytes) throw new Error('plecto: payload request exceeds the message limit');
      let slot = meta.readUInt32LE(abi.ACTION_READ_PAYLOAD_BUFFER_SLOT);
      let generation = meta.readUInt32LE(abi.ACTION_READ_PAYLOAD_BUFFER_GENERATION);
      if (slot === noBuffer && generation === 0) {
        const handle = this.#core.alloc(0, receiveSlots, Buffer.alloc(read.capacity));
        if (!handle) throw new Error('plecto: receive buffer slots exhausted');
        ({ slot, generation } = handle);
      }
      read.handle = { slot, generation };
    }
    this.#read = read;
    queueMicrotask(() => this.#tryRead());
  }

  // tryRead completes the outstanding read once the stream holds all the wanted bytes or has ended.
  #tryRead() {
    const read = this.#read;
    if (!read) return;
    const bytes = read.wanted === 0 ? Buffer.alloc(0) : this.#socket.read(read.wanted);
    if (bytes === null && !this.#ended) return;
    if (bytes === null || bytes.length < read.wanted) {
      const clean = bytes === null && read.kind === abi.ACTION_READ_HEADER;
      this.#fail(clean ? abi.CLOSE_EOF : abi.CLOSE_TRUNCATED);
      return;
    }
    this.#read = null;
    this.#input(() => this.#completeRead(read, bytes));
  }

  #completeRead({ kind, op, capacity, offset, handle }, bytes) {
    if (this.#closing) {
      if (handle) this.node.free(handle.slot, handle.generation);
      return;
    }
    if (kind !== abi.ACTION_READ_PAYLOAD) {
      this.#events.push({ kind: abi.EVENT_METADATA_READ, op, meta: bytes });
      return;
    }
    bytes.copy(this.#core.buffer(handle.slot, handle.generation), offset);
    const meta = Buffer.alloc(abi.EVENT_PAYLOAD_COMPLETE_SIZE);
    meta.writeUInt32LE(capacity, abi.EVENT_PAYLOAD_COMPLETE_BUFFER_CAPACITY_BYTES);
    meta.writeUInt32LE(handle.slot, abi.EVENT_PAYLOAD_COMPLETE_BUFFER_SLOT);
    meta.writeUInt32LE(handle.generation, abi.EVENT_PAYLOAD_COMPLETE_BUFFER_GENERATION);
    meta.writeUInt32LE(offset, abi.EVENT_PAYLOAD_COMPLETE_BUFFER_OFFSET);
    meta.writeUInt32LE(bytes.length, abi.EVENT_PAYLOAD_COMPLETE_WRITTEN_BYTES);
    this.#events.push({ kind: abi.EVENT_PAYLOAD_COMPLETE, op, meta });
  }

  #settle() {
    if (this.#settled) return;
    this.#settled = true;
    for (const timer of this.#timers.values()) clearTimeout(timer);
    this.#timers.clear();
    const { error } = this.#closing;
    for (const queue of this.#sends) for (const request of queue.splice(0)) request.reject(error);
    for (const request of this.#inflight.values()) request.reject(error);
    this.#inflight.clear();
    this.#waitingBytes = 0;
    this.onRefused(error);
    this.onDone(error);
    this.node.retire(this);
  }
}
